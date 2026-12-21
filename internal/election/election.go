// Package election owns the orchestrator's LAN election view. It ranks the
// locally visible discovery announcements, advertises this instance, and
// probes discovered, trusted nodes into the cluster registry.
//
// Election is not consensus: write authority follows only the local
// discovery view, so disjoint partitions can each keep an elected
// orchestrator until they see each other. See
// [LAN election](../../docs/lan-election.md).
//
// Locks: leaderMu protects leader-change logging state and verifiedMu
// protects verifiedEndpoints. Neither is nested with the other or held across
// registry, discovery, or status-probe calls. discoveredNodes is owned by the
// discovery sync loop. Identity, self ID, and discovery settings are set
// during server setup, before StartBeacon, and are not otherwise
// synchronized.
package election

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maistr0/maistr0/internal/background"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/logging"
)

// StatusProbe fetches a discovered node's status over the authenticated
// transport.
type StatusProbe interface {
	// DiscoveredNodeStatusForID fetches the status at address and fails
	// unless both the pinned TLS identity and the payload identify
	// expectedID.
	DiscoveredNodeStatusForID(ctx context.Context, address, expectedID string) (cluster.NodeStatus, error)
}

// Trust reports whether a peer ID is paired with this orchestrator.
type Trust interface {
	IsTrustedID(string) bool
}

// DiscoveryView is the local discovery state election ranks against.
type DiscoveryView interface {
	// Snapshot returns the peers currently known to discovery.
	//
	// Returns: a point-in-time peer snapshot.
	//
	// References: [startup and trust](../../docs/architecture.md#startup-and-trust),
	// [characterization_test.go](characterization_test.go).
	Snapshot() []discovery.Peer
	// WaitReady waits until discovery has completed initial readiness checks.
	//
	// Parameters: timeout (time.Duration) bounds the readiness wait.
	// Returns: an error if discovery is not ready before the timeout.
	//
	// References: [startup and trust](../../docs/architecture.md#startup-and-trust),
	// [characterization_test.go](characterization_test.go).
	WaitReady(time.Duration) error
}

// Component is the orchestrator's election and discovery-sync owner.
type Component struct {
	registry         *cluster.Registry
	statusProbe      StatusProbe
	identity         Trust
	discovery        DiscoveryView
	selfID           string
	selfScore        float64
	discoveryEnabled bool
	discoveryHMACKey []byte
	// leaderMu protects leader-change logging state; it is not nested with registry or discovery access.
	leaderMu        sync.Mutex
	lastLeaderID    string
	discoveredNodes map[string]bool
	// verifiedMu protects verifiedEndpoints and is not held across component calls.
	verifiedMu sync.RWMutex
	// verifiedEndpoints stores the latest authenticated status-probe endpoint
	// per node; entries expire independently of the probe loop.
	verifiedEndpoints map[string]verifiedNodeEndpoint
	// retired is set when a failover-promoted instance steps down; it stops
	// announcing and never reports itself elected until reinstated.
	retired        atomic.Bool
	rankedOut      atomic.Bool
	generation     atomic.Uint64
	beaconDone     chan struct{}
	ownedDiscovery *discovery.Listener
	closeOnce      sync.Once
}

type verifiedNodeEndpoint struct {
	address string
	at      time.Time
}

const verifiedNodeEndpointTTL = 15 * time.Second

// VerifiedEndpoint returns the address at which id last passed an
// authenticated status probe, or "" when that result is older than
// verifiedNodeEndpointTTL or the node has since left discovery.
func (e *Component) VerifiedEndpoint(id string) string {
	e.verifiedMu.RLock()
	endpoint, ok := e.verifiedEndpoints[id]
	e.verifiedMu.RUnlock()
	if !ok || time.Since(endpoint.at) >= verifiedNodeEndpointTTL {
		return ""
	}
	return endpoint.address
}

func (e *Component) recordVerifiedEndpoint(id, address string) {
	e.verifiedMu.Lock()
	e.verifiedEndpoints[id] = verifiedNodeEndpoint{address: address, at: time.Now()}
	e.verifiedMu.Unlock()
}

func (e *Component) forgetVerifiedEndpoint(id string) {
	e.verifiedMu.Lock()
	delete(e.verifiedEndpoints, id)
	e.verifiedMu.Unlock()
}

// New returns an election component for selfID. statusProbe may be nil when
// discovered peers are never synchronized; enabled controls LAN discovery.
func New(
	registry *cluster.Registry,
	statusProbe StatusProbe,
	selfID string,
	selfScore float64,
	enabled bool,
) *Component {
	return &Component{
		registry: registry, statusProbe: statusProbe, selfID: selfID,
		selfScore: selfScore, discoveryEnabled: enabled,
		discoveredNodes: make(map[string]bool), verifiedEndpoints: make(map[string]verifiedNodeEndpoint),
	}
}

// SetIdentity sets the trust roster used to admit discovered peers.
func (e *Component) SetIdentity(identity Trust) {
	e.identity = identity
}

// SetSelfID changes the ID this instance announces and ranks under.
func (e *Component) SetSelfID(id string) {
	e.selfID = id
}

// SetDiscoveryEnabled enables or disables LAN discovery and announcements.
func (e *Component) SetDiscoveryEnabled(enabled bool) {
	e.discoveryEnabled = enabled
}

// SetDiscoveryHMACKey sets the key that authenticates LAN announcements.
func (e *Component) SetDiscoveryHMACKey(key []byte) {
	e.discoveryHMACKey = append(e.discoveryHMACKey[:0], key...)
}

// DiscoveryHMACKey returns a copy of the LAN announcement key.
func (e *Component) DiscoveryHMACKey() []byte {
	return append([]byte(nil), e.discoveryHMACKey...)
}

// SetDiscovery attaches an externally owned discovery listener; nil detaches
// discovery.
func (e *Component) SetDiscovery(listener *discovery.Listener) {
	if listener == nil {
		e.discovery = nil
		return
	}
	e.discovery = listener
}

// SetDiscoveryView attaches a discovery view that the caller owns.
func (e *Component) SetDiscoveryView(view DiscoveryView) {
	e.discovery = view
}

// DiscoveryView returns the attached discovery view, or nil.
func (e *Component) DiscoveryView() DiscoveryView {
	return e.discovery
}

// DiscoverySnapshot returns the peers currently visible to discovery.
func (e *Component) DiscoverySnapshot() []discovery.Peer {
	if e.discovery == nil {
		return nil
	}
	return e.discovery.Snapshot()
}

// HasDiscovery reports whether a discovery view is attached.
func (e *Component) HasDiscovery() bool {
	return e.discovery != nil
}

// StartBeacon starts LAN announcements when discovery is enabled, opening an
// owned listener if none is attached. Close joins the beacon goroutine after
// ctx is cancelled.
func (e *Component) StartBeacon(ctx context.Context, listenAddr, advertiseAddr string, automaticAddress bool) error {
	if !e.discoveryEnabled {
		return nil
	}
	if e.discovery == nil {
		e.ownedDiscovery = discovery.ListenWithSecret(e.discoveryHMACKey, e.selfID)
		e.discovery = e.ownedDiscovery
	}
	if err := e.discovery.WaitReady(2 * time.Second); err != nil {
		return err
	}
	e.beaconDone = make(chan struct{})
	go func() {
		defer close(e.beaconDone)
		discovery.BeaconWithSecretOnInterfaces(func() discovery.Announcement {
			if e.retired.Load() {
				return discovery.Announcement{}
			}
			ann := e.SelfAnnouncement()
			ann.HTTPAddr = "http://" + discovery.OutboundIP() + portSuffix(listenAddr)
			ann.PeerAddr = advertiseAddr
			return ann
		}, func(ann discovery.Announcement, local net.IP) discovery.Announcement {
			if automaticAddress {
				ann.PeerAddr = discovery.AdvertisedAddressOnInterface(ann.PeerAddr, listenAddr, local)
			}
			return ann
		}, 5*time.Second, ctx.Done(), e.discoveryHMACKey)
	}()
	return nil
}

// Close waits for the beacon goroutine and closes an owned listener. It is
// idempotent.
func (e *Component) Close() {
	e.closeOnce.Do(func() {
		if e.beaconDone != nil {
			<-e.beaconDone
		}
		if e.ownedDiscovery != nil {
			e.ownedDiscovery.Close()
		}
	})
}

// SelfAnnouncement describes this instance's current election standing
// without network addresses.
func (e *Component) SelfAnnouncement() discovery.Announcement {
	members := e.registry.Active()
	_, elected := e.registry.Leader()
	role := "candidate"
	if e.IsElectedOrchestrator() {
		role = "orchestrator"
	}
	return discovery.Announcement{
		Role: role, ID: e.selfID, Score: e.selfScore, Members: len(members), Elected: elected,
	}
}

// SetRetired makes a failover-promoted instance step down (true) or resume
// normal ranking (false).
func (e *Component) SetRetired(retired bool) {
	if e.retired.Swap(retired) != retired && retired {
		e.generation.Add(1)
	}
}

// Generation changes on locally observed loss of authority. It is not a
// distributed term and cannot order independent partition winners.
func (e *Component) Generation() uint64 { return e.generation.Load() }

// IsElectedOrchestrator reports whether this instance ranks first in its
// local discovery view. Without discovery it is always elected unless retired.
func (e *Component) IsElectedOrchestrator() bool {
	if e.retired.Load() {
		return false
	}
	elected := true
	if e.discoveryEnabled && e.discovery != nil {
		self := discovery.Announcement{Role: "orchestrator", ID: e.selfID, Score: e.selfScore}
		elected = discovery.IsElectedOrchestrator(self, e.discovery.Snapshot())
	}
	if !e.rankedOut.Swap(!elected) && !elected {
		e.generation.Add(1)
	}
	return elected && !e.retired.Load()
}

// DiscoverySyncLoop synchronizes discovered peers every two seconds until ctx
// is cancelled, calling publish after each pass.
func (e *Component) DiscoverySyncLoop(ctx context.Context, publish func()) {
	background.RunEvery(ctx, 2*time.Second, func(ctx context.Context) {
		e.syncDiscoveredPeersContext(ctx, publish)
	})
}

func shouldProbeDiscoveredNode(peer discovery.Peer, orchestratorID string) bool {
	return peer.Role == "node" && (peer.OrchestratorID == "" || peer.OrchestratorID == orchestratorID)
}

// SyncDiscoveredPeers runs one discovery synchronization pass: while elected,
// it probes trusted discovered nodes into the registry and marks expired ones
// unhealthy, then calls publish.
func (e *Component) SyncDiscoveredPeers(publish func()) {
	e.syncDiscoveredPeersContext(context.Background(), publish)
}

func (e *Component) syncDiscoveredPeersContext(ctx context.Context, publish func()) {
	generation := e.Generation()
	current := func() bool {
		return ctx.Err() == nil && e.IsElectedOrchestrator() && generation == e.Generation()
	}
	if !current() {
		return
	}
	expiring := make(map[string]cluster.Registration, len(e.discoveredNodes))
	for id := range e.discoveredNodes {
		expiring[id] = e.registry.Registration(id)
	}
	type discoveryResult struct {
		peer     discovery.Peer
		status   cluster.NodeStatus
		previous cluster.Registration
	}
	results := make(chan discoveryResult)
	var probes sync.WaitGroup
	peers := make(map[string]discovery.Peer)
	if e.discovery != nil {
		for _, peer := range e.discovery.Snapshot() {
			peers[peer.ID] = peer
		}
	}
	for _, peer := range peers {
		if ctx.Err() != nil || generation != e.Generation() {
			break
		}
		previous, tracked := expiring[peer.ID]
		if !tracked {
			previous = e.registry.Registration(peer.ID)
		}
		if peer.Role == "node" && peer.OrchestratorID != "" && peer.OrchestratorID != e.selfID {
			if e.registry.MarkUnhealthyIfCurrent(peer.ID, previous) {
				logging.Infof("orchestrator", "orchestrator: node %s now announces orchestrator %s; skipping status probe", peer.ID, peer.OrchestratorID)
			}
			delete(expiring, peer.ID)
			delete(e.discoveredNodes, peer.ID)
			e.forgetVerifiedEndpoint(peer.ID)
			continue
		}
		if e.identity == nil || !e.identity.IsTrustedID(peer.ID) {
			continue
		}
		addresses := peer.Endpoints()
		if !shouldProbeDiscoveredNode(peer, e.selfID) {
			// A combined-role process advertises its worker and coordinator
			// with the same ID. Probe the authenticated worker registration,
			// not the coordinator's advertised endpoint.
			registered, ok := e.registry.Get(peer.ID)
			if peer.Role == "node" || !ok || registered.Address == "" {
				continue
			}
			addresses = []string{registered.Address}
		}
		if len(addresses) == 0 {
			continue
		}
		probes.Add(1)
		go func(peer discovery.Peer, addresses []string) {
			defer probes.Done()
			for _, address := range addresses {
				status, err := e.statusProbe.DiscoveredNodeStatusForID(ctx, address, peer.ID)
				if err != nil {
					logging.Errorf("orchestrator", "orchestrator: secure status probe for paired node %s at %s failed: %v", peer.ID, address, err)
					if ctx.Err() != nil {
						return
					}
					continue
				}
				if status.ID != peer.ID {
					logging.Errorf("orchestrator", "orchestrator: status identity for discovered node %s did not match", peer.ID)
					continue
				}
				status.Address = address
				results <- discoveryResult{peer: peer, status: status, previous: previous}
				return
			}
		}(peer, addresses)
	}
	go func() {
		probes.Wait()
		close(results)
	}()
	for result := range results {
		// Drain every producer even when the pass has lost authority.
		if !current() || e.identity == nil || !e.identity.IsTrustedID(result.peer.ID) {
			continue
		}
		delete(expiring, result.peer.ID)
		if !e.registry.UpsertIfCurrent(result.status, result.previous) {
			e.forgetVerifiedEndpoint(result.peer.ID)
			continue
		}
		e.discoveredNodes[result.peer.ID] = true
		e.recordVerifiedEndpoint(result.peer.ID, result.status.Address)
	}
	if !current() {
		return
	}
	for id, previous := range expiring {
		if e.registry.MarkUnhealthyIfCurrent(id, previous) {
			logging.Infof("orchestrator", "orchestrator: node %s is offline after its LAN announcement expired", id)
		}
		delete(e.discoveredNodes, id)
		e.forgetVerifiedEndpoint(id)
	}
	publish()
}

// RecordLeader logs a change of cluster leader.
func (e *Component) RecordLeader(leaderID string) {
	e.leaderMu.Lock()
	defer e.leaderMu.Unlock()
	if leaderID != e.lastLeaderID {
		if leaderID != "" {
			logging.Infof("orchestrator", "orchestrator: cluster leadership passed to %s (most capable node)", leaderID)
		}
		e.lastLeaderID = leaderID
	}
}

// SelfID returns the ID this instance announces and ranks under.
func (e *Component) SelfID() string { return e.selfID }

// portSuffix extracts ":port" from a listen address like ":7450".
func portSuffix(listenAddr string) string {
	for i := len(listenAddr) - 1; i >= 0; i-- {
		if listenAddr[i] == ':' {
			return listenAddr[i:]
		}
	}
	return listenAddr
}
