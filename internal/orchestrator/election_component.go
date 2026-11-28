package orchestrator

import (
	"context"
	"github.com/maistr0/maistr0/internal/logging"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maistr0/maistr0/internal/background"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/discovery"
)

type electionComponent struct {
	registry    *cluster.Registry
	statusProbe interface {
		discoveredNodeStatusForIDContext(context.Context, string, string) (cluster.NodeStatus, error)
	}
	identity  interface{ IsTrustedID(string) bool }
	discovery interface {
		// Snapshot returns the peers currently known to discovery.
		//
		// Returns: a point-in-time peer snapshot.
		//
		// References: [startup and trust](../../docs/architecture.md#startup-and-trust),
		// [server_election_test.go](server_election_test.go).
		Snapshot() []discovery.Peer
		// WaitReady waits until discovery has completed initial readiness checks.
		//
		// Parameters: timeout (time.Duration) bounds the readiness wait.
		// Returns: an error if discovery is not ready before the timeout.
		//
		// References: [startup and trust](../../docs/architecture.md#startup-and-trust),
		// [server_election_test.go](server_election_test.go).
		WaitReady(time.Duration) error
	}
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
	beaconDone     chan struct{}
	ownedDiscovery *discovery.Listener
	closeOnce      sync.Once
}

type electionAPI interface {
	setIdentity(interface{ IsTrustedID(string) bool })
	setDiscoveryEnabled(bool)
	setDiscoveryHMACKey([]byte)
	setDiscovery(*discovery.Listener)
	discoverySnapshot() []discovery.Peer
	hasDiscovery() bool
	startBeacon(context.Context, string, string, bool) error
	isElectedOrchestrator() bool
	discoverySyncLoop(context.Context, func())
	syncDiscoveredPeers(func())
	verifiedEndpoint(string) string
	recordLeader(string)
	selfIDValue() string
	setSelfID(string)
	selfAnnouncement() discovery.Announcement
	setRetired(bool)
}

type verifiedNodeEndpoint struct {
	address string
	at      time.Time
}

const verifiedNodeEndpointTTL = 15 * time.Second

func (e *electionComponent) verifiedEndpoint(id string) string {
	e.verifiedMu.RLock()
	endpoint, ok := e.verifiedEndpoints[id]
	e.verifiedMu.RUnlock()
	if !ok || time.Since(endpoint.at) >= verifiedNodeEndpointTTL {
		return ""
	}
	return endpoint.address
}

func (e *electionComponent) recordVerifiedEndpoint(id, address string) {
	e.verifiedMu.Lock()
	e.verifiedEndpoints[id] = verifiedNodeEndpoint{address: address, at: time.Now()}
	e.verifiedMu.Unlock()
}

func (e *electionComponent) forgetVerifiedEndpoint(id string) {
	e.verifiedMu.Lock()
	delete(e.verifiedEndpoints, id)
	e.verifiedMu.Unlock()
}

func newElectionComponent(
	registry *cluster.Registry,
	statusProbe interface {
		discoveredNodeStatusForIDContext(context.Context, string, string) (cluster.NodeStatus, error)
	},
	selfID string,
	selfScore float64,
	enabled bool,
) *electionComponent {
	return &electionComponent{
		registry: registry, statusProbe: statusProbe, selfID: selfID,
		selfScore: selfScore, discoveryEnabled: enabled,
		discoveredNodes: make(map[string]bool), verifiedEndpoints: make(map[string]verifiedNodeEndpoint),
	}
}

func (e *electionComponent) setIdentity(identity interface{ IsTrustedID(string) bool }) {
	e.identity = identity
}

func (e *electionComponent) setSelfID(id string) {
	e.selfID = id
}

func (e *electionComponent) setDiscoveryEnabled(enabled bool) {
	e.discoveryEnabled = enabled
}

func (e *electionComponent) setDiscoveryHMACKey(key []byte) {
	e.discoveryHMACKey = append(e.discoveryHMACKey[:0], key...)
}

func (e *electionComponent) setDiscovery(listener *discovery.Listener) {
	if listener == nil {
		e.discovery = nil
		return
	}
	e.discovery = listener
}

func (e *electionComponent) discoverySnapshot() []discovery.Peer {
	if e.discovery == nil {
		return nil
	}
	return e.discovery.Snapshot()
}

func (e *electionComponent) hasDiscovery() bool {
	return e.discovery != nil
}

func (e *electionComponent) startBeacon(ctx context.Context, listenAddr, advertiseAddr string, automaticAddress bool) error {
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
			ann := e.selfAnnouncement()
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

func (e *electionComponent) close() {
	e.closeOnce.Do(func() {
		if e.beaconDone != nil {
			<-e.beaconDone
		}
		if e.ownedDiscovery != nil {
			e.ownedDiscovery.Close()
		}
	})
}

// selfAnnouncement describes this instance's current election standing
// without network addresses.
func (e *electionComponent) selfAnnouncement() discovery.Announcement {
	members := e.registry.Active()
	_, elected := e.registry.Leader()
	role := "candidate"
	if e.isElectedOrchestrator() {
		role = "orchestrator"
	}
	return discovery.Announcement{
		Role: role, ID: e.selfID, Score: e.selfScore, Members: len(members), Elected: elected,
	}
}

func (e *electionComponent) setRetired(retired bool) {
	e.retired.Store(retired)
}

func (e *electionComponent) isElectedOrchestrator() bool {
	if e.retired.Load() {
		return false
	}
	if !e.discoveryEnabled || e.discovery == nil {
		return true
	}
	self := discovery.Announcement{Role: "orchestrator", ID: e.selfID, Score: e.selfScore}
	return discovery.IsElectedOrchestrator(self, e.discovery.Snapshot())
}

func (e *electionComponent) discoverySyncLoop(ctx context.Context, publish func()) {
	background.RunEvery(ctx, 2*time.Second, func(ctx context.Context) {
		e.syncDiscoveredPeersContext(ctx, publish)
	})
}

func shouldProbeDiscoveredNode(peer discovery.Peer, orchestratorID string) bool {
	return peer.Role == "node" && (peer.OrchestratorID == "" || peer.OrchestratorID == orchestratorID)
}

func (e *electionComponent) syncDiscoveredPeers(publish func()) {
	e.syncDiscoveredPeersContext(context.Background(), publish)
}

func (e *electionComponent) syncDiscoveredPeersContext(ctx context.Context, publish func()) {
	if !e.isElectedOrchestrator() {
		return
	}
	visibleNodes := make(map[string]bool)
	type discoveryResult struct {
		peer   discovery.Peer
		status cluster.NodeStatus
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
		if peer.Role == "node" && peer.OrchestratorID != "" && peer.OrchestratorID != e.selfID {
			if status, ok := e.registry.Get(peer.ID); ok && status.Healthy {
				e.registry.MarkUnhealthy(peer.ID)
				logging.Infof("orchestrator", "orchestrator: node %s now announces orchestrator %s; skipping status probe", peer.ID, peer.OrchestratorID)
			}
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
				status, err := e.statusProbe.discoveredNodeStatusForIDContext(ctx, address, peer.ID)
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
				results <- discoveryResult{peer: peer, status: status}
				return
			}
		}(peer, addresses)
	}
	go func() {
		probes.Wait()
		close(results)
	}()
	for result := range results {
		visibleNodes[result.peer.ID] = true
		e.discoveredNodes[result.peer.ID] = true
		e.recordVerifiedEndpoint(result.peer.ID, result.status.Address)
		e.registry.Upsert(result.status)
	}
	for id := range e.discoveredNodes {
		if visibleNodes[id] {
			continue
		}
		if _, ok := e.registry.Get(id); ok {
			e.registry.MarkUnhealthy(id)
			logging.Infof("orchestrator", "orchestrator: node %s is offline after its LAN announcement expired", id)
		}
		delete(e.discoveredNodes, id)
		e.forgetVerifiedEndpoint(id)
	}
	publish()
}

func (e *electionComponent) recordLeader(leaderID string) {
	e.leaderMu.Lock()
	defer e.leaderMu.Unlock()
	if leaderID != e.lastLeaderID {
		if leaderID != "" {
			logging.Infof("orchestrator", "orchestrator: cluster leadership passed to %s (most capable node)", leaderID)
		}
		e.lastLeaderID = leaderID
	}
}

func (e *electionComponent) selfIDValue() string { return e.selfID }
