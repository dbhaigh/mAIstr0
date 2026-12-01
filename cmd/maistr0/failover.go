package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/maistr0/maistr0/internal/logging"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/orchestrator"
	"github.com/maistr0/maistr0/internal/selfupdate"
)

type failoverCoordinator struct {
	agent          *nodeagent.Agent
	listener       *discovery.Listener
	orchestrator   config.OrchestratorConfig
	nodeListenAddr string

	// mu protects the election and promotion state below. It is never held
	// across network calls or server lifecycle operations.
	mu       sync.Mutex
	running  bool
	promoted *orchestrator.Server
	// retired is a stepped-down promoted server whose listener stays bound;
	// a later failover reinstates it instead of binding the port again.
	retired     *orchestrator.Server
	stopWatch   context.CancelFunc
	watchPeriod time.Duration
	// closed is set by Close; no election, promotion, or watch starts after
	// it. closing is closed with it to end an in-progress election window.
	closed  bool
	closing chan struct{}
	// Starts are registered under mu before Close marks the owner closed.
	elections sync.WaitGroup
	runs      sync.WaitGroup
	watches   sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

var errFailoverClosed = errors.New("failover coordinator is closed")

func newFailoverCoordinator(
	agent *nodeagent.Agent,
	listener *discovery.Listener,
	orchestratorConfig config.OrchestratorConfig,
	nodeListenAddr string,
) *failoverCoordinator {
	return &failoverCoordinator{
		agent:          agent,
		listener:       listener,
		orchestrator:   orchestratorConfig,
		nodeListenAddr: nodeListenAddr,
		closing:        make(chan struct{}),
	}
}

func (f *failoverCoordinator) UpdateIdle() bool {
	f.mu.Lock()
	running, promoted := f.running, f.promoted
	f.mu.Unlock()
	return !running && (promoted == nil || promoted.UpdateIdle())
}

func (f *failoverCoordinator) ActiveOrchestrator() *orchestrator.Server {
	f.mu.Lock()
	promoted := f.promoted
	f.mu.Unlock()
	if promoted == nil || !promoted.Elected() {
		return nil
	}
	return promoted
}

// StartElection runs after the heartbeat monitor has detected an unavailable
// coordinator. It advertises this node during one discovery lease, selects
// only trusted cluster members, and promotes the winner with its existing
// certificate and member roster.
func (f *failoverCoordinator) StartElection(failedOrchestratorID string) (retry bool) {
	return f.StartElectionContext(context.Background(), failedOrchestratorID)
}

// StartElectionContext abandons the election window when the failed
// coordinator recovers or the owning node shuts down.
func (f *failoverCoordinator) StartElectionContext(ctx context.Context, failedOrchestratorID string) (retry bool) {
	if ctx.Err() != nil {
		return
	}
	release, ok := selfupdate.Admission.Enter()
	if !ok {
		return
	}
	defer release()
	f.mu.Lock()
	if f.closed || f.running || f.promoted != nil {
		f.mu.Unlock()
		return
	}

	f.running = true
	f.elections.Add(1)
	f.mu.Unlock()
	defer f.elections.Done()

	promoted := false
	defer func() {
		if !promoted {
			f.agent.EndElection()
		}
		f.mu.Lock()
		f.running = false
		f.mu.Unlock()
	}()

	if f.listener == nil || !f.orchestrator.DiscoveryEnabled {
		logging.Errorf("main", "failover: cannot elect a coordinator because LAN discovery is disabled")
		return
	}
	if err := f.listener.WaitReady(2 * time.Second); err != nil {
		logging.Errorf("main", "failover: cannot start election: %v", err)
		retry = true
		return
	}
	if ctx.Err() != nil {
		return
	}
	initialDiscoveryHealth := f.listener.Health()
	if !initialDiscoveryHealth.Bound {
		logging.Errorf("main", "failover: cannot start an election while the LAN discovery listener is unavailable")
		retry = true
		return
	}
	identity := f.agent.ClusterIdentity()
	if identity == nil {
		logging.Errorf("main", "failover: cannot start election before the node identity is initialized")
		return
	}
	if failedOrchestratorID == "" || !identity.IsTrustedID(failedOrchestratorID) {
		logging.Infof("main", "failover: refusing to elect a coordinator without a paired current-orchestrator identity")
		return
	}
	currentID, currentAddress := f.agent.OrchestratorEndpoint()
	if currentID != failedOrchestratorID || currentAddress == "" {
		logging.Infof("main", "failover: coordinator changed before the election could start")
		return
	}

	if failedOrchestratorID != "" {
		f.listener.ExcludePeer(failedOrchestratorID)
	}
	candidateAddress, err := discovery.DefaultAdvertisedAddress(f.orchestrator.ListenAddr)
	if err != nil {
		logging.Errorf("main", "failover: cannot determine candidate address: %v", err)
		return
	}
	candidate := discovery.Announcement{
		Role:     "candidate",
		ID:       f.agent.ID(),
		PeerAddr: candidateAddress,
		Score:    cluster.SelfScore(hardware.Detect()),
	}
	f.agent.BeginElection(candidate.PeerAddr, f.orchestrator.ListenAddr)
	logging.Infof("main", "failover: node %s is checking candidates for %s", candidate.ID, startupElectionWindow)
	if !f.waitElectionWindowContext(ctx, startupElectionWindow) {
		logging.Infof("main", "failover: election for node %s was cancelled", candidate.ID)
		return
	}

	peers := f.listener.Snapshot()
	if !electionDiscoveryStable(initialDiscoveryHealth, f.listener.Health()) {
		logging.Errorf("main", "failover: LAN discovery listener failed during the election; refusing promotion")
		retry = true
		return
	}
	winner := failoverElectionWinner(candidate, peers, failedOrchestratorID, identity.IsTrustedID)
	if winner.ID != candidate.ID {
		logging.Infof("main", "failover: trusted cluster member %s won the election; this node remains a worker", winner.ID)
		return
	}

	if ctx.Err() != nil {
		return
	}
	if err := f.promote(ctx, candidate.PeerAddr, identity, failedOrchestratorID, currentAddress); err != nil {
		logging.Errorf("main", "failover: could not promote elected node %s: %v", candidate.ID, err)
		return
	}
	promoted = true
	logging.Infof("main", "failover: node %s is now the cluster orchestrator", candidate.ID)
	return
}

// waitElectionWindow waits for the election window and reports false when
// the coordinator was closed before it elapsed.
func (f *failoverCoordinator) waitElectionWindow(window time.Duration) bool {
	return f.waitElectionWindowContext(context.Background(), window)
}

func (f *failoverCoordinator) waitElectionWindowContext(ctx context.Context, window time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	f.mu.Lock()
	closed, closing := f.closed, f.closing
	f.mu.Unlock()
	if closed {
		return false
	}
	timer := time.NewTimer(window)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-closing:
		return false
	case <-ctx.Done():
		return false
	}
}

func failoverElectionWinner(
	candidate discovery.Announcement,
	peers []discovery.Peer,
	failedOrchestratorID string,
	isTrusted func(string) bool,
) discovery.Announcement {
	eligible := make([]discovery.Peer, 0, len(peers))
	for _, peer := range peers {
		if peer.ID == failedOrchestratorID || peer.PeerAddr == "" {
			continue
		}
		if peer.Role != "orchestrator" && peer.Role != "candidate" {
			continue
		}
		if !isTrusted(peer.ID) {
			continue
		}
		eligible = append(eligible, peer)
	}
	return startupOrchestratorWinner(candidate, eligible, true)
}

type promotionIdentity interface {
	ID() string
	CertificatePEM() string
	TrustPeerDetails(string, string, string, string) error
	ClientTransport() *http.Transport
	IsTrustedID(string) bool
}

type promotionRun struct {
	done chan struct{}
	err  error // Written before done is closed.
}

func (f *failoverCoordinator) promote(ctx context.Context, address string, identity promotionIdentity, replacedID, replacedAddress string) (resultErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	retired, closed := f.retired, f.closed
	f.mu.Unlock()
	if closed {
		return errFailoverClosed
	}
	if retired != nil {
		return f.reinstate(ctx, retired, address, identity, replacedID, replacedAddress)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Construction recovers persisted tasks, and Run can recover shard
	// engines. Do not tear those resources down solely because a heartbeat
	// recovers after construction has begun.
	ctx = context.WithoutCancel(ctx)
	server, err := orchestrator.NewWithConfig(f.orchestrator)
	if err != nil {
		return fmt.Errorf("configure promoted orchestrator: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			if err := server.Close(); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("close unstarted promoted orchestrator: %w", err))
			}
		}
	}()
	if f.agent != nil {
		server.SetPairingVerificationRequired(f.agent.PairingVerificationRequired())
		server.SetPairingPolicyUpdater(f.agent.SetPairingVerificationRequired)
	}
	if err := server.SetAutomaticAdvertiseAddress(address); err != nil {
		return fmt.Errorf("configure promoted orchestrator address: %w", err)
	}
	if err := server.SetLocalNodeDashboard(localURL(f.nodeListenAddr)); err != nil {
		return fmt.Errorf("configure promoted node dashboard: %w", err)
	}
	if err := server.UseIdentity(f.agent.ClusterIdentity()); err != nil {
		return fmt.Errorf("share promoted node identity with orchestrator: %w", err)
	}
	if err := identity.TrustPeerDetails(identity.ID(), identity.CertificatePEM(), "orchestrator", address); err != nil {
		return fmt.Errorf("trust promoted node identity: %w", err)
	}
	server.SetDiscoveryEnabled(true)
	server.SetDiscovery(f.listener)

	f.mu.Lock()
	if f.closed || ctx.Err() != nil {
		f.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		return errFailoverClosed
	}
	f.promoted = server
	f.runs.Add(1)
	f.mu.Unlock()
	owned = false
	run := &promotionRun{done: make(chan struct{})}
	go func() {
		defer f.runs.Done()
		err := server.Run(f.orchestrator.ListenAddr)
		if err != nil {
			logging.Errorf("main", "failover: promoted orchestrator stopped: %v", err)
		} else {
			logging.Infof("main", "failover: promoted orchestrator stopped unexpectedly")
		}
		f.mu.Lock()
		closeServer := false
		if f.promoted == server {
			f.promoted = nil
			f.stopWatchLocked()
			closeServer = true
		}
		if f.retired == server {
			f.retired = nil
			closeServer = true
		}
		f.mu.Unlock()
		if closeServer {
			if closeErr := server.Close(); closeErr != nil {
				logging.Errorf("main", "failover: close stopped orchestrator: %v", closeErr)
			}
		}
		run.err = err
		close(run.done)
	}()
	client := &http.Client{
		Timeout:   3 * time.Second,
		Transport: identity.ClientTransport(),
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := waitForStatusEndpoint(probeCtx, client, localHTTPSAddress(f.orchestrator.ListenAddr), identity.ID(), run); err != nil {
		return f.abortPromotion(server, run, err)
	}
	if err := f.checkPromotion(ctx, server); err != nil {
		return f.abortPromotion(server, run, err)
	}
	if err := f.agent.PromoteToOrchestratorIfCurrent(ctx, address, replacedID, replacedAddress); err != nil {
		return errors.Join(fmt.Errorf("update local coordinator state: %w", err), f.discardPromotion(server, true))
	}
	if err := f.checkPromotion(ctx, server); err != nil {
		f.agent.CancelLocalPromotion(address, replacedID, replacedAddress)
		return f.abortPromotion(server, run, err)
	}
	if !f.startWatch(server, identity, replacedID) {
		f.agent.CancelLocalPromotion(address, replacedID, replacedAddress)
		return f.abortPromotion(server, run, errFailoverClosed)
	}
	if err := f.checkPromotion(ctx, server); err != nil {
		f.agent.CancelLocalPromotion(address, replacedID, replacedAddress)
		return f.abortPromotion(server, run, err)
	}
	return nil
}

func (f *failoverCoordinator) abortPromotion(server *orchestrator.Server, run *promotionRun, cause error) error {
	closeErr := f.discardPromotion(server, false)
	f.mu.Lock()
	retired := f.retired == server
	f.mu.Unlock()
	if !retired {
		<-run.done
	}
	return errors.Join(cause, closeErr)
}

// reinstate resumes a previously retired promoted server, which still owns
// the orchestrator listener.
func (f *failoverCoordinator) reinstate(ctx context.Context, server *orchestrator.Server, address string, identity promotionIdentity, replacedID, replacedAddress string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := identity.TrustPeerDetails(identity.ID(), identity.CertificatePEM(), "orchestrator", address); err != nil {
		return fmt.Errorf("trust promoted node identity: %w", err)
	}
	f.mu.Lock()
	if f.closed || f.retired != server || ctx.Err() != nil {
		closed := f.closed
		f.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if closed {
			return errFailoverClosed
		}
		return errors.New("retired orchestrator stopped before it could be reinstated")
	}
	f.retired = nil
	f.promoted = server
	f.mu.Unlock()
	if err := f.agent.PromoteToOrchestratorIfCurrent(ctx, address, replacedID, replacedAddress); err != nil {
		return errors.Join(fmt.Errorf("update local coordinator state: %w", err), f.discardPromotion(server, true))
	}
	if err := f.checkPromotion(ctx, server); err != nil {
		f.agent.CancelLocalPromotion(address, replacedID, replacedAddress)
		return errors.Join(err, f.discardPromotion(server, true))
	}
	server.Reinstate()
	if err := f.checkPromotion(ctx, server); err != nil {
		f.agent.CancelLocalPromotion(address, replacedID, replacedAddress)
		return errors.Join(err, f.discardPromotion(server, true))
	}
	if !f.startWatch(server, identity, replacedID) {
		f.agent.CancelLocalPromotion(address, replacedID, replacedAddress)
		return errors.Join(errFailoverClosed, f.discardPromotion(server, true))
	}
	if err := f.checkPromotion(ctx, server); err != nil {
		f.agent.CancelLocalPromotion(address, replacedID, replacedAddress)
		return errors.Join(err, f.discardPromotion(server, true))
	}
	return nil
}

func (f *failoverCoordinator) checkPromotion(ctx context.Context, server *orchestrator.Server) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return errFailoverClosed
	}
	if f.promoted != server {
		return errors.New("promoted orchestrator stopped during startup")
	}
	return ctx.Err()
}

func (f *failoverCoordinator) discardPromotion(server *orchestrator.Server, keepRetired bool) error {
	server.Retire()
	f.mu.Lock()
	owned := f.promoted == server
	if owned {
		f.promoted = nil
		f.stopWatchLocked()
		if keepRetired && !f.closed {
			f.retired = server
			owned = false
		}
	}
	f.mu.Unlock()
	if owned {
		if err := server.Close(); err != nil {
			return fmt.Errorf("close cancelled promoted orchestrator: %w", err)
		}
	}
	return nil
}

const defaultStepDownWatchPeriod = 5 * time.Second

// startWatch monitors a promoted server for a competing orchestrator and
// steps down when one should lead instead (see stepDownCandidates).
func (f *failoverCoordinator) startWatch(server *orchestrator.Server, identity promotionIdentity, replacedID string) bool {
	ctx, cancel := context.WithCancel(context.Background())
	f.mu.Lock()
	if f.closed || f.promoted != server {
		f.mu.Unlock()
		cancel()
		return false
	}
	f.stopWatchLocked()
	f.stopWatch = cancel
	period := f.watchPeriod
	f.watches.Add(1)
	f.mu.Unlock()
	if period <= 0 {
		period = defaultStepDownWatchPeriod
	}
	client := &http.Client{
		Timeout:   3 * time.Second,
		Transport: identity.ClientTransport(),
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	probe := func(ctx context.Context, address, expectedID string) error {
		return probeStatusForIdentity(ctx, client, address, expectedID)
	}
	go func() {
		defer f.watches.Done()
		f.watch(ctx, period, server, identity.IsTrustedID, replacedID, probe)
	}()
	return true
}

func (f *failoverCoordinator) stopWatchLocked() {
	if f.stopWatch != nil {
		f.stopWatch()
		f.stopWatch = nil
	}
}

// watch requires the same challenger on two consecutive checks so a single
// stale announcement or transient probe result cannot trigger a step-down.
func (f *failoverCoordinator) watch(
	ctx context.Context,
	period time.Duration,
	server *orchestrator.Server,
	isTrusted func(string) bool,
	replacedID string,
	probe func(context.Context, string, string) error,
) {
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	pending := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		self := server.LeadershipAnnouncement()
		target, ok := firstHealthyChallenger(ctx, stepDownCandidates(self, replacedID, f.listener.Snapshot(), isTrusted), probe)
		if !ok {
			pending = ""
			continue
		}
		if pending != target.ID {
			pending = target.ID
			continue
		}
		f.stepDown(server, target)
		return
	}
}

func firstHealthyChallenger(ctx context.Context, candidates []discovery.Peer, probe func(context.Context, string, string) error) (discovery.Peer, bool) {
	for _, candidate := range candidates {
		for _, address := range candidate.Endpoints() {
			if ctx.Err() != nil {
				return discovery.Peer{}, false
			}
			if err := probe(ctx, address, candidate.ID); err == nil {
				candidate.PeerAddr = address
				return candidate, true
			}
		}
	}
	return discovery.Peer{}, false
}

// stepDownCandidates lists trusted active orchestrators that should lead
// instead of the promoted self, best first. A challenger qualifies when it
// outranks self, is the orchestrator self replaced during failover (and leads
// at least as many members), or leads more members. Callers must still
// confirm the challenger answers as elected: an orchestrator that can see a
// higher-ranked self yields instead, so only one side steps down.
func stepDownCandidates(self discovery.Announcement, replacedID string, peers []discovery.Peer, isTrusted func(string) bool) []discovery.Peer {
	out := make([]discovery.Peer, 0, len(peers))
	for _, peer := range peers {
		if peer.Role != "orchestrator" || peer.ID == self.ID || peer.PeerAddr == "" || !isTrusted(peer.ID) {
			continue
		}
		outranks := peer.Score > self.Score || (peer.Score == self.Score && peer.ID < self.ID)
		original := replacedID != "" && peer.ID == replacedID && peer.Members >= self.Members
		if outranks || original || peer.Members > self.Members {
			out = append(out, peer)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Members != out[j].Members {
			return out[i].Members > out[j].Members
		}
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func (f *failoverCoordinator) stepDown(server *orchestrator.Server, target discovery.Peer) {
	f.mu.Lock()
	if f.promoted != server {
		f.mu.Unlock()
		return
	}
	f.promoted = nil
	f.retired = server
	f.stopWatch = nil
	f.mu.Unlock()
	server.Retire()
	f.agent.DemoteFromOrchestrator(target.ID, target.PeerAddr)
	logging.Infof("main", "failover: stepping down as orchestrator; orchestrator %s at %s leads %d members and answers as elected", target.ID, target.PeerAddr, target.Members)
}

func localHTTPSAddress(listenAddr string) string {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "https://" + listenAddr
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "https://" + net.JoinHostPort(host, port)
}

// probeStatus makes one status request; any 2xx answer means the instance
// currently serves as an elected orchestrator (yielded ones answer 503).
func probeStatus(ctx context.Context, client *http.Client, address, expectedID string) error {
	return probeStatusForIdentity(ctx, client, address, expectedID)
}

func probeStatusForIdentity(ctx context.Context, client *http.Client, address, expectedID string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(address, "/")+"/api/status", nil)
	if err != nil {
		return fmt.Errorf("create orchestrator status request: %w", err)
	}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer closeutil.Discard(response.Body)
	if expectedID != "" && (response.TLS == nil || len(response.TLS.PeerCertificates) == 0 ||
		response.TLS.PeerCertificates[0].Subject.CommonName != expectedID) {
		return fmt.Errorf("orchestrator TLS identity does not match expected peer %q", expectedID)
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("orchestrator returned %s", response.Status)
	}
	return nil
}

func waitForStatusEndpoint(ctx context.Context, client *http.Client, address, expectedID string, run *promotionRun) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	stopped := func() error {
		if run.err != nil {
			return fmt.Errorf("promoted orchestrator stopped before becoming healthy: %w", run.err)
		}
		return errors.New("promoted orchestrator stopped before becoming healthy")
	}
	var lastErr error
	for {
		// A stopped server takes priority over another probe: a dial to a
		// filtered port can otherwise hold each attempt for the client timeout.
		select {
		case <-run.done:
			return stopped()
		default:
		}
		probeCtx, cancelProbe := context.WithCancel(ctx)
		probeDone := make(chan struct{})
		go func() {
			select {
			case <-run.done:
				cancelProbe()
			case <-probeDone:
			}
		}()
		err := probeStatus(probeCtx, client, address, expectedID)
		close(probeDone)
		cancelProbe()
		if err == nil {
			return ctx.Err()
		}
		lastErr = err
		select {
		case <-run.done:
			return stopped()
		case <-ctx.Done():
			return fmt.Errorf("promoted orchestrator did not become healthy: %w (last probe: %v)", ctx.Err(), lastErr)
		case <-ticker.C:
		}
	}
}

func (f *failoverCoordinator) Close() error {
	f.closeOnce.Do(func() {
		f.mu.Lock()
		f.closed = true
		if f.closing != nil {
			close(f.closing)
		}
		f.stopWatchLocked()
		servers := []*orchestrator.Server{f.promoted, f.retired}
		f.promoted, f.retired = nil, nil
		f.mu.Unlock()
		for _, server := range servers {
			if server == nil {
				continue
			}
			if err := server.Close(); err != nil {
				f.closeErr = errors.Join(f.closeErr, err)
			}
		}
		f.elections.Wait()
		f.runs.Wait()
		f.watches.Wait()
	})
	return f.closeErr
}
