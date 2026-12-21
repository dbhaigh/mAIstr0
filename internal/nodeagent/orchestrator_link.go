package nodeagent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/maistr0/maistr0/internal/background"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/hub"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/peeridentity"
	"github.com/maistr0/maistr0/internal/taskmgr"
	"github.com/maistr0/maistr0/internal/version"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/closeutil"
)

type orchestratorCandidate struct {
	id        string
	address   string
	score     float64
	role      string
	preferred bool
}

type candidateKey struct {
	id, address string
}

var (
	errPairingInvitationAccepting        = errors.New("a pairing invitation is already being accepted")
	errPairingInvitationAlreadyAccepting = errors.New("pairing invitation is already being accepted")
	errPairingInvitationWaiting          = errors.New("another pairing invitation is waiting for local confirmation")
	errPairingInvitationExpired          = errors.New("pairing invitation is missing or expired")
	errPairingInvitationRejecting        = errors.New("pairing invitation is being accepted")
	errSelectedOrchestratorNotDiscovered = errors.New("selected orchestrator is no longer discovered")
	errCoordinatorChanged                = errors.New("nodeagent: coordinator changed during failover")
)

func (c *orchestratorLink) getOrchestratorID() string {
	c.orchMu.RLock()
	defer c.orchMu.RUnlock()
	return c.orchestratorID
}

func (c *orchestratorLink) heartbeatOrchestratorID() string {
	return c.getOrchestratorID()
}

func (a *Agent) getOrchestratorID() string {
	return a.orchestratorLink.getOrchestratorID()
}

func (a *Agent) setOrchestratorID(id string) {
	a.orchestratorLink.setOrchestratorID(id)
}

func (c *orchestratorLink) setOrchestratorID(id string) {
	c.orchMu.Lock()
	c.selectLocked(id, c.orchestratorAddr)
	c.orchMu.Unlock()
}

type coordinatorSelection struct {
	id, address string
	generation  uint64
}

func (c *orchestratorLink) selection() coordinatorSelection {
	c.orchMu.RLock()
	defer c.orchMu.RUnlock()
	return coordinatorSelection{c.orchestratorID, c.orchestratorAddr, c.generation}
}

func (c *orchestratorLink) selectLocked(id, address string) {
	if c.orchestratorID != id || c.orchestratorAddr != address {
		c.orchestratorID, c.orchestratorAddr = id, address
		c.generation++
		c.joined = false
	}
}

func (c *orchestratorLink) selectIfCurrent(previous coordinatorSelection, id, address string, joined bool) bool {
	c.orchMu.Lock()
	defer c.orchMu.Unlock()
	if c.generation != previous.generation {
		return false
	}
	c.selectLocked(id, address)
	c.joined = joined
	return true
}

func (c *orchestratorLink) localOrchestratorIDValue() string {
	c.orchMu.RLock()
	defer c.orchMu.RUnlock()
	return c.localOrchestratorID
}

func (c *orchestratorLink) getOrchestratorAddr() string {
	c.orchMu.RLock()
	defer c.orchMu.RUnlock()
	return c.orchestratorAddr
}

func (c *orchestratorLink) orchestratorEndpoint() (string, string) {
	c.orchMu.RLock()
	defer c.orchMu.RUnlock()
	return c.orchestratorID, c.orchestratorAddr
}

// OrchestratorEndpoint snapshots the selected coordinator and its address.
func (a *Agent) OrchestratorEndpoint() (string, string) {
	return a.orchestratorLink.orchestratorEndpoint()
}

func (c *orchestratorLink) setOrchestratorAddr(addr string) {
	c.orchMu.Lock()
	if c.orchestratorAddr != addr {
		c.selectLocked("", addr)
	}
	c.orchMu.Unlock()
}

func (c *orchestratorLink) setPairingVerificationRequired(required bool) {
	c.orchMu.Lock()
	c.requirePairingVerification = required
	c.orchMu.Unlock()
}

func (c *orchestratorLink) pairingVerificationRequired() bool {
	c.orchMu.RLock()
	defer c.orchMu.RUnlock()
	return c.requirePairingVerification
}

func (c *orchestratorLink) setElectionCandidateAddr(addr, listenAddr string) {
	c.orchMu.Lock()
	c.electionCandidateAddr = addr
	c.electionCandidateListenAddr = listenAddr
	c.orchMu.Unlock()
}

func (c *orchestratorLink) electionCandidateAddrValue() string {
	addr, _ := c.electionCandidateAddress()
	return addr
}

func (c *orchestratorLink) electionCandidateAddress() (string, string) {
	c.orchMu.RLock()
	defer c.orchMu.RUnlock()
	return c.electionCandidateAddr, c.electionCandidateListenAddr
}

func (c *orchestratorLink) markJoined() {
	c.orchMu.Lock()
	c.joined = true
	c.orchMu.Unlock()
}

func (c *orchestratorLink) clearJoined() {
	c.orchMu.Lock()
	c.joined = false
	c.orchMu.Unlock()
}

func (c *orchestratorLink) isJoined() bool {
	c.orchMu.RLock()
	defer c.orchMu.RUnlock()
	return c.joined
}

func (c *orchestratorLink) setDiscovery(listener *discovery.Listener) {
	c.discoveryListener = listener
}

// SetDiscovery attaches a shared discovery listener before Run.
func (a *Agent) SetDiscovery(listener *discovery.Listener) {
	a.orchestratorLink.setDiscovery(listener)
}

// SetElectionStarter configures the runtime failover callback. It runs away
// from the node scheduler after the orchestrator misses four status probes.
// The caller owns cancellation of this legacy callback.
func (a *Agent) SetElectionStarter(start func(string)) {
	if start == nil {
		a.heartbeat.setElectionStarter(nil)
		return
	}
	a.SetRetryableElectionStarter(func(failedID string) bool {
		start(failedID)
		return false
	})
}

// SetRetryableElectionStarter permits retry after a transient discovery failure.
// The caller owns cancellation of this legacy callback.
func (a *Agent) SetRetryableElectionStarter(start func(string) bool) {
	if start == nil {
		a.heartbeat.setRetryableElectionStarter(nil)
		return
	}
	a.heartbeat.setRetryableElectionStarter(func(failedID string) bool {
		if failedID != "" && a.discoveryListener != nil {
			a.discoveryListener.ExcludePeer(failedID)
		}
		return start(failedID)
	})
}

// SetCancellableElectionStarter cancels a cooperative callback on recovery
// and cancels and joins it during node shutdown.
func (a *Agent) SetCancellableElectionStarter(start func(context.Context, string) bool) {
	if start == nil {
		a.heartbeat.setCancellableElectionStarter(nil)
		return
	}
	a.heartbeat.setCancellableElectionStarter(func(ctx context.Context, failedID string) bool {
		if ctx.Err() != nil {
			return false
		}
		if failedID != "" && a.discoveryListener != nil {
			a.discoveryListener.ExcludePeer(failedID)
			defer func() {
				if ctx.Err() != nil {
					a.discoveryListener.IncludePeer(failedID)
				}
			}()
		}
		return start(ctx, failedID)
	})
}

// BeginElection advertises this node as a failover candidate at address.
func (a *Agent) BeginElection(address, listenAddr string) {
	a.orchestratorLink.setElectionCandidateAddr(address, listenAddr)
}

// EndElection returns this node to its ordinary worker announcement.
func (a *Agent) EndElection() {
	a.orchestratorLink.setElectionCandidateAddr("", "")
}

// PromoteToOrchestrator updates local coordinator state and pins this node's
// existing certificate as the local orchestrator identity.
func (a *Agent) PromoteToOrchestrator(address string) error {
	return a.promoteToOrchestrator(context.Background(), address, "", "", false)
}

// PromoteToOrchestratorIfCurrent refuses a cancelled or obsolete election.
func (a *Agent) PromoteToOrchestratorIfCurrent(ctx context.Context, address, expectedID, expectedAddress string) error {
	if expectedID == "" || expectedAddress == "" {
		return errors.New("nodeagent: failover requires the previous coordinator identity and address")
	}
	return a.promoteToOrchestrator(ctx, address, expectedID, expectedAddress, true)
}

func (a *Agent) promoteToOrchestrator(ctx context.Context, address, expectedID, expectedAddress string, checkCurrent bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c := a.orchestratorLink
	if checkCurrent {
		id, currentAddress := c.orchestratorEndpoint()
		if id != expectedID || currentAddress != expectedAddress {
			return errCoordinatorChanged
		}
	}
	certificate, err := a.IdentityCertificate()
	if err != nil {
		return err
	}
	if err := a.identityComponent.TrustPeerDetails(a.ID(), certificate, "orchestrator", address); err != nil {
		return err
	}
	c.orchMu.Lock()
	defer c.orchMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if checkCurrent && (c.orchestratorID != expectedID || c.orchestratorAddr != expectedAddress) {
		return errCoordinatorChanged
	}
	c.localOrchestratorID = a.ID()
	c.selectLocked(a.ID(), address)
	c.electionCandidateAddr = ""
	c.electionCandidateListenAddr = ""
	return nil
}

// CancelLocalPromotion undoes a cancelled promotion without replacing a
// coordinator selected concurrently by registration.
func (a *Agent) CancelLocalPromotion(address, previousID, previousAddress string) {
	c := a.orchestratorLink
	c.orchMu.Lock()
	if c.localOrchestratorID == a.ID() {
		c.localOrchestratorID = ""
		if c.orchestratorID == a.ID() && c.orchestratorAddr == address {
			c.selectLocked(previousID, previousAddress)
		}
	}
	c.orchMu.Unlock()
}

// DemoteFromOrchestrator returns a failover-promoted node to worker duty and
// points it at the orchestrator it is yielding to. Registration then joins
// that orchestrator and the node's own LAN announcement resumes.
func (a *Agent) DemoteFromOrchestrator(orchestratorID, address string) {
	c := a.orchestratorLink
	c.orchMu.Lock()
	c.localOrchestratorID = ""
	c.selectLocked(orchestratorID, address)
	c.joined = false
	c.electionCandidateAddr = ""
	c.electionCandidateListenAddr = ""
	c.orchMu.Unlock()
}

func (c *orchestratorLink) resolveOrchestratorAndRegister(ctx context.Context) {
	if c.getOrchestratorAddr() == "" && c.discoveryListener == nil {
		logging.Infof("nodeagent", "nodeagent: discovery disabled and no orchestrator configured; registration will retry")
	}
	c.registrationLoop(ctx)
}

func (c *orchestratorLink) registrationLoop(ctx context.Context) {
	if !background.Wait(ctx, 1500*time.Millisecond) {
		return
	}
	c.registerCandidates(ctx)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-c.statusUpdates:
		}
		c.registerCandidates(ctx)
	}
}

func (c *orchestratorLink) registerCandidates(ctx context.Context) {
	c.registerCandidateList(ctx, c.orchestratorCandidates())
}

func (c *orchestratorLink) registerCandidateList(ctx context.Context, candidates []orchestratorCandidate) {
	view := c.selection()
	if len(candidates) == 0 {
		c.clearJoined()
		return
	}
	for _, candidate := range candidates {
		if ctx.Err() != nil || c.selection() != view {
			return
		}
		if !strings.HasPrefix(strings.ToLower(candidate.address), "https://") {
			logging.Infof("nodeagent", "nodeagent: refusing insecure orchestrator address %q; use https", candidate.address)
			continue
		}
		if candidate.id == "" && len(c.trust.TrustedIDs()) != 0 {
			resolved, resolveErr := c.resolveTrustedSeed(ctx, candidate)
			if resolveErr == nil {
				candidate = resolved
			} else {
				logging.Infof("nodeagent", "nodeagent: configured seed could not be identified using existing trust: %v", resolveErr)
			}
		}
		if candidate.id != "" && c.tryPendingRejoin(ctx, candidate) {
			view = c.selection()
			if view.id != candidate.id || view.address != candidate.address {
				return
			}
		}
		if c.selection() != view {
			return
		}
		if !c.trust.IsTrustedID(candidate.id) {
			if pairErr := c.pairOrchestratorContext(ctx, candidate); pairErr != nil {
				logging.Errorf("nodeagent", "nodeagent: pairing candidate %s failed: %v", candidate.id, pairErr)
				continue
			}
			view = c.selection()
			pairedID, pairedAddress := view.id, view.address
			if pairedID == "" || pairedAddress != candidate.address ||
				(candidate.id != "" && pairedID != candidate.id) || !c.trust.IsTrustedID(pairedID) {
				logging.Errorf("nodeagent", "nodeagent: pairing did not establish the expected orchestrator identity")
				continue
			}
			candidate.id = pairedID
			candidate.role = "orchestrator"
		}
		body, err := c.registrationStatus(ctx, candidate.address)
		if err != nil {
			logging.Errorf("nodeagent", "nodeagent: encode registration status: %v", err)
			continue
		}
		if ctx.Err() != nil || c.selection() != view {
			return
		}
		status, postErr := c.postRegistration(ctx, candidate, body)
		if ctx.Err() != nil || c.selection() != view {
			return
		}
		if postErr == nil && (status == http.StatusUnauthorized || status == http.StatusForbidden) &&
			c.trust.IsTrustedID(candidate.id) {
			if pairErr := c.pairOrchestratorContext(ctx, candidate); pairErr == nil {
				view = c.selection()
				if view.id != candidate.id || view.address != candidate.address {
					return
				}
				status, postErr = c.postRegistration(ctx, candidate, body)
			} else {
				logging.Warnf("nodeagent", "nodeagent: could not refresh pairing with %s after registration rejection: %v", candidate.id, pairErr)
			}
		}
		if ctx.Err() != nil || c.selection() != view {
			return
		}
		if postErr == nil && status >= 200 && status < 300 {
			if candidate.role == "orchestrator" {
				certificate, ok := c.trust.TrustedPeers()[candidate.id]
				if !ok {
					logging.Errorf("nodeagent", "nodeagent: registration with %s succeeded but its certificate is missing from the trust roster", candidate.id)
					continue
				}
				if err := c.trust.TrustPeerDetails(candidate.id, certificate, "orchestrator", candidate.address); err != nil {
					logging.Errorf("nodeagent", "nodeagent: registration with %s succeeded but coordinator trust could not be updated: %v", candidate.id, err)
					continue
				}
			}
			if !c.selectIfCurrent(view, candidate.id, candidate.address, true) {
				return
			}
			if view.address != candidate.address {
				logging.Infof("nodeagent", "nodeagent: election winner is %s at %s, switching orchestrator", candidate.id, candidate.address)
			}
			return
		}
		if postErr != nil {
			logging.Errorf("nodeagent", "nodeagent: registration candidate %s unreachable: %v", candidate.address, postErr)
		} else {
			logging.Errorf("nodeagent", "nodeagent: registration candidate %s rejected registration with HTTP status %d", candidate.address, status)
		}
	}
	if !c.selectIfCurrent(view, view.id, view.address, false) {
		return
	}
	if c.discoveryListener != nil {
		logging.Infof("nodeagent", "nodeagent: retaining the last orchestrator address for health monitoring and retry")
	}
	logging.Infof("nodeagent", "nodeagent: no elected orchestrator accepted registration; discovery remains active")
}

func (c *orchestratorLink) registrationStatus(ctx context.Context, coordinator string) ([]byte, error) {
	status := c.statusSnapshot()
	cfg, automatic := c.state.advertisementConfig()
	status.Address = cfg.AdvertiseAddr
	if automatic {
		local, err := discovery.OutboundIPForEndpoint(ctx, coordinator)
		if err != nil {
			logging.Warnf("nodeagent", "nodeagent: cannot select an interface for coordinator registration; using the default advertised address: %v", err)
		} else {
			status.Address = registrationAdvertisedAddress(cfg, local)
		}
	}
	body, err := json.Marshal(status)
	if err != nil {
		return nil, fmt.Errorf("marshal node status: %w", err)
	}
	return body, nil
}

func registrationAdvertisedAddress(cfg config.NodeConfig, local net.IP) string {
	if local.IsLoopback() {
		return cfg.AdvertiseAddr
	}
	return discovery.AdvertisedAddressOnInterface(cfg.AdvertiseAddr, cfg.ListenAddr, local)
}

func (c *orchestratorLink) postRegistration(ctx context.Context, candidate orchestratorCandidate, body []byte) (int, error) {
	transport, err := c.trust.ClientTransportForID(candidate.id)
	if err != nil {
		return 0, fmt.Errorf("prepare coordinator authentication: %w", err)
	}
	defer transport.CloseIdleConnections()
	client := httpx.NewClient(httpx.ClientOptions{
		Timeout:   httpx.ProbeTimeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("registration redirects are not permitted")
		},
	})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, candidate.address+"/api/nodes/register", bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("prepare registration request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return 0, fmt.Errorf("register with coordinator: %w", err)
	}
	defer closeutil.Discard(response.Body)
	return response.StatusCode, nil
}

func (c *orchestratorLink) resolveTrustedSeed(ctx context.Context, candidate orchestratorCandidate) (orchestratorCandidate, error) {
	client := *c.peerClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return errors.New("seed status redirects are not permitted")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, candidate.address+"/api/status", nil)
	if err != nil {
		return candidate, fmt.Errorf("prepare seed status request: %w", err)
	}
	response, err := client.Do(request)
	if err != nil {
		return candidate, fmt.Errorf("authenticate seed status: %w", err)
	}
	defer closeutil.Discard(response.Body)
	if response.TLS == nil || len(response.TLS.PeerCertificates) == 0 {
		return candidate, errors.New("seed status did not use a paired TLS identity")
	}
	id := response.TLS.PeerCertificates[0].Subject.CommonName
	if id == "" || !c.trust.IsTrustedID(id) {
		return candidate, errors.New("seed status identity is not paired")
	}
	if advertised := response.Header.Get("X-Maistr0-Orchestrator-ID"); advertised != "" && advertised != id {
		return candidate, errors.New("seed status coordinator identity does not match its TLS identity")
	}
	if c.trust.IsTrustedOrchestratorID(id) {
		candidate.id, candidate.role = id, "orchestrator"
		return candidate, nil
	}
	if response.StatusCode != http.StatusOK {
		return candidate, fmt.Errorf("seed status returned HTTP %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, httpx.ControlJSONBodyBytes+1))
	if err != nil {
		return candidate, fmt.Errorf("read seed status: %w", err)
	}
	if int64(len(data)) > httpx.ControlJSONBodyBytes {
		return candidate, errors.New("seed status exceeds the control-body limit")
	}
	var status struct {
		Role string `json:"role"`
	}
	if err := json.Unmarshal(data, &status); err != nil {
		return candidate, fmt.Errorf("decode seed status: %w", err)
	}
	if status.Role != "orchestrator" {
		return candidate, errors.New("seed is not a coordinator")
	}
	candidate.id, candidate.role = id, "orchestrator"
	return candidate, nil
}

func (c *orchestratorLink) requestStatusUpdate() {
	select {
	case c.statusUpdates <- struct{}{}:
	default:
	}
}

func (c *orchestratorLink) orchestratorCandidates() []orchestratorCandidate {
	byIdentityAndAddress := make(map[candidateKey]orchestratorCandidate)
	id, current := c.orchestratorEndpoint()
	if current != "" {
		if id == "" {
			var err error
			id, err = c.trust.TrustedOrchestratorAt(current)
			if err != nil {
				logging.Errorf("nodeagent", "nodeagent: cannot select configured orchestrator %s: %v", current, err)
				current = ""
			}
		}
		score := -1.0
		if id != "" && id == c.localOrchestratorIDValue() {
			score = cluster.SelfScore(c.telemetry.hardwareSnapshot())
		}
		role := ""
		if c.trust.IsTrustedOrchestratorID(id) {
			role = "orchestrator"
		}
		if current != "" {
			byIdentityAndAddress[candidateKey{id: id, address: current}] = orchestratorCandidate{
				id: id, address: current, score: score, role: role, preferred: true,
			}
		}
	}
	if c.discoveryListener != nil {
		addDiscoveredOrchestrators(byIdentityAndAddress, c.discoveryListener.Snapshot(), id, current)
	}
	candidates := make([]orchestratorCandidate, 0, len(byIdentityAndAddress))
	for _, candidate := range byIdentityAndAddress {
		candidates = append(candidates, candidate)
	}
	sortOrchestratorCandidates(candidates)
	return candidates
}

func addDiscoveredOrchestrators(
	candidates map[candidateKey]orchestratorCandidate,
	peers []discovery.Peer,
	currentID, currentAddress string,
) {
	for _, peer := range peers {
		if peer.Role != "orchestrator" || peer.ID == "" {
			continue
		}
		for _, address := range peer.Endpoints() {
			candidate := orchestratorCandidate{
				id: peer.ID, address: address, score: peer.Score, role: peer.Role,
				preferred: peer.ID == currentID && address == currentAddress,
			}
			key := candidateKey{id: candidate.id, address: candidate.address}
			if existing, ok := candidates[key]; !ok || candidate.score > existing.score {
				candidates[key] = candidate
			}
		}
	}
}

func sortOrchestratorCandidates(candidates []orchestratorCandidate) {
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].score != candidates[j].score {
			return candidates[i].score > candidates[j].score
		}
		if candidates[i].id != candidates[j].id {
			return candidates[i].id < candidates[j].id
		}
		if candidates[i].preferred != candidates[j].preferred {
			return candidates[i].preferred
		}
		return candidates[i].address < candidates[j].address
	})
}

func (c *orchestratorLink) validateCoordinatorResponse(view coordinatorSelection, resp *http.Response) error {
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("coordinator returned HTTP status %d", resp.StatusCode)
	}
	if c.selection() != view {
		return errCoordinatorChanged
	}
	if view.id == "" || !c.trust.IsTrustedOrchestratorID(view.id) {
		return errors.New("response requires a selected trusted coordinator")
	}
	if err := peeridentity.ValidatePeerConnection(view.id, c.trust.TrustedPeers()[view.id], resp.TLS); err != nil {
		return fmt.Errorf("authenticate coordinator response: %w", err)
	}
	return nil
}

func (c *orchestratorLink) peerPollLoop(ctx context.Context) {
	poll := func(ctx context.Context) {
		view := c.selection()
		orchestratorID, addr := view.id, view.address
		if addr == "" || orchestratorID == "" {
			return
		}
		resp, err := getWithContext(ctx, c.peerClient, addr+"/api/nodes")
		if err != nil {
			logging.Errorf("nodeagent", "nodeagent: peer poll failed: %v", err)
			return
		}
		defer closeutil.Discard(resp.Body)
		var nodes []cluster.NodeStatus
		if err := json.NewDecoder(resp.Body).Decode(&nodes); err != nil {
			logging.Errorf("nodeagent", "nodeagent: decode peer list: %v", err)
			return
		}
		if err := c.validateCoordinatorResponse(view, resp); err != nil {
			logging.Errorf("nodeagent", "nodeagent: rejected peer list: %v", err)
			return
		}
		c.state.replacePeers(nodes)
		rosterResp, err := getWithContext(ctx, c.peerClient, addr+"/api/pairing/roster")
		if err != nil {
			logging.Errorf("nodeagent", "nodeagent: paired-peer roster refresh failed: %v", err)
		} else {
			var roster map[string]string
			decodeErr := json.NewDecoder(rosterResp.Body).Decode(&roster)
			_ = rosterResp.Body.Close()
			if decodeErr != nil {
				logging.Errorf("nodeagent", "nodeagent: decode paired-peer roster: %v", decodeErr)
			} else if err := c.validateCoordinatorResponse(view, rosterResp); err != nil {
				logging.Errorf("nodeagent", "nodeagent: rejected peer roster: %v", err)
				return
			} else if roster != nil {
				for id, certificate := range roster {
					if c.selection() != view || ctx.Err() != nil {
						return
					}
					if id == c.state.configSnapshot().NodeID {
						continue
					}
					if err := c.trust.TrustPeer(id, certificate); err != nil {
						logging.Errorf("nodeagent", "nodeagent: trust paired peer %q: %v", id, err)
					}
				}
				if orchestratorID != "" {
					for _, id := range c.trust.TrustedIDs() {
						if c.selection() != view || ctx.Err() != nil {
							return
						}
						if id == orchestratorID {
							continue
						}
						if _, ok := roster[id]; !ok {
							if err := c.trust.RemovePeer(id); err != nil {
								logging.Errorf("nodeagent", "nodeagent: revoke stale peer %q: %v", id, err)
							}
						}
					}
				}
			}
		}
		if c.selection() != view {
			return
		}
		if err := c.refreshPairingPolicy(ctx, orchestratorID, addr); err != nil {
			logging.Errorf("nodeagent", "nodeagent: cluster pairing policy refresh failed: %v", err)
		}
	}

	if !background.Wait(ctx, 1500*time.Millisecond) {
		return
	}
	poll(ctx)
	background.RunEvery(ctx, 10*time.Second, poll)
}

func (c *orchestratorLink) refreshPairingPolicy(ctx context.Context, orchestratorID, addr string) error {
	view := c.selection()
	if view.id != orchestratorID || view.address != addr {
		return errCoordinatorChanged
	}
	response, err := getWithContext(ctx, c.peerClient, addr+"/api/pairing/policy")
	if err != nil {
		return fmt.Errorf("request pairing policy: %w", err)
	}
	defer closeutil.Discard(response.Body)
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("pairing policy returned HTTP status %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, httpx.ControlJSONBodyBytes+1))
	if err != nil {
		return fmt.Errorf("read pairing policy: %w", err)
	}
	if int64(len(data)) > httpx.ControlJSONBodyBytes {
		return errors.New("pairing policy exceeds the control-body limit")
	}
	var policy struct {
		RequirePairingVerification bool     `json:"require_pairing_verification"`
		BlockedNodeIDs             []string `json:"blocked_node_ids"`
	}
	if err := json.Unmarshal(data, &policy); err != nil {
		return fmt.Errorf("decode pairing policy: %w", err)
	}
	if err := c.validateCoordinatorResponse(view, response); err != nil {
		return fmt.Errorf("reject pairing policy: %w", err)
	}
	if policy.BlockedNodeIDs != nil {
		if err := c.applyBlockedNodeIDs(policy.BlockedNodeIDs, orchestratorID); err != nil {
			return fmt.Errorf("persist cluster blocklist: %w", err)
		}
	}
	if c.selection() != view {
		return errCoordinatorChanged
	}
	if c.applyPairingPolicy != nil {
		if err := c.applyPairingPolicy(policy.RequirePairingVerification); err != nil {
			return fmt.Errorf("persist cluster pairing policy: %w", err)
		}
	}
	return nil
}

func (c *orchestratorLink) sseSubscribeLoop(ctx context.Context) {
	if !background.Wait(ctx, 1500*time.Millisecond) {
		return
	}
	for ctx.Err() == nil {
		addr := c.getOrchestratorAddr()
		if addr == "" {
			if !background.Wait(ctx, time.Second) {
				return
			}
			continue
		}
		if err := c.subscribeOnceContext(ctx, addr); err != nil && ctx.Err() == nil {
			logging.Errorf("nodeagent", "nodeagent: event stream to orchestrator lost, retrying: %v", err)
		}
		if !background.Wait(ctx, 2*time.Second) {
			return
		}
	}
}

func (c *orchestratorLink) subscribeOnceContext(ctx context.Context, addr string) error {
	view := c.selection()
	if view.address != addr {
		return errCoordinatorChanged
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr+"/api/events", nil)
	if err != nil {
		return err
	}
	resp, err := c.streamClient.Do(req)
	if err != nil {
		return err
	}
	defer closeutil.Discard(resp.Body)

	if c.trust != nil {
		if err := c.validateCoordinatorResponse(view, resp); err != nil {
			return fmt.Errorf("reject event stream: %w", err)
		}
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	eventName := "message"
	for scanner.Scan() {
		if c.selection() != view {
			return errCoordinatorChanged
		}
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" {
			eventName = "message"
			continue
		}
		if name, ok := strings.CutPrefix(line, "event: "); ok {
			eventName = name
			continue
		}
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		if eventName == "heartbeat" {
			continue
		}
		var snap struct {
			Nodes       []cluster.NodeStatus `json:"nodes"`
			MemberCount int                  `json:"member_count"`
			Tasks       []*taskmgr.Task      `json:"tasks"`
		}
		if err := json.Unmarshal([]byte(data), &snap); err != nil {
			continue
		}
		if c.trust != nil {
			if err := c.validateCoordinatorResponse(view, resp); err != nil {
				return fmt.Errorf("reject event snapshot: %w", err)
			}
		}
		if len(snap.Tasks) > 0 {
			if err := c.tasks.ReplaceFromSync(snap.Tasks); err != nil {
				logging.Errorf("nodeagent", "nodeagent: could not apply task snapshot from orchestrator: %v", err)
			}
		}
		if c.selection() != view {
			return errCoordinatorChanged
		}
		c.state.replacePeers(snap.Nodes)
	}
	return scanner.Err()
}

func (c *orchestratorLink) broadcastLoop(ctx context.Context) {
	c.snapshotPublisher().Run(ctx)
}

func (c *orchestratorLink) publishSnapshot() {
	// currentTasks may fetch the full task list from a peer, so skip the
	// snapshot entirely when no dashboard is listening.
	if !c.events.HasSubscribers() {
		return
	}
	c.snapshotPublisher().Request()
}

func (c *orchestratorLink) snapshotPublisher() *hub.Publisher {
	c.publisherOnce.Do(func() {
		c.publisher = hub.NewPublisher(c.events, c.buildSnapshot)
	})
	return c.publisher
}

func (c *orchestratorLink) buildSnapshot(ctx context.Context) ([]byte, error) {
	var discoveryPeers []discovery.Peer
	if c.discoveryListener != nil {
		discoveryPeers = c.discoveryListener.Snapshot()
	}
	nodes := c.state.peersSnapshotForSerialization()
	tasks, err := c.currentTasks(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		logging.Errorf("nodeagent", "nodeagent: fetch tasks for event snapshot: %v", err)
	}
	snapshot := struct {
		Nodes        []cluster.NodeStatus `json:"nodes"`
		Tasks        []*taskmgr.Task      `json:"tasks"`
		Discovery    []discovery.Peer     `json:"discovery"`
		BuildVersion string               `json:"build_version"`
		MemberCount  int                  `json:"member_count"`
	}{
		Nodes: nodes, Tasks: tasks, Discovery: discoveryPeers,
		BuildVersion: version.String(), MemberCount: len(nodes),
	}
	return json.Marshal(snapshot)
}

func getWithContext(ctx context.Context, client *http.Client, address string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, err
	}
	return client.Do(request)
}

func (a *Agent) getOrchestratorAddr() string {
	return a.orchestratorLink.getOrchestratorAddr()
}

func (a *Agent) setOrchestratorAddr(addr string) {
	a.orchestratorLink.setOrchestratorAddr(addr)
}

func (a *Agent) markJoined() { a.orchestratorLink.markJoined() }

func (a *Agent) isJoined() bool {
	return a.orchestratorLink.isJoined()
}

func (a *Agent) orchestratorCandidates() []orchestratorCandidate {
	return a.orchestratorLink.orchestratorCandidates()
}
