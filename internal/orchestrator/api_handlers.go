package orchestrator

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/handler_utils"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/inferroute"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/netutil"
	"github.com/maistr0/maistr0/internal/peeridentity"
	"github.com/maistr0/maistr0/internal/quorum"
	"github.com/maistr0/maistr0/internal/version"
)

type pairingJoinRequest struct {
	ID             string            `json:"id"`
	Role           string            `json:"role"`
	PeerAddr       string            `json:"peer_addr,omitempty"`
	ClusterID      string            `json:"cluster_id,omitempty"`
	RaftAddress    string            `json:"raft_address,omitempty"`
	PIN            string            `json:"pin"`
	CertificatePEM string            `json:"certificate_pem"`
	Peers          map[string]string `json:"peers,omitempty"`
}

type pairingJoinResponse struct {
	ID             string            `json:"id"`
	Role           string            `json:"role"`
	CertificatePEM string            `json:"certificate_pem"`
	Peers          map[string]string `json:"peers"`
	BlockedNodeIDs []string          `json:"blocked_node_ids"`
}

func (s *Server) handleSystemStatus(w http.ResponseWriter, _ *http.Request) {
	if s.election != nil {
		if listener, ok := s.election.DiscoveryView().(interface {
			Health() discovery.ListenerHealth
		}); ok {
			listener.Health().SetHeaders(w.Header())
		}
	}
	persistence := memory.AvailabilityFor(s.mem != nil)
	status := map[string]any{
		"role":        "orchestrator",
		"persistence": persistence,
	}
	if s.mode == config.OrchestratorModeMinimal {
		persistence = memory.Availability{}
		status["persistence"] = persistence
		status["mode"] = config.OrchestratorModeMinimal
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handleVersion(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"version": version.String()})
}

func (s *Server) handleYieldedDashboard(w http.ResponseWriter, r *http.Request) {
	if s.localNodeDashboard != "" && r.Method == http.MethodGet {
		switch r.URL.Path {
		case "/":
			http.Redirect(w, r, s.localNodeDashboard+"/", http.StatusTemporaryRedirect)
			return
		case "/api/pairing/status":
			writeJSON(w, http.StatusOK, map[string]string{
				"role": "node", "dashboard_url": s.localNodeDashboard,
			})
			return
		}
	}
	writeError(w, apperr.UnavailableError(errors.New("this instance yielded orchestrator leadership to a higher-ranked cluster member; use the local node dashboard to join")))
}

func (s *Server) handlePairingRoster(w http.ResponseWriter, _ *http.Request) {
	if s.identity == nil {
		writeError(w, apperr.UnavailableError(errors.New("identity is not initialized")))
		return
	}
	writeJSON(w, http.StatusOK, s.identity.TrustedPeers())
}

func (s *Server) handlePairingStatus(w http.ResponseWriter, r *http.Request) {
	if s.identity == nil {
		writeError(w, apperr.UnavailableError(errors.New("pairing is not initialized")))
		return
	}
	status := map[string]any{"role": "orchestrator", "address": s.advertiseAddr, "orchestrator_id": s.SelfID()}
	fingerprint, err := peeridentity.CertificateFingerprint(s.identity.CertificatePEM())
	if err != nil {
		writeError(w, apperr.InternalError(err))
		return
	}
	status["fingerprint"] = fingerprint
	status["require_pairing_verification"] = s.PairingVerificationRequired()
	if pin, expiresAt, ok := s.identity.ActivePairingPIN(); ok {
		status["expires_at"] = expiresAt
		remoteAddr, err := net.ResolveTCPAddr("tcp", r.RemoteAddr)
		if err != nil {
			logging.Errorf("orchestrator", "orchestrator: could not resolve pairing-status remote address %q: %v", r.RemoteAddr, err)
		} else if local, err := netutil.IsLocalAddress(remoteAddr); err != nil {
			logging.Errorf("orchestrator", "orchestrator: could not determine whether pairing-status request is local: %v", err)
		} else if local {
			status["pin"] = pin
		}
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handlePairingPolicy(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		policy := map[string]any{
			"require_pairing_verification": s.PairingVerificationRequired(),
		}
		if s.identity != nil {
			policy["blocked_node_ids"] = s.identity.BlockedNodeIDs()
		}
		writeJSON(w, http.StatusOK, policy)
		return
	}
	if r.Method != http.MethodPatch {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.TLS != nil {
		http.Error(w, "pairing policy changes are available only from the local dashboard", http.StatusForbidden)
		return
	}
	request, ok := handler_utils.DecodeJSON[struct {
		RequirePairingVerification bool `json:"require_pairing_verification"`
	}](w, r, 4<<10)
	if !ok {
		return
	}
	if err := s.updatePairingPolicy(request.RequirePairingVerification); err != nil {
		writeError(w, apperr.UnavailableError(err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{
		"require_pairing_verification": s.PairingVerificationRequired(),
	})
}

func (s *Server) handlePairingPINRegenerate(w http.ResponseWriter, _ *http.Request) {
	if s.identity == nil {
		writeError(w, apperr.UnavailableError(errors.New("pairing is not initialized")))
		return
	}
	pin, err := s.identity.NewPairingPIN()
	if err != nil {
		writeError(w, apperr.InternalError(fmt.Errorf("could not generate a pairing PIN: %w", err)))
		return
	}
	_, expiresAt, active := s.identity.ActivePairingPIN()
	if !active {
		writeError(w, apperr.InternalError(errors.New("generated pairing PIN is not active")))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"pin":        pin,
		"expires_at": expiresAt,
	})
}

func (s *Server) handlePairingConnect(w http.ResponseWriter, _ *http.Request) {
	http.Error(w, "orchestrator-to-orchestrator pairing is disabled; join the cluster as a node", http.StatusForbidden)
}

func (s *Server) handlePairingJoin(w http.ResponseWriter, r *http.Request) {
	if s.identity == nil {
		writeError(w, apperr.UnavailableError(errors.New("pairing is not initialized")))
		return
	}
	if r.TLS == nil {
		logging.Errorf("orchestrator", "orchestrator: rejected plaintext pairing request from %s", r.RemoteAddr)
		http.Error(w, "pairing requires HTTPS", http.StatusUpgradeRequired)
		return
	}
	request, err := httpx.DecodeJSON[pairingJoinRequest](w, r, 1<<20)
	if err != nil {
		writeError(w, apperr.Invalid(errors.New("invalid pairing request")))
		return
	}
	if request.Role != "node" {
		logging.Errorf("orchestrator", "orchestrator: rejected pairing request from %s: invalid peer role", r.RemoteAddr)
		writeError(w, apperr.Invalid(errors.New("only nodes can join an orchestrator")))
		return
	}
	if request.ID == "" || request.ID == s.SelfID() {
		logging.Errorf("orchestrator", "orchestrator: rejected pairing request from %s: invalid peer identity", r.RemoteAddr)
		writeError(w, apperr.Invalid(errors.New("invalid peer identity")))
		return
	}
	if err := s.identity.ValidatePeer(request.ID, request.CertificatePEM); err != nil {
		logging.Errorf("orchestrator", "orchestrator: rejected pairing request from %s: invalid peer certificate: %v", r.RemoteAddr, err)
		writeError(w, apperr.Invalid(err))
		return
	}
	if err := peeridentity.ValidatePeerConnection(request.ID, request.CertificatePEM, r.TLS); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	var existingQuorumMember *quorum.Record
	if s.quorumMode {
		if s.quorum == nil {
			writeError(w, apperr.UnavailableError(errors.New("quorum membership is unavailable")))
			return
		}
		if request.ClusterID == "" || request.RaftAddress == "" {
			writeError(w, apperr.Invalid(errors.New("quorum enrollment requires cluster_id and raft_address")))
			return
		}
		if request.ClusterID != s.quorum.ClusterID() {
			writeError(w, apperr.ConflictError(errors.New("quorum cluster identity does not match this orchestrator")))
			return
		}
		record, found, err := s.quorum.Read(r.Context(), request.ID)
		if err != nil {
			writeError(w, apperr.UnavailableError(fmt.Errorf("read quorum membership: %w", err)))
			return
		}
		if found && (record.State == quorum.StateActive || record.State == quorum.StatePending) {
			matches, err := quorum.SameCertificate(record.CertificatePEM, request.CertificatePEM)
			if err != nil {
				writeError(w, apperr.UnavailableError(fmt.Errorf("validate committed peer certificate: %w", err)))
				return
			}
			if matches {
				existingQuorumMember = &record
			} else {
				writeError(w, apperr.ConflictError(errors.New("quorum membership certificate differs from this enrollment request")))
				return
			}
		}
		if found && record.State == quorum.StateRevoked && request.PIN == "" {
			http.Error(w, "ejected node requires a pairing PIN", http.StatusForbidden)
			return
		}
	}
	peerAddr := request.PeerAddr
	if peerAddr == "" {
		for _, peer := range s.electionPort().DiscoverySnapshot() {
			if peer.ID == request.ID && peer.PeerAddr != "" {
				peerAddr = peer.PeerAddr
				break
			}
		}
	}
	if s.quorumMode && existingQuorumMember == nil {
		peerAddr, err = quorum.NormalizePeerAddress(peerAddr)
		if err != nil {
			writeError(w, apperr.Invalid(err))
			return
		}
	}
	sameSubnet := requestOnSameSubnet(r)
	pinValid := false
	if existingQuorumMember != nil {
		// A retry after an uncertain response is recognized by the committed
		// node identity and certificate, so it does not consume the PIN twice.
	} else if request.PIN != "" {
		pinValid = s.identity.ConsumePairingPIN(request.PIN)
		if !pinValid {
			logging.Errorf("orchestrator", "orchestrator: rejected pairing request from %s: PIN invalid, expired, or already used", r.RemoteAddr)
			http.Error(w, "pairing PIN is invalid or expired", http.StatusUnauthorized)
			return
		}
	} else if s.PairingVerificationRequired() || !sameSubnet {
		logging.Errorf("orchestrator", "orchestrator: rejected pairing request from %s: PIN invalid, expired, or already used", r.RemoteAddr)
		http.Error(w, "pairing PIN is invalid or expired", http.StatusUnauthorized)
		return
	}
	if s.quorumMode {
		var record quorum.Record
		switch {
		case existingQuorumMember != nil && existingQuorumMember.State == quorum.StateActive:
			record, err = s.quorum.ReconcileMember(r.Context(), request.ID)
			if err == nil && (record.State != quorum.StateActive || record.CertificatePEM != existingQuorumMember.CertificatePEM) {
				err = errors.New("membership changed while pairing; refresh cluster membership and retry")
			}
		default:
			err = s.quorum.PromoteVoter(
				r.Context(), request.ID, request.CertificatePEM, peerAddr, request.RaftAddress, pinValid,
			)
			if err == nil {
				record, _, err = s.quorum.Read(r.Context(), request.ID)
			}
		}
		if errors.Is(err, peeridentity.ErrPeerBlocked) {
			http.Error(w, "ejected node requires a pairing PIN", http.StatusForbidden)
			return
		}
		if err != nil {
			logging.Errorf("orchestrator", "orchestrator: could not commit paired membership for %q: %v", request.ID, err)
			writeError(w, apperr.UnavailableError(fmt.Errorf("quorum membership was not fully applied: %w", err)))
			return
		}
	} else if err := s.identity.TrustPeerForPairing(request.ID, request.CertificatePEM, request.Role, peerAddr, pinValid); err != nil {
		if errors.Is(err, peeridentity.ErrPeerBlocked) {
			http.Error(w, "ejected node requires a pairing PIN", http.StatusForbidden)
			return
		}
		logging.Errorf("orchestrator", "orchestrator: failed to save paired peer from %s: %v", r.RemoteAddr, err)
		writeError(w, apperr.Invalid(err))
		return
	}
	refreshPIN := pinValid
	if s.quorumMode && existingQuorumMember != nil {
		_, _, active := s.identity.ActivePairingPIN()
		refreshPIN = refreshPIN || !active
	}
	if refreshPIN {
		if _, err := s.identity.NewPairingPIN(); err != nil {
			writeError(w, apperr.InternalError(errors.New("peer paired but could not create the next pairing PIN")))
			return
		}
	}
	if pinValid {
		logging.Infof("orchestrator", "orchestrator: successfully paired peer role=%s from %s using PIN", request.Role, r.RemoteAddr)
	} else if existingQuorumMember != nil {
		logging.Infof("orchestrator", "orchestrator: successfully retried committed pairing for peer role=%s from %s", request.Role, r.RemoteAddr)
	} else {
		logging.Infof("orchestrator", "orchestrator: successfully paired peer role=%s from %s under the same-subnet pairing policy", request.Role, r.RemoteAddr)
	}
	s.metrics.recordPairingEvent()
	writeJSON(w, http.StatusOK, pairingJoinResponse{
		ID: s.SelfID(), Role: "orchestrator", CertificatePEM: s.identity.CertificatePEM(),
		Peers: s.identity.TrustedPeers(), BlockedNodeIDs: s.identity.BlockedNodeIDs(),
	})
}

func requestOnSameSubnet(r *http.Request) bool {
	localAddr, _ := r.Context().Value(http.LocalAddrContextKey).(net.Addr)
	remoteAddr, err := net.ResolveTCPAddr("tcp", r.RemoteAddr)
	if err != nil {
		logging.Errorf("orchestrator", "orchestrator: could not parse peer remote address %q: %v", r.RemoteAddr, err)
		return false
	}
	sameSubnet, err := netutil.AreOnSameSubnet(localAddr, remoteAddr)
	if err != nil {
		logging.Errorf("orchestrator", "orchestrator: could not determine peer subnet for %s: %v", r.RemoteAddr, err)
		return false
	}
	return sameSubnet
}

// handleDiscovery returns other mAIstr0 instances (orchestrators or nodes)
// found on the local network via UDP broadcast, for the GUI's network panel.
func (s *Server) handleDiscovery(w http.ResponseWriter, r *http.Request) {
	if !s.electionPort().HasDiscovery() {
		writeJSON(w, http.StatusOK, []discovery.Peer{})
		return
	}
	writeJSON(w, http.StatusOK, s.electionPort().DiscoverySnapshot())
}

func (s *Server) handlePairingInvite(w http.ResponseWriter, r *http.Request) {
	if s.identity == nil {
		writeError(w, apperr.UnavailableError(errors.New("pairing is not initialized")))
		return
	}
	nodeID, ok := handler_utils.RequirePathValue(
		w, r, "id", "node id is required", handler_utils.RespondInvalid,
	)
	if !ok {
		return
	}
	if _, paired := s.registry.Get(nodeID); paired {
		writeError(w, apperr.ConflictError(errors.New("node is already paired; use the node re-pair action")))
		return
	}
	request, err := httpx.DecodeJSON[struct {
		PIN         string `json:"pin"`
		NodePIN     string `json:"node_pin,omitempty"`
		Fingerprint string `json:"fingerprint"`
	}](w, r, 4<<10)
	if err != nil {
		writeError(w, apperr.Invalid(errors.New("invalid pairing invitation request")))
		return
	}
	if request.Fingerprint != "" && peeridentity.ValidateFingerprint(request.Fingerprint) != nil ||
		request.Fingerprint == "" && (request.NodePIN == "" || s.PairingVerificationRequired()) {
		logging.Warnf("orchestrator", "security audit event=pairing.invitation.rejected node=%q reason=fingerprint_not_verified", nodeID)
		writeError(w, apperr.Invalid(errors.New("the out-of-band verified destination fingerprint is required")))
		return
	}
	activePIN, expiresAt, active := s.identity.ActivePairingPIN()
	if request.NodePIN != "" && !config.ValidPairingPIN(request.NodePIN) {
		writeError(w, apperr.Invalid(errors.New("a valid node pairing PIN is required")))
		return
	}
	if request.NodePIN != "" && !active {
		activePIN, expiresAt, err = s.identity.EnsurePairingPIN()
		if err != nil {
			writeError(w, apperr.InternalError(fmt.Errorf("create pairing PIN: %w", err)))
			return
		}
		active = true
	}
	if !active || (request.NodePIN == "" && (len(request.PIN) != len(activePIN) ||
		subtle.ConstantTimeCompare([]byte(request.PIN), []byte(activePIN)) != 1)) {
		logging.Warnf("orchestrator", "security audit event=pairing.invitation.rejected node=%q reason=pin_invalid_or_expired", nodeID)
		http.Error(w, "pairing PIN is invalid or expired", http.StatusUnauthorized)
		return
	}
	if s.advertiseAddr == "" {
		writeError(w, apperr.UnavailableError(errors.New("orchestrator HTTPS address is unavailable")))
		return
	}
	orchestratorURL, err := url.Parse(s.advertiseAddr)
	if err != nil || orchestratorURL.Scheme != "https" || orchestratorURL.Host == "" ||
		orchestratorURL.User != nil || orchestratorURL.Path != "" && orchestratorURL.Path != "/" ||
		orchestratorURL.RawQuery != "" || orchestratorURL.Fragment != "" {
		writeError(w, apperr.UnavailableError(errors.New("orchestrator HTTPS address is invalid")))
		return
	}
	if !s.electionPort().HasDiscovery() {
		writeError(w, apperr.UnavailableError(errors.New("LAN discovery is unavailable")))
		return
	}
	var nodePeer *discovery.Peer
	for _, peer := range s.electionPort().DiscoverySnapshot() {
		if peer.ID == nodeID && peer.Role == "node" {
			copy := peer
			nodePeer = &copy
			break
		}
	}
	if nodePeer == nil {
		writeError(w, apperr.NotFoundError(errors.New("node is no longer visible on the local network")))
		return
	}
	targetURL, err := url.Parse(nodePeer.PeerAddr)
	if err != nil || targetURL.Scheme != "https" || targetURL.Host == "" ||
		targetURL.User != nil || targetURL.Path != "" && targetURL.Path != "/" ||
		targetURL.RawQuery != "" || targetURL.Fragment != "" {
		writeError(w, apperr.Invalid(errors.New("discovered node does not advertise a valid HTTPS address")))
		return
	}
	payloadFields := map[string]any{
		"node_id":         nodeID,
		"orchestrator_id": s.SelfID(),
		"address":         s.advertiseAddr,
		"pin":             activePIN,
		"expires_at":      expiresAt,
	}
	invitationPath := "/api/pairing/invitation"
	if request.NodePIN != "" {
		payloadFields["node_pin"] = request.NodePIN
		payloadFields["allow_local_confirmation"] = !s.PairingVerificationRequired()
		invitationPath = "/api/pairing/node-invitation"
	}
	payload, err := json.Marshal(payloadFields)
	if err != nil {
		writeError(w, apperr.InternalError(errors.New("could not encode pairing invitation")))
		return
	}
	outbound, err := http.NewRequestWithContext(r.Context(), http.MethodPost,
		strings.TrimRight(nodePeer.PeerAddr, "/")+invitationPath, bytes.NewReader(payload))
	if err != nil {
		writeError(w, apperr.InternalError(fmt.Errorf("could not prepare pairing invitation: %w", err)))
		return
	}
	outbound.Header.Set("Content-Type", "application/json")
	if requestID := httpx.RequestIDFromContext(r.Context()); requestID != "" {
		outbound.Header.Set(httpx.RequestIDHeader, requestID)
		outbound.Header.Set(inferroute.HeaderRequestID, requestID)
	}
	transport := s.identity.BootstrapTransportForFingerprint(nodeID, request.Fingerprint)
	if request.Fingerprint == "" {
		transport = s.identity.BootstrapTransportForLANID(nodeID)
		transport.DialContext = netutil.DialSameSubnet
	}
	defer transport.CloseIdleConnections()
	client := httpx.NewClient(httpx.ClientOptions{
		Timeout:   discoveryRequestTimeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("pairing invitation redirects are not permitted")
		},
	})
	response, err := client.Do(outbound)
	if err != nil {
		writeError(w, apperr.UpstreamError(fmt.Errorf("could not reach discovered node: %w", err)))
		return
	}
	defer closeutil.Discard(response.Body)
	if response.StatusCode != http.StatusAccepted {
		logging.Warnf("orchestrator", "security audit event=pairing.invitation.rejected node=%q reason=node_rejected status=%d", nodeID, response.StatusCode)
		writeError(w, apperr.UpstreamError(fmt.Errorf("node rejected pairing invitation with HTTP status %d", response.StatusCode)))
		return
	}
	if request.NodePIN != "" {
		var result struct {
			NodePINVerified bool `json:"node_pin_verified"`
		}
		if err := json.NewDecoder(io.LimitReader(response.Body, 4<<10)).Decode(&result); err != nil || !result.NodePINVerified {
			writeError(w, apperr.UpstreamError(errors.New("node did not confirm verification of its pairing PIN")))
			return
		}
	}
	logging.Infof("orchestrator", "security audit event=pairing.invitation.accepted node=%q fingerprint=%q", nodeID, request.Fingerprint)
	writeJSON(w, http.StatusAccepted, map[string]any{
		"node_id":    nodeID,
		"address":    nodePeer.PeerAddr,
		"expires_at": expiresAt,
	})
}
