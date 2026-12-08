package nodeagent

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/netutil"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

type nodePairingPINStore interface {
	Current() (string, time.Time, bool, error)
	Consume(string) (bool, error)
}

func (a *Agent) handleNodePairingPIN(w http.ResponseWriter, _ *http.Request) {
	if a.nodePairingPIN == nil {
		writeError(w, apperr.UnavailableError(errors.New("node pairing PIN is not initialized")))
		return
	}
	pin, expiresAt, locked, err := a.nodePairingPIN.Current()
	if err != nil {
		writeError(w, apperr.UnavailableError(fmt.Errorf("node pairing PIN credential store unavailable: %w", err)))
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"pin": pin, "expires_at": expiresAt, "locked": locked})
}

func (a *Agent) handlePairingStatus(w http.ResponseWriter, _ *http.Request) {
	cfg := a.configSnapshot()
	orchestratorID := a.getOrchestratorID()
	trusted := orchestratorID != "" && a.identityComponent.IsTrustedID(orchestratorID)
	joined := a.isJoined()
	orchestratorAddr := a.getOrchestratorAddr()
	pairingRequired := false
	autoJoinAvailable := false
	requirePairingVerification := a.PairingVerificationRequired()
	if !joined {
		candidates := a.orchestratorCandidates()
		if len(candidates) > 0 {
			orchestratorAddr = candidates[0].address
			orchestratorID = candidates[0].id
			trusted = a.identityComponent.IsTrustedID(orchestratorID)
		}
		for _, candidate := range candidates {
			if !a.identityComponent.IsTrustedID(candidate.id) {
				pairingRequired = true
				if !requirePairingVerification &&
					(candidate.id != "" || !a.identityComponent.HasTrustedOrchestrator()) {
					onLocalSubnet, err := netutil.URLOnLocalSubnet(candidate.address)
					if err != nil {
						logging.Errorf("nodeagent", "nodeagent: check discovered orchestrator subnet: %v", err)
					} else if onLocalSubnet {
						autoJoinAvailable = true
					}
				}
			}
		}
	}
	fingerprint := ""
	if a.identityComponent.Initialized() {
		var err error
		fingerprint, err = peeridentity.CertificateFingerprint(a.identityComponent.CertificatePEM())
		if err != nil {
			writeError(w, apperr.InternalError(err))
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"fingerprint":                  fingerprint,
		"role":                         "node",
		"node_id":                      cfg.NodeID,
		"node_addr":                    cfg.AdvertiseAddr,
		"orchestrator_addr":            orchestratorAddr,
		"orchestrator_id":              orchestratorID,
		"trusted":                      trusted,
		"joined":                       joined,
		"pairing_required":             pairingRequired,
		"auto_join_available":          autoJoinAvailable,
		"require_pairing_verification": requirePairingVerification,
	})
}

func (a *Agent) handlePairingConnect(w http.ResponseWriter, r *http.Request) {
	request, err := httpx.DecodeJSON[struct {
		Address        string `json:"address"`
		PIN            string `json:"pin"`
		OrchestratorID string `json:"orchestrator_id,omitempty"`
		Fingerprint    string `json:"fingerprint,omitempty"`
	}](w, r, 4<<10)
	if err != nil {
		writeError(w, apperr.Invalid(errors.New("invalid pairing request")))
		return
	}
	if request.Fingerprint != "" {
		if err := peeridentity.ValidateFingerprint(request.Fingerprint); err != nil {
			writeError(w, apperr.Invalid(err))
			return
		}
	}
	if request.OrchestratorID != "" {
		err = a.orchestratorLink.pairWithDiscoveredOrchestrator(request.OrchestratorID, request.Address, request.PIN, request.Fingerprint)
	} else {
		address, normalizeErr := normalizeOrchestratorAddress(request.Address)
		if normalizeErr != nil {
			writeError(w, apperr.Invalid(normalizeErr))
			return
		}
		err = a.orchestratorLink.pairWithAddressContext(r.Context(), address, "", request.PIN, request.Fingerprint)
	}
	if errors.Is(err, errSelectedOrchestratorNotDiscovered) {
		writeError(w, apperr.ConflictError(err))
		return
	}
	if err != nil {
		writeError(w, apperr.UpstreamError(err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"orchestrator_addr": a.getOrchestratorAddr(),
		"orchestrator_id":   a.getOrchestratorID(),
	})
}

func (a *Agent) handlePairingInvitation(w http.ResponseWriter, r *http.Request) {
	a.handlePairingInvitationRequest(w, r, false)
}

func (a *Agent) handleNodePINInvitation(w http.ResponseWriter, r *http.Request) {
	a.handlePairingInvitationRequest(w, r, true)
}

func (a *Agent) handlePairingInvitationRequest(w http.ResponseWriter, r *http.Request, requireNodePIN bool) {
	if r.TLS == nil {
		http.Error(w, "pairing invitations require HTTPS", http.StatusUpgradeRequired)
		return
	}
	if len(r.TLS.PeerCertificates) == 0 {
		http.Error(w, "pairing invitation must include an orchestrator identity", http.StatusForbidden)
		return
	}
	request, err := httpx.DecodeJSON[pairingInvitationRequest](w, r, 4<<10)
	if err != nil {
		writeError(w, apperr.Invalid(errors.New("invalid pairing invitation")))
		return
	}
	address, err := normalizeOrchestratorAddress(request.Address)
	if err != nil || request.NodeID != a.cfg.NodeID || request.OrchestratorID == "" ||
		r.TLS.PeerCertificates[0].Subject.CommonName != request.OrchestratorID || !config.ValidPairingPIN(request.PIN) {
		writeError(w, apperr.Invalid(errors.New("pairing invitation identity or details are invalid")))
		return
	}
	now := time.Now()
	expiresAt := request.ExpiresAt
	if expiresAt.IsZero() || expiresAt.After(now.Add(10*time.Minute)) {
		expiresAt = now.Add(10 * time.Minute)
	}
	if !expiresAt.After(now) {
		http.Error(w, "pairing invitation has expired", http.StatusGone)
		return
	}

	invitation := &pairingInvitation{
		OrchestratorID: request.OrchestratorID,
		Address:        address,
		PIN:            request.PIN,
		ExpiresAt:      expiresAt,
	}
	fingerprint, err := peeridentity.ConnectionFingerprint(r.TLS)
	if err != nil {
		writeError(w, apperr.Invalid(err))
		return
	}
	invitation.Fingerprint = fingerprint
	if requireNodePIN {
		if !config.ValidPairingPIN(request.NodePIN) {
			writeError(w, apperr.Invalid(errors.New("a valid node pairing PIN is required")))
			return
		}
		if a.nodePairingPIN == nil {
			writeError(w, apperr.UnavailableError(errors.New("node pairing PIN is not initialized")))
			return
		}
		valid, err := a.nodePairingPIN.Consume(request.NodePIN)
		if err != nil {
			writeError(w, apperr.UnavailableError(fmt.Errorf("verify node pairing PIN: %w", err)))
			return
		}
		if !valid {
			http.Error(w, "node pairing PIN is invalid, expired, or locked", http.StatusUnauthorized)
			return
		}
		if request.AllowLocalConfirmation && !a.PairingVerificationRequired() {
			localAddr, _ := r.Context().Value(http.LocalAddrContextKey).(net.Addr)
			remoteAddr, parseErr := net.ResolveTCPAddr("tcp", r.RemoteAddr)
			if parseErr != nil {
				logging.Errorf("nodeagent", "nodeagent: could not parse invitation remote address: %v", parseErr)
			} else {
				sameSubnet, subnetErr := netutil.AreOnSameSubnet(localAddr, remoteAddr)
				if subnetErr != nil {
					logging.Errorf("nodeagent", "nodeagent: could not determine invitation subnet: %v", subnetErr)
				} else {
					invitation.LocalPIN = sameSubnet
				}
			}
		}
	}
	stored, err := a.orchestratorLink.storePairingInvitation(invitation, now)
	if err != nil {
		writeError(w, apperr.ConflictError(err))
		return
	}
	result := map[string]any{"accepted": true, "expires_at": stored.ExpiresAt}
	if requireNodePIN {
		result["node_pin_verified"] = true
	}
	writeJSON(w, http.StatusAccepted, result)
}

func (a *Agent) handlePairingInvitationStatus(w http.ResponseWriter, _ *http.Request) {
	invitation := a.orchestratorLink.pairingInvitationStatus(time.Now())
	if invitation == nil {
		writeJSON(w, http.StatusOK, map[string]any{"pending": false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"pending":              true,
		"orchestrator_id":      invitation.OrchestratorID,
		"address":              invitation.Address,
		"expires_at":           invitation.ExpiresAt,
		"fingerprint":          invitation.Fingerprint,
		"fingerprint_required": !invitation.LocalPIN || a.PairingVerificationRequired(),
	})
}

func (a *Agent) handlePairingInvitationAccept(w http.ResponseWriter, r *http.Request) {
	request, err := httpx.DecodeJSON[struct {
		Fingerprint string `json:"fingerprint"`
	}](w, r, 4<<10)
	if err != nil || (request.Fingerprint != "" && peeridentity.ValidateFingerprint(request.Fingerprint) != nil) {
		writeError(w, apperr.Invalid(errors.New("the out-of-band verified orchestrator fingerprint is required")))
		return
	}
	invitation, err := a.orchestratorLink.beginPairingInvitationAcceptance(time.Now())
	if errors.Is(err, errPairingInvitationAlreadyAccepting) {
		writeError(w, apperr.ConflictError(err))
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusGone)
		return
	}
	localConfirmation := request.Fingerprint == "" && invitation.LocalPIN && !a.PairingVerificationRequired()
	if request.Fingerprint == "" && !localConfirmation {
		err := errors.New("the out-of-band verified orchestrator fingerprint is required")
		a.orchestratorLink.finishPairingInvitationAcceptance(invitation, err)
		writeError(w, apperr.Invalid(err))
		return
	}
	if !localConfirmation && !strings.EqualFold(request.Fingerprint, invitation.Fingerprint) {
		err := errors.New("verified fingerprint does not match the invitation")
		a.orchestratorLink.finishPairingInvitationAcceptance(invitation, err)
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}

	err = a.orchestratorLink.pairWithAddressContextAndSubnetRequirement(
		r.Context(), invitation.Address, invitation.OrchestratorID, invitation.PIN, false, localConfirmation, invitation.Fingerprint,
	)

	a.orchestratorLink.finishPairingInvitationAcceptance(invitation, err)
	if err != nil {
		writeError(w, apperr.UpstreamError(fmt.Errorf("could not join cluster: %w", err)))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"orchestrator_id":   a.getOrchestratorID(),
		"orchestrator_addr": a.getOrchestratorAddr(),
	})
}

func (a *Agent) handlePairingInvitationReject(w http.ResponseWriter, _ *http.Request) {
	if err := a.orchestratorLink.rejectPairingInvitation(); err != nil {
		writeError(w, apperr.ConflictError(err))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
