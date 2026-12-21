package orchestrator

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/httpx"
)

const (
	HeaderOrchestratorID    = "X-Maistr0-Orchestrator-ID"
	HeaderOrchestratorEpoch = "X-Maistr0-Orchestrator-Epoch"
)

var errQuorumReadOnly = errors.New("quorum mode is in its staged read-only phase; mutations remain disabled until voter admission and authority fencing are complete")

func (s *Server) canWrite() bool {
	return !s.quorumReadOnly && s.isElectedOrchestrator()
}

// WriteFence captures local authority for a request, queue entry or background
// operation. A later reinstatement does not re-authorize existing work.
func (s *Server) WriteFence() func() bool {
	if s.election == nil {
		return s.canWrite
	}
	generation := s.election.Generation()
	return func() bool { return s.canWrite() && generation == s.election.Generation() }
}

func requireCurrentWrite(w http.ResponseWriter, r *http.Request) bool {
	if err := httpx.CheckWriteFence(r.Context()); err != nil {
		writeError(w, apperr.UnavailableError(err))
		return false
	}
	return true
}

func (s *Server) fenceStateChangingRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := s.WriteFence()
		view := s.orchestratorEpoch
		if generation := s.election.Generation(); generation != 0 {
			view += "-" + strconv.FormatUint(generation, 10)
		}
		w.Header().Set(HeaderOrchestratorID, s.SelfID())
		w.Header().Set(HeaderOrchestratorEpoch, view)

		if !stateChangingRequest(r) {
			next.ServeHTTP(w, r)
			return
		}
		if s.quorumReadOnly {
			writeError(w, apperr.UnavailableError(errQuorumReadOnly))
			return
		}
		if !current() {
			writeError(w, apperr.UnavailableError(httpx.ErrAuthorityChanged))
			return
		}
		if s.identity != nil && r.TLS != nil && len(r.TLS.PeerCertificates) != 0 &&
			r.URL.Path != "/api/pairing/join" && r.URL.Path != "/api/pairing/rejoin" {
			cert, elected := r.TLS.PeerCertificates[0], current
			current = func() bool { return elected() && s.identity.IsTrustedCertificate(cert) }
		}
		r = httpx.FenceRequest(r, current)
		if isPairingRequest(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		id := r.Header.Get(HeaderOrchestratorID)
		epoch := r.Header.Get(HeaderOrchestratorEpoch)
		if id == "" && epoch == "" {
			next.ServeHTTP(w, r)
			return
		}
		if id == "" || epoch == "" || id != s.SelfID() || epoch != view {
			writeError(w, apperr.ConflictError(errors.New("orchestrator view is stale or incomplete; refresh the orchestrator view")))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func stateChangingRequest(r *http.Request) bool {
	switch r.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func isPairingRequest(path string) bool {
	return strings.HasPrefix(path, "/api/pairing/") || strings.Contains(path, "/pairing/")
}
