package orchestrator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/peeridentity"
	"github.com/maistr0/maistr0/internal/selfupdate"
)

func (s *Server) handleNodeServiceStatus(w http.ResponseWriter, r *http.Request) {
	s.proxyNodeServiceRequest(w, r, "GET", "status", nil)
}

func (s *Server) handleNodeServiceAction(w http.ResponseWriter, r *http.Request) {
	action := r.PathValue("action")
	switch action {
	case "start", "stop", "restart", "drain":
		s.proxyNodeServiceRequest(w, r, http.MethodPost, action, nil)
	case "upgrade":
		request, err := httpx.DecodeJSON[selfupdate.UpgradeRequest](w, r, 4<<10)
		if err != nil {
			writeError(w, apperr.Invalid(errors.New("invalid upgrade request")))
			return
		}
		if err := request.ValidateSource(); err != nil {
			writeError(w, apperr.Invalid(err))
			return
		}
		body, err := json.Marshal(request)
		if err != nil {
			writeError(w, apperr.InternalError(fmt.Errorf("encode node upgrade request: %w", err)))
			return
		}
		s.proxyNodeServiceRequest(w, r, http.MethodPost, action, body)
	default:
		writeError(w, apperr.Invalid(errors.New("action must be start, stop, restart, drain, or upgrade")))
		return
	}
}

func (s *Server) proxyNodeServiceRequest(w http.ResponseWriter, r *http.Request, method, operation string, body []byte) {
	node, ok := s.registry.Get(r.PathValue("id"))
	if !ok {
		writeError(w, apperr.NotFoundError(errors.New("node not found")))
		return
	}
	address, err := serviceControlURL(node.ControlAddress)
	if err != nil {
		writeError(w, apperr.UnavailableError(fmt.Errorf("node service controller unavailable: %w", err)))
		return
	}
	request, err := http.NewRequestWithContext(r.Context(), method, address+"/api/service/"+operation, bytes.NewReader(body))
	if err != nil {
		writeError(w, apperr.InternalError(fmt.Errorf("prepare node service request: %w", err)))
		return
	}
	if len(body) != 0 {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := s.nodeClientPort().Do(request)
	if err != nil {
		writeError(w, apperr.UpstreamError(fmt.Errorf("node service controller unreachable: %w", err)))
		return
	}
	defer closeutil.Discard(response.Body)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(response.StatusCode)
	copyNodeResponse(w, response.Body)
}

func serviceControlURL(value string) (string, error) {
	address, ok := peeridentity.HTTPSPeerAddress(strings.TrimSpace(value))
	if !ok {
		return "", errors.New("invalid or unconfigured control address")
	}
	return address, nil
}
