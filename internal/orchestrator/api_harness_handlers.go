package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/maistr0/maistr0/internal/logging"
	"io"
	"net/http"
	"strings"

	"github.com/maistr0/maistr0/internal/agent"
	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/handler_utils"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/scheduler"
)

type createSessionRequest struct {
	Title            string  `json:"title"`
	CoordinatorModel string  `json:"coordinator_model"`
	MaxSteps         int     `json:"max_steps"`
	Temperature      float64 `json:"temperature"`
	SystemPrompt     string  `json:"system_prompt"`
}

type agentMessageRequest struct {
	Content string `json:"content"`
	Message string `json:"message"`
}

func writeAgentStreamError(stream *httpx.StreamWriter, sessionID string, err error) {
	event := agent.StreamEvent{Type: agent.EventError, SessionID: sessionID, Error: err.Error()}
	data, marshalErr := json.Marshal(event)
	if marshalErr != nil {
		logging.Errorf("orchestrator", "orchestrator: encode agent stream error: %v", marshalErr)
		return
	}
	if err := stream.WriteSSEData(data); err != nil {
		logging.Errorf("orchestrator", "orchestrator: write agent stream error: %v", err)
	}
}

func (s *Server) handleAgentSessionsList(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.listAgentSessions())
}

func (s *Server) handleAgentSessionsCreate(w http.ResponseWriter, r *http.Request) {
	var req createSessionRequest
	if r.Body != nil {
		decoded, err := httpx.DecodeJSON[createSessionRequest](
			w, r, httpx.ControlJSONBodyBytes,
		)
		if err != nil && !errors.Is(err, io.EOF) {
			writeError(w, apperr.Invalid(err))
			return
		}
		req = decoded
	}
	harness, backend := s.currentAgent()
	if backend == nil {
		writeError(w, apperr.UnavailableError(fmt.Errorf("configured agent backend %q is unavailable; no session was created", harness)))
		return
	}
	registration, _ := s.harnessPort().backendRegistration(harness)
	if req.CoordinatorModel != "" && !registration.Capabilities.ModelSelection {
		writeError(w, apperr.NotImplementedError(fmt.Errorf("agent backend %q does not support model selection", harness)))
		return
	}
	if (harness == "pi" || harness == "deepseek") &&
		req.CoordinatorModel != "" && !s.hasReadyModel(req.CoordinatorModel) {
		if s.shardIntents == nil {
			writeError(w, apperr.UnavailableError(fmt.Errorf("coordinator model %q is unavailable", req.CoordinatorModel)))
			return
		}
		intent := DefaultShardIntent(scheduler.Subtask{
			ID: "agent-session", TaskType: "general", PreferredModel: req.CoordinatorModel,
		})
		intent.Model = req.CoordinatorModel
		if _, err := s.shardIntents.Ensure(r.Context(), intent); err != nil {
			writeError(w, apperr.UnavailableError(fmt.Errorf("prepare coordinator model %q: %w", req.CoordinatorModel, err)))
			return
		}
	}
	session, err := backend.CreateSession(req.Title, agent.SessionConfig{
		CoordinatorModel: req.CoordinatorModel,
		MaxSteps:         req.MaxSteps,
		Temperature:      req.Temperature,
		SystemPrompt:     req.SystemPrompt,
	})
	if err != nil {
		writeError(w, apperr.UnavailableError(err))
		return
	}
	session.Harness = harness
	if err := s.persistAgentSession(session); err != nil {
		backend.DeleteSession(session.ID)
		writeError(w, apperr.InternalError(fmt.Errorf("could not persist agent session: %w", err)))
		return
	}
	s.harnessPort().setSessionHarness(session.ID, harness)
	s.publishSnapshot()
	writeJSON(w, http.StatusCreated, agentSessionView{Session: session, Available: true})
}

func (s *Server) handleAgentSessionGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	session, exists := s.agentSession(id)
	if !exists {
		writeError(w, apperr.NotFoundError(errors.New("session not found")))
		return
	}
	writeJSON(w, http.StatusOK, session)
}

func (s *Server) handleAgentSessionDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	session, exists := s.agentSession(id)
	if !exists {
		writeError(w, apperr.NotFoundError(errors.New("session not found")))
		return
	}
	harness := session.Harness
	_, backend, available := s.agentForSession(id)
	if available && !backend.DeleteSession(id) {
		writeError(w, apperr.NotFoundError(errors.New("session not found")))
		return
	}
	if err := s.harnessPort().deletePersistedSession(harness, id); err != nil {
		writeError(w, apperr.InternalError(fmt.Errorf("could not delete persisted agent session: %w", err)))
		return
	}
	s.harnessPort().removeSessionHarness(id, harness)
	s.publishSnapshot()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleAgentMessagePost(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	harness, backend, exists := s.agentForSession(id)
	if !exists {
		if session, known := s.agentSession(id); known {
			writeError(w, apperr.UnavailableError(fmt.Errorf("session harness %q is unavailable (%s); its stored history is preserved", session.Harness, session.UnavailableReason)))
			return
		}
		writeError(w, apperr.NotFoundError(errors.New("session not found")))
		return
	}
	registration, registered := s.harnessPort().backendRegistration(harness)
	if !registered {
		writeError(w, apperr.UnavailableError(fmt.Errorf("session harness %q is unavailable", harness)))
		return
	}
	req, ok := handler_utils.DecodeJSON[agentMessageRequest](
		w, r, httpx.InferenceJSONBodyBytes,
	)
	if !ok {
		return
	}
	content := strings.TrimSpace(req.Content)
	if content == "" {
		content = strings.TrimSpace(req.Message)
	}
	if content == "" {
		writeError(w, apperr.Invalid(errors.New("content is required")))
		return
	}

	isStream := r.URL.Query().Get("stream") == "true" || strings.Contains(r.Header.Get("Accept"), "text/event-stream")
	if isStream && !registration.Capabilities.Streaming {
		writeError(w, apperr.NotImplementedError(fmt.Errorf("agent backend %q does not support streaming", harness)))
		return
	}
	turnCtx, turnCancel := context.WithCancel(r.Context())
	defer s.harnessPort().registerTurnCancel(id, registration.Capabilities.Cancellation, turnCancel)()

	if isStream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("Access-Control-Allow-Origin", "*")

		_, ok := w.(http.Flusher)
		if !ok {
			writeError(w, apperr.InternalError(errors.New("streaming unsupported")))
			return
		}
		stream := httpx.NewStreamWriter(w)

		streamChan := make(chan agent.StreamEvent, 50)
		go func() {
			_, sendErr := backend.SendMessage(turnCtx, id, content, streamChan)
			if sendErr != nil {
				if !errors.Is(sendErr, context.Canceled) && turnCtx.Err() == nil {
					streamChan <- agent.StreamEvent{Type: agent.EventError, SessionID: id, Error: sendErr.Error()}
				}
			}
			close(streamChan)
		}()

		streamFailed := false
		for ev := range streamChan {
			if streamFailed {
				continue
			}
			data, err := json.Marshal(ev)
			if err != nil {
				logging.Errorf("orchestrator", "orchestrator: encode agent stream event: %v", err)
				writeAgentStreamError(stream, id, errors.New("could not encode agent stream event"))
				streamFailed = true
				turnCancel()
				continue
			}
			if writeErr := stream.WriteSSEData(data); writeErr != nil {
				logging.Errorf("orchestrator", "orchestrator: write agent stream event: %v", writeErr)
				streamFailed = true
				turnCancel()
			}
		}
		session, ok := backend.GetSession(id)
		if !ok {
			err := errors.New("agent session disappeared while processing the message")
			logging.Errorf("orchestrator", "orchestrator: persist streamed agent session %s: %v", id, err)
			if !streamFailed {
				writeAgentStreamError(stream, id, fmt.Errorf("could not persist agent session: %w", err))
			}
		} else {
			session.Harness = harness
			if err := s.persistAgentSession(session); err != nil {
				logging.Errorf("orchestrator", "orchestrator: persist streamed agent session %s: %v", id, err)
				if !streamFailed {
					writeAgentStreamError(stream, id, fmt.Errorf("could not persist agent session: %w", err))
				}
			}
		}
		s.publishSnapshot()
		return
	}

	msg, sendErr := backend.SendMessage(turnCtx, id, content, nil)
	session, ok := backend.GetSession(id)
	if !ok {
		writeError(w, apperr.InternalError(errors.New("agent session disappeared while processing the message")))
		return
	}
	session.Harness = harness
	if err := s.persistAgentSession(session); err != nil {
		if sendErr != nil {
			logging.Errorf("orchestrator", "orchestrator: persist failed agent session %s: %v", id, err)
		}
		writeError(w, apperr.InternalError(fmt.Errorf("could not persist agent session: %w", err)))
		return
	}
	s.publishSnapshot()
	if sendErr != nil {
		if errors.Is(sendErr, context.Canceled) || turnCtx.Err() != nil {
			writeJSON(w, http.StatusOK, map[string]any{
				"session_id": id,
				"status":     "interrupted",
				"message":    msg,
			})
			return
		}
		writeError(w, apperr.InternalError(sendErr))
		return
	}
	writeJSON(w, http.StatusOK, msg)
}

func (s *Server) handleAgentSessionInterrupt(w http.ResponseWriter, r *http.Request) {
	id, ok := handler_utils.RequirePathValue(
		w, r, "id", "session ID is required", handler_utils.RespondInvalid,
	)
	if !ok {
		return
	}
	if _, exists := s.agentSession(id); !exists {
		writeError(w, apperr.NotFoundError(errors.New("session not found")))
		return
	}

	interrupted := s.InterruptSession(id)
	writeJSON(w, http.StatusOK, map[string]any{
		"session_id":  id,
		"interrupted": interrupted,
	})
}

func (s *Server) handleAgentToolsList(w http.ResponseWriter, r *http.Request) {
	name, backend := s.currentAgent()
	if backend == nil {
		writeError(w, apperr.UnavailableError(fmt.Errorf("configured agent backend %q is unavailable", name)))
		return
	}
	registration, _ := s.harnessPort().backendRegistration(name)
	if !registration.Capabilities.ToolAccess {
		writeError(w, apperr.NotImplementedError(fmt.Errorf("agent backend %q does not support tool access", name)))
		return
	}
	writeJSON(w, http.StatusOK, backend.ListTools())
}

func (s *Server) handleAgentModelsList(w http.ResponseWriter, r *http.Request) {
	name, backend := s.currentAgent()
	if backend == nil {
		writeError(w, apperr.UnavailableError(fmt.Errorf("configured agent backend %q is unavailable", name)))
		return
	}
	registration, _ := s.harnessPort().backendRegistration(name)
	if !registration.Capabilities.ModelSelection {
		writeError(w, apperr.NotImplementedError(fmt.Errorf("agent backend %q does not support model selection", name)))
		return
	}
	s.handleClusterModelInfoList(w, r, backend, "agent-models")
}

func (s *Server) handleAgentStatsGet(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.agentStats())
}

func (s *Server) handleAgentBackendGet(w http.ResponseWriter, r *http.Request) {
	harness, backend := s.currentAgent()
	var capabilities *agent.Capabilities
	if backend != nil {
		if registration, ok := s.harnessPort().backendRegistration(harness); ok {
			value := registration.Capabilities
			capabilities = &value
		}
	}
	harnesses := []string{"pi", "deepseek"}
	for _, available := range s.agentBackendViews() {
		if available.Available && available.Name != "pi" && available.Name != "deepseek" {
			harnesses = append(harnesses, available.Name)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"name": harness, "harnesses": harnesses,
		"supports_coordinator_model": capabilities != nil && capabilities.ModelSelection,
		"available":                  backend != nil,
		"capabilities":               capabilities,
		"backends":                   s.agentBackendViews(),
	})
}

func (s *Server) handleAgentBackendPatch(w http.ResponseWriter, r *http.Request) {
	type harnessRequest struct {
		Harness string `json:"harness"`
	}
	request, ok := handler_utils.DecodeJSON[harnessRequest](
		w, r, httpx.SmallJSONBodyBytes,
	)
	if !ok {
		return
	}
	request.Harness = strings.ToLower(strings.TrimSpace(request.Harness))
	if !s.selectHarness(request.Harness) {
		writeError(w, apperr.Invalid(errors.New("unsupported or unavailable agent backend")))
		return
	}
	s.handleAgentBackendGet(w, r)
}
