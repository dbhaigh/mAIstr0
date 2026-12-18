// Package harnessmgr owns the orchestrator's agent-harness selection and
// agent-session bookkeeping: the active backend, the backend that owns each
// session, persisted session snapshots, and cancellation handles for
// in-flight turns.
//
// Locks: mu protects the backend/session ownership maps and the backend
// catalog; cancelsMu protects in-flight turn cancellation handles. The two are
// independent and never nested. Neither is held while calling a backend, the
// backend registry, or the session store; cancellation handles are copied
// before they are invoked.
package harnessmgr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/maistr0/maistr0/internal/agent"
)

// Store persists serialized agent sessions by harness and session ID.
type Store interface {
	AgentSessions() ([][]byte, error)
	SaveAgentSession(harness, id string, payload []byte) error
	DeleteAgentSession(harness, id string) error
}

// Manager selects the active agent backend and tracks session ownership.
type Manager struct {
	// mu protects backend/session ownership maps. Keep it independent from cancelsMu; do not call backends while holding it.
	mu               sync.RWMutex
	registry         *agent.Registry
	activeHarness    string
	backendCatalog   []BackendView
	sessionHarnesses map[string]string
	sessionSnapshots map[string]*agent.Session
	sessionReady     map[string]bool
	sessionReasons   map[string]string
	sessionStore     Store
	// sessionCancels holds one handle per in-flight turn so overlapping turns
	// on a session cannot remove each other's cancellation.
	sessionCancels map[string]map[*turnHandle]struct{}
	// cancelsMu protects active-turn cancellation handles; copy handles before invoking them.
	cancelsMu sync.Mutex
}

// SessionView is an agent session as reported by the API, with its
// availability on the current backends.
type SessionView struct {
	*agent.Session
	Available         bool   `json:"available"`
	UnavailableReason string `json:"unavailable_reason,omitempty"`
}

// BackendView describes a registered, configured-but-unavailable, or
// discoverable agent backend.
type BackendView struct {
	Name         string                 `json:"name"`
	Available    bool                   `json:"available"`
	Discovered   bool                   `json:"discovered,omitempty"`
	Reason       string                 `json:"reason,omitempty"`
	RequiredEnv  []string               `json:"required_environment,omitempty"`
	Capabilities *agent.Capabilities    `json:"capabilities,omitempty"`
	Execution    agent.ExecutionProfile `json:"execution"`
}

// New returns a manager that resolves backends in registry, starts with
// activeHarness selected, and persists sessions to sessionStore when it is
// non-nil.
func New(registry *agent.Registry, activeHarness string, sessionStore Store) *Manager {
	return &Manager{
		registry: registry, activeHarness: activeHarness,
		sessionHarnesses: make(map[string]string), sessionSnapshots: make(map[string]*agent.Session),
		sessionReady: make(map[string]bool), sessionReasons: make(map[string]string),
		sessionStore:   sessionStore,
		sessionCancels: make(map[string]map[*turnHandle]struct{}),
	}
}

// HarnessName returns the active harness name.
func (h *Manager) HarnessName() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.activeHarness
}

// Registry returns the backend registry that harness names resolve against.
func (h *Manager) Registry() *agent.Registry { return h.registry }

// Backend returns the registered backend named name, or nil.
func (h *Manager) Backend(name string) agent.Backend {
	registration, ok := h.registry.Get(name)
	if !ok {
		return nil
	}
	return registration.Backend
}

// BackendRegistration returns the registration for name, if registered.
func (h *Manager) BackendRegistration(name string) (agent.BackendRegistration, bool) {
	return h.registry.Get(name)
}

// CurrentAgent returns the active harness name and its backend, which is nil
// when that harness is not registered.
func (h *Manager) CurrentAgent() (string, agent.Backend) {
	h.mu.RLock()
	name := h.activeHarness
	h.mu.RUnlock()
	return name, h.Backend(name)
}

// AgentForSession returns the harness and backend that own session id. It
// reports false while the session is not ready on a registered backend.
func (h *Manager) AgentForSession(id string) (string, agent.Backend, bool) {
	h.mu.RLock()
	name, ok := h.sessionHarnesses[id]
	ready := h.sessionReady[id]
	h.mu.RUnlock()
	if !ok || !ready {
		return "", nil, false
	}
	backend := h.Backend(name)
	return name, backend, backend != nil
}

// SelectHarness makes name the active harness if it is registered.
func (h *Manager) SelectHarness(name string) bool {
	if h.Backend(name) == nil {
		return false
	}
	h.mu.Lock()
	h.activeHarness = name
	h.mu.Unlock()
	return true
}

// SetSessionHarness records that harness name owns the ready session id.
func (h *Manager) SetSessionHarness(id, name string) {
	h.mu.Lock()
	h.sessionHarnesses[id] = name
	h.sessionReady[id] = true
	delete(h.sessionReasons, id)
	h.mu.Unlock()
}

// RemoveSessionHarness forgets session id if harness name still owns it.
func (h *Manager) RemoveSessionHarness(id, name string) {
	h.deleteSessionState(id, name)
}

// Session returns session id from its backend when available, otherwise its
// last persisted snapshot marked with the reason it is unavailable.
func (h *Manager) Session(id string) (SessionView, bool) {
	h.mu.RLock()
	name, exists := h.sessionHarnesses[id]
	snapshot := h.sessionSnapshots[id]
	ready := h.sessionReady[id]
	reason := h.sessionReasons[id]
	h.mu.RUnlock()
	if !exists {
		return SessionView{}, false
	}
	if ready {
		if backend := h.Backend(name); backend != nil {
			if session, ok := backend.GetSession(id); ok {
				session.Harness = name
				return SessionView{Session: session, Available: true}, true
			}
		}
		if reason == "" {
			reason = "session_unavailable"
		}
	}
	if snapshot == nil {
		return SessionView{}, false
	}
	session := *snapshot
	session.Harness = name
	if reason == "" {
		reason = "backend_unavailable"
	}
	return SessionView{Session: &session, UnavailableReason: reason}, true
}

// ListAgentSessions returns every known session, most recently updated first.
func (h *Manager) ListAgentSessions() []SessionView {
	h.mu.RLock()
	ids := make([]string, 0, len(h.sessionHarnesses))
	for id := range h.sessionHarnesses {
		ids = append(ids, id)
	}
	h.mu.RUnlock()

	sessions := make([]SessionView, 0, len(ids))
	for _, id := range ids {
		session, ok := h.Session(id)
		if !ok {
			continue
		}
		sessions = append(sessions, session)
	}
	sort.Slice(sessions, func(i, j int) bool {
		return sessions[i].UpdatedAt.After(sessions[j].UpdatedAt)
	})
	return sessions
}

// BackendViews describes registered backends, the active or session-owning
// harnesses that are not registered, and catalog entries, sorted by name.
func (h *Manager) BackendViews() []BackendView {
	views := make(map[string]BackendView)
	for _, registration := range h.registry.List() {
		capabilities := registration.Capabilities
		name := registration.Backend.Name()
		views[name] = BackendView{
			Name: name, Available: true, Capabilities: &capabilities,
			Execution: registration.Execution,
		}
	}
	h.mu.RLock()
	views[h.activeHarness] = unavailableBackendView(h.activeHarness, views[h.activeHarness])
	for _, name := range h.sessionHarnesses {
		if _, exists := views[name]; !exists {
			views[name] = unavailableBackendView(name, BackendView{})
		}
	}
	for _, available := range h.backendCatalog {
		if _, exists := views[available.Name]; !exists {
			views[available.Name] = available
		}
	}
	h.mu.RUnlock()
	out := make([]BackendView, 0, len(views))
	for _, view := range views {
		out = append(out, view)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// SetBackendCatalog sets the discoverable backends reported by BackendViews.
func (h *Manager) SetBackendCatalog(catalog []BackendView) {
	h.mu.Lock()
	h.backendCatalog = append([]BackendView(nil), catalog...)
	h.mu.Unlock()
}

func unavailableBackendView(name string, existing BackendView) BackendView {
	if existing.Name != "" {
		return existing
	}
	return BackendView{
		Name: name, Available: false,
		Execution: agent.ExecutionProfile{
			Location: agent.ExecutionUnknown, Isolation: "Not reported",
			ApprovalLimitations: "Not reported",
		},
	}
}

// RestoreAgentSessions loads persisted sessions and restores each on its
// backend when that backend supports session resume; the others are kept as
// unavailable snapshots.
func (h *Manager) RestoreAgentSessions() error {
	if h.sessionStore == nil {
		return nil
	}
	records, err := h.sessionStore.AgentSessions()
	if err != nil {
		return err
	}
	sessions := make([]*agent.Session, 0, len(records))
	for _, record := range records {
		var session agent.Session
		if err := json.Unmarshal(record, &session); err != nil {
			return fmt.Errorf("decode persisted session: %w", err)
		}
		if session.ID == "" || session.Harness == "" {
			return errors.New("persisted agent session is missing its ID or harness")
		}
		session.Active = false
		sessions = append(sessions, &session)
	}
	sort.Slice(sessions, func(i, j int) bool {
		if sessions[i].Harness != sessions[j].Harness {
			return sessions[i].Harness < sessions[j].Harness
		}
		return sessions[i].UpdatedAt.After(sessions[j].UpdatedAt)
	})
	for _, session := range sessions {
		h.mu.Lock()
		if _, exists := h.sessionHarnesses[session.ID]; exists {
			h.mu.Unlock()
			return fmt.Errorf("persisted session ID %q is duplicated", session.ID)
		}
		h.sessionHarnesses[session.ID] = session.Harness
		h.sessionSnapshots[session.ID] = session
		h.sessionReady[session.ID] = false
		h.mu.Unlock()

		registration, exists := h.registry.Get(session.Harness)
		if !exists {
			h.setSessionUnavailable(session.ID, "backend_unavailable")
			continue
		}
		restorer, ok := registration.Backend.(agent.SessionRestorer)
		if !registration.Capabilities.SessionResume || !ok {
			h.setSessionUnavailable(session.ID, "session_resume_unsupported")
			continue
		}
		if err := restorer.RestoreSession(session); err != nil {
			h.setSessionUnavailable(session.ID, "session_restore_failed")
			continue
		}
		h.mu.Lock()
		h.sessionReady[session.ID] = true
		delete(h.sessionReasons, session.ID)
		h.mu.Unlock()
	}
	return nil
}

func (h *Manager) setSessionUnavailable(id, reason string) {
	h.mu.Lock()
	h.sessionReady[id] = false
	h.sessionReasons[id] = reason
	h.mu.Unlock()
}

// PersistAgentSession saves session to the store and keeps a snapshot of it.
func (h *Manager) PersistAgentSession(session *agent.Session) error {
	if session == nil || session.ID == "" || session.Harness == "" {
		return errors.New("session ID and harness are required")
	}
	encoded, err := json.Marshal(session)
	if err != nil {
		return fmt.Errorf("encode agent session: %w", err)
	}
	if h.sessionStore != nil {
		if err := h.sessionStore.SaveAgentSession(session.Harness, session.ID, encoded); err != nil {
			return err
		}
	}
	var snapshot agent.Session
	if err := json.Unmarshal(encoded, &snapshot); err != nil {
		return fmt.Errorf("decode agent session snapshot: %w", err)
	}
	h.mu.Lock()
	h.sessionSnapshots[session.ID] = &snapshot
	h.mu.Unlock()
	return nil
}

// AgentStats returns the active backend's statistics with session and message
// totals counted across all known sessions.
func (h *Manager) AgentStats() agent.AgentStats {
	_, activeBackend := h.CurrentAgent()
	stats := agent.AgentStats{}
	if activeBackend != nil {
		stats = activeBackend.Stats()
	}
	stats.TotalSessions = 0
	stats.ActiveSessions = 0
	stats.TotalMessages = 0
	stats.TotalToolCalls = 0
	for _, session := range h.ListAgentSessions() {
		stats.TotalSessions++
		if session.Active {
			stats.ActiveSessions++
		}
		stats.TotalMessages += len(session.Messages)
		for _, message := range session.Messages {
			stats.TotalToolCalls += len(message.ToolCalls)
		}
	}
	return stats
}

type turnHandle struct {
	cancel      context.CancelFunc
	cancellable bool
}

// RegisterTurnCancel records an in-flight turn and returns a cleanup that
// removes only that turn's handle and cancels its context.
func (h *Manager) RegisterTurnCancel(id string, cancellable bool, cancel context.CancelFunc) func() {
	handle := &turnHandle{cancel: cancel, cancellable: cancellable}
	h.cancelsMu.Lock()
	turns := h.sessionCancels[id]
	if turns == nil {
		turns = make(map[*turnHandle]struct{})
		h.sessionCancels[id] = turns
	}
	turns[handle] = struct{}{}
	h.cancelsMu.Unlock()
	return func() {
		h.cancelsMu.Lock()
		if turns := h.sessionCancels[id]; turns != nil {
			delete(turns, handle)
			if len(turns) == 0 {
				delete(h.sessionCancels, id)
			}
		}
		h.cancelsMu.Unlock()
		cancel()
	}
}

// InterruptSession cancels the cancellable in-flight turns of session id and
// asks its backend to interrupt it. It reports whether anything was
// interrupted.
func (h *Manager) InterruptSession(id string) bool {
	name, backend, exists := h.AgentForSession(id)
	if !exists || backend == nil {
		return false
	}
	registration, ok := h.registry.Get(name)
	if !ok || !registration.Capabilities.Cancellation {
		return false
	}
	h.cancelsMu.Lock()
	turns := h.sessionCancels[id]
	cancels := make([]context.CancelFunc, 0, len(turns))
	for handle := range turns {
		if handle.cancellable {
			cancels = append(cancels, handle.cancel)
		}
	}
	h.cancelsMu.Unlock()
	hasCancel := len(cancels) > 0
	for _, cancel := range cancels {
		cancel()
	}

	backendInterrupted := backend.InterruptSession(id)
	return hasCancel || backendInterrupted
}

// Close closes every registered backend and returns the first error.
func (h *Manager) Close() error {
	var closeErr error
	for _, registration := range h.registry.List() {
		if err := registration.Backend.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	return closeErr
}

func (h *Manager) deleteSessionState(id, harness string) {
	h.mu.Lock()
	if h.sessionHarnesses[id] == harness {
		delete(h.sessionHarnesses, id)
		delete(h.sessionSnapshots, id)
		delete(h.sessionReady, id)
		delete(h.sessionReasons, id)
	}
	h.mu.Unlock()
}

// DeletePersistedSession removes a saved session from the store.
func (h *Manager) DeletePersistedSession(harness, id string) error {
	if h.sessionStore == nil {
		return nil
	}
	return h.sessionStore.DeleteAgentSession(harness, id)
}
