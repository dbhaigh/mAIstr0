package orchestrator

import (
	"context"
	"errors"

	"github.com/maistr0/maistr0/internal/agent"
	"github.com/maistr0/maistr0/internal/harnessmgr"
)

// harnessAPI is the Server's port onto [harnessmgr.Manager].
type harnessAPI interface {
	HarnessName() string
	CurrentAgent() (string, agent.Backend)
	BackendRegistration(string) (agent.BackendRegistration, bool)
	AgentForSession(string) (string, agent.Backend, bool)
	Session(string) (harnessmgr.SessionView, bool)
	SelectHarness(string) bool
	SetSessionHarness(string, string)
	RemoveSessionHarness(string, string)
	ListAgentSessions() []harnessmgr.SessionView
	BackendViews() []harnessmgr.BackendView
	RestoreAgentSessions() error
	PersistAgentSession(*agent.Session) error
	AgentStats() agent.AgentStats
	RegisterTurnCancel(string, bool, context.CancelFunc) func()
	InterruptSession(string) bool
	DeletePersistedSession(string, string) error
	Close() error
}

// HarnessName returns the name of the active agent harness, if enabled.
//
// Returns: the selected harness name, or an empty string when no harness is
// configured.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [server_test.go](server_test.go).
func (s *Server) HarnessName() string {
	if s.harness == nil {
		return ""
	}
	return s.harnessPort().HarnessName()
}

func (s *Server) currentAgent() (string, agent.Backend) {
	if s.harness == nil {
		return "", nil
	}
	return s.harnessPort().CurrentAgent()
}

func (s *Server) agentForSession(id string) (string, agent.Backend, bool) {
	if s.harness == nil {
		return "", nil, false
	}
	return s.harnessPort().AgentForSession(id)
}

func (s *Server) agentSession(id string) (harnessmgr.SessionView, bool) {
	if s.harness == nil {
		return harnessmgr.SessionView{}, false
	}
	return s.harnessPort().Session(id)
}

func (s *Server) selectHarness(name string) bool {
	if s.harness == nil {
		return false
	}
	return s.harnessPort().SelectHarness(name)
}

func (s *Server) listAgentSessions() []harnessmgr.SessionView {
	if s.harness == nil {
		return nil
	}
	return s.harnessPort().ListAgentSessions()
}

func (s *Server) agentBackendViews() []harnessmgr.BackendView {
	if s.harness == nil {
		return nil
	}
	return s.harnessPort().BackendViews()
}

func (s *Server) persistAgentSession(session *agent.Session) error {
	if s.harness == nil {
		return errors.New("agent harness is disabled")
	}
	return s.harnessPort().PersistAgentSession(session)
}

func (s *Server) agentStats() agent.AgentStats {
	if s.harness == nil {
		return agent.AgentStats{}
	}
	return s.harnessPort().AgentStats()
}

// InterruptSession cancels an in-flight message turn for the given session ID.
//
// Parameters: id (string) identifies the agent session.
// Returns: true if an active turn was interrupted.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [harness_turn_ownership_test.go](harness_turn_ownership_test.go).
func (s *Server) InterruptSession(id string) bool {
	if s.harness == nil {
		return false
	}
	return s.harnessPort().InterruptSession(id)
}
