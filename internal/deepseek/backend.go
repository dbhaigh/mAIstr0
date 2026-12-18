package deepseek

import (
	"context"
	"errors"
	"net/http"

	"github.com/maistr0/maistr0/internal/agent"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/hub"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/scheduler"
)

// Backend is the DeepSeek harness's agent.Backend registration surface. It
// holds no state of its own: sessions, tools, and turns stay in the Harness,
// and Backend converts the harness's locked Session to agent.Session
// snapshots. See docs/adr-deepseek-boundary.md.
type Backend struct {
	harness *Harness
}

var (
	_ agent.Backend         = (*Backend)(nil)
	_ agent.SessionRestorer = (*Backend)(nil)
)

// NewBackend builds a DeepSeek harness with the memory store and events hub
// attached and returns its agent.Backend surface.
func NewBackend(registry *cluster.Registry, dispatcher *http.Client, store memory.Store, events *hub.Hub) *Backend {
	h := New(registry, dispatcher)
	h.SetMemory(store)
	h.SetEventsHub(events)
	return &Backend{harness: h}
}

func (b *Backend) Name() string { return "deepseek" }

// SetWorkflowExecutor connects the shared agent tools to the orchestrator's
// durable task engine.
func (b *Backend) SetWorkflowExecutor(executor func(context.Context, string, []scheduler.Subtask, bool) (string, error)) {
	b.harness.SetWorkflowExecutor(executor)
}

func (b *Backend) CreateSession(title string, cfg agent.SessionConfig) (*agent.Session, error) {
	return toAgentSession(b.harness.CreateSession(title, cfg)), nil
}

func (b *Backend) GetSession(id string) (*agent.Session, bool) {
	s, ok := b.harness.GetSession(id)
	if !ok {
		return nil, false
	}
	return toAgentSession(s), true
}

func (b *Backend) ListSessions() []*agent.Session {
	sessions := b.harness.ListSessions()
	out := make([]*agent.Session, 0, len(sessions))
	for _, s := range sessions {
		out = append(out, toAgentSession(s))
	}
	return out
}

func (b *Backend) DeleteSession(id string) bool { return b.harness.DeleteSession(id) }

func (b *Backend) InterruptSession(id string) bool { return b.harness.InterruptSession(id) }

func (b *Backend) RestoreSession(session *agent.Session) error {
	if session == nil || session.ID == "" {
		return errors.New("agent session and ID are required")
	}
	return b.harness.RestoreSession(toSessionSnapshot(session))
}

// SendMessage runs one turn. Harness.SendMessage owns the only event relay
// and joins it before returning, so events is passed through unchanged. A
// turn that ends in an error, including an interruption that recorded a
// message, reports only the error.
func (b *Backend) SendMessage(ctx context.Context, id, text string, events chan<- agent.StreamEvent) (*agent.Message, error) {
	message, err := b.harness.SendMessage(ctx, id, text, events)
	if err != nil {
		return nil, err
	}
	return message, nil
}

func (b *Backend) ListTools() []agent.ToolDef { return b.harness.ListTools() }

func (b *Backend) ListClusterModels() []agent.ModelInfo { return b.harness.ListClusterModels() }

func (b *Backend) Stats() agent.AgentStats { return b.harness.Stats() }

func (b *Backend) ExecuteTool(ctx context.Context, sessionID, name string, args map[string]any) (agent.ToolResult, error) {
	result, err := b.harness.ExecuteTool(ctx, sessionID, name, args)
	if err != nil {
		return agent.ToolResult{}, err
	}
	return agent.ToolResult{
		Output: result.Output, NodeID: result.NodeID, NodeAddr: result.NodeAddr,
		Model: result.Model, DurationMs: result.DurationMs,
	}, nil
}

func (b *Backend) Close() error { return nil }
