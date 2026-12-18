package deepseek

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/agent"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/hub"
	"github.com/maistr0/maistr0/internal/scheduler"
)

func TestBackendSessionLifecycleReturnsIndependentSnapshots(t *testing.T) {
	b := NewBackend(cluster.NewRegistry(), nil, nil, hub.New())
	if b.Name() != "deepseek" {
		t.Fatalf("Name() = %q, want deepseek", b.Name())
	}

	created, err := b.CreateSession("", agent.SessionConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(created.ID, "ses_") || created.Title == "" || created.Config.MaxSteps != 8 || created.Active {
		t.Fatalf("CreateSession() = %#v, want generated ID, default title, eight steps, inactive", created)
	}
	created.Memory["leak"] = "caller"
	created.Messages = append(created.Messages, agent.Message{Content: "caller"})
	stored, ok := b.GetSession(created.ID)
	if !ok || len(stored.Memory) != 0 || len(stored.Messages) != 0 {
		t.Fatalf("GetSession() = %#v, %v; caller mutation reached the harness", stored, ok)
	}
	if _, ok := b.GetSession("missing"); ok {
		t.Fatal("GetSession(missing) reported a session")
	}

	saved := time.Date(2000, time.January, 2, 3, 4, 5, 0, time.UTC)
	restored := &agent.Session{
		ID: "ses_restored", Title: "saved", CreatedAt: saved, UpdatedAt: saved, Active: true,
		Memory:   map[string]string{"fact": "kept"},
		Messages: []agent.Message{{ID: "m1", Role: agent.RoleUser, Content: "hello", Timestamp: saved}},
	}
	if err := b.RestoreSession(restored); err != nil {
		t.Fatalf("RestoreSession() error = %v", err)
	}
	got, ok := b.GetSession(restored.ID)
	if !ok || got.Active || got.Config.MaxSteps != 8 || got.Memory["fact"] != "kept" ||
		len(got.Messages) != 1 || got.Messages[0].Content != "hello" {
		t.Fatalf("restored session = %#v, %v", got, ok)
	}
	if err := b.RestoreSession(restored); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("duplicate RestoreSession() error = %v, want already exists", err)
	}
	for _, invalid := range []*agent.Session{nil, {Title: "no id"}} {
		if err := b.RestoreSession(invalid); err == nil || err.Error() != "agent session and ID are required" {
			t.Fatalf("RestoreSession(%#v) error = %v", invalid, err)
		}
	}

	list := b.ListSessions()
	if len(list) != 2 || list[0].ID != created.ID || list[1].ID != restored.ID {
		t.Fatalf("ListSessions() = %#v, want newest first", list)
	}
	if stats := b.Stats(); stats.TotalSessions != 2 || stats.ActiveSessions != 0 || stats.TotalMessages != 1 {
		t.Fatalf("Stats() = %#v", stats)
	}
	if b.InterruptSession(created.ID) {
		t.Fatal("InterruptSession() reported a turn for an idle session")
	}
	if !b.DeleteSession(created.ID) || b.DeleteSession(created.ID) {
		t.Fatal("DeleteSession() should remove the session exactly once")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func TestBackendSendMessageJoinsRelayBeforeReturning(t *testing.T) {
	coordinator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request map[string]string
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		output := "I will calculate 12 * 12.\n<tool_call>\n{\"name\":\"eval_expression\",\"arguments\":{\"expression\":\"12 * 12\"}}\n</tool_call>"
		if strings.Contains(request["prompt"], "<tool_response>") {
			output = "The calculation result is 144."
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"output": output})
	}))
	defer coordinator.Close()
	registry := cluster.NewRegistry()
	registry.Upsert(cluster.NodeStatus{
		ID: "coordinator", Address: coordinator.URL,
		Models:       []engine.Model{{Name: "scripted", Tags: []string{"chat"}}},
		DefaultModel: "scripted", Healthy: true, Leader: true,
	})
	b := NewBackend(registry, coordinator.Client(), nil, hub.New())
	session, err := b.CreateSession("calc", agent.SessionConfig{CoordinatorModel: "scripted"})
	if err != nil {
		t.Fatal(err)
	}

	events := make(chan agent.StreamEvent, 64)
	final, err := b.SendMessage(context.Background(), session.ID, "What is 12 * 12?", events)
	if err != nil {
		t.Fatalf("SendMessage() error = %v", err)
	}
	if final == nil || final.Content != "The calculation result is 144." {
		t.Fatalf("SendMessage() = %#v", final)
	}

	// The relay has been joined, so the caller may close its channel now.
	close(events)
	want := []agent.StreamEventType{agent.EventToolCall, agent.EventToolResponse, agent.EventFinalMessage, agent.EventDone}
	var last agent.StreamEventType
	for event := range events {
		if event.SessionID != session.ID {
			t.Fatalf("event %s has session %q, want %q", event.Type, event.SessionID, session.ID)
		}
		if len(want) > 0 && event.Type == want[0] {
			want = want[1:]
		}
		last = event.Type
	}
	if len(want) != 0 || last != agent.EventDone {
		t.Fatalf("missing ordered events %v; last event %q", want, last)
	}
	stored, ok := b.GetSession(session.ID)
	if !ok || len(stored.Messages) != 4 || stored.Active {
		t.Fatalf("stored session = %#v, %v; want four inactive history entries", stored, ok)
	}
}

func TestBackendSendMessageReportsOnlyErrors(t *testing.T) {
	b := NewBackend(cluster.NewRegistry(), nil, nil, hub.New())
	if message, err := b.SendMessage(context.Background(), "missing", "hello", nil); message != nil ||
		err == nil || !strings.Contains(err.Error(), "session not found") {
		t.Fatalf("SendMessage(missing) = %#v, %v", message, err)
	}

	session, err := b.CreateSession("cancelled", agent.SessionConfig{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	message, err := b.SendMessage(ctx, session.ID, "hello", nil)
	if message != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("SendMessage(cancelled) = %#v, %v; want nil, context.Canceled", message, err)
	}
	stored, ok := b.GetSession(session.ID)
	if !ok || stored.Active || len(stored.Messages) != 2 ||
		stored.Messages[1].Role != agent.RoleAssistant || !strings.Contains(stored.Messages[1].Content, "interrupted") {
		t.Fatalf("interrupted session = %#v, %v; want the harness to record the interruption", stored, ok)
	}
}

func TestBackendExposesHarnessToolsAndModels(t *testing.T) {
	registry := cluster.NewRegistry()
	registry.Upsert(cluster.NodeStatus{
		ID: "node-a", Address: "http://node-a",
		Models:       []engine.Model{{Name: "model-a", Engine: "ollama"}},
		DefaultModel: "model-a", Healthy: true,
	})
	b := NewBackend(registry, nil, nil, hub.New())
	session, err := b.CreateSession("tools", agent.SessionConfig{})
	if err != nil {
		t.Fatal(err)
	}

	names := make(map[string]bool)
	for _, tool := range b.ListTools() {
		names[tool.Name] = true
	}
	if !names["cluster_status"] || !names["execute_workflow"] || names["recall_memory"] {
		t.Fatalf("ListTools() names = %v; want cluster tools without memory tools", names)
	}
	models := b.ListClusterModels()
	if len(models) != 1 || models[0].NodeID != "node-a" || models[0].Name != "model-a" || !models[0].Default {
		t.Fatalf("ListClusterModels() = %#v", models)
	}

	result, err := b.ExecuteTool(context.Background(), session.ID, "eval_expression", map[string]any{"expression": "12 * 12"})
	if err != nil {
		t.Fatalf("ExecuteTool(eval_expression) error = %v", err)
	}
	if output, ok := result.Output.(map[string]any); !ok || output["result"] != 144.0 || result.DurationMs < 0 {
		t.Fatalf("ExecuteTool(eval_expression) = %#v", result)
	}

	for name, tc := range map[string]struct{ sessionID, tool, want string }{
		"unknown session": {"missing", "eval_expression", "session not found: missing"},
		"unknown tool":    {session.ID, "no_such_tool", "unknown tool: no_such_tool"},
		"tool failure":    {session.ID, "execute_workflow", "workflow description is required"},
	} {
		result, err := b.ExecuteTool(context.Background(), tc.sessionID, tc.tool, map[string]any{})
		if err == nil || err.Error() != tc.want || !reflect.DeepEqual(result, agent.ToolResult{}) {
			t.Fatalf("%s: ExecuteTool() = %#v, %v; want empty result and %q", name, result, err, tc.want)
		}
	}

	var gotDescription string
	var gotReview bool
	b.SetWorkflowExecutor(func(_ context.Context, description string, _ []scheduler.Subtask, review bool) (string, error) {
		gotDescription, gotReview = description, review
		return "workflow complete", nil
	})
	result, err = b.ExecuteTool(context.Background(), session.ID, "execute_workflow",
		map[string]any{"description": "summarize logs", "require_review": true})
	if err != nil {
		t.Fatalf("ExecuteTool(execute_workflow) error = %v", err)
	}
	if !reflect.DeepEqual(result.Output, map[string]any{"result": "workflow complete"}) ||
		gotDescription != "summarize logs" || !gotReview {
		t.Fatalf("workflow result = %#v, description %q, review %v", result, gotDescription, gotReview)
	}
}
