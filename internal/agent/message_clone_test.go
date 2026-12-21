package agent

import "testing"

func TestSessionCopyOwnershipAndAbsentMemory(t *testing.T) {
	s := &Session{Messages: []Message{{Content: "original", ToolCalls: []ToolCall{{Name: "original"}}}}}
	shallow := CopySessionShallow(s)
	shallow.Memory["turn"] = "new"
	shallow.Messages[0].Content = "changed"
	deep := CloneSession(s)
	deep.Messages[0].ToolCalls[0].Name = "changed"
	if s.Memory != nil || deep.Memory != nil || s.Messages[0].Content != "original" ||
		s.Messages[0].ToolCalls[0].Name != "original" {
		t.Fatal("message or tool state escaped the session copy")
	}
	deep = CloneSession(shallow)
	deep.Memory["turn"] = "changed"
	if shallow.Memory["turn"] != "new" {
		t.Fatal("cloned memory aliases the original")
	}
}

func TestCloneMessageCopiesToolState(t *testing.T) {
	original := Message{
		ToolCalls:    []ToolCall{{Name: "cluster_status"}},
		ToolResponse: &ToolResponse{Name: "cluster_status"},
	}
	clone := CloneMessage(original)

	if &clone.ToolCalls[0] == &original.ToolCalls[0] || clone.ToolResponse == original.ToolResponse {
		t.Fatal("clone retained mutable tool state references")
	}
	original.ToolCalls[0].Name = "mutated"
	original.ToolResponse.Name = "mutated"
	if clone.ToolCalls[0].Name != "cluster_status" || clone.ToolResponse.Name != "cluster_status" {
		t.Fatalf("clone changed with source: %+v", clone)
	}
}

func TestCloneStreamEventCopiesNestedMessagesAndTools(t *testing.T) {
	original := StreamEvent{
		Message:  &Message{Content: "before", ToolCalls: []ToolCall{{Name: "before"}}},
		ToolCall: &ToolCall{Name: "before"},
		ToolResp: &ToolResponse{Name: "before"},
	}
	clone := CloneStreamEvent(original)

	original.Message.Content = "after"
	original.Message.ToolCalls[0].Name = "after"
	original.ToolCall.Name = "after"
	original.ToolResp.Name = "after"
	if clone.Message.Content != "before" || clone.Message.ToolCalls[0].Name != "before" ||
		clone.ToolCall.Name != "before" || clone.ToolResp.Name != "before" {
		t.Fatalf("clone changed with source: %+v", clone)
	}
}
