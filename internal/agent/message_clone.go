package agent

// CopySessionShallow copies the message slice and creates writable memory.
// Only use it where nested tool state is immutable or separately cloned.
func CopySessionShallow(session *Session) *Session {
	cloned := copySessionFields(session)
	if cloned.Memory == nil {
		cloned.Memory = make(map[string]string)
	}
	return &cloned
}

func copySessionFields(session *Session) Session {
	cloned := *session
	cloned.Messages = append([]Message(nil), session.Messages...)
	if session.Memory != nil {
		cloned.Memory = make(map[string]string, len(session.Memory))
		for key, value := range session.Memory {
			cloned.Memory[key] = value
		}
	}
	return cloned
}

// CloneSession copies nested tool state and preserves absent session memory.
func CloneSession(session *Session) *Session {
	if session == nil {
		return nil
	}
	cloned := copySessionFields(session)
	for index := range cloned.Messages {
		cloned.Messages[index] = CloneMessage(cloned.Messages[index])
	}
	return &cloned
}

// CloneMessage copies the message and its nested tool-call and response structs.
func CloneMessage(message Message) Message {
	if message.ToolCalls != nil {
		toolCalls := make([]ToolCall, len(message.ToolCalls))
		copy(toolCalls, message.ToolCalls)
		message.ToolCalls = toolCalls
	}
	if message.ToolResponse != nil {
		response := *message.ToolResponse
		message.ToolResponse = &response
	}
	return message
}

// CloneStreamEvent copies the event and its nested message and tool structs.
func CloneStreamEvent(event StreamEvent) StreamEvent {
	if event.Message != nil {
		message := CloneMessage(*event.Message)
		event.Message = &message
	}
	if event.ToolCall != nil {
		call := *event.ToolCall
		event.ToolCall = &call
	}
	if event.ToolResp != nil {
		response := *event.ToolResp
		event.ToolResp = &response
	}
	return event
}
