package deepseek

import "github.com/maistr0/maistr0/internal/agent"

// toAgentSession and toSessionSnapshot convert between the harness's locked
// Session and the framework's agent.Session. Messages and stream events are
// already agent types, so they are cloned with agent.CloneMessage and
// agent.CloneStreamEvent rather than converted.
func toAgentSession(session *Session) *agent.Session {
	if session == nil {
		return nil
	}
	source := session.Snapshot()
	out := &agent.Session{
		ID: source.ID, Title: source.Title, CreatedAt: source.CreatedAt, UpdatedAt: source.UpdatedAt,
		Config: source.Config, Active: source.Active,
		Memory:   make(map[string]string, len(source.Memory)),
		Messages: make([]agent.Message, 0, len(source.Messages)),
	}
	for key, value := range source.Memory {
		out.Memory[key] = value
	}
	for _, message := range source.Messages {
		out.Messages = append(out.Messages, agent.CloneMessage(message))
	}
	return out
}

func toSessionSnapshot(session *agent.Session) SessionSnapshot {
	if session == nil {
		return SessionSnapshot{}
	}
	out := SessionSnapshot{
		ID: session.ID, Title: session.Title, CreatedAt: session.CreatedAt, UpdatedAt: session.UpdatedAt,
		Config: session.Config, Active: false,
		Memory:   make(map[string]string, len(session.Memory)),
		Messages: make([]Message, 0, len(session.Messages)),
	}
	for key, value := range session.Memory {
		out.Memory[key] = value
	}
	for _, message := range session.Messages {
		out.Messages = append(out.Messages, agent.CloneMessage(message))
	}
	return out
}
