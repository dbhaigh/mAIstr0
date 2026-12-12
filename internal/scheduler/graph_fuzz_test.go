package scheduler

import (
	"encoding/json"
	"testing"
)

func FuzzTaskGraphUnmarshal(f *testing.F) {
	f.Add([]byte(`{"nodes":{"a":{"id":"a","task_type":"general"}},"edges":[]}`))
	f.Add([]byte(`{"subtasks":[{"id":"a","task_type":"general"}]}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`null`))
	f.Add([]byte(`not json`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		var graph TaskGraph
		if err := json.Unmarshal(raw, &graph); err != nil {
			return
		}
		// A decoded graph must always marshal back without error; the decoder
		// accepts both the standard nodes/edges format and the flat subtask
		// format, so this checks the union of both shapes never produces an
		// unencodable value, and that a re-decode of the marshalled graph is
		// stable.
		remarshalled, err := json.Marshal(&graph)
		if err != nil {
			t.Fatalf("marshal decoded graph: %v", err)
		}
		var round TaskGraph
		if err := json.Unmarshal(remarshalled, &round); err != nil {
			t.Fatalf("unmarshal re-marshalled graph: %v", err)
		}
		if len(round.Nodes) != len(graph.Nodes) {
			t.Fatalf("round trip changed node count: %d vs %d", len(round.Nodes), len(graph.Nodes))
		}
	})
}
