package taskmgr

import (
	"encoding/json"
	"testing"
	"time"
)

// The fuzz seeds below mirror the task sync payload surface: the JSON
// task-list bodies that arrive over the wire and are merged into the local
// store. Seeds use realistic task shapes drawn from contract fixtures.

func fuzzSeedTask() *Task {
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	return &Task{
		ID:          "task-seed",
		Origin:      "origin-a",
		Sequence:    7,
		Description: "seed task",
		Status:      StatusPending,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
}

func FuzzTaskSyncPayloadRoundTrip(f *testing.F) {
	task := fuzzSeedTask()
	body, err := json.Marshal([]*Task{task})
	if err != nil {
		f.Fatalf("marshal seed task: %v", err)
	}
	f.Add(body)
	f.Add([]byte(`[]`))
	f.Add([]byte(`null`))
	f.Add([]byte(`not json`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		var tasks []*Task
		if err := json.Unmarshal(raw, &tasks); err != nil {
			// Malformed input must only produce an error, never a panic.
			return
		}
		// A decoded task list must survive re-encoding; a lossy round trip
		// would corrupt the wire format used by peer sync.
		remarshalled, err := json.Marshal(tasks)
		if err != nil {
			t.Fatalf("marshal decoded tasks: %v", err)
		}
		var round []*Task
		if err := json.Unmarshal(remarshalled, &round); err != nil {
			t.Fatalf("unmarshal re-marshalled tasks: %v", err)
		}
		if len(round) != len(tasks) {
			t.Fatalf("round trip changed task count: %d vs %d", len(round), len(tasks))
		}
		for i := range tasks {
			if tasks[i] == nil {
				continue
			}
			if round[i] == nil || round[i].ID != tasks[i].ID {
				t.Fatalf("round trip changed task %d identity", i)
			}
		}
	})
}
