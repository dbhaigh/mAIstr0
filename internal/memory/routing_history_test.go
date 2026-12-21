package memory

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestThroughputSnapshotIsIndependentOfLaterDispatches(t *testing.T) {
	kv, err := Open(filepath.Join(t.TempDir(), "history.db"), "owner")
	if err != nil {
		t.Fatal(err)
	}
	for _, store := range []Store{kv, NewInMemoryStore()} {
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		record := func(ms int64) {
			t.Helper()
			if _, err := store.Record(Experience{
				NodeID: "node", Model: "Test", TaskType: "code", Output: "abcd", Success: true, DurationMs: ms,
			}); err != nil {
				t.Fatal(err)
			}
		}
		record(100)
		history := store.(interface {
			ThroughputSnapshot() func(string, string, string) float64
			TokensPerSecond(string, string, string) float64
		})
		old := history.ThroughputSnapshot()
		record(50)
		if old("node", "test", "CODE") != 10 || old("other", "test", "code") != 0 ||
			history.TokensPerSecond("node", "test", "code") != 15 ||
			history.ThroughputSnapshot()("node", "test", "code") != 15 {
			t.Fatalf("%T: history window or median changed", store)
		}
	}
}

func TestRoutingHistoryExposesMeasuredThroughputAndP95(t *testing.T) {
	store := NewInMemoryStore()
	history, ok := store.(interface {
		TokensPerSecond(nodeID, model, taskType string) float64
		P95Duration(model, taskType string) time.Duration
	})
	if !ok {
		t.Fatal("memory store does not expose routing history estimates")
	}
	for _, duration := range []int64{10, 20, 30, 40, 50} {
		_, err := store.Record(Experience{
			Kind: "subtask", NodeID: "node-a", Model: "model-a", TaskType: "code",
			Output: strings.Repeat("x", 128), Success: true, DurationMs: duration,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := store.Record(Experience{
		Kind: "subtask", NodeID: "node-a", Model: "model-a", TaskType: "code",
		Output: strings.Repeat("x", 128), Success: false, DurationMs: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	if got := history.TokensPerSecond("node-a", "model-a", "code"); got < 1066 || got > 1067 {
		t.Fatalf("median tokens per second = %v, want approximately 1066.67", got)
	}
	if got := history.P95Duration("model-a", "code"); got != 50*time.Millisecond {
		t.Fatalf("p95 duration = %s, want 50ms", got)
	}
	if got := history.P95Duration("model-a", "math"); got != 0 {
		t.Fatalf("p95 without matching samples = %s, want zero", got)
	}
}

func TestRoutingHistoryRequiresEnoughSamplesForP95(t *testing.T) {
	store := NewInMemoryStore()
	history, ok := store.(interface {
		P95Duration(model, taskType string) time.Duration
	})
	if !ok {
		t.Fatal("memory store does not expose routing history estimates")
	}
	for i := int64(1); i <= minimumP95Samples-1; i++ {
		_, err := store.Record(Experience{
			Kind: "subtask", Model: "model-a", TaskType: "general",
			Success: true, DurationMs: i,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := history.P95Duration("model-a", "general"); got != 0 {
		t.Fatalf("p95 with insufficient samples = %s, want zero", got)
	}
}
