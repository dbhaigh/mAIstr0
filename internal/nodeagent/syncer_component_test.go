package nodeagent

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/memorysync"
)

// A legacy peer ignores watermarks, so the leader must remove the records it
// pulled from that peer before pushing; an incremental peer is filtered by
// the watermarks it reported. Either way the peer receives only the record
// it lacks.
func TestPeerMemorySyncPushesOnlyRecordsThePeerLacks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int
	}{{"legacy", 0}, {"incremental", memory.SyncProtocolVersion}} {
		t.Run(tc.name, func(t *testing.T) {
			peerStore := memory.NewInMemoryStore()
			if err := peerStore.MergeSnapshotFrom(memory.Snapshot{Facts: []memory.Fact{
				{Key: "peer-1", Scope: "cluster", Value: "a", Origin: "peer", Sequence: 1},
				{Key: "peer-2", Scope: "cluster", Value: "b", Origin: "peer", Sequence: 2},
			}, SyncVersion: memory.SyncProtocolVersion, Watermarks: map[string]uint64{"peer": 2}}, "fixture"); err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			var pushed []memory.Fact
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					var snapshot memory.Snapshot
					if err := json.NewDecoder(r.Body).Decode(&snapshot); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					mu.Lock()
					pushed = append(pushed, snapshot.Facts...)
					mu.Unlock()
					w.WriteHeader(http.StatusNoContent)
					return
				}
				if tc.version == 0 {
					snapshot := peerStore.Snapshot()
					snapshot.SyncVersion, snapshot.Watermarks = 0, nil
					writeJSON(w, http.StatusOK, snapshot)
					return
				}
				request, _, err := memorysync.ParseSnapshotRequest(r, "memory")
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if _, err := (memorysync.Transfer{MaxBytes: 1 << 20}).ServeSnapshotRequest(w, r, request, peerStore, nil); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()

			leader := memory.NewInMemoryStore()
			if _, err := leader.PutFact(memory.Fact{Key: "leader-note", Value: "from leader"}); err != nil {
				t.Fatal(err)
			}
			syncer := newSyncerComponent(
				"leader", nil, leader, nil,
				server.Client,
				func() []cluster.NodeStatus {
					return []cluster.NodeStatus{{ID: "peer", Address: server.URL, Healthy: true}}
				},
				0,
				func() bool { return true },
			)
			syncer.syncPeerMemory()

			if got := len(leader.Snapshot().Facts); got != 3 {
				t.Fatalf("leader holds %d facts after pull, want 3", got)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(pushed) != 1 || pushed[0].Key != "leader-note" {
				t.Fatalf("pushed %+v, want only the leader's fact", pushed)
			}
		})
	}
}

func TestFlushToClusterBatchesAndDeduplicatesPendingMemory(t *testing.T) {
	var mu sync.Mutex
	requests := 0
	var received memory.Snapshot
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer closeutil.Discard(r.Body)
		var snapshot memory.Snapshot
		if err := json.NewDecoder(r.Body).Decode(&snapshot); err != nil {
			t.Errorf("decode memory batch: %v", err)
			http.Error(w, "invalid snapshot", http.StatusBadRequest)
			return
		}
		mu.Lock()
		requests++
		received = snapshot
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	syncer := newSyncerComponent(
		"leader",
		nil,
		memory.NewInMemoryStore(),
		nil,
		func() *http.Client {
			return server.Client()
		},
		func() []cluster.NodeStatus {
			return []cluster.NodeStatus{{ID: "peer", Address: server.URL, Healthy: true}}
		},
		0,
		nil,
	)

	if err := syncer.FlushToCluster(); err != nil {
		t.Fatalf("flush empty buffer: %v", err)
	}
	mu.Lock()
	if requests != 0 {
		t.Fatalf("empty flush sent %d requests, want none", requests)
	}
	mu.Unlock()

	first := memory.Snapshot{Facts: []memory.Fact{{
		Key: "shared", Scope: "cluster", Value: "same", Origin: "node-a", Sequence: 1,
	}}}
	second := memory.Snapshot{Facts: []memory.Fact{
		{Key: "shared", Scope: "cluster", Value: "same", Origin: "node-a", Sequence: 1},
		{Key: "other", Scope: "cluster", Value: "new", Origin: "node-b", Sequence: 1},
	}}
	var writers sync.WaitGroup
	for range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			if err := syncer.bufferMemorySnapshot(first); err != nil {
				t.Error(err)
			}
		}()
	}
	if err := syncer.bufferMemorySnapshot(second); err != nil {
		t.Fatal(err)
	}
	writers.Wait()

	if err := syncer.FlushToCluster(); err != nil {
		t.Fatalf("flush buffered memory: %v", err)
	}
	mu.Lock()
	if requests != 1 {
		t.Fatalf("batch sent %d requests, want one", requests)
	}
	if len(received.Facts) != 2 {
		t.Fatalf("batch contained %d facts, want two unique records", len(received.Facts))
	}
	mu.Unlock()

	if err := syncer.FlushToCluster(); err != nil {
		t.Fatalf("flush after successful batch: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests != 1 {
		t.Fatalf("empty follow-up flush sent another request; total %d", requests)
	}
}

func TestFlushToClusterDeduplicatesUpdatesQueuedDuringSend(t *testing.T) {
	requestStarted := make(chan memory.Snapshot, 2)
	releaseFirst := make(chan struct{})
	var requestCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer closeutil.Discard(r.Body)
		var snapshot memory.Snapshot
		if err := json.NewDecoder(r.Body).Decode(&snapshot); err != nil {
			t.Errorf("decode memory batch: %v", err)
			http.Error(w, "invalid snapshot", http.StatusBadRequest)
			return
		}
		requestStarted <- snapshot
		if requestCount.Add(1) == 1 {
			<-releaseFirst
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	syncer := newSyncerComponent(
		"leader",
		nil,
		memory.NewInMemoryStore(),
		nil,
		func() *http.Client {
			return server.Client()
		},
		func() []cluster.NodeStatus {
			return []cluster.NodeStatus{{ID: "peer", Address: server.URL, Healthy: true}}
		},
		0,
		nil,
	)
	first := memory.Snapshot{Facts: []memory.Fact{{
		Key: "shared", Scope: "cluster", Value: "same", Origin: "node-a", Sequence: 1,
	}}}
	if err := syncer.bufferMemorySnapshot(first); err != nil {
		t.Fatal(err)
	}

	firstFlush := make(chan error, 1)
	go func() {
		firstFlush <- syncer.FlushToCluster()
	}()
	initialBatch := <-requestStarted
	if len(initialBatch.Facts) != 1 {
		t.Fatalf("first batch facts = %d, want 1", len(initialBatch.Facts))
	}

	if err := syncer.bufferMemorySnapshot(memory.Snapshot{Facts: []memory.Fact{
		first.Facts[0],
		{Key: "new", Scope: "cluster", Value: "next", Origin: "node-b", Sequence: 1},
	}}); err != nil {
		t.Fatal(err)
	}
	close(releaseFirst)
	if err := <-firstFlush; err != nil {
		t.Fatalf("first flush: %v", err)
	}

	if err := syncer.FlushToCluster(); err != nil {
		t.Fatalf("flush update queued during send: %v", err)
	}
	nextBatch := <-requestStarted
	if len(nextBatch.Facts) != 1 || nextBatch.Facts[0].Key != "new" {
		t.Fatalf("follow-up batch = %+v, want only the newly queued record", nextBatch.Facts)
	}
}
