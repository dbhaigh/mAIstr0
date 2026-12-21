package nodeagent

import (
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/memorysync"
	"github.com/maistr0/maistr0/internal/taskmgr"
	"github.com/maistr0/maistr0/internal/testutil"
)

const memoryCyclePeers = 3

// peerMemoryHistory returns count experiences that originate on one peer.
func peerMemoryHistory(peer, count int) memory.Snapshot {
	origin := fmt.Sprintf("peer-%d", peer)
	at := time.Unix(1_700_000_000, 0).UTC()
	detail := strings.Repeat("representative synchronized memory text ", 3)
	experiences := make([]memory.Experience, count)
	for i := range experiences {
		experiences[i] = memory.Experience{
			ID: uint64(peer*count + i + 1), Origin: origin, Sequence: uint64(i + 1), Kind: "result", TaskType: "code",
			Description: detail + strconv.Itoa(i), NodeID: origin, Model: "qwen3:8b", Success: i%7 != 0,
			DurationMs: int64(i % 5_000), Tags: []string{"code", "sync"}, CreatedAt: at.Add(time.Duration(i) * time.Millisecond),
		}
	}
	return memory.Snapshot{
		Experiences: experiences, Facts: []memory.Fact{}, Performances: []memory.Performance{}, Dialogues: []memory.DialogueRecord{},
		SyncVersion: memory.SyncProtocolVersion, Watermarks: map[string]uint64{origin: uint64(count)},
	}
}

// BenchmarkPeerMemorySyncCycle measures one standalone-leader memory sync
// cycle with three peers that together hold count records. The leader starts
// empty, pulls and merges every peer's history, and pushes each peer the
// records it lacks; peers drain pushed pages without merging them. Node agents
// use the bbolt store, which, unlike the in-memory store, keeps no reference
// to the merged records, so only the bolt leader shows what the cycle itself
// holds between the pull and the push.
func BenchmarkPeerMemorySyncCycle(b *testing.B) {
	leaders := []struct {
		name string
		open func(*testing.B) memory.Store
	}{
		{"inmemory", func(*testing.B) memory.Store { return memory.NewInMemoryStore() }},
		{"bolt", func(b *testing.B) memory.Store {
			store, err := memory.Open(filepath.Join(b.TempDir(), "leader.db"), "leader")
			if err != nil {
				b.Fatal(err)
			}
			return store
		}},
	}
	for _, count := range testutil.SyncBenchmarkSizes() {
		for _, leader := range leaders {
			b.Run(testutil.SizeName(count)+"/"+leader.name, func(b *testing.B) {
				benchmarkPeerMemorySyncCycle(b, count, leader.open)
			})
		}
	}
}

func benchmarkPeerMemorySyncCycle(b *testing.B, count int, openLeader func(*testing.B) memory.Store) {
	oldLogOutput := log.Writer()
	log.SetOutput(io.Discard)
	b.Cleanup(func() { log.SetOutput(oldLogOutput) })

	const maxBytes = 64 << 20
	peers := make([]cluster.NodeStatus, memoryCyclePeers)
	stores := make(map[string]memory.Store, memoryCyclePeers)
	want := make(map[string]uint64, memoryCyclePeers)
	for i := range peers {
		id := fmt.Sprintf("peer-%d", i)
		peers[i] = cluster.NodeStatus{ID: id, Address: "http://" + id, Healthy: true}
		store := memory.NewInMemoryStore()
		history := peerMemoryHistory(i, count/memoryCyclePeers)
		if err := store.MergeSnapshotFrom(history, "fixture"); err != nil {
			b.Fatal(err)
		}
		stores[id] = store
		maps.Copy(want, history.Watermarks)
	}
	var pushed atomic.Int64
	transfer := memorysync.Transfer{MaxBytes: maxBytes}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		store := stores[r.URL.Host]
		if store == nil || r.URL.Path != "/memory/sync" {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodPost {
			n, err := io.Copy(io.Discard, r.Body)
			if err != nil {
				b.Error(err)
			}
			pushed.Add(n)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		request, _, err := memorysync.ParseSnapshotRequest(r, "memory")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if _, err := transfer.ServeSnapshotRequest(w, r, request, store, nil); err != nil {
			b.Error(err)
		}
	})
	client := &http.Client{Transport: testutil.HandlerClient{Handler: handler}}
	syncer := newSyncerComponent(
		"leader", taskmgr.NewManager(), nil, nil,
		func() *http.Client { return client },
		func() []cluster.NodeStatus { return peers },
		maxBytes, func() bool { return true },
	)
	// The leader publishes a peer's watermark only after storing all of that
	// peer's records, so watermarks verify the merge without loading it.
	cycle := func(leader memory.Store) any {
		syncer.memory = leader
		pushed.Store(0)
		syncer.syncPeerMemoryWithContext(b.Context())
		if got := leader.Watermarks(); !maps.Equal(got, want) {
			b.Fatalf("leader watermarks = %v, want %v", got, want)
		}
		if pushed.Load() == 0 || len(syncer.memoryBuffer) != 0 {
			b.Fatalf("push sent %d bytes and left %d payloads buffered", pushed.Load(), len(syncer.memoryBuffer))
		}
		return leader
	}
	run := func(measure func(memory.Store)) {
		leader := openLeader(b)
		measure(leader)
		if err := leader.Close(); err != nil {
			b.Fatal(err)
		}
	}
	run(func(leader memory.Store) { cycle(leader) })
	var usage testutil.HeapUsage
	run(func(leader memory.Store) { usage = testutil.MeasureHeap(func() any { return cycle(leader) }) })
	var latencies testutil.Latencies
	var gcs testutil.GCCount
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer()
	for range b.N {
		run(func(leader memory.Store) {
			gcs.Start()
			b.StartTimer()
			started := time.Now()
			cycle(leader)
			latencies.Record(time.Since(started))
			b.StopTimer()
			gcs.Stop()
		})
	}
	gcs.Report(b)
	usage.Report(b)
	latencies.Report(b, 1)
	b.ReportMetric(float64(pushed.Load()), "pushed-bytes/op")
	b.ReportMetric(float64(memoryCyclePeers*(count/memoryCyclePeers))*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}
