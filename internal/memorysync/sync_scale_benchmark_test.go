package memorysync

import (
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/testutil"
)

var scaleOrigins = [...]string{"node-a", "node-b", "node-c", "node-d"}

// scaleSnapshot spreads records over four origins with a 60/20/10/10 mix of
// experiences, facts, dialogues and performance records, so that pages cross
// origin and kind boundaries as they do in a cluster.
func scaleSnapshot(count int) memory.Snapshot {
	s := emptySnapshot()
	s.SyncVersion = memory.SyncProtocolVersion
	s.Watermarks = make(map[string]uint64, len(scaleOrigins))
	at := time.Unix(1_700_000_000, 0).UTC()
	detail := strings.Repeat("representative synchronized memory text ", 3)
	for i := range count {
		origin := scaleOrigins[i%len(scaleOrigins)]
		sequence := uint64(i/len(scaleOrigins) + 1)
		s.Watermarks[origin] = sequence
		id := strconv.Itoa(i)
		created := at.Add(time.Duration(i) * time.Millisecond)
		switch kind := (i / len(scaleOrigins)) % 10; {
		case kind < 6:
			s.Experiences = append(s.Experiences, memory.Experience{
				ID: uint64(i + 1), Origin: origin, Sequence: sequence, Kind: "result", TaskType: "code",
				Description: detail + id, NodeID: origin, Model: "qwen3:8b", Success: i%7 != 0,
				DurationMs: int64(i % 5_000), Tags: []string{"code", "sync"}, CreatedAt: created,
			})
		case kind < 8:
			s.Facts = append(s.Facts, memory.Fact{
				Key: "fact-" + id, Origin: origin, Sequence: sequence, Value: detail + id,
				Scope: "cluster", Source: origin, Hits: i % 9, CreatedAt: created, UpdatedAt: created,
			})
		case kind == 8:
			s.Performances = append(s.Performances, memory.Performance{
				NodeID: "node-" + id, Origin: origin, Sequence: sequence, Model: "qwen3:8b", TaskType: "code",
				Attempts: 10, Successes: 9, Failures: 1, TotalDuration: 12_000, AvgDurationMs: 1_200,
				SuccessRate: 0.9, RatingSum: 8.5, LastUsed: created,
			})
		default:
			s.Dialogues = append(s.Dialogues, memory.DialogueRecord{
				ID: "dialogue-" + id, Origin: origin, Sequence: sequence, Participants: []string{origin, "user"},
				Topic: "sync", CreatedAt: created, UpdatedAt: created,
				Turns: []memory.Turn{
					{Speaker: "user", Content: detail, At: created},
					{Speaker: origin, NodeID: origin, Model: "qwen3:8b", Content: detail + id, DurationMs: 900, At: created},
				},
			})
		}
	}
	return s
}

// memoryScaleFixture is one bbolt-backed peer holding count records. The
// store is built once per benchmark run and shared by the stage benchmarks.
type memoryScaleFixture struct {
	count int
	store memory.Store
}

// newMemoryScaleFixture builds the store under the parent benchmark so that
// every stage reuses it; errors are reported by the stage that needed it.
func newMemoryScaleFixture(parent *testing.B, count int) func() (*memoryScaleFixture, error) {
	return sync.OnceValues(func() (*memoryScaleFixture, error) {
		store, err := memory.Open(filepath.Join(parent.TempDir(), "source.db"), "source")
		if err != nil {
			return nil, err
		}
		parent.Cleanup(func() { _ = store.Close() })
		if err := store.MergeSnapshotFrom(scaleSnapshot(count), "fixture"); err != nil {
			return nil, err
		}
		return &memoryScaleFixture{count: count, store: store}, nil
	})
}

func (f *memoryScaleFixture) handler(b *testing.B, transfer Transfer, latencies *testutil.Latencies) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		request, _, err := ParseSnapshotRequest(r, "memory")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if _, err := transfer.ServeSnapshotRequest(w, r, request, f.store, nil); err != nil {
			b.Error(err)
		}
		if latencies != nil {
			latencies.Record(time.Since(started))
		}
	})
}

var memoryPageSizes = []struct {
	name  string
	bytes int64
}{{"64MiB", 64 << 20}, {"1MiB", 1 << 20}}

func BenchmarkMemorySyncNetwork(b *testing.B) {
	transfer := Transfer{MaxBytes: 64 << 20}
	for _, count := range testutil.SyncBenchmarkSizes() {
		b.Run(testutil.SizeName(count), func(b *testing.B) {
			fixture, err := newMemoryScaleFixture(b, count)()
			if err != nil {
				b.Fatal(err)
			}
			testutil.BenchmarkSyncNetwork(b, count, fixture.handler(b, transfer, nil), memory.SyncPageCursorHeader,
				func(b *testing.B, client *http.Client, base string) any {
					snapshot, _, status, err := transfer.Fetch(b.Context(), client, base+"/memory/sync", nil)
					if err != nil || status != http.StatusOK || RecordCount(snapshot) != count {
						b.Fatalf("status=%d records=%d want=%d err=%v", status, RecordCount(snapshot), count, err)
					}
					return snapshot
				})
		})
	}
}

// BenchmarkMemorySyncScale measures a complete production memory pull from a
// bbolt-backed peer at increasing history sizes. serve is the peer's work for
// every page request (per-request latency percentiles); pull adds the
// receiver's decoding and accumulation; merge applies the pulled snapshot to
// an empty bbolt store.
func BenchmarkMemorySyncScale(b *testing.B) {
	for _, count := range testutil.SyncBenchmarkSizes() {
		load := newMemoryScaleFixture(b, count)
		fixture := func(b *testing.B) *memoryScaleFixture {
			loaded, err := load()
			if err != nil {
				b.Fatal(err)
			}
			return loaded
		}
		for _, page := range memoryPageSizes {
			b.Run(testutil.SizeName(count)+"/serve/"+page.name, func(b *testing.B) {
				benchmarkMemoryServe(b, fixture(b), Transfer{MaxBytes: page.bytes})
			})
			b.Run(testutil.SizeName(count)+"/pull/"+page.name, func(b *testing.B) {
				benchmarkMemoryPull(b, fixture(b), Transfer{MaxBytes: page.bytes})
			})
		}
		b.Run(testutil.SizeName(count)+"/merge", func(b *testing.B) {
			benchmarkMemoryMerge(b, fixture(b))
		})
	}
}

func benchmarkMemoryServe(b *testing.B, fixture *memoryScaleFixture, transfer Transfer) {
	var latencies testutil.Latencies
	client := testutil.HandlerClient{Handler: fixture.handler(b, transfer, &latencies)}
	// The receiver's work is excluded by draining raw bodies without decoding.
	serve := func() any {
		var cursor, upper map[string]uint64
		pages, wire := 0, 0
		for {
			request, err := http.NewRequestWithContext(b.Context(), http.MethodGet, "http://peer/memory/sync", nil)
			if err != nil {
				b.Fatal(err)
			}
			if err := memory.SetSyncRequestHeaders(request, nil); err != nil {
				b.Fatal(err)
			}
			memory.SetSyncCompressionRequestHeader(request)
			if cursor != nil {
				if err := memory.SetSyncPageRequestHeaders(request, cursor, upper); err != nil {
					b.Fatal(err)
				}
			}
			response, err := client.Do(request)
			if err != nil {
				b.Fatal(err)
			}
			if response.StatusCode != http.StatusOK {
				b.Fatalf("status = %d", response.StatusCode)
			}
			_, watermarks, err := memory.ReadSyncResponseHeaders(response)
			if err != nil {
				b.Fatal(err)
			}
			next, more, err := memory.ReadSyncPageResponseHeader(response)
			if err != nil {
				b.Fatal(err)
			}
			wire += int(response.ContentLength)
			_ = response.Body.Close()
			pages++
			if !more {
				return [2]int{pages, wire}
			}
			if upper == nil {
				upper = watermarks
			}
			cursor = next
		}
	}
	reference := serve().([2]int)
	usage := testutil.MeasureHeap(serve)
	latencies = testutil.Latencies{}
	var gcs testutil.GCCount
	gcs.Start()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		serve()
	}
	b.StopTimer()
	gcs.Report(b)
	usage.Report(b)
	latencies.Report(b, reference[0])
	b.ReportMetric(float64(reference[0]), "pages/op")
	b.ReportMetric(float64(reference[1]), "wire-bytes/op")
	b.ReportMetric(float64(fixture.count)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}

func benchmarkMemoryPull(b *testing.B, fixture *memoryScaleFixture, transfer Transfer) {
	client := testutil.HandlerClient{Handler: fixture.handler(b, transfer, nil)}
	var latencies testutil.Latencies
	pull := func() any {
		started := time.Now()
		snapshot, _, status, err := transfer.Fetch(b.Context(), client, "http://peer/memory/sync", nil)
		if err != nil {
			b.Fatal(err)
		}
		latencies.Record(time.Since(started))
		if status != http.StatusOK || RecordCount(snapshot) != fixture.count {
			b.Fatalf("status=%d records=%d, want %d", status, RecordCount(snapshot), fixture.count)
		}
		return snapshot
	}
	pull()
	usage := testutil.MeasureHeap(pull)
	latencies = testutil.Latencies{}
	var gcs testutil.GCCount
	gcs.Start()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		pull()
	}
	b.StopTimer()
	gcs.Report(b)
	usage.Report(b)
	latencies.Report(b, 1)
	b.ReportMetric(float64(fixture.count)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}

func benchmarkMemoryMerge(b *testing.B, fixture *memoryScaleFixture) {
	transfer := Transfer{MaxBytes: 64 << 20}
	snapshot, _, _, err := transfer.Fetch(b.Context(), testutil.HandlerClient{Handler: fixture.handler(b, transfer, nil)},
		"http://peer/memory/sync", nil)
	if err != nil {
		b.Fatal(err)
	}
	dir := b.TempDir()
	var opened int
	open := func() (memory.Store, string) {
		opened++
		path := filepath.Join(dir, "merge-"+strconv.Itoa(opened)+".db")
		store, err := memory.Open(path, "receiver")
		if err != nil {
			b.Fatal(err)
		}
		return store, path
	}
	finish := func(store memory.Store, path string) {
		if got := store.Watermarks(); len(got) < len(scaleOrigins) {
			b.Fatalf("merged watermarks = %v", got)
		}
		if err := store.Close(); err != nil {
			b.Fatal(err)
		}
		if err := os.Remove(path); err != nil {
			b.Fatal(err)
		}
	}
	var latencies testutil.Latencies
	merge := func(store memory.Store) {
		started := time.Now()
		if err := store.MergeSnapshotFrom(snapshot, "peer"); err != nil {
			b.Fatal(err)
		}
		latencies.Record(time.Since(started))
	}
	measured, path := open()
	usage := testutil.MeasureHeap(func() any { merge(measured); return nil })
	finish(measured, path)
	latencies = testutil.Latencies{}
	var gcs testutil.GCCount
	gcs.Start()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		gcs.Stop()
		store, path := open()
		gcs.Start()
		b.StartTimer()
		merge(store)
		b.StopTimer()
		gcs.Stop()
		finish(store, path)
		gcs.Start()
		b.StartTimer()
	}
	b.StopTimer()
	gcs.Report(b)
	usage.Report(b)
	latencies.Report(b, 1)
	b.ReportMetric(float64(fixture.count)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}
