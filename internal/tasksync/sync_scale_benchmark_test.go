package tasksync

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/taskmgr"
	"github.com/maistr0/maistr0/internal/testutil"
)

var scaleOrigins = [...]string{"task:node-a", "task:node-b", "task:node-c", "task:node-d"}

// scaleTasks builds completed task history spread over four origins. Each
// task has two completed subtasks with one dispatch attempt each, which is
// the common shape of a decomposed request.
func scaleTasks(count int) []*taskmgr.Task {
	at := time.Unix(1_700_000_000, 0).UTC()
	detail := strings.Repeat("representative synchronized task text ", 3)
	tasks := make([]*taskmgr.Task, count)
	for i := range tasks {
		origin := scaleOrigins[i%len(scaleOrigins)]
		node := strings.TrimPrefix(origin, "task:")
		id := "task-" + strconv.FormatInt(int64(i+1), 36)
		created := at.Add(time.Duration(i) * time.Millisecond)
		finished := created.Add(2 * time.Second)
		subtasks := make([]taskmgr.SubtaskResult, 2)
		for j := range subtasks {
			subtaskID := "s" + strconv.Itoa(j+1)
			subtasks[j] = taskmgr.SubtaskResult{
				Assignment: scheduler.Assignment{
					Subtask: scheduler.Subtask{ID: subtaskID, Description: detail, TaskType: "code", Tags: []string{"code"}},
					NodeID:  node, Address: "https://" + node + ":7443", Model: "qwen3:8b", Score: 0.82,
				},
				Status: taskmgr.StatusCompleted,
				Output: detail + id,
				Attempts: []taskmgr.DispatchAttempt{{
					ID: id + "-" + subtaskID + "-1", RequestID: taskmgr.DispatchRequestID(id, subtaskID),
					Number: 1, NodeID: node, Model: "qwen3:8b", Status: taskmgr.DispatchAttemptSucceeded,
					StartedAt: created, FinishedAt: &finished, DurationMs: 2_000,
				}},
			}
		}
		tasks[i] = &taskmgr.Task{
			ID: id, Origin: origin, Sequence: uint64(i/len(scaleOrigins) + 1),
			Description: detail + id, Status: taskmgr.StatusCompleted, Subtasks: subtasks,
			Result: detail + id, CreatedAt: created, UpdatedAt: finished,
		}
	}
	return tasks
}

// taskScaleFixture is one peer's task history, built once per benchmark run.
type taskScaleFixture struct {
	count  int
	tasks  []*taskmgr.Task
	source *taskmgr.Manager
}

func newTaskScaleFixture(count int) func() (*taskScaleFixture, error) {
	return sync.OnceValues(func() (*taskScaleFixture, error) {
		source := taskmgr.NewManager()
		tasks := scaleTasks(count)
		if err := source.MergeFromReplicaFrom(tasks, "task:fixture"); err != nil {
			return nil, err
		}
		return &taskScaleFixture{count: count, tasks: tasks, source: source}, nil
	})
}

func (f *taskScaleFixture) handler(b *testing.B, transfer Transfer, latencies *testutil.Latencies) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		request, err := ParseSnapshotRequest(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := transfer.ServeSnapshotRequest(w, r, request, f.source, nil); err != nil {
			b.Error(err)
		}
		if latencies != nil {
			latencies.Record(time.Since(started))
		}
	})
}

var taskPageSizes = []struct {
	name  string
	bytes int64
}{{"64MiB", 64 << 20}, {"1MiB", 1 << 20}}

func BenchmarkTaskSyncNetwork(b *testing.B) {
	transfer := Transfer{MaxBytes: 64 << 20}
	for _, count := range testutil.SyncBenchmarkSizes() {
		b.Run(testutil.SizeName(count), func(b *testing.B) {
			fixture, err := newTaskScaleFixture(count)()
			if err != nil {
				b.Fatal(err)
			}
			testutil.BenchmarkSyncNetwork(b, count, fixture.handler(b, transfer, nil), memory.SyncPageCursorHeader,
				func(b *testing.B, client *http.Client, base string) any {
					tasks, _, err := transfer.Fetch(b.Context(), client, base+"/tasks", nil)
					if err != nil || len(tasks) != count {
						b.Fatalf("tasks=%d want=%d err=%v", len(tasks), count, err)
					}
					return tasks
				})
		})
	}
}

// BenchmarkTaskSyncScale measures task-history synchronization at increasing
// history sizes. serve is the peer's work for every page request (per-request
// latency percentiles); pull adds the receiver's decoding and accumulation;
// push splits, encodes and sends the history; merge-cold applies a pull to an
// empty bbolt-backed manager; merge-warm repeats a pull the receiver already
// holds, in replica-merge and coordinator-replace modes.
func BenchmarkTaskSyncScale(b *testing.B) {
	for _, count := range testutil.SyncBenchmarkSizes() {
		load := newTaskScaleFixture(count)
		fixture := func(b *testing.B) *taskScaleFixture {
			loaded, err := load()
			if err != nil {
				b.Fatal(err)
			}
			return loaded
		}
		name := testutil.SizeName(count)
		for _, page := range taskPageSizes {
			b.Run(name+"/serve/"+page.name, func(b *testing.B) {
				benchmarkTaskServe(b, fixture(b), Transfer{MaxBytes: page.bytes})
			})
			b.Run(name+"/pull/"+page.name, func(b *testing.B) {
				benchmarkTaskPull(b, fixture(b), Transfer{MaxBytes: page.bytes})
			})
			b.Run(name+"/push/"+page.name, func(b *testing.B) {
				benchmarkTaskPush(b, fixture(b), Transfer{MaxBytes: page.bytes})
			})
		}
		b.Run(name+"/merge-cold", func(b *testing.B) {
			benchmarkTaskMergeCold(b, fixture(b))
		})
		b.Run(name+"/merge-warm/replica", func(b *testing.B) {
			benchmarkTaskMergeWarm(b, fixture(b), (*taskmgr.Manager).MergeFromReplicaFrom)
		})
		b.Run(name+"/merge-warm/replace", func(b *testing.B) {
			benchmarkTaskMergeWarm(b, fixture(b), (*taskmgr.Manager).ReplaceFromSyncFrom)
		})
	}
}

func benchmarkTaskServe(b *testing.B, fixture *taskScaleFixture, transfer Transfer) {
	var latencies testutil.Latencies
	client := testutil.HandlerClient{Handler: fixture.handler(b, transfer, &latencies)}
	// The receiver's work is excluded by draining raw bodies without decoding.
	serve := func() any {
		var cursor, upper map[string]uint64
		pages, wire := 0, 0
		for {
			request, err := http.NewRequestWithContext(b.Context(), http.MethodGet, "http://peer/tasks", nil)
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

func benchmarkTaskPull(b *testing.B, fixture *taskScaleFixture, transfer Transfer) {
	client := testutil.HandlerClient{Handler: fixture.handler(b, transfer, nil)}
	var latencies testutil.Latencies
	pull := func() any {
		started := time.Now()
		tasks, _, err := transfer.Fetch(b.Context(), client, "http://peer/tasks", nil)
		if err != nil {
			b.Fatal(err)
		}
		latencies.Record(time.Since(started))
		if len(tasks) != fixture.count {
			b.Fatalf("pulled %d tasks, want %d", len(tasks), fixture.count)
		}
		return tasks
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

// drainClient accepts pushed pages after reading them, like a fast peer.
type drainClient struct{ pages, bytes int }

func (c *drainClient) Do(request *http.Request) (*http.Response, error) {
	n, err := io.Copy(io.Discard, request.Body)
	if err != nil {
		return nil, err
	}
	c.pages++
	c.bytes += int(n)
	return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
}

func benchmarkTaskPush(b *testing.B, fixture *taskScaleFixture, transfer Transfer) {
	client := &drainClient{}
	watermarks := taskmgr.SnapshotWatermarks(fixture.tasks)
	var latencies testutil.Latencies
	push := func() any {
		started := time.Now()
		if err := transfer.Dispatch(b.Context(), client, "http://peer/tasks/replica", fixture.tasks,
			watermarks, memory.SyncProtocolVersion); err != nil {
			b.Fatal(err)
		}
		latencies.Record(time.Since(started))
		return nil
	}
	push()
	pages, wire := client.pages, client.bytes
	usage := testutil.MeasureHeap(push)
	latencies = testutil.Latencies{}
	var gcs testutil.GCCount
	gcs.Start()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		push()
	}
	b.StopTimer()
	gcs.Report(b)
	usage.Report(b)
	latencies.Report(b, 1)
	b.ReportMetric(float64(pages), "pages/op")
	b.ReportMetric(float64(wire), "wire-bytes/op")
	b.ReportMetric(float64(fixture.count)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}

func pulledTasks(b *testing.B, fixture *taskScaleFixture) []*taskmgr.Task {
	b.Helper()
	transfer := Transfer{MaxBytes: 64 << 20}
	tasks, _, err := transfer.Fetch(b.Context(), testutil.HandlerClient{Handler: fixture.handler(b, transfer, nil)},
		"http://peer/tasks", nil)
	if err != nil {
		b.Fatal(err)
	}
	return tasks
}

func benchmarkTaskMergeCold(b *testing.B, fixture *taskScaleFixture) {
	dir := b.TempDir()
	var opened int
	var latencies testutil.Latencies
	// Each merge consumes a freshly decoded pull into a new store, as a
	// receiver joining the cluster would.
	prepare := func() (*taskmgr.Manager, []*taskmgr.Task, string) {
		opened++
		path := filepath.Join(dir, "merge-"+strconv.Itoa(opened)+".db")
		manager, err := taskmgr.OpenManagerWithOrigin(path, nil, "task:receiver")
		if err != nil {
			b.Fatal(err)
		}
		return manager, pulledTasks(b, fixture), path
	}
	merge := func(manager *taskmgr.Manager, tasks []*taskmgr.Task) {
		started := time.Now()
		if err := manager.MergeFromReplicaFrom(tasks, "task:peer"); err != nil {
			b.Fatal(err)
		}
		latencies.Record(time.Since(started))
	}
	finish := func(manager *taskmgr.Manager, path string) {
		if got := len(manager.All()); got != fixture.count {
			b.Fatalf("merged %d tasks, want %d", got, fixture.count)
		}
		if err := manager.Close(); err != nil {
			b.Fatal(err)
		}
		if err := os.Remove(path); err != nil {
			b.Fatal(err)
		}
	}
	manager, tasks, path := prepare()
	usage := testutil.MeasureHeap(func() any { merge(manager, tasks); return nil })
	finish(manager, path)
	latencies = testutil.Latencies{}
	var gcs testutil.GCCount
	gcs.Start()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		gcs.Stop()
		manager, tasks, path := prepare()
		gcs.Start()
		b.StartTimer()
		merge(manager, tasks)
		b.StopTimer()
		gcs.Stop()
		finish(manager, path)
		gcs.Start()
		b.StartTimer()
	}
	b.StopTimer()
	gcs.Report(b)
	usage.Report(b)
	latencies.Report(b, 1)
	b.ReportMetric(float64(fixture.count)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}

// merge-warm measures the decision path alone: the receiver already holds
// every pulled task, so no task is persisted.
func benchmarkTaskMergeWarm(b *testing.B, fixture *taskScaleFixture,
	merge func(*taskmgr.Manager, []*taskmgr.Task, string) error,
) {
	receiver := taskmgr.NewManager()
	if err := receiver.MergeFromReplicaFrom(pulledTasks(b, fixture), "task:peer"); err != nil {
		b.Fatal(err)
	}
	tasks := pulledTasks(b, fixture)
	before := receiver.Watermarks()
	var latencies testutil.Latencies
	run := func() any {
		started := time.Now()
		if err := merge(receiver, tasks, "task:peer"); err != nil {
			b.Fatal(err)
		}
		latencies.Record(time.Since(started))
		return nil
	}
	run()
	usage := testutil.MeasureHeap(run)
	latencies = testutil.Latencies{}
	var gcs testutil.GCCount
	gcs.Start()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		run()
	}
	b.StopTimer()
	if after := receiver.Watermarks(); len(after) != len(before) {
		b.Fatalf("warm merge changed watermarks: %v -> %v", before, after)
	}
	gcs.Report(b)
	usage.Report(b)
	latencies.Report(b, 1)
	b.ReportMetric(float64(fixture.count)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
}
