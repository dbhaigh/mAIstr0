package taskmgr

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/syncpage"
)

// pageTaskSlice pages a task slice statelessly, as task-history pulls did before
// SyncPageForPeer. Tests use it as the reference for paging semantics.
func pageTaskSlice(tasks []*Task, cursor, upper map[string]uint64, maxBytes int64) ([]*Task, map[string]uint64, bool, error) {
	return syncpage.Next(taskSyncRecords(tasks), cursor, upper, maxBytes, 2,
		func(task *Task) ([]byte, error) { return json.Marshal(task) })
}

func TestTaskPagesStayWithin64MiBAndConverge(t *testing.T) {
	const recordBytes = 24 << 20
	tasks := []*Task{
		{ID: "task-1", Origin: "task:node-a", Sequence: 1, Description: strings.Repeat("a", recordBytes)},
		{ID: "task-2", Origin: "task:node-a", Sequence: 2, Description: strings.Repeat("b", recordBytes)},
		{ID: "task-3", Origin: "task:node-a", Sequence: 3, Description: strings.Repeat("c", recordBytes)},
	}
	const limit = int64(64 << 20)

	pages, err := SplitTasks(tasks, limit)
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) < 2 {
		t.Fatalf("snapshot produced %d pages, want multiple pages", len(pages))
	}
	var splitIDs []string
	for index, page := range pages {
		encoded, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(encoded)) > limit {
			t.Fatalf("page %d encoded to %d bytes, over the %d-byte limit", index, len(encoded), limit)
		}
		for _, task := range page {
			splitIDs = append(splitIDs, task.ID)
		}
	}
	if !reflect.DeepEqual(splitIDs, []string{"task-1", "task-2", "task-3"}) {
		t.Fatalf("split task IDs = %v", splitIDs)
	}

	upper := SnapshotWatermarks(tasks)
	cursor := map[string]uint64(nil)
	var received []string
	for {
		page, nextCursor, more, err := pageTaskSlice(tasks, cursor, upper, limit)
		if err != nil {
			t.Fatal(err)
		}
		for _, task := range page {
			received = append(received, task.ID)
		}
		if !more {
			break
		}
		cursor = nextCursor
	}
	if !reflect.DeepEqual(received, splitIDs) {
		t.Fatalf("paged task IDs = %v, want %v", received, splitIDs)
	}
}

func TestTaskPagingRejectsOversizedTask(t *testing.T) {
	tasks := []*Task{{ID: "task-1", Origin: "task:node-a", Sequence: 1, Description: strings.Repeat("x", 256)}}
	if _, _, _, err := pageTaskSlice(tasks, nil, SnapshotWatermarks(tasks), 128); err == nil {
		t.Fatal("expected an oversized task to fail explicitly")
	}
	if _, err := SplitTasks(tasks, 128); err == nil {
		t.Fatal("expected splitting an oversized task to fail explicitly")
	}
}

func TestSplitTasksMatchesRepeatedPaging(t *testing.T) {
	tasks := []*Task{
		{ID: "node-b-2", Origin: "task:node-b", Sequence: 2, Description: strings.Repeat("b", 120)},
		{ID: "legacy-no-origin", Description: strings.Repeat("l", 80)},
		nil,
		{ID: "node-a-2", Origin: "task:node-a", Sequence: 2, Description: strings.Repeat("a", 120)},
		{ID: "duplicate", Origin: "task:node-a", Sequence: 1, Description: "first"},
		{ID: "duplicate", Origin: "task:node-a", Sequence: 1, Description: "second"},
		{ID: "node-b-1", Origin: "task:node-b", Sequence: 1, Description: strings.Repeat("c", 120)},
		{ID: "zero-sequence", Origin: "task:node-a", Description: strings.Repeat("z", 80)},
		{ID: "explicit-legacy", Origin: "legacy", Sequence: 1, Description: "legacy"},
	}
	const maxBytes = int64(400)
	upper := SnapshotWatermarks(tasks)
	cursor := make(map[string]uint64)
	want := make([][]*Task, 0)
	for {
		page, nextCursor, more, err := pageTaskSlice(tasks, cursor, upper, maxBytes)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, page)
		if !more {
			break
		}
		if len(page) == 0 {
			t.Fatal("repeated page generation made no progress")
		}
		cursor = nextCursor
	}

	got, err := SplitTasks(tasks, maxBytes)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) < 3 {
		t.Fatalf("split task pages = %d, want multiple pages", len(got))
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("split task pages differ from repeated paging:\ngot:  %#v\nwant: %#v", got, want)
	}
	for i := range got {
		gotBody, err := json.Marshal(got[i])
		if err != nil {
			t.Fatal(err)
		}
		wantBody, err := json.Marshal(want[i])
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBody, wantBody) {
			t.Fatalf("page %d JSON differs:\ngot:  %s\nwant: %s", i, gotBody, wantBody)
		}
		if int64(len(gotBody)) > maxBytes {
			t.Fatalf("page %d encoded to %d bytes, over the %d-byte limit", i, len(gotBody), maxBytes)
		}
	}
}

func TestSplitTasksEmptySnapshotReturnsEmptyPage(t *testing.T) {
	pages, err := SplitTasks(nil, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) != 1 || len(pages[0]) != 0 {
		t.Fatalf("empty snapshot pages = %#v, want one empty page", pages)
	}
}

// pagedSnapshot is the task-history page a pull served before SyncPageForPeer:
// a complete peer snapshot paged statelessly.
func pagedSnapshot(m *Manager, version int, watermarks, cursor, upper map[string]uint64, maxBytes int64) (SyncPage, error) {
	tasks, local := m.SnapshotAndWatermarksForPeer(version, watermarks)
	if cursor == nil {
		cursor, upper = make(map[string]uint64), local
	}
	page, next, more, err := pageTaskSlice(tasks, cursor, upper, maxBytes)
	if err != nil {
		return SyncPage{}, err
	}
	return SyncPage{Tasks: page, Next: next, Upper: upper, More: more}, nil
}

// syncPageHistory returns a manager whose live tasks cover several origins,
// legacy and zero-sequence tasks, an explicit legacy origin, a shared origin
// sequence, and attempts whose copies gain request IDs.
func syncPageHistory(t *testing.T) *Manager {
	t.Helper()
	m := NewManager()
	add := func(id, origin string, sequence uint64, bytes int) {
		task := &Task{
			ID: id, Origin: origin, Sequence: sequence, Status: StatusCompleted,
			Description: strings.Repeat("d", bytes),
		}
		if sequence%3 == 0 {
			task.Subtasks = []SubtaskResult{{
				Assignment: scheduler.Assignment{Subtask: scheduler.Subtask{ID: "sub-" + id, Description: "sub-" + id}},
				Status:     StatusCompleted,
				Attempts:   []DispatchAttempt{{ID: "attempt-" + id, Number: 1, Status: DispatchAttemptSucceeded}},
			}}
		}
		m.tasks[id] = task
	}
	for sequence := uint64(1); sequence <= 30; sequence++ {
		add(fmt.Sprintf("a-%02d", sequence), "task:node-a", sequence, int(40+sequence*7%90))
		add(fmt.Sprintf("b-%02d", sequence), "task:node-b", sequence, int(30+sequence*11%70))
	}
	for index := range 5 {
		add(fmt.Sprintf("legacy-%d", index), "", 0, 60)
	}
	add("zero-sequence", "task:node-a", 0, 50)
	add("explicit-legacy", "legacy", 2, 50)
	add("shared-sequence", "task:node-b", 7, 50)
	return m
}

func TestSyncPageForPeerMatchesPagedSnapshot(t *testing.T) {
	m := syncPageHistory(t)
	encoded := func(t *testing.T, tasks []*Task) string {
		t.Helper()
		body, err := json.Marshal(tasks)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	for _, test := range []struct {
		name       string
		version    int
		watermarks map[string]uint64
		cursor     map[string]uint64
		upper      map[string]uint64
		maxBytes   int64
	}{
		{name: "complete history", version: memory.SyncProtocolVersion, maxBytes: 1 << 20},
		{name: "many pages", version: memory.SyncPageProtocolVersion, maxBytes: 900},
		{name: "peer filter", version: memory.SyncProtocolVersion,
			watermarks: map[string]uint64{"task:node-a": 12, "task:node-b": 29}, maxBytes: 1200},
		{name: "peer ahead gets full history", version: memory.SyncProtocolVersion,
			watermarks: map[string]uint64{"task:node-a": 99}, maxBytes: 1500},
		{name: "resumed pull", version: memory.SyncProtocolVersion,
			cursor: map[string]uint64{"task:node-a": 9, "legacy": 3},
			upper:  map[string]uint64{"task:node-a": 25, "task:node-b": 18}, maxBytes: 1300},
		{name: "oversized task", version: memory.SyncProtocolVersion, maxBytes: 120},
	} {
		t.Run(test.name, func(t *testing.T) {
			wantCursor, gotCursor := test.cursor, test.cursor
			wantUpper, gotUpper := test.upper, test.upper
			for pageNumber := 0; ; pageNumber++ {
				if pageNumber > 200 {
					t.Fatal("pull did not converge")
				}
				want, wantErr := pagedSnapshot(m, test.version, test.watermarks, wantCursor, wantUpper, test.maxBytes)
				got, gotErr := m.SyncPageForPeer(test.version, test.watermarks, gotCursor, gotUpper, test.maxBytes)
				if fmt.Sprint(gotErr) != fmt.Sprint(wantErr) {
					t.Fatalf("page %d error = %v, want %v", pageNumber, gotErr, wantErr)
				}
				if wantErr != nil {
					if test.name != "oversized task" {
						t.Fatal(wantErr)
					}
					return
				}
				if gotBody, wantBody := encoded(t, got.Tasks), encoded(t, want.Tasks); gotBody != wantBody {
					t.Fatalf("page %d tasks differ:\ngot:  %s\nwant: %s", pageNumber, gotBody, wantBody)
				}
				if got.More != want.More || !reflect.DeepEqual(got.Next, want.Next) || !reflect.DeepEqual(got.Upper, want.Upper) {
					t.Fatalf("page %d = more %t next %v upper %v, want more %t next %v upper %v",
						pageNumber, got.More, got.Next, got.Upper, want.More, want.Next, want.Upper)
				}
				if !got.More {
					if test.name == "many pages" && pageNumber < 3 {
						t.Fatalf("pull used %d pages, want several", pageNumber+1)
					}
					return
				}
				wantCursor, wantUpper = want.Next, want.Upper
				gotCursor, gotUpper = got.Next, got.Upper
			}
		})
	}
}

func TestSyncPageForPeerReturnsCopies(t *testing.T) {
	m := syncPageHistory(t)
	page, err := m.SyncPageForPeer(memory.SyncProtocolVersion, nil, nil, nil, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range page.Tasks {
		for i := range task.Subtasks {
			for j := range task.Subtasks[i].Attempts {
				if task.Subtasks[i].Attempts[j].RequestID == "" {
					t.Fatalf("task %s attempt was not normalized", task.ID)
				}
			}
		}
		task.Description = "mutated"
	}
	for _, task := range m.All() {
		if task.Description == "mutated" {
			t.Fatalf("page task %s aliases manager state", task.ID)
		}
	}
}
