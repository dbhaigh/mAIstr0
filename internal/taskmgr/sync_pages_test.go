package taskmgr

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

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
		page, nextCursor, more, err := PageTasks(tasks, cursor, upper, limit)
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

func TestPageTasksRejectsOversizedTask(t *testing.T) {
	tasks := []*Task{{ID: "task-1", Origin: "task:node-a", Sequence: 1, Description: strings.Repeat("x", 256)}}
	if _, _, _, err := PageTasks(tasks, nil, SnapshotWatermarks(tasks), 128); err == nil {
		t.Fatal("expected an oversized task to fail explicitly")
	}
	if _, err := SplitTasks(tasks, 128); err == nil {
		t.Fatal("expected splitting an oversized task to fail explicitly")
	}
}

func TestSplitTasksMatchesRepeatedPageTasks(t *testing.T) {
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
		page, nextCursor, more, err := PageTasks(tasks, cursor, upper, maxBytes)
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
		t.Fatalf("split task pages differ from repeated PageTasks:\ngot:  %#v\nwant: %#v", got, want)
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
