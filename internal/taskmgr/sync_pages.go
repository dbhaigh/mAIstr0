package taskmgr

import (
	"fmt"
	"strings"

	"github.com/maistr0/maistr0/internal/syncpage"
)

var taskSyncPageKeys = syncpage.KeyFuncs[*Task]{
	Compare: func(left, right *Task) int { return strings.Compare(left.ID, right.ID) },
	Format:  func(task *Task) string { return task.ID },
}

// SyncPage is one page of a task-history pull.
type SyncPage struct {
	Tasks []*Task
	// Next is the cursor for the following page when More is set.
	Next map[string]uint64
	// Upper bounds the pull: the requested bound, or the local watermarks
	// when the pull starts without a cursor.
	Upper map[string]uint64
	More  bool
}

// SyncPageForPeer returns the page that paging the snapshot from
// SnapshotAndWatermarksForPeer would produce for cursor and upper. It pages
// the live history under the read lock and copies only the tasks it sizes
// for the page, instead of copying the complete history for every page.
func (m *Manager) SyncPageForPeer(version int, watermarks, cursor, upper map[string]uint64, maxBytes int64) (SyncPage, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	local := m.watermarksLocked()
	filter := filtersForPeer(version, watermarks, local)
	if cursor == nil {
		cursor, upper = make(map[string]uint64), local
	}
	window := syncpage.NewWindow(cursor, upper)
	records := make([]syncpage.Record[*Task], 0)
	for _, task := range m.tasks {
		if (!filter || unseenBy(task, watermarks)) && window.Includes(task.Origin, task.Sequence) {
			records = append(records, syncpage.Record[*Task]{Value: task, Origin: task.Origin, Sequence: task.Sequence})
		}
	}
	// A copy can encode differently from the live task (cloneTask fills
	// missing request IDs), so each task is sized as the copy that is sent.
	copies := make(map[*Task]*Task)
	sizer := syncpage.NewJSONSizer()
	page, next, more, err := syncpage.NextWithKeySizeInPlace(records, cursor, upper, maxBytes, 2,
		func(task *Task) (int, error) {
			copied := cloneTask(task)
			copies[task] = copied
			return sizer.Size(copied)
		}, taskSyncPageKeys)
	if err != nil {
		return SyncPage{}, err
	}
	for i, task := range page {
		page[i] = copies[task]
	}
	return SyncPage{Tasks: page, Next: next, Upper: upper, More: more}, nil
}

func taskSyncRecords(tasks []*Task) []syncpage.Record[*Task] {
	records := make([]syncpage.Record[*Task], 0, len(tasks))
	for _, task := range tasks {
		if task == nil {
			continue
		}
		records = append(records, syncpage.Record[*Task]{
			Value: task, Origin: task.Origin, Sequence: task.Sequence, Key: task.ID,
		})
	}
	return records
}

func SplitTasks(tasks []*Task, maxBytes int64) ([][]*Task, error) {
	upper := SnapshotWatermarks(tasks)
	cursor := make(map[string]uint64)
	sizer := syncpage.NewJSONSizer()
	pager, err := syncpage.NewPager(
		taskSyncRecords(tasks), cursor, upper, maxBytes, 2,
		func(task *Task) (int, error) { return sizer.Size(task) }, taskSyncPageKeys,
	)
	if err != nil {
		return nil, err
	}
	pages := make([][]*Task, 0, 1)
	for {
		page, more, err := pager.Next()
		if err != nil {
			return nil, err
		}
		pages = append(pages, page)
		if !more {
			return pages, nil
		}
		if len(page) == 0 {
			return nil, fmt.Errorf("taskmgr: sync pagination made no progress")
		}
	}
}
