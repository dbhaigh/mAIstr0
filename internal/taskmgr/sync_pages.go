package taskmgr

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/maistr0/maistr0/internal/syncpage"
)

var taskSyncPageKeys = syncpage.KeyFuncs[*Task]{
	Compare: func(left, right *Task) int { return strings.Compare(left.ID, right.ID) },
	Format:  func(task *Task) string { return task.ID },
}

func PageTasks(tasks []*Task, cursor, upper map[string]uint64, maxBytes int64) ([]*Task, map[string]uint64, bool, error) {
	page, nextCursor, more, err := syncpage.Next(
		taskSyncRecords(tasks), cursor, upper, maxBytes, 2, marshalTaskForSync,
	)
	if err != nil {
		return nil, nil, false, err
	}
	return page, nextCursor, more, nil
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

func marshalTaskForSync(task *Task) ([]byte, error) {
	return json.Marshal(task)
}

func taskSyncEncodedSize(task *Task) (int, error) {
	encoded, err := marshalTaskForSync(task)
	if err != nil {
		return 0, err
	}
	return len(encoded), nil
}

func SplitTasks(tasks []*Task, maxBytes int64) ([][]*Task, error) {
	upper := SnapshotWatermarks(tasks)
	cursor := make(map[string]uint64)
	pager, err := syncpage.NewPager(
		taskSyncRecords(tasks), cursor, upper, maxBytes, 2, taskSyncEncodedSize, taskSyncPageKeys,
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
