package taskmgr

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/scheduler"
)

func TestStaleReplicaCannotUndoExecutionEvidenceAcrossRestart(t *testing.T) {
	for _, mode := range []string{"replace", "merge"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "tasks.db")
			manager, err := OpenManager(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			assignment := scheduler.Assignment{Subtask: scheduler.Subtask{ID: "step", Description: "Do the step"}, NodeID: "worker"}
			for _, id := range []string{"done", "unknown"} {
				current := &Task{ID: id, Origin: "task:left", Sequence: 1, Status: StatusCompleted, Result: "saved"}
				if id == "unknown" {
					current.Status, current.Error = StatusFailed, ErrOutcomeUnknown.Error()
					current.Subtasks = []SubtaskResult{{Assignment: assignment, Status: StatusFailed, Attempts: []DispatchAttempt{{
						Number: 1, Status: DispatchAttemptFailed, FailureClass: DispatchFailureClassOutcomeUnknown,
					}}}}
				}
				if err := manager.ReplaceFromSync([]*Task{current}); err != nil {
					t.Fatal(err)
				}
			}
			apply := manager.ReplaceFromSync
			if mode == "merge" {
				apply = manager.MergeFromReplica
			}
			active, err := manager.CreateChecked("active", []scheduler.Assignment{assignment})
			if err != nil {
				t.Fatal(err)
			}
			if err := manager.StartSubtaskChecked(active.ID, "step"); err != nil {
				t.Fatal(err)
			}
			if _, err := manager.BeginDispatchAttemptChecked(active.ID, "step", assignment); err != nil {
				t.Fatal(err)
			}
			active.Sequence += 10
			active.UpdatedAt = time.Now().Add(time.Hour)
			incoming := []*Task{
				active,
				{ID: "done", Origin: "task:right", Sequence: 7, UpdatedAt: time.Now(), Status: StatusRunning},
				{ID: "unknown", Origin: "task:right", Sequence: 8, UpdatedAt: time.Now(), Status: StatusFailed, Resumable: true},
			}
			if err := apply(incoming); err != nil {
				t.Fatal(err)
			}
			if _, err := manager.BeginDispatchAttemptChecked(active.ID, "step", assignment); !errors.Is(err, ErrDispatchInProgress) {
				t.Fatalf("duplicate attempt after %s: %v", mode, err)
			}
			if err := manager.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenManager(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer closeutil.Discard(reopened)
			if _, err := reopened.ResumeTaskChecked(active.ID); !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("active attempt resumed after %s and restart: %v", mode, err)
			}
			if got, ok := reopened.Get("done"); !ok || got.Status != StatusCompleted || got.Result != "saved" {
				t.Errorf("completion lost after %s and restart", mode)
			}
			if got, ok := reopened.Get("unknown"); !ok || !got.HasUnknownDispatchOutcome() || got.Resumable {
				t.Errorf("unknown attempt lost after %s and restart", mode)
			}
		})
	}
}

func TestMergeReplicaTaskSlices(t *testing.T) {
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name       string
		current    []*Task
		incoming   []*Task
		wantApply  []bool
		wantStatus Status
		wantError  string
	}{
		{
			name:      "new in-progress task is marked orphaned",
			incoming:  []*Task{{ID: "new", Status: StatusRunning, UpdatedAt: base}},
			wantApply: []bool{true}, wantStatus: StatusFailed, wantError: coordinatorChangedTaskError,
		},
		{
			name:      "older update is ignored",
			current:   []*Task{{ID: "task", Status: StatusCompleted, UpdatedAt: base.Add(time.Hour)}},
			incoming:  []*Task{{ID: "task", Status: StatusRunning, UpdatedAt: base}},
			wantApply: []bool{false}, wantStatus: StatusCompleted,
		},
		{
			name:      "newer update is accepted",
			current:   []*Task{{ID: "task", Status: StatusRunning, UpdatedAt: base}},
			incoming:  []*Task{{ID: "task", Status: StatusCompleted, UpdatedAt: base.Add(time.Hour)}},
			wantApply: []bool{true}, wantStatus: StatusCompleted,
		},
		{
			name: "completed replica supersedes restart recovery",
			current: []*Task{{
				ID: "task", Status: StatusFailed, Error: interruptedTaskError, UpdatedAt: base.Add(time.Hour),
			}},
			incoming:  []*Task{{ID: "task", Status: StatusCompleted, UpdatedAt: base}},
			wantApply: []bool{true}, wantStatus: StatusCompleted,
		},
		{
			name:    "interrupted replica never overwrites live task",
			current: []*Task{{ID: "task", Status: StatusRunning, UpdatedAt: base}},
			incoming: []*Task{{
				ID: "task", Status: StatusFailed, Error: interruptedTaskError, UpdatedAt: base.Add(time.Hour),
			}},
			wantApply: []bool{false}, wantStatus: StatusRunning,
		},
		{
			name:    "duplicate updates are compared in sequence",
			current: []*Task{{ID: "task", Status: StatusRunning, UpdatedAt: base}},
			incoming: []*Task{
				{ID: "task", Status: StatusCompleted, UpdatedAt: base.Add(2 * time.Hour)},
				{ID: "task", Status: StatusFailed, UpdatedAt: base.Add(time.Hour)},
			},
			wantApply: []bool{true, false}, wantStatus: StatusCompleted,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			current := make(map[string]*Task, len(test.current))
			for _, task := range test.current {
				current[task.ID] = task
			}
			before, err := json.Marshal(test.current)
			if err != nil {
				t.Fatal(err)
			}
			applied, latest := replicaMergeDecisions(current, test.incoming)
			if after, err := json.Marshal(test.current); err != nil || !bytes.Equal(after, before) {
				t.Fatalf("decisions modified current tasks: %s, want %s (%v)", after, before, err)
			}
			if len(applied) != len(test.wantApply) {
				t.Fatalf("applied decisions = %v, want %v", applied, test.wantApply)
			}
			for index := range applied {
				if applied[index] != test.wantApply[index] {
					t.Fatalf("applied decisions = %v, want %v", applied, test.wantApply)
				}
			}
			id := test.incoming[0].ID
			got, ok := latest[id]
			if !ok {
				got = current[id]
			}
			if got == nil || got.Status != test.wantStatus || got.Error != test.wantError {
				t.Fatalf("merged task = %+v, want status %q and error %q", got, test.wantStatus, test.wantError)
			}
		})
	}
}

func TestPartitionLocalDispatchAdmissionAndOrphanRecovery(t *testing.T) {
	assignment := scheduler.Assignment{
		Subtask: scheduler.Subtask{ID: "work", Description: "Do the work"},
		NodeID:  "node-a", Model: "model-a",
	}
	left, right := NewManager(), NewManager()
	leftTask, err := left.CreateChecked("partitioned task", []scheduler.Assignment{assignment})
	if err != nil {
		t.Fatal(err)
	}
	rightTask, err := right.CreateChecked("partitioned task", []scheduler.Assignment{assignment})
	if err != nil {
		t.Fatal(err)
	}
	if leftTask.ID != rightTask.ID {
		t.Fatalf("independent local task IDs = %q and %q, want same process-local sequence", leftTask.ID, rightTask.ID)
	}
	for _, manager := range []*Manager{left, right} {
		if err := manager.StartSubtaskChecked(leftTask.ID, "work"); err != nil {
			t.Fatal(err)
		}
		if _, err := manager.BeginDispatchAttemptChecked(leftTask.ID, "work", assignment); err != nil {
			t.Fatalf("partition-local admission was unexpectedly fenced: %v", err)
		}
	}

	recovering := NewManager()
	if err := recovering.MergeFromReplica(left.All()); err != nil {
		t.Fatal(err)
	}
	orphan, ok := recovering.Get(leftTask.ID)
	if !ok || orphan.Status != StatusFailed || orphan.Resumable ||
		!orphan.HasUnknownDispatchOutcome() ||
		orphan.Subtasks[0].Attempts[0].FailureClass != DispatchFailureClassOutcomeUnknown {
		t.Fatalf("orphaned partition task = %+v", orphan)
	}
	if _, err := recovering.ResumeTaskChecked(leftTask.ID); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("resume of orphaned partition task = %v, want ErrOutcomeUnknown", err)
	}
}

func TestSeparateTaskSubmissionsAreNotDeduplicated(t *testing.T) {
	manager := NewManager()
	assignment := scheduler.Assignment{
		Subtask: scheduler.Subtask{ID: "work", Description: "Do the work"},
		NodeID:  "node-a", Model: "model-a",
	}
	first, err := manager.CreateChecked("same submitted work", []scheduler.Assignment{assignment})
	if err != nil {
		t.Fatal(err)
	}
	second, err := manager.CreateChecked("same submitted work", []scheduler.Assignment{assignment})
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == second.ID {
		t.Fatalf("separate submissions share task ID %q", first.ID)
	}
	for _, task := range []*Task{first, second} {
		if err := manager.StartSubtaskChecked(task.ID, "work"); err != nil {
			t.Fatal(err)
		}
		if _, err := manager.BeginDispatchAttemptChecked(task.ID, "work", assignment); err != nil {
			t.Fatalf("independent submission %s was unexpectedly deduplicated: %v", task.ID, err)
		}
	}
}

func TestIncrementalTaskSnapshotsAndOutOfOrderMerge(t *testing.T) {
	leader := NewManager()
	leader.SetSyncOrigin("task:leader")
	created, err := leader.CreateChecked("incremental", nil)
	if err != nil {
		t.Fatal(err)
	}
	newer := cloneTask(created)
	newer.Sequence = created.Sequence + 2
	newer.Status = StatusCompleted
	newer.UpdatedAt = time.Now().Add(time.Minute)
	older := cloneTask(created)
	older.Sequence = created.Sequence + 1
	older.Status = StatusRunning
	older.UpdatedAt = time.Now()

	replica := NewManager()
	if err := replica.MergeFromReplicaFrom([]*Task{newer}, "task:leader"); err != nil {
		t.Fatal(err)
	}
	before, err := json.Marshal(replica.All())
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.MergeFromReplicaFrom([]*Task{newer}, "task:leader"); err != nil {
		t.Fatal(err)
	}
	after, err := json.Marshal(replica.All())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, before) {
		t.Fatalf("replaying task batch changed state:\nbefore: %s\nafter:  %s", before, after)
	}
	if err := replica.MergeFromReplicaFrom([]*Task{older}, "task:leader"); err != nil {
		t.Fatal(err)
	}
	got, ok := replica.Get(created.ID)
	if !ok || got.Status != StatusCompleted || got.Sequence != newer.Sequence {
		t.Fatalf("out-of-order task update replaced newer state: %+v", got)
	}
	if delta := replica.SnapshotSince(map[string]uint64{"task:leader": older.Sequence}); len(delta) != 1 {
		t.Fatalf("incremental task snapshot contains %d tasks, want 1", len(delta))
	}
	if full := replica.SnapshotForPeer(0, map[string]uint64{"task:leader": older.Sequence}); len(full) != 1 {
		t.Fatalf("legacy peer received %d tasks, want full snapshot", len(full))
	}
	if incremental := replica.SnapshotForPeer(1, map[string]uint64{"task:leader": older.Sequence}); len(incremental) != 1 {
		t.Fatalf("version 1 peer received %d tasks, want the incremental update", len(incremental))
	}
	if versionTwo := replica.SnapshotForPeer(memory.SyncPageProtocolVersion, map[string]uint64{"task:leader": older.Sequence}); len(versionTwo) != 1 {
		t.Fatalf("version 2 peer received %d tasks, want the incremental update", len(versionTwo))
	}
	if marks := replica.Watermarks(); marks["task:leader"] != newer.Sequence {
		t.Fatalf("task watermarks = %v, want task:leader=%d", marks, newer.Sequence)
	}
}

func TestLegacyTaskSyncGetsSourceMetadata(t *testing.T) {
	manager := NewManager()
	legacy := &Task{ID: "task-0001", Status: StatusCompleted, UpdatedAt: time.Now()}
	if err := manager.MergeFromReplicaFrom([]*Task{legacy}, "task:old-peer"); err != nil {
		t.Fatal(err)
	}
	got, ok := manager.Get(legacy.ID)
	if !ok || got.Origin != "task:old-peer" || got.Sequence == 0 {
		t.Fatalf("legacy task metadata = %+v", got)
	}
}

func TestTaskWatermarksPersistAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.db")
	manager, err := OpenManagerWithOrigin(path, nil, "task:node-a")
	if err != nil {
		t.Fatal(err)
	}
	task := manager.Create("persist metadata", nil)
	if task.Origin != "task:node-a" || task.Sequence == 0 {
		t.Fatalf("created task metadata = %+v", task)
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenManagerWithOrigin(path, nil, "task:node-a")
	if err != nil {
		t.Fatal(err)
	}
	defer closeutil.Discard(reopened)
	if marks := reopened.Watermarks(); marks["task:node-a"] != task.Sequence {
		t.Fatalf("task watermarks after restart = %v, want task:node-a=%d", marks, task.Sequence)
	}
	stored, ok := reopened.Get(task.ID)
	if !ok || stored.Origin != task.Origin || stored.Sequence != task.Sequence {
		t.Fatalf("task metadata after restart = %+v", stored)
	}
}

// syncHistory has duplicate IDs inside one persistence batch and across a
// batch boundary, a legacy task without sync metadata and completed state, so
// that merge decisions do not depend on the time of the merge.
func syncHistory(base time.Time) []*Task {
	tasks := make([]*Task, 0, 2*syncPersistBatch+4)
	for i := range 2*syncPersistBatch + 1 {
		tasks = append(tasks, &Task{
			ID: fmt.Sprintf("task-%04d", i), Origin: "task:peer", Sequence: uint64(i + 1),
			Status: StatusCompleted, Result: "first", UpdatedAt: base,
		})
	}
	return append(tasks,
		&Task{ID: "task-0003", Origin: "task:peer", Sequence: 900, Status: StatusCompleted, Result: "newer", UpdatedAt: base.Add(time.Minute)},
		&Task{ID: "task-0002", Origin: "task:peer", Sequence: 1, Status: StatusCompleted, Result: "older", UpdatedAt: base.Add(-time.Minute)},
		&Task{ID: fmt.Sprintf("task-%04d", syncPersistBatch-1), Origin: "task:peer", Sequence: 901,
			Status: StatusCompleted, Result: "across batches", UpdatedAt: base.Add(time.Minute)},
		&Task{ID: "legacy", Status: StatusCompleted, Result: "legacy", UpdatedAt: base},
	)
}

// perTaskStore hides the bolt store's batch method so every pair is saved
// alone, as a merge did before saves were batched.
type perTaskStore struct{ Store }

func TestBatchedSyncPersistenceMatchesPerTaskSaves(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, mode := range []string{"merge", "replace"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			batched, err := OpenManagerWithOrigin(filepath.Join(dir, "batched.db"), nil, "task:local")
			if err != nil {
				t.Fatal(err)
			}
			referenceStore, err := openBoltStore(filepath.Join(dir, "reference.db"))
			if err != nil {
				t.Fatal(err)
			}
			reference, err := NewManagerWithStore(perTaskStore{referenceStore}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer closeutil.Discard(reference)
			reference.SetSyncOrigin("task:local")
			for _, manager := range []*Manager{batched, reference} {
				apply := manager.MergeFromReplicaFrom
				if mode == "replace" {
					apply = manager.ReplaceFromSyncFrom
				}
				if err := apply(syncHistory(base), "task:peer"); err != nil {
					t.Fatal(err)
				}
			}
			want, err := json.Marshal(reference.All())
			if err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(batched.All())
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("batched sync state differs from per-task saves:\n got: %.400s\nwant: %.400s", got, want)
			}
			if task, _ := batched.Get("task-0003"); task.Result != "newer" {
				t.Fatalf("duplicate in one batch resolved to %q", task.Result)
			}
			if task, _ := batched.Get(fmt.Sprintf("task-%04d", syncPersistBatch-1)); task.Result != "across batches" {
				t.Fatalf("duplicate across batches resolved to %q", task.Result)
			}
			if err := batched.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenManagerWithOrigin(filepath.Join(dir, "batched.db"), nil, "task:local")
			if err != nil {
				t.Fatal(err)
			}
			defer closeutil.Discard(reopened)
			if got, err = json.Marshal(reopened.All()); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("reopened batched state differs (%v):\n got: %.400s\nwant: %.400s", err, got, want)
			}
			for _, task := range reopened.All() {
				checkpoint, err := reopened.GetLatestCheckpoint(task.ID)
				if err != nil || checkpoint.ID != task.LastCheckpoint || checkpoint.Status != task.Status {
					t.Fatalf("task %s checkpoint = %+v, %v; want %s", task.ID, checkpoint, err, task.LastCheckpoint)
				}
			}
		})
	}
}

// A coordinator replica that encodes like the installed task is skipped, so
// the installed task, its context and its stored copy are left alone; any
// encoded difference replaces it.
func TestReplaceSkipsOnlyTasksThatEncodeIdentically(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	replica := func() []*Task {
		tasks := make([]*Task, 3)
		for i := range tasks {
			id := fmt.Sprintf("task-%d", i)
			tasks[i] = &Task{
				ID: id, Origin: "task:leader", Sequence: uint64(i + 1), Status: StatusRunning,
				Description: "<b>escaped & \u2028</b>", CreatedAt: at, UpdatedAt: at,
				Subtasks: []SubtaskResult{{
					Assignment: scheduler.Assignment{Subtask: scheduler.Subtask{ID: "s1", Description: "Do the work"}, NodeID: "worker"},
					Status:     StatusRunning,
					Attempts:   []DispatchAttempt{{ID: id + "-1", RequestID: DispatchRequestID(id, "s1"), Number: 1, StartedAt: at}},
				}},
			}
		}
		return tasks
	}
	manager := NewManager()
	if err := manager.ReplaceFromSyncFrom(replica(), "task:leader"); err != nil {
		t.Fatal(err)
	}
	installed := make(map[string]*Task)
	for id, task := range manager.tasks {
		installed[id] = task
	}
	incoming := replica()
	incoming[1].Subtasks[0].Output = "changed"
	if err := manager.ReplaceFromSyncFrom(incoming, "task:leader"); err != nil {
		t.Fatal(err)
	}
	for id, previous := range installed {
		current := manager.tasks[id]
		if replaced := current != previous; replaced != (id == "task-1") {
			t.Fatalf("%s replaced = %v", id, replaced)
		}
		if id != "task-1" && previous.ctx.Err() != nil {
			t.Fatalf("identical replica cancelled the context of %s", id)
		}
	}
	if got := manager.tasks["task-1"].Subtasks[0].Output; got != "changed" {
		t.Fatalf("changed replica output = %q", got)
	}
}

// prefixFailureStore saves only the first saveable pairs of a batch.
type prefixFailureStore struct {
	Store
	saveable int
	err      error
}

func (s *prefixFailureStore) SaveTasksAndCheckpoints(tasks []*Task, checkpoints []*Checkpoint) (int, error) {
	if s.saveable >= len(tasks) {
		s.saveable -= len(tasks)
		return saveTasksAndCheckpoints(s.Store, tasks, checkpoints)
	}
	saved, err := saveTasksAndCheckpoints(s.Store, tasks[:s.saveable], checkpoints[:s.saveable])
	if err != nil {
		return saved, err
	}
	s.saveable = 0
	return saved, s.err
}

func TestSyncInstallsOnlyDurableTasksWhenABatchFails(t *testing.T) {
	persistErr := errors.New("disk full")
	saveable := syncPersistBatch + 5
	store := &prefixFailureStore{Store: NewMemoryStore(), saveable: saveable, err: persistErr}
	manager, err := NewManagerWithStore(store, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeutil.Discard(manager)
	history := syncHistory(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))[:2*syncPersistBatch]
	if err := manager.MergeFromReplicaFrom(history, "task:peer"); !errors.Is(err, persistErr) {
		t.Fatalf("merge error = %v, want %v", err, persistErr)
	}
	stored, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if visible := len(manager.All()); visible != saveable || len(stored) != saveable {
		t.Fatalf("visible tasks = %d, stored = %d; want the %d durable tasks", visible, len(stored), saveable)
	}
	if _, ok := manager.Get(history[saveable].ID); ok {
		t.Fatalf("task %s is visible without being saved", history[saveable].ID)
	}

	store.saveable = len(history)
	if err := manager.MergeFromReplicaFrom(history, "task:peer"); err != nil {
		t.Fatal(err)
	}
	if visible := len(manager.All()); visible != len(history) {
		t.Fatalf("visible tasks after retry = %d, want %d", visible, len(history))
	}
}

func TestSyncSavesAcceptedPrefixBeforeInvalidTask(t *testing.T) {
	for _, invalid := range []*Task{
		nil,
		{ID: "first", Status: StatusCompleted, UpdatedAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
	} {
		store := NewMemoryStore()
		manager, err := NewManagerWithStore(store, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer closeutil.Discard(manager)
		err = manager.ReplaceFromSync([]*Task{
			{ID: "first", Status: StatusCompleted, Result: "saved"},
			invalid,
			{ID: "last", Status: StatusCompleted},
		})
		if err == nil {
			t.Fatal("accepted invalid task")
		}
		stored, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		for _, tasks := range [][]*Task{stored, manager.All()} {
			if len(tasks) != 1 || tasks[0].ID != "first" || tasks[0].Result != "saved" || tasks[0].LastCheckpoint == "" {
				t.Fatalf("expected only the checkpointed prefix before invalid task %v, got %v", invalid, tasks)
			}
		}
	}
}

// The batch exceeds one transaction's byte bound, so the saved prefix must be
// carried correctly from one transaction to the next.
func TestBoltBatchSaveSpansTransactions(t *testing.T) {
	store, err := openBoltStore(filepath.Join(t.TempDir(), "tasks.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer closeutil.Discard(store)
	large := strings.Repeat("x", maxSyncTxBytes/2)
	tasks := make([]*Task, 5)
	checkpoints := make([]*Checkpoint, len(tasks))
	for i := range tasks {
		tasks[i] = &Task{ID: fmt.Sprintf("task-%d", i), Status: StatusCompleted, Result: large}
		checkpoints[i] = checkpointForTask(tasks[i])
	}
	if saved, err := store.SaveTasksAndCheckpoints(tasks, checkpoints); err != nil || saved != len(tasks) {
		t.Fatalf("saved %d of %d tasks: %v", saved, len(tasks), err)
	}
	loaded, err := store.Load()
	if err != nil || len(loaded) != len(tasks) {
		t.Fatalf("loaded %d tasks: %v", len(loaded), err)
	}
	for _, task := range tasks {
		if checkpoint, err := store.LatestCheckpoint(task.ID); err != nil || checkpoint.ID != task.LastCheckpoint {
			t.Fatalf("task %s checkpoint = %+v, %v", task.ID, checkpoint, err)
		}
	}
}
