package taskmgr

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/maistr0/maistr0/internal/closeutil"
)

func managerWithFailingStateStore(t *testing.T, finalizer Finalizer) (*Manager, *failOnceTaskStateStore) {
	t.Helper()
	store := &failOnceTaskStateStore{Store: NewMemoryStore(), err: errors.New("simulated task-store failure")}
	manager, err := NewManagerWithStore(store, finalizer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeutil.Discard(manager) })
	return manager, store
}

func (s *failOnceTaskStateStore) failNextWrite() {
	s.mu.Lock()
	s.failNext = true
	s.mu.Unlock()
}

func TestResumePersistenceFailureLeavesTaskResumable(t *testing.T) {
	manager, store := managerWithFailingStateStore(t, nil)
	task := taskInState(t, manager, StatusFailed)
	before := outcomeOf(t, manager, task.ID)
	ctx, _ := manager.Context(task.ID)
	store.failNextWrite()

	if resumed, err := manager.ResumeTaskChecked(task.ID); err == nil || resumed != nil {
		t.Fatalf("resume with a failing store = %+v, %v; want an error", resumed, err)
	}
	// The caller dispatches nothing after this error. A task left running with
	// pending subtasks would never progress and could not be resumed again.
	if after := outcomeOf(t, manager, task.ID); after != before {
		t.Fatalf("failed resume changed the task: before %+v after %+v", before, after)
	}
	if current, _ := manager.Context(task.ID); current != ctx {
		t.Fatal("failed resume replaced the task context")
	}

	resumed, err := manager.ResumeTaskChecked(task.ID)
	if err != nil {
		t.Fatalf("resume after the store recovered: %v", err)
	}
	if resumed.Status != StatusRunning || resumed.Subtasks[0].Status != StatusPending {
		t.Fatalf("resumed task = %+v", resumed)
	}
}

func TestApprovePersistenceFailureLeavesTaskAwaitingApproval(t *testing.T) {
	for _, test := range []struct {
		name       string
		finalizer  bool
		wantResult string
	}{
		{name: "with finalizer", finalizer: true, wantResult: "approved result"},
		{name: "without finalizer", wantResult: "## Work work\nwork output"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var finalizerCalls atomic.Int32
			var finalizer Finalizer
			if test.finalizer {
				finalizer = func(context.Context, *Task) (string, error) {
					finalizerCalls.Add(1)
					return "approved result", nil
				}
			}
			manager, store := managerWithFailingStateStore(t, finalizer)
			task := taskInState(t, manager, StatusAwaitingApproval)
			before := outcomeOf(t, manager, task.ID)
			store.failNextWrite()

			if err := manager.ApproveChecked(task.ID); err == nil {
				t.Fatal("approval reported success although it could not be recorded")
			}
			// The operator was told the approval failed, so it must remain
			// possible: a task left synthesizing has no synthesis running.
			if after := outcomeOf(t, manager, task.ID); after != before || finalizerCalls.Load() != 0 {
				t.Fatalf("failed approval changed the task: before %+v after %+v, finalizer calls %d",
					before, after, finalizerCalls.Load())
			}

			if err := manager.ApproveChecked(task.ID); err != nil {
				t.Fatalf("approval after the store recovered: %v", err)
			}
			got := outcomeOf(t, manager, task.ID)
			if got.status != StatusCompleted || got.result != test.wantResult {
				t.Fatalf("approved task = %+v, want completed with %q", got, test.wantResult)
			}
		})
	}
}

func TestSynthesisStartPersistenceFailureLeavesTaskResumable(t *testing.T) {
	var finalizerCalls atomic.Int32
	manager, store := managerWithFailingStateStore(t, func(context.Context, *Task) (string, error) {
		finalizerCalls.Add(1)
		return "synthesized", nil
	})
	task, err := manager.CreateChecked("synthesis not recorded", singleSubtask("work"))
	if err != nil {
		t.Fatal(err)
	}
	store.failNextWrite()

	if err := manager.CompleteSubtaskChecked(task.ID, "work", "work output", nil); err == nil {
		t.Fatal("completion reported success although it could not be recorded")
	}
	// Synthesis does not start after this error, so nothing may claim that it
	// is in progress.
	got := outcomeOf(t, manager, task.ID)
	if got.status != StatusFailed || !got.resumable || got.output != "work output" || finalizerCalls.Load() != 0 {
		t.Fatalf("task after the failed write = %+v, finalizer calls %d; want failed and resumable with its output",
			got, finalizerCalls.Load())
	}

	resumed, err := manager.ResumeTaskChecked(task.ID)
	if err != nil {
		t.Fatalf("resume after the store recovered: %v", err)
	}
	if resumed.Status != StatusCompleted || resumed.Result != "synthesized" || finalizerCalls.Load() != 1 {
		t.Fatalf("resumed task = %+v, finalizer calls %d", resumed, finalizerCalls.Load())
	}
}

func TestResumeWithNoUnfinishedSubtasksFinishesTheTask(t *testing.T) {
	t.Run("failed synthesis is retried", func(t *testing.T) {
		var finalizerCalls atomic.Int32
		manager := NewManagerWithFinalizer(func(context.Context, *Task) (string, error) {
			if finalizerCalls.Add(1) == 1 {
				return "", errors.New("model unavailable")
			}
			return "second synthesis", nil
		})
		task, err := manager.CreateChecked("retry synthesis", singleSubtask("work"))
		if err != nil {
			t.Fatal(err)
		}
		if err := manager.CompleteSubtaskChecked(task.ID, "work", "work output", nil); err != nil {
			t.Fatal(err)
		}
		if got := outcomeOf(t, manager, task.ID); got.status != StatusFailed || !got.resumable {
			t.Fatalf("task after failed synthesis = %+v", got)
		}

		// Every subtask is complete, so the caller has nothing to dispatch; a
		// task returned as running would never finish.
		resumed, err := manager.ResumeTaskChecked(task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if resumed.Status != StatusCompleted || resumed.Result != "second synthesis" || resumed.Error != "" ||
			resumed.Subtasks[0].Output != "work output" || finalizerCalls.Load() != 2 {
			t.Fatalf("resumed task = %+v, finalizer calls %d", resumed, finalizerCalls.Load())
		}
	})

	t.Run("approval gate is restored", func(t *testing.T) {
		var finalizerCalls atomic.Int32
		manager := NewManagerWithFinalizer(func(context.Context, *Task) (string, error) {
			finalizerCalls.Add(1)
			return "", errors.New("model unavailable")
		})
		task := taskInState(t, manager, StatusAwaitingApproval)
		if err := manager.ApproveChecked(task.ID); err != nil {
			t.Fatal(err)
		}
		resumed, err := manager.ResumeTaskChecked(task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if resumed.Status != StatusAwaitingApproval || finalizerCalls.Load() != 1 {
			t.Fatalf("resumed task = %+v, finalizer calls %d; want the approval gate", resumed, finalizerCalls.Load())
		}
	})

	t.Run("no finalizer", func(t *testing.T) {
		manager, store := managerWithFailingStateStore(t, nil)
		task, err := manager.CreateChecked("no finalizer", singleSubtask("work"))
		if err != nil {
			t.Fatal(err)
		}
		if err := manager.CompleteSubtaskChecked(task.ID, "work", "work output", nil); err != nil {
			t.Fatal(err)
		}
		// Reopening a store whose last write recorded the task as synthesizing
		// leaves a failed, resumable task whose subtasks are all complete.
		current, _ := manager.Get(task.ID)
		current.Status = StatusSynthesis
		current.Result = ""
		if err := store.Save(current); err != nil {
			t.Fatal(err)
		}
		reopened, err := NewManagerWithStore(store, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := outcomeOf(t, reopened, task.ID); got.status != StatusFailed || !got.resumable {
			t.Fatalf("recovered task = %+v", got)
		}
		resumed, err := reopened.ResumeTaskChecked(task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if resumed.Status != StatusCompleted || resumed.Result != "## Work work\nwork output" || resumed.Resumable {
			t.Fatalf("resumed task = %+v", resumed)
		}
	})
}
