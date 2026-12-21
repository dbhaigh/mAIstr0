package taskmgr

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/maistr0/maistr0/internal/scheduler"
)

func saveTaskAndCheckpoint(store Store, task *Task, checkpoint *Checkpoint) error {
	if atomicStore, ok := store.(interface {
		SaveTaskAndCheckpoint(*Task, *Checkpoint) error
	}); ok {
		return atomicStore.SaveTaskAndCheckpoint(task, checkpoint)
	}
	if err := store.SaveCheckpoint(checkpoint); err != nil {
		return err
	}
	return store.Save(task)
}

// saveTasksAndCheckpoints saves tasks[i] with checkpoints[i] in order and
// returns how many leading pairs were saved. Stores without a batch method
// save pair by pair, so wrappers that intercept single saves still see each.
func saveTasksAndCheckpoints(store Store, tasks []*Task, checkpoints []*Checkpoint) (int, error) {
	if batchStore, ok := store.(interface {
		SaveTasksAndCheckpoints([]*Task, []*Checkpoint) (int, error)
	}); ok {
		return batchStore.SaveTasksAndCheckpoints(tasks, checkpoints)
	}
	for i := range tasks {
		if err := saveTaskAndCheckpoint(store, tasks[i], checkpoints[i]); err != nil {
			return i, err
		}
	}
	return len(tasks), nil
}

// Checkpoint stores a durable snapshot of task execution state at a consistent frontier.
type Checkpoint struct {
	ID        string               `json:"id"`
	TaskID    string               `json:"task_id"`
	Sequence  int                  `json:"sequence"`
	Status    Status               `json:"status"`
	Graph     *scheduler.TaskGraph `json:"graph,omitempty"`
	Subtasks  []SubtaskResult      `json:"subtasks"`
	Outputs   map[string]string    `json:"outputs"`
	Frontier  []string             `json:"frontier"`
	Error     string               `json:"error,omitempty"`
	Resumable bool                 `json:"resumable"`
	Timestamp time.Time            `json:"timestamp"`
}

func computeFrontier(t *Task) []string {
	completed := make(map[string]bool)
	for _, s := range t.Subtasks {
		if s.Status == StatusCompleted {
			completed[s.Assignment.Subtask.ID] = true
		}
	}
	if t.Graph != nil {
		readyNodes := t.Graph.ReadyNodes(completed)
		frontier := make([]string, 0, len(readyNodes))
		for _, node := range readyNodes {
			frontier = append(frontier, node.ID)
		}
		return frontier
	}
	var frontier []string
	for _, s := range t.Subtasks {
		if s.Status == StatusCompleted {
			continue
		}
		allDepsDone := true
		for _, dep := range s.Assignment.Subtask.DependsOn {
			if !completed[dep] {
				allDepsDone = false
				break
			}
		}
		if allDepsDone {
			frontier = append(frontier, s.Assignment.Subtask.ID)
		}
	}
	return frontier
}

func collectOutputs(t *Task) map[string]string {
	outputs := make(map[string]string)
	for _, s := range t.Subtasks {
		if s.Status == StatusCompleted && s.Output != "" {
			outputs[s.Assignment.Subtask.ID] = s.Output
		}
	}
	return outputs
}

func checkpointForTask(t *Task) *Checkpoint {
	outputs := collectOutputs(t)
	frontier := computeFrontier(t)
	seq := len(outputs)
	cpID := fmt.Sprintf("cp-%s-%d", t.ID, seq)
	resumable := t.Status != StatusCompleted && !t.HasUnknownDispatchOutcome()

	cp := &Checkpoint{
		ID:        cpID,
		TaskID:    t.ID,
		Sequence:  seq,
		Status:    t.Status,
		Graph:     t.Graph,
		Subtasks:  append([]SubtaskResult(nil), t.Subtasks...),
		Outputs:   outputs,
		Frontier:  frontier,
		Error:     t.Error,
		Resumable: resumable,
		Timestamp: time.Now(),
	}

	t.LastCheckpoint = cpID
	t.Resumable = resumable

	return cp
}

// GetCheckpoints returns all checkpoints for a task ordered by timestamp.
func (m *Manager) GetCheckpoints(taskID string) ([]Checkpoint, error) {
	if m.store == nil {
		return nil, nil
	}
	out, err := m.store.Checkpoints(taskID)
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Sequence < out[j].Sequence
	})
	return out, nil
}

// GetLatestCheckpoint returns the most recent checkpoint for a task.
func (m *Manager) GetLatestCheckpoint(taskID string) (*Checkpoint, error) {
	if m.store == nil {
		return nil, nil
	}
	return m.store.LatestCheckpoint(taskID)
}

// ResumableTasks returns all tasks eligible for resumption.
func (m *Manager) ResumableTasks() []*Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*Task
	for _, t := range m.tasks {
		if t.Resumable && t.Status != StatusCompleted {
			out = append(out, cloneTask(t))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].UpdatedAt.After(out[j].UpdatedAt)
	})
	return out
}

// ResumeTaskChecked restores an interrupted or failed task to running state
// from its last consistent checkpoint, leaving completed subtasks intact. A
// task with no unfinished subtask has nothing to dispatch, so it returns to
// its approval gate or is synthesized before the call returns. If the resumed
// state cannot be saved, the task is left as it was and can be resumed again.
func (m *Manager) ResumeTaskChecked(taskID string) (*Task, error) {
	t, ok := m.lockTaskForUpdate(taskID)
	if !ok {
		return nil, fmt.Errorf("taskmgr: task %s not found", taskID)
	}
	resumed, finalize, err := m.resumeTaskLocked(t)
	taskCtx := t.ctx
	m.unlockTaskForUpdate(t)
	if err != nil || finalize == nil {
		return resumed, err
	}
	if err := m.finishSynthesis(taskID, taskCtx, resumed, finalize, nil); err != nil {
		return nil, err
	}
	current, _ := m.Get(taskID)
	return current, nil
}

func (m *Manager) resumeTaskLocked(t *Task) (*Task, Finalizer, error) {
	if t.HasUnknownDispatchOutcome() {
		return nil, nil, fmt.Errorf("taskmgr: task %s: %w", t.ID, ErrOutcomeUnknown)
	}
	if t.Status == StatusCompleted {
		return nil, nil, fmt.Errorf("taskmgr: task %s is already completed: %w", t.ID, ErrNotResumable)
	}
	if !t.Resumable {
		return nil, nil, fmt.Errorf("taskmgr: task %s is not marked resumable: %w", t.ID, ErrNotResumable)
	}
	// Live tasks are also marked resumable; resuming one would reset in-flight
	// subtasks to pending and dispatch them a second time.
	if t.Status != StatusFailed && t.Status != StatusCancelled {
		return nil, nil, fmt.Errorf("taskmgr: task %s is %s: %w", t.ID, t.Status, ErrNotResumable)
	}
	previous := cloneTask(t)

	// Reset task state back to running
	t.Status = StatusRunning
	t.Error = ""
	t.UpdatedAt = time.Now()

	// Reset incomplete subtasks back to pending so they can be dispatched
	unfinished := false
	for i := range t.Subtasks {
		if t.Subtasks[i].Status != StatusCompleted {
			t.Subtasks[i].Status = StatusPending
			t.Subtasks[i].Error = ""
			unfinished = true
		}
	}
	var finalize Finalizer
	if !unfinished {
		t.Result = aggregateOutputs(t.Subtasks)
		switch {
		case t.RequireApproval:
			t.Status = StatusAwaitingApproval
		case m.finalizer != nil:
			finalize = m.finalizer
			t.Status = StatusSynthesis
		default:
			t.Status = StatusCompleted
			t.Resumable = false
		}
	}

	signalChanged(t)
	if _, err := m.persistTaskAndCheckpointLocked(t); err != nil {
		// The caller dispatches nothing after this error. The task lock is
		// still held, so no other writer has seen the resumed state.
		restoreTaskOutcome(t, previous)
		signalChanged(t)
		return nil, nil, err
	}
	// The superseded context is replaced only once the resume is durable, so
	// a failed resume leaves it untouched.
	if t.cancel != nil {
		t.cancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.ctx = ctx
	t.cancel = cancel
	return cloneTask(t), finalize, nil
}

// restoreTaskOutcome undoes an in-memory status change whose write failed.
// previous is a clone taken under the same task lock before the change.
func restoreTaskOutcome(t, previous *Task) {
	t.Status, t.Error, t.Result = previous.Status, previous.Error, previous.Result
	t.Resumable, t.UpdatedAt = previous.Resumable, previous.UpdatedAt
	for i := range t.Subtasks {
		t.Subtasks[i].Status = previous.Subtasks[i].Status
		t.Subtasks[i].Error = previous.Subtasks[i].Error
	}
}
