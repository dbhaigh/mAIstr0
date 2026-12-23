package taskmgr

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/memory"
)

// MergeMissing imports tasks that are not already present. It is intended for
// collecting history from peers without allowing stale replicas to overwrite
// the current coordinator's task state.
func (m *Manager) MergeMissing(tasks []*Task) error {
	return m.MergeMissingFrom(tasks, "task:legacy")
}

func (m *Manager) MergeMissingFrom(tasks []*Task, sourceOrigin string) error {
	return m.syncTasks(tasks, false, false, sourceOrigin)
}

// MergeFromReplica imports missing tasks and newer peer updates while
// protecting coordinator state from a replica's restart-recovery status.
func (m *Manager) MergeFromReplica(tasks []*Task) error {
	return m.MergeFromReplicaFrom(tasks, "task:legacy")
}

func (m *Manager) MergeFromReplicaFrom(tasks []*Task, sourceOrigin string) error {
	return m.syncTasks(tasks, false, true, sourceOrigin)
}

// ReplaceFromSync applies an authoritative coordinator snapshot to this
// replica, even if its local copy has a newer timestamp from restart recovery.
func (m *Manager) ReplaceFromSync(tasks []*Task) error {
	return m.ReplaceFromSyncFrom(tasks, "task:legacy")
}

func (m *Manager) ReplaceFromSyncFrom(tasks []*Task, sourceOrigin string) error {
	return m.syncTasks(tasks, true, false, sourceOrigin)
}

// syncPersistBatch bounds how many accepted tasks are prepared under the
// manager lock and then saved together. A store that saves them in one
// transaction pays for one durable commit per batch instead of one per task.
const syncPersistBatch = 256

func (m *Manager) syncTasks(tasks []*Task, replace, mergeReplicas bool, sourceOrigin string) error {
	if sourceOrigin == "" {
		sourceOrigin = "task:legacy"
	}
	m.persistGate.Lock()
	defer m.persistGate.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	var replicaAccepted []bool
	if mergeReplicas {
		// replicaMergeDecisions returns a slice of booleans parallel to
		// tasks indicating which replicas were accepted. A non-nil error
		// here means the merge logic itself failed; the caller below uses
		// the length of replicaAccepted to drive the loop, so a short or
		// nil slice simply means no replicas merge, which is safe.
		replicaAccepted, _ = replicaMergeDecisions(m.tasks, tasks)
	}

	// pending holds accepted tasks that are not installed yet, so a later
	// duplicate in the same batch is compared with the state it would replace.
	pending := make(map[string]*Task)
	batch := make([]*Task, 0, min(len(tasks), syncPersistBatch))
	// A replica that encodes like the current task is skipped. The encoders
	// reuse their buffers across tasks instead of allocating two encodings
	// per comparison.
	var currentJSON, incomingJSON bytes.Buffer
	currentEncoder, incomingEncoder := json.NewEncoder(&currentJSON), json.NewEncoder(&incomingJSON)
	var inputErr error
	for index, incoming := range tasks {
		if incoming == nil || incoming.ID == "" {
			inputErr = fmt.Errorf("taskmgr: synchronized task has no id")
			break
		}
		if incoming.Origin == "" || incoming.Sequence == 0 {
			incoming.Origin = sourceOrigin
			incoming.Sequence = m.nextSyncSequenceLocked(sourceOrigin)
		} else if incoming.Sequence > m.syncSeq[incoming.Origin] {
			m.syncSeq[incoming.Origin] = incoming.Sequence
		}
		current, exists := pending[incoming.ID]
		if !exists {
			current, exists = m.tasks[incoming.ID]
		}
		if exists && !replace {
			if !mergeReplicas || !replicaAccepted[index] {
				continue
			}
		}
		if exists && replace && (losesExecutionEvidence(current, incoming) ||
			(incoming.Origin == current.Origin && incoming.Sequence < current.Sequence)) {
			continue
		}
		if exists && replace {
			currentJSON.Reset()
			incomingJSON.Reset()
			if err := currentEncoder.Encode(current); err != nil {
				inputErr = fmt.Errorf("taskmgr: encode local task %s: %w", current.ID, err)
				break
			}
			if err := incomingEncoder.Encode(incoming); err != nil {
				inputErr = fmt.Errorf("taskmgr: encode synchronized task %s: %w", incoming.ID, err)
				break
			}
			if bytes.Equal(currentJSON.Bytes(), incomingJSON.Bytes()) {
				continue
			}
		}

		task := cloneTask(incoming)
		task.persistMu = &sync.Mutex{}
		orphaned := mergeReplicas && !exists &&
			(task.Status == StatusPending || task.Status == StatusRunning || task.Status == StatusSynthesis)
		if mergeReplicas && !exists {
			interruptOrphanedTask(task)
		}
		if orphaned {
			task.Origin = m.syncOrigin
			task.Sequence = m.nextSyncSequenceLocked(task.Origin)
		}
		task.ctx, task.cancel = context.WithCancel(context.Background())
		task.changed = make(chan struct{})
		if task.Status == StatusCompleted || task.Status == StatusFailed || task.Status == StatusCancelled {
			task.cancel()
		}
		batch = append(batch, task)
		pending[task.ID] = task
		if len(batch) == syncPersistBatch {
			if err := m.installSyncedTasksLocked(batch); err != nil {
				return err
			}
			batch = batch[:0]
			clear(pending)
		}
	}
	// As with per-task saves, an earlier persistence failure takes precedence
	// over a malformed record later in the input.
	if err := m.installSyncedTasksLocked(batch); err != nil {
		return err
	}
	return inputErr
}

// installSyncedTasksLocked saves a batch of accepted tasks and then installs
// them in order. The tasks are not visible yet, so they are saved without
// snapshot copies. mu is released during the store write; the caller's
// exclusive persistGate keeps every other task writer out. Only the prefix
// that was saved is installed, as a task-by-task merge that stopped at the
// failing write would have done.
func (m *Manager) installSyncedTasksLocked(batch []*Task) error {
	if len(batch) == 0 {
		return nil
	}
	saved, err := len(batch), error(nil)
	if m.store != nil {
		checkpoints := make([]*Checkpoint, len(batch))
		for i, task := range batch {
			checkpoints[i] = checkpointForTask(task)
		}
		m.mu.Unlock()
		saved, err = saveTasksAndCheckpoints(m.store, batch, checkpoints)
		m.mu.Lock()
	}
	for _, task := range batch[:saved] {
		if previous := m.tasks[task.ID]; previous != nil && previous.cancel != nil {
			previous.cancel()
		}
		m.tasks[task.ID] = task
		if sequence := taskSequence(task.ID); sequence > m.seq {
			m.seq = sequence
		}
	}
	if saved > 0 {
		m.invalidateRecentTasksLocked()
	}
	if err != nil {
		for _, task := range batch[saved:] {
			task.cancel()
		}
		return fmt.Errorf("taskmgr: persist task and checkpoint %s: %w", batch[saved].ID, err)
	}
	return nil
}

func (m *Manager) nextSyncSequenceLocked(origin string) uint64 {
	m.syncSeq[origin]++
	return m.syncSeq[origin]
}

func (m *Manager) Watermarks() map[string]uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.watermarksLocked()
}

func (m *Manager) watermarksLocked() map[string]uint64 {
	watermarks := make(map[string]uint64)
	for _, task := range m.tasks {
		if task.Origin != "" && task.Sequence > watermarks[task.Origin] {
			watermarks[task.Origin] = task.Sequence
		}
	}
	return watermarks
}

func (m *Manager) SnapshotSince(watermarks map[string]uint64) []*Task {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tasks := make([]*Task, 0)
	for _, task := range m.tasks {
		if unseenBy(task, watermarks) {
			tasks = append(tasks, cloneTask(task))
		}
	}
	return tasks
}

func (m *Manager) SnapshotForPeer(version int, watermarks map[string]uint64) []*Task {
	tasks, _ := m.SnapshotAndWatermarksForPeer(version, watermarks)
	return tasks
}

func (m *Manager) SnapshotAndWatermarksForPeer(version int, watermarks map[string]uint64) ([]*Task, map[string]uint64) {
	tasks := m.All()
	localWatermarks := SnapshotWatermarks(tasks)
	if !filtersForPeer(version, watermarks, localWatermarks) {
		return tasks, localWatermarks
	}
	filtered := make([]*Task, 0)
	for _, task := range tasks {
		if unseenBy(task, watermarks) {
			filtered = append(filtered, task)
		}
	}
	return filtered, localWatermarks
}

// filtersForPeer reports whether a peer's snapshot may omit the tasks the peer
// already has. A peer that cannot sync incrementally, or that is ahead of the
// local history for any origin, gets the complete history.
func filtersForPeer(version int, peer, local map[string]uint64) bool {
	if !memory.SupportsIncrementalSync(version) {
		return false
	}
	for origin, sequence := range peer {
		if sequence > local[origin] {
			return false
		}
	}
	return true
}

// unseenBy reports whether a peer at watermarks lacks task. Tasks without an
// origin sequence are always sent.
func unseenBy(task *Task, watermarks map[string]uint64) bool {
	return task.Origin == "" || task.Sequence == 0 || task.Sequence > watermarks[task.Origin]
}

func SnapshotWatermarks(tasks []*Task) map[string]uint64 {
	watermarks := make(map[string]uint64)
	for _, task := range tasks {
		if task != nil && task.Origin != "" && task.Sequence > watermarks[task.Origin] {
			watermarks[task.Origin] = task.Sequence
		}
	}
	return watermarks
}

func FilterTaskWatermarks(watermarks map[string]uint64) map[string]uint64 {
	filtered := make(map[string]uint64)
	for origin, sequence := range watermarks {
		if strings.HasPrefix(origin, "task:") {
			filtered[origin] = sequence
		}
	}
	return filtered
}

// replicaMergeDecisions reports, in order, which incoming replica tasks a merge
// applies. latest holds the state each accepted task ID would have afterwards;
// tasks that are new to current are interrupted, as the merge installs them.
// Neither current nor incoming is modified or copied beyond those new tasks.
func replicaMergeDecisions(current map[string]*Task, incoming []*Task) ([]bool, map[string]*Task) {
	latest := make(map[string]*Task)
	accepted := make([]bool, len(incoming))
	for index, task := range incoming {
		if task == nil || task.ID == "" {
			continue
		}
		existing, exists := latest[task.ID]
		if !exists {
			existing, exists = current[task.ID]
		}
		if exists && !replicaOutranks(existing, task) {
			continue
		}
		accepted[index] = true
		if !exists {
			task = cloneTask(task)
			interruptOrphanedTask(task)
		}
		latest[task.ID] = task
	}
	return accepted, latest
}

// A newer replica clock does not prove that a previous execution stopped.
// A completed result can still reconcile an interrupted replica.
func losesExecutionEvidence(current, incoming *Task) bool {
	if incoming.Status == StatusCompleted {
		return false
	}
	if current.Status == StatusCompleted || current.HasUnknownDispatchOutcome() {
		return true
	}
	for _, subtask := range current.Subtasks {
		for _, attempt := range subtask.Attempts {
			if attempt.Status != DispatchAttemptRunning {
				continue
			}
			if current.Origin != incoming.Origin || incoming.Sequence <= current.Sequence {
				return true
			}
			found := false
			for _, next := range incoming.Subtasks {
				if next.Assignment.Subtask.ID != subtask.Assignment.Subtask.ID {
					continue
				}
				for _, record := range next.Attempts {
					if record.ID == attempt.ID && record.NodeID == attempt.NodeID && record.Number == attempt.Number {
						found = true
						break
					}
				}
				break
			}
			if !found {
				return true
			}
		}
	}
	return false
}

func replicaOutranks(current, incoming *Task) bool {
	if isInterruptedTask(incoming) || losesExecutionEvidence(current, incoming) {
		return false
	}
	if isInterruptedTask(current) {
		if incoming.Origin != "" && incoming.Origin == current.Origin &&
			incoming.Sequence < current.Sequence {
			return false
		}
		if incoming.Status == StatusCompleted || incoming.Status == StatusAwaitingApproval ||
			incoming.Status == StatusCancelled || incoming.Status == StatusFailed {
			return true
		}
		return completedSubtaskCount(incoming) > completedSubtaskCount(current)
	}
	if incoming.Origin != "" && incoming.Origin == current.Origin &&
		incoming.Sequence != current.Sequence {
		return incoming.Sequence > current.Sequence
	}
	if incoming.UpdatedAt.After(current.UpdatedAt) {
		return true
	}
	if incoming.UpdatedAt.Equal(current.UpdatedAt) {
		return completedSubtaskCount(incoming) > completedSubtaskCount(current) ||
			taskStatusRank(incoming.Status) > taskStatusRank(current.Status)
	}
	return false
}

func isInterruptedTask(task *Task) bool {
	return task.Error == interruptedTaskError || task.Error == coordinatorChangedTaskError ||
		task.Error == ErrOutcomeUnknown.Error()
}

func interruptOrphanedTask(task *Task) {
	now := time.Now()
	for i := range task.Subtasks {
		for j := range task.Subtasks[i].Attempts {
			markDispatchAttemptOutcomeUnknown(&task.Subtasks[i].Attempts[j], now)
		}
	}
	hasUnknown := task.HasUnknownDispatchOutcome()
	if hasUnknown {
		task.Status = StatusFailed
		task.Error = ErrOutcomeUnknown.Error()
		task.Resumable = false
		for i := range task.Subtasks {
			if task.Subtasks[i].Status == StatusPending || task.Subtasks[i].Status == StatusRunning {
				task.Subtasks[i].Status = StatusFailed
				task.Subtasks[i].Error = coordinatorChangedTaskError
			}
			if subtaskHasUnknownDispatchOutcome(&task.Subtasks[i]) {
				task.Subtasks[i].Status = StatusFailed
				task.Subtasks[i].Error = ErrOutcomeUnknown.Error()
			}
		}
		task.UpdatedAt = now
		return
	}
	switch task.Status {
	case StatusPending, StatusRunning, StatusSynthesis:
		task.Status = StatusFailed
		task.Error = coordinatorChangedTaskError
		task.Resumable = true
		for i := range task.Subtasks {
			if task.Subtasks[i].Status == StatusPending || task.Subtasks[i].Status == StatusRunning {
				task.Subtasks[i].Status = StatusFailed
				task.Subtasks[i].Error = coordinatorChangedTaskError
			}
		}
		task.UpdatedAt = time.Now()
	}
}

func completedSubtaskCount(task *Task) int {
	completed := 0
	for _, subtask := range task.Subtasks {
		if subtask.Status == StatusCompleted {
			completed++
		}
	}
	return completed
}

func taskStatusRank(status Status) int {
	switch status {
	case StatusCompleted:
		return 6
	case StatusAwaitingApproval:
		return 5
	case StatusSynthesis:
		return 4
	case StatusFailed, StatusCancelled:
		return 3
	case StatusRunning:
		return 2
	case StatusPending:
		return 1
	default:
		return 0
	}
}
