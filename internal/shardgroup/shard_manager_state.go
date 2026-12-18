package shardgroup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/shard"
)

// IsIdle reports whether no shard group or shard operation prevents an
// executable update.
func (m *ShardManager) IsIdle() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for id, group := range m.groups {
		if m.operations[id] || (group.State != ShardGroupStopped && group.State != ShardGroupFailed) {
			return false
		}
		for _, member := range group.Members {
			if member.Started {
				return false
			}
		}
	}
	return true
}

// AcquireRequest reserves the single in-flight request slot for a ready group.
// The returned release function is safe to call more than once.
//
// Parameters: ctx (context.Context) controls waiting; id (string) is the
// shard-group ID.
// Returns: a release function, or an error if the group is missing, unavailable,
// or the context is canceled.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [shard_manager_test.go](shard_manager_test.go).
func (m *ShardManager) AcquireRequest(ctx context.Context, id string) (func(), error) {
	m.mu.RLock()
	group, exists := m.groups[id]
	gate := m.requestGates[id]
	m.mu.RUnlock()
	if !exists {
		return nil, errShardGroupNotFound
	}
	if group.State != ShardGroupReady || gate == nil {
		return nil, errShardGroupUnavailable
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-gate:
	}
	m.mu.RLock()
	group, exists = m.groups[id]
	stillReady := exists && group.State == ShardGroupReady && m.requestGates[id] == gate
	m.mu.RUnlock()
	if !stillReady {
		gate <- struct{}{}
		return nil, errShardGroupUnavailable
	}
	m.recordActivity(id)
	var once sync.Once
	return func() {
		once.Do(func() {
			// Long generations count as use until they finish.
			m.recordActivity(id)
			gate <- struct{}{}
		})
	}, nil
}

// AcquireRequestContext reserves the group's request slot like AcquireRequest
// and returns a context for the request's upstream calls. The context is
// cancelled with errShardGroupDegraded when the group stays degraded past
// shardDegradedRequestGrace, so the holder returns and releases the slot.
//
// Parameters: ctx (context.Context) controls waiting and is the parent of the
// returned context; id (string) is the shard-group ID.
// Returns: the request context and a release function that is safe to call
// more than once, or the AcquireRequest error.
func (m *ShardManager) AcquireRequestContext(ctx context.Context, id string) (context.Context, func(), error) {
	release, err := m.AcquireRequest(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	requestCtx, cancel := context.WithCancelCause(ctx)
	m.mu.Lock()
	m.requestCancels[id] = cancel
	m.mu.Unlock()
	var once sync.Once
	return requestCtx, func() {
		once.Do(func() {
			// The slot admits one holder, so the entry is this request's
			// until the slot is released below.
			m.mu.Lock()
			delete(m.requestCancels, id)
			m.mu.Unlock()
			cancel(nil)
			release()
		})
	}, nil
}

// cancelRequestAfterGrace cancels the request holding a degraded group's slot
// once the group has been degraded for shardDegradedRequestGrace. It does not
// wait for the request to return; a later health sweep tears the group down
// after the slot is released.
//
// Returns: whether a request was cancelled.
func (m *ShardManager) cancelRequestAfterGrace(id string, now time.Time) bool {
	m.mu.Lock()
	since, known := m.degradedSince[id]
	if !known {
		m.degradedSince[id] = now
	}
	cancel := m.requestCancels[id]
	m.mu.Unlock()
	if !known || cancel == nil || now.Sub(since) < shardDegradedRequestGrace {
		return false
	}
	cancel(errShardGroupDegraded)
	return true
}

func (m *ShardManager) recordActivity(id string) {
	now := time.Now()
	m.activityMu.Lock()
	m.activity[id] = now
	m.activityMu.Unlock()
}

// LastActivity reports when the group last began or finished serving a
// request, or when this process first saw it. The value is process-local, so
// every group receives a full idle window after a restart.
func (m *ShardManager) LastActivity(id string) (time.Time, bool) {
	m.activityMu.Lock()
	at, ok := m.activity[id]
	m.activityMu.Unlock()
	return at, ok
}

// NodeStatus returns the current registry snapshot for id.
func (m *ShardManager) NodeStatus(id string) (cluster.NodeStatus, bool) {
	return m.registry.Get(id)
}

// RequestInFlight reports whether a request currently holds the group's
// single request slot.
func (m *ShardManager) RequestInFlight(id string) bool {
	m.mu.RLock()
	gate := m.requestGates[id]
	m.mu.RUnlock()
	if gate == nil {
		return false
	}
	select {
	case <-gate:
		gate <- struct{}{}
		return false
	default:
		return true
	}
}

func (m *ShardManager) waitForRequestIdle(ctx context.Context, id string) error {
	m.mu.RLock()
	gate := m.requestGates[id]
	m.mu.RUnlock()
	if gate == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-gate:
		gate <- struct{}{}
		return nil
	}
}

func (m *ShardManager) mutate(id string, change func(*ShardGroup)) error {
	m.mu.Lock()
	group, ok := m.groups[id]
	if !ok {
		m.mu.Unlock()
		return errShardGroupNotFound
	}
	change(&group)
	group.UpdatedAt = time.Now().UTC()
	m.groups[id] = cloneShardGroup(group)
	m.mu.Unlock()
	return m.persistCurrent(id)
}

func (m *ShardManager) persistCurrent(id string) error {
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	m.mu.RLock()
	group, ok := m.groups[id]
	m.mu.RUnlock()
	if !ok {
		return nil
	}
	payload, err := json.Marshal(group)
	if err != nil {
		return fmt.Errorf("encode shard group %s: %w", id, err)
	}
	if err := m.store.SaveShardGroup(id, payload); err != nil {
		return fmt.Errorf("persist shard group %s: %w", id, err)
	}
	return nil
}

func (m *ShardManager) beginOperation(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.groups[id]; !ok {
		return errShardGroupNotFound
	}
	if m.operations[id] {
		return errShardGroupOperation
	}
	m.operations[id] = true
	return nil
}

func (m *ShardManager) finishOperation(id string) {
	m.mu.Lock()
	delete(m.operations, id)
	m.mu.Unlock()
}

// completeOperation publishes the terminal state and releases its operation
// together, after the persistence attempt. Observers can act on it immediately.
func (m *ShardManager) completeOperation(id string, change func(*ShardGroup)) error {
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	m.mu.RLock()
	group, ok := m.groups[id]
	group = cloneShardGroup(group)
	m.mu.RUnlock()
	if !ok {
		return errShardGroupNotFound
	}
	change(&group)
	group.UpdatedAt = time.Now().UTC()
	payload, err := json.Marshal(group)
	if err != nil {
		err = fmt.Errorf("encode shard group %s: %w", id, err)
	} else if saveErr := m.store.SaveShardGroup(id, payload); saveErr != nil {
		err = fmt.Errorf("persist shard group %s: %w", id, saveErr)
	}
	m.mu.Lock()
	m.groups[id] = cloneShardGroup(group)
	delete(m.operations, id)
	m.mu.Unlock()
	return err
}

func (m *ShardManager) releaseReservation(id string) {
	m.mu.Lock()
	reservation := m.reservations[id]
	delete(m.reservations, id)
	delete(m.verified, id)
	m.mu.Unlock()
	if reservation != nil {
		reservation.Release()
	}
}

func (m *ShardManager) removeInMemory(id string) {
	m.mu.Lock()
	delete(m.groups, id)
	delete(m.verified, id)
	delete(m.recovery, id)
	delete(m.operations, id)
	delete(m.requestGates, id)
	delete(m.requestCancels, id)
	delete(m.degradedSince, id)
	m.mu.Unlock()
	m.activityMu.Lock()
	delete(m.activity, id)
	m.activityMu.Unlock()
}

func newShardRequestGate() chan struct{} {
	gate := make(chan struct{}, 1)
	gate <- struct{}{}
	return gate
}

func newShardGroupID() (string, error) {
	value := make([]byte, 12)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return "shard-" + hex.EncodeToString(value), nil
}

func cloneShardGroup(group ShardGroup) ShardGroup {
	group.PinnedNodes = append([]string(nil), group.PinnedNodes...)
	group.Rationale = append([]string(nil), group.Rationale...)
	group.Members = append([]ShardGroupMember(nil), group.Members...)
	group.Plan.Nodes = append([]shard.NodePlan(nil), group.Plan.Nodes...)
	for i := range group.Plan.Nodes {
		group.Plan.Nodes[i].Devices = append([]shard.DeviceAllocation(nil), group.Plan.Nodes[i].Devices...)
	}
	group.Plan.Rationale = append([]string(nil), group.Plan.Rationale...)
	return group
}

var errShardGroupNotFound = errors.New("shard group not found")
