package shardgroup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/shard"
)

// Stop retains the group configuration and waits for active inference before
// stopping the head and then its workers.
//
// Parameters: ctx (context.Context) bounds the wait and stop operations; id
// (string) is the shard-group ID.
// Returns: the updated group, or an error if another operation is active,
// requests do not drain, or a member cannot be stopped.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [shard_lifecycle_test.go](shard_lifecycle_test.go).
func (m *ShardManager) Stop(ctx context.Context, id string) (ShardGroup, error) {
	if err := m.beginOperation(id); err != nil {
		return ShardGroup{}, err
	}
	defer m.finishOperation(id)
	return m.stopGroup(ctx, id)
}

func (m *ShardManager) stopGroup(ctx context.Context, id string) (ShardGroup, error) {
	group, _ := m.Get(id)
	if group.State == ShardGroupStopped {
		return group, nil
	}
	if err := m.mutate(id, func(current *ShardGroup) { current.State = ShardGroupStopping }); err != nil {
		return group, err
	}
	if err := m.waitForRequestIdle(ctx, id); err != nil {
		// No process has been stopped yet; restore the previous availability.
		restoreErr := m.mutate(id, func(current *ShardGroup) {
			current.State = group.State
			current.Error = group.Error
		})
		result, _ := m.Get(id)
		return result, errors.Join(fmt.Errorf("wait for shard group requests: %w", err), restoreErr)
	}
	stopErr := m.stopMembers(ctx, group, false)
	if stopErr == nil {
		m.releaseReservation(id)
	}
	persistErr := m.mutate(id, func(current *ShardGroup) {
		if stopErr != nil {
			current.State = ShardGroupFailed
			current.Error = "stop failed: " + stopErr.Error()
		} else {
			current.State = ShardGroupStopped
			current.Error = ""
		}
	})
	result, _ := m.Get(id)
	return result, errors.Join(stopErr, persistErr)
}

// Start starts a stopped or failed shard group. A group that is already ready
// is returned unchanged.
//
// Parameters: ctx (context.Context) bounds provisioning and startup; id
// (string) is the shard-group ID.
// Returns: the updated group, or an error for an invalid state, unavailable
// members, or a failed start.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [shard_lifecycle_test.go](shard_lifecycle_test.go).
func (m *ShardManager) Start(ctx context.Context, id string) (ShardGroup, error) {
	return m.startOrRestart(ctx, id, false)
}

// Restart stops and starts the shard group identified by id.
//
// Parameters: ctx (context.Context) bounds drain, stop, and startup; id
// (string) is the shard-group ID.
// Returns: the updated group, or an error if stop or startup fails.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [shard_lifecycle_test.go](shard_lifecycle_test.go).
func (m *ShardManager) Restart(ctx context.Context, id string) (ShardGroup, error) {
	return m.startOrRestart(ctx, id, true)
}

func (m *ShardManager) startOrRestart(ctx context.Context, id string, restart bool) (ShardGroup, error) {
	if err := m.beginOperation(id); err != nil {
		return ShardGroup{}, err
	}
	defer m.finishOperation(id)
	group, _ := m.Get(id)
	if !restart && group.State == ShardGroupReady {
		return group, nil
	}
	if !restart && group.State != ShardGroupStopped && group.State != ShardGroupFailed {
		return group, fmt.Errorf("%w: start requires a stopped or failed group", errShardGroupConflict)
	}
	if group.State != ShardGroupStopped {
		var err error
		group, err = m.stopGroup(ctx, id)
		if err != nil {
			return group, err
		}
	}
	request := CreateShardGroupRequest{
		Model: group.Model, Mode: group.Mode, PinnedNodes: group.PinnedNodes,
		RequireAllNodes: len(group.PinnedNodes) > 0,
	}
	if group.Mode == shard.ModeLlamaCPPRPC {
		for _, member := range group.Members {
			if member.Role == "head" {
				request.HeadNodeID, request.HeadEngineID = member.NodeID, member.EngineID
				break
			}
		}
	}
	m.mu.Lock()
	for otherID, other := range m.groups {
		if otherID != id && strings.EqualFold(other.Model.Name, group.Model.Name) &&
			(other.State != ShardGroupFailed || m.operations[otherID]) {
			m.mu.Unlock()
			return group, fmt.Errorf("%w: another group owns model %q; delete the other group first", errShardGroupConflict, group.Model.Name)
		}
	}
	current := m.groups[id]
	current.State, current.Error, current.UpdatedAt = ShardGroupPlanning, "", time.Now().UTC()
	m.groups[id] = current
	m.mu.Unlock()
	if err := m.persistCurrent(id); err != nil {
		return m.failCreate(ctx, id, err)
	}
	return m.startGroup(ctx, id, request)
}

func (m *ShardManager) claimMembers(id string, plan shard.ShardPlan, members []ShardGroupMember) error {
	m.mu.Lock()
	owners := m.engineOwnersLocked(id)
	for _, member := range members {
		if owner, owned := owners[shardEngineKey{member.NodeID, member.EngineID}]; owned {
			m.mu.Unlock()
			return fmt.Errorf("%w: engine %s on node %s belongs to group %s", errShardGroupConflict, member.EngineID, member.NodeID, owner)
		}
	}
	group := m.groups[id]
	group.Plan, group.Members = plan, members
	group.Rationale = append([]string(nil), plan.Rationale...)
	group.Error, group.State, group.UpdatedAt = "", ShardGroupStartingWorkers, time.Now().UTC()
	m.groups[id] = cloneShardGroup(group)
	m.mu.Unlock()
	return m.persistCurrent(id)
}

// shardEngineKey identifies one managed engine on one node.
type shardEngineKey struct{ nodeID, engineID string }

// engineOwners returns a snapshot of the managed engines that groups other than
// excludeID hold. Placement uses it to skip those engines; claimMembers
// re-checks ownership under m.mu because the snapshot can become stale while
// placement lists engines over the network.
func (m *ShardManager) engineOwners(excludeID string) map[shardEngineKey]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.engineOwnersLocked(excludeID)
}

// engineOwnersLocked maps each engine held by a group other than excludeID to
// that group's ID. A stopped group holds no engines; a failed group holds only
// the members it started, which may still be running. The caller holds m.mu.
func (m *ShardManager) engineOwnersLocked(excludeID string) map[shardEngineKey]string {
	owners := make(map[shardEngineKey]string)
	for otherID, other := range m.groups {
		if otherID == excludeID || other.State == ShardGroupStopped {
			continue
		}
		for _, member := range other.Members {
			if other.State == ShardGroupFailed && !member.Started {
				continue
			}
			owners[shardEngineKey{member.NodeID, member.EngineID}] = otherID
		}
	}
	return owners
}
