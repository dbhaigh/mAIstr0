package shardgroup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/nodeagent/supervisor"
)

// Recover verifies persisted groups against current node and supervisor state
// before restoring readiness and member-capacity reservations.
//
// Parameters: ctx (context.Context) bounds verification, cleanup, and capacity
// reservation requests.
// Returns: joined errors for groups that could not be verified or recovered.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [shard_manager_test.go](shard_manager_test.go).
func (m *ShardManager) Recover(ctx context.Context) error {
	var result error
	for _, group := range m.List() {
		if err := httpx.CheckWriteFence(ctx); err != nil {
			return errors.Join(result, err)
		}
		m.mu.RLock()
		previousState, pending := m.recovery[group.ID]
		m.mu.RUnlock()
		if !pending {
			continue
		}
		if previousState == ShardGroupFailed || group.State == ShardGroupFailed || group.State == ShardGroupStopped {
			m.mu.Lock()
			m.verified[group.ID] = true
			delete(m.recovery, group.ID)
			m.mu.Unlock()
			continue
		}
		if previousState == ShardGroupStopping {
			if err := m.stopMembers(ctx, group, false); err != nil {
				if mutateErr := m.mutate(group.ID, func(current *ShardGroup) {
					current.State = ShardGroupFailed
					current.Error = "startup cleanup failed: " + err.Error()
				}); mutateErr != nil {
					return errors.Join(err, mutateErr)
				}
				continue
			}
			m.releaseReservation(group.ID)
			if err := m.mutate(group.ID, func(current *ShardGroup) {
				current.State = ShardGroupStopped
				current.Error = ""
			}); err != nil {
				return fmt.Errorf("finish stopping shard group %s: %w", group.ID, err)
			}
			m.mu.Lock()
			delete(m.recovery, group.ID)
			m.mu.Unlock()
			continue
		}
		ready, verifyErr := m.verifyGroup(ctx, group)
		if err := httpx.CheckWriteFence(ctx); err != nil {
			return errors.Join(result, err)
		}
		if ready && verifyErr == nil {
			reservation, reserveErr := m.capacity.ReserveShardNodes(ctx, capacityTargets(group.Members))
			if err := httpx.CheckWriteFence(ctx); err != nil {
				if reserveErr == nil {
					reservation.Release()
				}
				return errors.Join(result, err)
			}
			if reserveErr == nil {
				// Do not admit requests until the recovered state is durable and
				// the reservation can be published with it.
				group.State, group.Error, group.UpdatedAt = ShardGroupReady, "", time.Now().UTC()
				m.persistMu.Lock()
				saveErr := m.saveGroup(group)
				m.persistMu.Unlock()
				if saveErr != nil {
					reservation.Release()
					return saveErr
				}
				if err := httpx.CheckWriteFence(ctx); err != nil {
					reservation.Release()
					return errors.Join(result, err)
				}
				m.mu.Lock()
				m.groups[group.ID] = group
				m.reservations[group.ID] = reservation
				m.verified[group.ID] = true
				delete(m.recovery, group.ID)
				m.mu.Unlock()
				continue
			}
			verifyErr = fmt.Errorf("reserve recovered member capacity: %w", reserveErr)
		}
		var err error
		if verifyErr != nil {
			err = fmt.Errorf("verify managed engines: %w", verifyErr)
		} else {
			err = errors.New("one or more managed engines are not ready")
		}
		stopErr := m.stopMembers(ctx, group, true)
		m.releaseReservation(group.ID)
		if stopErr != nil {
			err = errors.Join(err, stopErr)
		}
		if mutateErr := m.mutate(group.ID, func(current *ShardGroup) {
			current.State = ShardGroupFailed
			current.Error = "startup verification failed: " + err.Error()
		}); mutateErr != nil {
			return errors.Join(err, mutateErr)
		}
		m.mu.Lock()
		m.verified[group.ID] = true
		delete(m.recovery, group.ID)
		m.mu.Unlock()
		result = errors.Join(result, fmt.Errorf("verify shard group %s: %w", group.ID, err))
	}
	return result
}

// CheckHealth verifies ready groups and makes a member loss visible as
// degraded first. A later sweep tears down the group and marks it failed. A
// request still running on a degraded group is cancelled once the group has
// been degraded for shardDegradedRequestGrace; teardown still waits for the
// request to release its slot.
//
// Parameters: ctx (context.Context) bounds node and engine health checks and
// cleanup operations.
// Returns: joined errors from health checks and teardown operations.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [shard_manager_test.go](shard_manager_test.go).
func (m *ShardManager) CheckHealth(ctx context.Context) error {
	var result error
	for _, group := range m.List() {
		if err := httpx.CheckWriteFence(ctx); err != nil {
			return errors.Join(result, err)
		}
		m.mu.RLock()
		verified := m.verified[group.ID]
		m.mu.RUnlock()
		if !verified {
			continue
		}
		switch group.State {
		case ShardGroupReady:
			if err := m.beginOperation(group.ID); err != nil {
				continue
			}
			group, _ = m.Get(group.ID)
			if group.State != ShardGroupReady {
				m.finishOperation(group.ID)
				continue
			}
			ready, checkErr := m.verifyGroup(ctx, group)
			if err := httpx.CheckWriteFence(ctx); err != nil {
				m.finishOperation(group.ID)
				return errors.Join(result, err)
			}
			if checkErr != nil {
				result = errors.Join(result, checkErr)
			}
			if !ready {
				reason := "a shard group member is offline or its managed engine is not ready"
				if checkErr != nil {
					reason = "a shard group member readiness check failed"
				}
				if err := m.mutate(group.ID, func(current *ShardGroup) {
					current.State = ShardGroupDegraded
					current.Error = reason
				}); err != nil {
					result = errors.Join(result, err)
				}
				m.mu.Lock()
				m.degradedSince[group.ID] = time.Now()
				m.mu.Unlock()
			}
			m.finishOperation(group.ID)
		case ShardGroupDegraded:
			if err := m.beginOperation(group.ID); err != nil {
				continue
			}
			group, _ = m.Get(group.ID)
			if group.State != ShardGroupDegraded {
				m.finishOperation(group.ID)
				continue
			}
			if m.RequestInFlight(group.ID) {
				// This runs on the orchestrator's health loop. Waiting here
				// would stall offline detection and snapshots for as long as
				// the request runs; a degraded group admits no new requests,
				// so a later sweep tears it down. After the grace period the
				// request is cancelled so that sweep is not delayed until the
				// dispatch timeout.
				if m.cancelRequestAfterGrace(group.ID, time.Now()) {
					slog.WarnContext(ctx, "cancelled the request running on a degraded shard group",
						"component", "orchestrator", "group_id", group.ID, "model", group.Model.Name,
						"grace_seconds", int(shardDegradedRequestGrace.Seconds()))
				}
				m.finishOperation(group.ID)
				continue
			}
			stopErr := m.stopMembers(ctx, group, false)
			m.releaseReservation(group.ID)
			m.mu.Lock()
			delete(m.degradedSince, group.ID)
			m.mu.Unlock()
			mutateErr := m.completeOperation(group.ID, func(current *ShardGroup) {
				current.State = ShardGroupFailed
				if stopErr != nil {
					current.Error = "member loss teardown failed: " + stopErr.Error()
				}
			})
			result = errors.Join(result, stopErr, mutateErr)
		}
	}
	return result
}

func (m *ShardManager) verifyGroup(ctx context.Context, group ShardGroup) (bool, error) {
	if len(group.Members) == 0 || !m.membersHealthy(group.Members) {
		return false, nil
	}
	statuses := make(map[string]map[string]supervisor.Status)
	for _, member := range group.Members {
		if statuses[member.NodeID] == nil {
			list, err := m.engines.List(ctx, member.Address)
			if err != nil {
				return false, err
			}
			statuses[member.NodeID] = make(map[string]supervisor.Status, len(list))
			for _, status := range list {
				statuses[member.NodeID][status.ID] = status
			}
		}
		status, exists := statuses[member.NodeID][member.EngineID]
		if !exists || !strings.EqualFold(status.State, "ready") {
			return false, nil
		}
		if member.Role == "head" {
			if err := m.engines.VerifyModel(ctx, member.Address, member.EngineID, group.Model, false); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}

func (m *ShardManager) membersHealthy(members []ShardGroupMember) bool {
	for _, member := range members {
		node, exists := m.registry.Get(member.NodeID)
		if !exists || !node.Healthy || node.Address != member.Address {
			return false
		}
	}
	return len(members) > 0
}
