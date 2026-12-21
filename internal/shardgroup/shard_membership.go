package shardgroup

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/nodeagent/supervisor"
	"github.com/maistr0/maistr0/internal/shard"
)

// ShardMembershipRequest is the membership input consumed by [ShardManager]
// when selecting a shard group's next placement. NodeIDs must be nonempty and
// unique.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [shard_membership_test.go](shard_membership_test.go).
type ShardMembershipRequest struct {
	NodeIDs []string `json:"node_ids"`
}

// Reconfigure retains a verified ready placement on an identical pin request.
// Otherwise it validates and drains the group before replacing its placement.
// Failed reloads retain the requested membership for an explicit Start retry.
//
// Parameters: ctx (context.Context) bounds validation, drain, and restart; id
// (string) is the shard-group ID; request (ShardMembershipRequest) must select
// at least one unique node ID, each with a healthy managed worker.
// Returns: the updated group, or an error for invalid membership, conflicts,
// unavailable workers, or failed reconfiguration.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [shard_membership_test.go](shard_membership_test.go).
func (m *ShardManager) Reconfigure(ctx context.Context, id string, request ShardMembershipRequest) (ShardGroup, error) {
	if err := m.beginOperation(id); err != nil {
		return ShardGroup{}, err
	}
	defer m.finishOperation(id)
	group, _ := m.Get(id)
	if group.State != ShardGroupReady && group.State != ShardGroupStopped && group.State != ShardGroupFailed && group.State != ShardGroupDegraded {
		return group, fmt.Errorf("%w: group cannot change members while %s", errShardGroupConflict, group.State)
	}
	if len(request.NodeIDs) == 0 {
		return group, fmt.Errorf("%w: select at least one member node", errShardGroupInvalid)
	}
	selected := make(map[string]bool, len(request.NodeIDs))
	for _, id := range request.NodeIDs {
		if strings.TrimSpace(id) == "" || selected[id] {
			return group, fmt.Errorf("%w: node IDs must be nonempty and unique", errShardGroupInvalid)
		}
		selected[id] = true
		node, ok := m.registry.Get(id)
		if !ok || !node.Healthy {
			return group, fmt.Errorf("%w: selected node %q is offline or not registered", errShardGroupUnavailable, id)
		}
	}
	create := CreateShardGroupRequest{Model: group.Model, Mode: group.Mode, PinnedNodes: slices.Clone(request.NodeIDs)}
	create.RequireAllNodes = true
	for _, member := range group.Members {
		if member.Role == "head" && group.Mode == shard.ModeLlamaCPPRPC {
			if !selected[member.NodeID] {
				return group, fmt.Errorf("%w: retain model-head node %q; moving model weights to another head is not supported by membership editing", errShardGroupInvalid, member.NodeID)
			}
			create.HeadNodeID, create.HeadEngineID = member.NodeID, member.EngineID
		}
	}
	// Validate runtime availability and engine ownership before disrupting the
	// running group. Memory placement is recomputed after releasing old weights.
	// Every selected node is pinned, so another group's engine on one is a
	// conflict rather than a skipped node.
	candidates, statuses, _, err := m.candidates(ctx, create, m.engineOwners(id))
	if err != nil {
		return group, err
	}
	eligible := make(map[string]bool, len(candidates))
	for _, candidate := range candidates {
		eligible[candidate.ID] = true
	}
	for _, id := range request.NodeIDs {
		if !eligible[id] {
			return group, fmt.Errorf("%w: node %q lacks the required managed worker", errShardGroupInvalid, id)
		}
	}
	if group.State == ShardGroupReady && slices.Equal(group.PinnedNodes, request.NodeIDs) &&
		len(group.Plan.Nodes) == len(selected) && m.canReuseMembers(group, statuses) {
		if _, err := shardPlanNetworkWarnings(group.Plan, candidates); err != nil {
			return group, err
		}
		head := group.Members[len(group.Members)-1]
		verifyErr := m.engines.VerifyModel(ctx, head.Address, head.EngineID, group.Model, false)
		if err := ctx.Err(); err != nil {
			return group, err
		}
		if err := httpx.CheckWriteFence(ctx); err != nil {
			return group, err
		}
		if verifyErr == nil {
			return group, nil
		}
		slog.WarnContext(ctx, "shard model verification failed; reloading saved placement", "group", group.ID)
	}
	if _, err := m.stopGroup(ctx, id); err != nil {
		current, _ := m.Get(id)
		return current, err
	}
	if err := m.mutate(id, func(current *ShardGroup) {
		current.PinnedNodes = slices.Clone(request.NodeIDs)
		current.State, current.Error, current.UpdatedAt = ShardGroupPlanning, "", time.Now().UTC()
	}); err != nil {
		current, _ := m.Get(id)
		return current, err
	}
	create.nodeSnapshots = make(map[string]cluster.NodeStatus, len(request.NodeIDs))
	for _, nodeID := range request.NodeIDs {
		node, ok := m.registry.Get(nodeID)
		if !ok {
			return m.failCreate(ctx, id, fmt.Errorf("%w: node %s disappeared during reload", errShardGroupUnavailable, nodeID))
		}
		fresh, err := m.engines.NodeStatus(ctx, node.Address)
		if err != nil {
			return m.failCreate(ctx, id, fmt.Errorf("refresh placement telemetry for %s: %w", nodeID, err))
		}
		if fresh.ID != nodeID {
			return m.failCreate(ctx, id, fmt.Errorf("%w: placement status identity mismatch for %s", errShardGroupUnavailable, nodeID))
		}
		fresh.Address = node.Address
		fresh.Healthy = true
		create.nodeSnapshots[nodeID] = fresh
	}
	return m.startGroup(ctx, id, create)
}

func (m *ShardManager) canReuseMembers(group ShardGroup, statuses map[string]map[string]supervisor.Status) bool {
	m.mu.RLock()
	reserved := m.verified[group.ID] && m.reservations[group.ID] != nil
	m.mu.RUnlock()
	if !reserved || !m.membersHealthy(group.Members) || group.Members[len(group.Members)-1].Role != "head" {
		return false
	}
	for _, member := range group.Members {
		status := statuses[member.NodeID][strings.ToLower(member.EngineKind)]
		if !member.Started || status.ID != member.EngineID || !strings.EqualFold(status.State, "ready") {
			return false
		}
		if member.Role == "worker" && group.Mode == shard.ModeLlamaCPPRPC &&
			(status.RelayEndpoint != member.RPCRelayEndpoint || status.Endpoint != member.RPCBackendAddress) {
			return false
		}
	}
	return true
}
