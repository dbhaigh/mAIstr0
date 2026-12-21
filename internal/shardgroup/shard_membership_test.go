package shardgroup

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/shard"
)

func TestShardMembershipRepeatedPinsReuseOnlyReadyEngines(t *testing.T) {
	m, _, engines, capacity, _ := newTestShardManager(t, "")
	request := testShardRequest()
	request.PinnedNodes = []string{"node-1", "node-2"}
	request.RequireAllNodes = true
	group, err := m.Create(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	edit := ShardMembershipRequest{NodeIDs: request.PinnedNodes}
	before := len(engines.events)
	current, err := m.Reconfigure(t.Context(), group.ID, edit)
	if err != nil || !reflect.DeepEqual(current, group) || len(engines.events) != before ||
		capacity.reservations != 1 || capacity.releases != 0 {
		t.Fatalf("unchanged edit: err=%v events=%v capacity=%+v", err, engines.events[before:], capacity)
	}
	engines.setState("https://node-2:7451", "rpc-2", "failed")
	current, err = m.Reconfigure(t.Context(), group.ID, edit)
	if err != nil || current.State != ShardGroupReady || capacity.reservations != 2 || capacity.releases != 1 {
		t.Fatalf("failed worker was not rebuilt: err=%v capacity=%+v", err, capacity)
	}
	engines.modelError = errors.New("saved head model no longer matches")
	current, err = m.Reconfigure(t.Context(), group.ID, edit)
	if !errors.Is(err, engines.modelError) || current.State != ShardGroupFailed {
		t.Fatalf("reused a mismatched model: %v %v", current.State, err)
	}
}

func TestShardMembershipOmittedNodePersistsRetryableFailure(t *testing.T) {
	omitNode2 := false
	planner := func(model shard.ModelProfile, candidates []shard.CandidateNode, policy shard.Policy) (shard.ShardPlan, error) {
		plan, err := testShardPlanner(model, candidates, policy)
		if omitNode2 {
			plan.Nodes = plan.Nodes[:1]
		}
		return plan, err
	}
	m, _, _, _, store := newTestShardManagerWithPlanner(t, "", planner)
	group, err := m.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	omitNode2 = true
	current, err := m.Reconfigure(context.Background(), group.ID, ShardMembershipRequest{NodeIDs: []string{"node-1", "node-2"}})
	if !errors.Is(err, errShardGroupUnavailable) || current.ID != group.ID || current.State != ShardGroupFailed {
		t.Fatalf("omitted node did not fail actual group: %+v %v", current, err)
	}
	var persisted ShardGroup
	if err := json.Unmarshal(store.groups[group.ID], &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.State != ShardGroupFailed || !strings.Contains(persisted.Error, "node-2") {
		t.Fatalf("failure was not persisted: %+v", persisted)
	}
	if len(store.groups) != 1 {
		t.Fatalf("unexpected persisted groups: %v", store.groups)
	}
	omitNode2 = false
	retried, err := m.Start(context.Background(), group.ID)
	if err != nil || retried.State != ShardGroupReady {
		t.Fatalf("failed reload cannot retry: %+v %v", retried, err)
	}
}

func TestShardMembershipUsesFreshFreedDeviceMemory(t *testing.T) {
	m, registry, engines, _, _ := newTestShardManagerWithPlanner(t, "", shard.Plan)
	for id, node := range registry.nodes {
		node.Hardware.Devices = []hardware.Device{{Kind: "gpu", Vendor: "nvidia", MemoryMB: 16 << 10, FreeMemoryMB: 16 << 10}}
		node.TelemetryAt = time.Now()
		registry.nodes[id] = node
	}
	request := testShardRequest()
	request.Model.FileSizeBytes = 1 << 20
	group, err := m.Create(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	engines.nodeStatuses = make(map[string]cluster.NodeStatus)
	for id, node := range registry.nodes {
		engines.nodeStatuses[node.Address] = node
		node.Hardware.Devices = []hardware.Device{{Kind: "gpu", Vendor: "nvidia", MemoryMB: 16 << 10, FreeMemoryMB: 1}}
		registry.nodes[id] = node
	}
	current, err := m.Reconfigure(context.Background(), group.ID, ShardMembershipRequest{NodeIDs: []string{group.Members[len(group.Members)-1].NodeID}})
	if err != nil || current.State != ShardGroupReady || len(current.Plan.Nodes) != 1 {
		t.Fatalf("failed to use released memory: %+v %v", current, err)
	}
}

func TestShardMembershipRemoveAndAddRetainsIdentityAndModel(t *testing.T) {
	planner := func(model shard.ModelProfile, candidates []shard.CandidateNode, policy shard.Policy) (shard.ShardPlan, error) {
		plan, _ := testShardPlanner(model, candidates, policy)
		selected := make(map[string]bool)
		for _, candidate := range candidates {
			selected[candidate.ID] = true
		}
		nodes := plan.Nodes[:0]
		for _, node := range plan.Nodes {
			if selected[node.NodeID] {
				nodes = append(nodes, node)
			}
		}
		plan.Nodes = nodes
		if len(nodes) == 1 {
			plan.Nodes[0].StartLayer = 0
			plan.Nodes[0].EndLayer = model.LayerCount
			plan.TensorSplit = "2"
		}
		return plan, nil
	}
	m, _, engines, capacity, _ := newTestShardManagerWithPlanner(t, "", planner)
	group, err := m.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	for _, ids := range [][]string{{"node-1"}, {"node-1", "node-2"}} {
		before := len(engines.events)
		reloaded, err := m.Reconfigure(context.Background(), group.ID, ShardMembershipRequest{NodeIDs: ids})
		if err != nil {
			t.Fatal(err)
		}
		if reloaded.ID != group.ID || !reflect.DeepEqual(reloaded.Model, group.Model) || !reloaded.CreatedAt.Equal(group.CreatedAt) ||
			!reflect.DeepEqual(reloaded.PinnedNodes, ids) || len(reloaded.Members) != len(ids)+1 || reloaded.State != ShardGroupReady {
			t.Fatalf("unexpected reconfigured group: %+v", reloaded)
		}
		events := engines.events[before:]
		if events[0] != "stop:llama-head" || events[len(events)-1] != "start:llama-head" {
			t.Fatalf("unsafe reload ordering: %v", events)
		}
	}
	if capacity.reservations != 3 || capacity.releases != 2 {
		t.Fatalf("capacity reservations=%d releases=%d", capacity.reservations, capacity.releases)
	}
}

func TestShardMembershipInvalidInputDoesNotStopRunningGroup(t *testing.T) {
	for _, ids := range [][]string{nil, {"node-2"}, {"node-1", "node-1"}, {"node-1", "missing"}, {" "}} {
		m, _, engines, _, _ := newTestShardManager(t, "")
		group, err := m.Create(context.Background(), testShardRequest())
		if err != nil {
			t.Fatal(err)
		}
		before := len(engines.events)
		if _, err := m.Reconfigure(context.Background(), group.ID, ShardMembershipRequest{NodeIDs: ids}); err == nil {
			t.Fatalf("accepted %v", ids)
		}
		current, _ := m.Get(group.ID)
		if current.State != ShardGroupReady || len(engines.events) != before {
			t.Fatalf("invalid edit stopped group: %v", ids)
		}
	}
}

func TestShardMembershipWaitCancellationPreservesOldPlacement(t *testing.T) {
	m, _, engines, _, _ := newTestShardManager(t, "")
	group, err := m.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	release, err := m.AcquireRequest(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	before := len(engines.events)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	current, err := m.Reconfigure(ctx, group.ID, ShardMembershipRequest{NodeIDs: []string{"node-1"}})
	if !errors.Is(err, context.DeadlineExceeded) || current.State != ShardGroupReady || len(engines.events) != before {
		t.Fatalf("canceled edit changed placement: %+v %v", current, err)
	}
}
