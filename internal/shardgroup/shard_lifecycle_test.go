package shardgroup

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/nodeagent/supervisor"
	"github.com/maistr0/maistr0/internal/shard"
)

func TestShardGroupStopStartRestartRetainsConfiguration(t *testing.T) {
	plans := 0
	planner := func(model shard.ModelProfile, candidates []shard.CandidateNode, policy shard.Policy) (shard.ShardPlan, error) {
		plans++
		return testShardPlanner(model, candidates, policy)
	}
	m, _, engines, capacity, store := newTestShardManagerWithPlanner(t, "", planner)
	request := testShardRequest()
	request.PinnedNodes = []string{"node-1", "node-2"}
	request.HeadNodeID, request.HeadEngineID = "node-1", "llama-head"
	group, err := m.Create(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	stopped, err := m.Stop(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stopped.State != ShardGroupStopped || stopped.ID != group.ID || !reflect.DeepEqual(stopped.Model, group.Model) ||
		!reflect.DeepEqual(stopped.PinnedNodes, request.PinnedNodes) || !stopped.CreatedAt.Equal(group.CreatedAt) {
		t.Fatalf("stop lost configuration: %+v", stopped)
	}
	for _, member := range stopped.Members {
		if member.Started {
			t.Fatalf("stopped member still marked started: %+v", member)
		}
	}
	if _, err := m.AcquireRequest(context.Background(), group.ID); !errors.Is(err, errShardGroupUnavailable) {
		t.Fatalf("stopped group accepted inference: %v", err)
	}
	if capacity.releases != 1 || len(store.groups) != 1 {
		t.Fatalf("stop releases=%d persisted=%d", capacity.releases, len(store.groups))
	}
	count := len(engines.events)
	if _, err := m.Stop(context.Background(), group.ID); err != nil || len(engines.events) != count {
		t.Fatalf("stop was not idempotent: %v %v", err, engines.events)
	}
	plans = 0
	started, err := m.Start(context.Background(), group.ID)
	if err != nil || started.State != ShardGroupReady || started.ID != group.ID {
		t.Fatalf("start=%+v err=%v", started, err)
	}
	count = len(engines.events)
	if _, err := m.Start(context.Background(), group.ID); err != nil || len(engines.events) != count {
		t.Fatalf("start was not idempotent: %v", err)
	}
	restarted, err := m.Restart(context.Background(), group.ID)
	if err != nil || restarted.State != ShardGroupReady || restarted.ID != group.ID {
		t.Fatalf("restart=%+v err=%v", restarted, err)
	}
	if want := []string{"stop:llama-head", "stop:rpc-2", "stop:rpc-1", "start:rpc-1", "start:rpc-2", "start:llama-head"}; !reflect.DeepEqual(engines.events[count:], want) {
		t.Fatalf("restart order = %v", engines.events[count:])
	}
	if plans != 2 || capacity.reservations != 3 || capacity.releases != 2 {
		t.Fatalf("replanning=%d reservations=%d releases=%d", plans, capacity.reservations, capacity.releases)
	}
}

func TestShardGroupRestartPreservesExplicitHead(t *testing.T) {
	m, _, engines, _, _ := newTestShardManager(t, "")
	engines.statuses["https://node-2:7451"]["selected-head"] = supervisor.Status{
		ID: "selected-head", Kind: "llama-server", State: "stopped", Endpoint: "http://127.0.0.1:8080",
	}
	request := testShardRequest()
	request.HeadNodeID, request.HeadEngineID = "node-2", "selected-head"
	group, err := m.Create(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	group, err = m.Restart(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	head := group.Members[len(group.Members)-1]
	if head.EngineID != "selected-head" || head.NodeID != "node-2" {
		t.Fatalf("restart selected another head: %+v", head)
	}
}

// Reconfigure claims the operation before validating nodes. A missing node
// lets us observe the claim without changing the group's state or placement.
func duringShardOperation(t *testing.T, m *ShardManager, registry *testShardRegistry, id string, check func()) {
	t.Helper()
	checked := false
	registry.onGet = func(nodeID string) {
		if nodeID == "missing" {
			checked = true
			check()
		}
	}
	defer func() { registry.onGet = nil }()
	_, err := m.Reconfigure(context.Background(), id, ShardMembershipRequest{NodeIDs: []string{"missing"}})
	if !checked || !errors.Is(err, errShardGroupUnavailable) {
		t.Fatalf("membership validation: checked = %t, error = %v", checked, err)
	}
}

func TestShardGroupStopCancellationAndOperationExclusion(t *testing.T) {
	m, registry, engines, capacity, _ := newTestShardManager(t, "")
	group, err := m.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	release, err := m.AcquireRequest(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	stopped, err := m.Stop(ctx, group.ID)
	if !errors.Is(err, context.DeadlineExceeded) || stopped.State != ShardGroupReady || capacity.releases != 0 || len(engines.events) != 3 {
		t.Fatalf("canceled stop changed running group: %+v %v %v", stopped, err, engines.events)
	}
	duringShardOperation(t, m, registry, group.ID, func() {
		for _, action := range []func(context.Context, string) (ShardGroup, error){m.Start, m.Stop, m.Restart} {
			if _, err := action(context.Background(), group.ID); !errors.Is(err, errShardGroupOperation) {
				t.Fatalf("overlapping operation: %v", err)
			}
		}
	})
}

func TestShardManagerIsNotIdleDuringAnOperation(t *testing.T) {
	m, registry, _, _, _ := newTestShardManager(t, "")
	group, err := m.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Stop(context.Background(), group.ID); err != nil {
		t.Fatal(err)
	}
	if !m.IsIdle() {
		t.Fatal("stopped shard group is busy")
	}
	duringShardOperation(t, m, registry, group.ID, func() {
		if current, _ := m.Get(group.ID); current.State != ShardGroupStopped {
			t.Fatalf("state during validation = %q, want stopped", current.State)
		}
		if m.IsIdle() {
			t.Fatal("shard mutation left the manager idle")
		}
	})
	if !m.IsIdle() {
		t.Fatal("finished shard mutation left the manager busy")
	}
}

func TestShardGroupStopWaitsForInference(t *testing.T) {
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
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go func() { _, err := m.Stop(ctx, group.ID); done <- err }()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		snapshot, _ := m.Get(group.ID)
		if snapshot.State == ShardGroupStopping {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("stop did not enter stopping state")
		}
	}
	engines.mu.Lock()
	count := len(engines.events)
	engines.mu.Unlock()
	if count != 3 {
		t.Fatal("engines stopped before active inference drained")
	}
	if _, err := m.AcquireRequest(context.Background(), group.ID); !errors.Is(err, errShardGroupUnavailable) {
		t.Fatalf("new inference admitted: %v", err)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestShardGroupLifecycleFailureAndRetry(t *testing.T) {
	m, _, engines, capacity, _ := newTestShardManager(t, "llama-head")
	group, err := m.Create(context.Background(), testShardRequest())
	if err == nil {
		t.Fatal("expected head startup failure")
	}
	engines.failStartID = ""
	group, err = m.Start(context.Background(), group.ID)
	if err != nil || group.State != ShardGroupReady {
		t.Fatalf("retry=%+v err=%v", group, err)
	}
	engines.failStopID = "llama-head"
	releases := capacity.releases
	failed, err := m.Restart(context.Background(), group.ID)
	if err == nil || failed.State != ShardGroupFailed || capacity.releases != releases {
		t.Fatalf("stop failure did not retain reservation: %+v %v", failed, err)
	}
	if !failed.Members[len(failed.Members)-1].Started {
		t.Fatal("failed stop lost running head flag")
	}
	engines.failStopID = ""
	started, err := m.Start(context.Background(), group.ID)
	if err != nil || started.State != ShardGroupReady {
		t.Fatalf("retry after cleanup: %+v %v", started, err)
	}
}

func TestShardGroupStoppedRecoveryAndShutdown(t *testing.T) {
	for _, state := range []ShardGroupState{ShardGroupStopped, ShardGroupStopping} {
		t.Run(string(state), func(t *testing.T) {
			m, registry, engines, _, store := newTestShardManager(t, "")
			group, err := m.Create(context.Background(), testShardRequest())
			if err != nil {
				t.Fatal(err)
			}
			if state == ShardGroupStopped {
				if _, err := m.Stop(context.Background(), group.ID); err != nil {
					t.Fatal(err)
				}
			} else {
				group.State = ShardGroupStopping
				store.saveSnapshot(t, group)
			}
			capacity := &testShardCapacity{}
			recovered, err := NewShardManager(store, registry, engines, capacity, testShardPlanner)
			if err != nil {
				t.Fatal(err)
			}
			if err := recovered.Recover(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := recovered.CheckHealth(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := recovered.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			snapshot, ok := recovered.Get(group.ID)
			if !ok || snapshot.State != ShardGroupStopped || capacity.reservations != 0 {
				t.Fatalf("stopped recovery=%+v reserved=%d", snapshot, capacity.reservations)
			}
			started, err := recovered.Start(context.Background(), group.ID)
			if err != nil || started.State != ShardGroupReady {
				t.Fatalf("start recovered group: %+v %v", started, err)
			}
		})
	}
}

func TestShardGroupPlacementSkipsEnginesOwnedByOtherGroups(t *testing.T) {
	m, registry, engines, _, _ := newTestShardManagerWithPlanner(t, "", shard.Plan)
	for id, node := range registry.nodes {
		node.Hardware.Devices = []hardware.Device{{Kind: "gpu", Vendor: "nvidia", MemoryMB: 16 << 10, FreeMemoryMB: 16 << 10}}
		node.TelemetryAt = time.Now()
		registry.nodes[id] = node
	}
	engines.statuses["https://node-2:7451"]["llama-head-2"] = supervisor.Status{
		ID: "llama-head-2", Kind: "llama-server", State: "stopped", Endpoint: "http://127.0.0.1:8080",
	}
	modelRequest := func(name string, sizeGiB uint64) CreateShardGroupRequest {
		request := testShardRequest()
		request.Model.Name = name
		request.Model.FileSizeBytes = sizeGiB << 30
		return request
	}

	first, err := m.Create(context.Background(), modelRequest("first-model", 1))
	if err != nil || len(first.Plan.Nodes) != 1 || first.Plan.Nodes[0].NodeID != "node-1" {
		t.Fatalf("first group = %+v, %v; want whole-model placement on node-1", first.Plan.Nodes, err)
	}
	second, err := m.Create(context.Background(), modelRequest("second-model", 1))
	if err != nil || second.State != ShardGroupReady ||
		len(second.Plan.Nodes) != 1 || second.Plan.Nodes[0].NodeID != "node-2" {
		t.Fatalf("second group = %+v, %v; want placement on unowned node-2", second, err)
	}

	before := len(engines.events)
	current, err := m.Reconfigure(context.Background(), second.ID, ShardMembershipRequest{NodeIDs: []string{"node-2", "node-1"}})
	if !errors.Is(err, errShardGroupConflict) || current.State != ShardGroupReady || len(engines.events) != before {
		t.Fatalf("pinning another group's node = %+v, %v; want conflict without stopping the group", current.State, err)
	}

	if err := m.Delete(context.Background(), second.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Create(context.Background(), modelRequest("needs-both-nodes", 20)); !errors.Is(err, errShardGroupConflict) {
		t.Fatalf("placement blocked only by another group = %v, want conflict", err)
	}
	_, err = m.Create(context.Background(), modelRequest("larger-than-cluster", 40))
	var refusal *shard.Refusal
	if errors.Is(err, errShardGroupConflict) || !errors.As(err, &refusal) {
		t.Fatalf("model larger than the cluster = %v, want a planner refusal rather than a conflict", err)
	}
}

func TestShardGroupRejectsSharedManagedEngines(t *testing.T) {
	m, _, engines, _, _ := newTestShardManager(t, "")
	first, err := m.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	request := testShardRequest()
	request.Model.Name = "other-model"
	other, err := m.Create(context.Background(), request)
	if !errors.Is(err, errShardGroupConflict) || other.State != ShardGroupFailed || len(engines.events) != 3 {
		t.Fatalf("shared engines were altered: %+v %v %v", other, err, engines.events)
	}
	if _, err := m.Stop(context.Background(), first.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Start(context.Background(), other.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Start(context.Background(), first.ID); !errors.Is(err, errShardGroupConflict) {
		t.Fatalf("restart hijacked other group engines: %v", err)
	}
}
