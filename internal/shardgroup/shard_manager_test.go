package shardgroup

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/nodeagent/supervisor"
	"github.com/maistr0/maistr0/internal/shard"
)

type placementHistoryStore struct {
	*testShardStore
	reads int
}

func (s *placementHistoryStore) ThroughputSnapshot() func(string, string, string) float64 {
	s.reads++
	return func(id, model, task string) float64 {
		if model != "test-model" || task != "general" {
			return 0
		}
		if id == "node-2" {
			return 36
		}
		return 8
	}
}

type delayedEngineList struct{ *testManagedEngines }

func (e delayedEngineList) List(ctx context.Context, address string) ([]supervisor.Status, error) {
	if address == "https://node-1:7451" {
		time.Sleep(120 * time.Millisecond)
	} else {
		time.Sleep(time.Millisecond)
	}
	return e.testManagedEngines.List(ctx, address)
}

func TestManagedPlacementObservations(t *testing.T) {
	for _, scenario := range []string{"model history", "control latency", "only available head", "draining"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m, registry, engines, _, store := newTestShardManagerWithPlanner(t, "", shard.Plan)
				for id, node := range registry.nodes {
					node.Hardware.Devices = []hardware.Device{{Kind: "gpu", FreeMemoryMB: 8192}}
					node.Draining = scenario == "draining" && id == "node-1"
					registry.nodes[id] = node
				}
				engines.statuses["https://node-2:7451"]["head-2"] = supervisor.Status{ID: "head-2", Kind: "llama-server", State: "stopped"}
				history := &placementHistoryStore{testShardStore: store}
				switch scenario {
				case "model history":
					m.store = history
				case "control latency":
					m.engines = delayedEngineList{engines}
				case "only available head":
					delete(engines.statuses["https://node-1:7451"], "llama-head")
				}
				group, err := m.Create(t.Context(), testShardRequest())
				if err != nil || len(group.Plan.Nodes) != 1 || group.Plan.Nodes[0].NodeID != "node-2" {
					t.Fatalf("expected a whole-model placement on node-2: %v %v", group.Plan.Nodes, err)
				}
				if scenario == "model history" && history.reads != 1 {
					t.Fatalf("history snapshots = %d", history.reads)
				}
			})
		})
	}
}

func TestManagedNPUValidationIsRuntimeSpecific(t *testing.T) {
	node := newTestShardRegistry().nodes["node-1"]
	node.Engines = []engine.Status{
		{Name: "llamacpp", Capabilities: engine.Capabilities{Devices: []string{"npu"}}},
		{Name: "other", Capabilities: engine.Capabilities{ValidatedRPC: true}},
	}
	if managedShardCapabilities(node, shard.ModeLlamaCPPRPC).ValidatedRPC {
		t.Fatal("unrelated engine enabled NPU layer sharding")
	}
}

func TestManagedPlacementRanksWorkersWithoutReorderingPins(t *testing.T) {
	m, registry, engines, _, _ := newTestShardManagerWithPlanner(t, "", shard.Plan)
	fast := registry.nodes["node-2"]
	fast.ID, fast.Address = "node-3", "https://node-3:7451"
	registry.nodes[fast.ID] = fast
	engines.statuses[fast.Address] = map[string]supervisor.Status{
		"rpc-3": {ID: "rpc-3", Kind: "ggml-rpc-server", State: "stopped", RelayEndpoint: "192.0.2.13:7452"},
	}
	for id, node := range registry.nodes {
		speed := uint64(10000)
		if id == "node-2" {
			speed = 1000
		}
		node.Hardware.NetworkLinks = []hardware.NetworkLink{{Trusted: true, SpeedMbps: speed}}
		node.Hardware.Devices = []hardware.Device{{Kind: "gpu", FreeMemoryMB: 5120}}
		registry.nodes[id] = node
	}
	req := testShardRequest()
	req.Model.FileSizeBytes = 4 << 30
	for _, want := range []string{"node-3", "node-2"} {
		group, err := m.Create(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		head := group.Members[len(group.Members)-1]
		start := memberStartPlan(group.Plan, head, group.Members)
		if len(group.Plan.Nodes) != 2 || group.Plan.Nodes[1].NodeID != want || head.NodeID != "node-1" ||
			start.TensorSplit != "1,1" || start.RPCRelays[1].PeerID != want {
			t.Fatalf("expected head plus %s: %+v %+v", want, group.Plan.Nodes, start)
		}
		if err := m.Delete(t.Context(), group.ID); err != nil {
			t.Fatal(err)
		}
		req.PinnedNodes, req.RequireAllNodes = []string{"node-1", "node-2"}, true
	}
}

func TestShardManagerStartsWorkersBeforeHeadAndDeletesInReverse(t *testing.T) {
	manager, _, engines, capacity, store := newTestShardManager(t, "")

	group, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	if group.State != ShardGroupReady {
		t.Fatalf("group state = %q, want ready", group.State)
	}
	if got, want := engines.events, []string{
		"start:rpc-1", "start:rpc-2", "start:llama-head",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("start order = %v, want %v", got, want)
	}
	if len(capacity.targets) != 2 {
		t.Fatalf("reserved targets = %v, want both member nodes", capacity.targets)
	}
	if len(group.Members) != 3 || group.Members[2].Role != "head" {
		t.Fatalf("group members = %+v, want two workers followed by head", group.Members)
	}

	if err := manager.Delete(context.Background(), group.ID); err != nil {
		t.Fatal(err)
	}
	wantEvents := []string{
		"start:rpc-1", "start:rpc-2", "start:llama-head",
		"stop:llama-head", "stop:rpc-2", "stop:rpc-1",
	}
	if !reflect.DeepEqual(engines.events, wantEvents) {
		t.Fatalf("lifecycle order = %v, want %v", engines.events, wantEvents)
	}
	if capacity.releases != 1 {
		t.Fatalf("reservation releases = %d, want 1", capacity.releases)
	}
	if _, ok := manager.Get(group.ID); ok {
		t.Fatal("deleted group remains in manager")
	}
	if len(store.groups) != 0 {
		t.Fatalf("persisted groups = %v, want none", store.groups)
	}
}

func TestShardManagerPlansWithPerDeviceSafetyMargin(t *testing.T) {
	var got shard.Policy
	planner := func(model shard.ModelProfile, candidates []shard.CandidateNode, policy shard.Policy) (shard.ShardPlan, error) {
		got = policy
		return testShardPlanner(model, candidates, policy)
	}
	manager, _, _, _, _ := newTestShardManagerWithPlanner(t, "", planner)
	if _, err := manager.Create(context.Background(), testShardRequest()); err != nil {
		t.Fatal(err)
	}
	if got.SafetyMarginMB != managedShardSafetyMarginMB {
		t.Fatalf("shard safety margin = %d MiB, want %d MiB", got.SafetyMarginMB, managedShardSafetyMarginMB)
	}
}

func TestSelectedHeadCanCoordinateWithoutReceivingLayers(t *testing.T) {
	planner := func(model shard.ModelProfile, nodes []shard.CandidateNode, policy shard.Policy) (shard.ShardPlan, error) {
		plan, err := testShardPlanner(model, nodes, policy)
		plan.Nodes = plan.Nodes[1:]
		plan.Nodes[0].StartLayer = 0
		plan.RPC, plan.TensorSplit = "node-2:50052", "2"
		return plan, err
	}
	manager, _, engines, capacity, _ := newTestShardManagerWithPlanner(t, "", planner)
	request := testShardRequest()
	request.HeadNodeID, request.HeadEngineID = "node-1", "llama-head"
	group, err := manager.Create(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if len(group.Members) != 2 || group.Members[1].NodeID != "node-1" || len(capacity.targets) != 2 ||
		!reflect.DeepEqual(engines.events, []string{"start:rpc-2", "start:llama-head"}) {
		t.Fatalf("head-only placement: members=%+v events=%v targets=%v", group.Members, engines.events, capacity.targets)
	}
}

func TestShardManagerUsesExplicitHead(t *testing.T) {
	for _, test := range []struct {
		name, engine string
		wantErr      bool
	}{
		{"selected model head", "second-head", false},
		{"missing selected engine", "missing", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			manager, _, engines, _, _ := newTestShardManager(t, "")
			engines.statuses["https://node-2:7451"]["second-head"] = supervisor.Status{ID: "second-head", Kind: "llama-server", State: "stopped", Endpoint: "http://127.0.0.1:8080"}
			request := testShardRequest()
			request.HeadNodeID, request.HeadEngineID = "node-2", test.engine
			group, err := manager.Create(context.Background(), request)
			if (err != nil) != test.wantErr {
				t.Fatalf("group=%+v err=%v", group, err)
			}
			if !test.wantErr {
				head := group.Members[len(group.Members)-1]
				if head.NodeID != "node-2" || head.EngineID != "second-head" {
					t.Fatalf("wrong head=%+v", head)
				}
			}
		})
	}
}

func TestShardManagerCleansUpPartialStartFailure(t *testing.T) {
	manager, _, engines, capacity, _ := newTestShardManager(t, "llama-head")

	group, err := manager.Create(context.Background(), testShardRequest())
	if err == nil {
		t.Fatal("Create returned no error for a failed head start")
	}
	if group.State != ShardGroupFailed {
		t.Fatalf("group state = %q, want failed", group.State)
	}
	wantEvents := []string{
		"start:rpc-1", "start:rpc-2", "start:llama-head",
		"stop:rpc-2", "stop:rpc-1",
	}
	if !reflect.DeepEqual(engines.events, wantEvents) {
		t.Fatalf("lifecycle order = %v, want %v", engines.events, wantEvents)
	}
	if capacity.releases != 1 {
		t.Fatalf("reservation releases = %d, want 1", capacity.releases)
	}
}

func TestShardManagerRejectsCustomPlanWithoutPinnedRPCRelay(t *testing.T) {
	manager, _, engines, capacity, _ := newTestShardManager(t, "")
	engines.mu.Lock()
	status := engines.statuses["https://node-2:7451"]["rpc-2"]
	status.RelayEndpoint = ""
	engines.statuses["https://node-2:7451"]["rpc-2"] = status
	engines.mu.Unlock()

	group, err := manager.Create(context.Background(), testShardRequest())
	if err == nil {
		t.Fatal("Create returned no error for a plan containing an unprotected worker")
	}
	if group.State != ShardGroupFailed {
		t.Fatalf("group state = %q, want failed", group.State)
	}
	if len(engines.events) != 0 {
		t.Fatalf("unprotected plan started engines: %v", engines.events)
	}
	if capacity.reservations != 0 {
		t.Fatalf("unprotected plan reserved capacity %d times", capacity.reservations)
	}
}

func TestShardManagerRejectsUntrustedShardPlans(t *testing.T) {
	tests := []struct {
		name       string
		plan       shard.ShardPlan
		candidate  shard.CandidateNode
		wantRefuse bool
		wantWarn   bool
	}{
		{
			name: "llamacpp requires protected relay",
			plan: shard.ShardPlan{Mode: shard.ModeLlamaCPPRPC, Nodes: []shard.NodePlan{{NodeID: "node"}}},
			candidate: shard.CandidateNode{
				ID: "node", RPCAddress: "192.0.2.1:7452", RPCProtected: false,
			},
			wantRefuse: true,
		},
		{
			name: "vllm requires trusted network",
			plan: shard.ShardPlan{Mode: shard.ModeVLLMMP, Nodes: []shard.NodePlan{{NodeID: "node"}}},
			candidate: shard.CandidateNode{
				ID: "node", NetworkLinks: []hardware.NetworkLink{{Name: "eth0"}},
			},
			wantRefuse: true,
		},
		{
			name: "explicit insecure vllm override warns",
			plan: shard.ShardPlan{Mode: shard.ModeVLLMMP, Nodes: []shard.NodePlan{{NodeID: "node"}}},
			candidate: shard.CandidateNode{
				ID: "node", AllowInsecureShardNetwork: true,
				NetworkLinks: []hardware.NetworkLink{{Name: "eth0"}},
			},
			wantWarn: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			warnings, err := shardPlanNetworkWarnings(test.plan, []shard.CandidateNode{test.candidate})
			if test.wantRefuse {
				var refusal *shard.Refusal
				if !errors.As(err, &refusal) || refusal.Code != shard.RefusalUntrustedNetwork {
					t.Fatalf("shardPlanNetworkWarnings() error = %v, want untrusted-network refusal", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("shardPlanNetworkWarnings() error = %v", err)
			}
			if test.wantWarn && (len(warnings) != 1 || !bytes.Contains([]byte(warnings[0]), []byte("WARNING:"))) {
				t.Fatalf("warnings = %v, want prominent warning", warnings)
			}
		})
	}
}

func TestShardManagerMarksLostMemberDegradedThenFailed(t *testing.T) {
	manager, registry, engines, capacity, _ := newTestShardManager(t, "")
	group, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	registry.setHealthy("node-2", false)

	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	degraded, ok := manager.Get(group.ID)
	if !ok || degraded.State != ShardGroupDegraded {
		t.Fatalf("first health result = %+v, want degraded", degraded)
	}
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	failed, ok := manager.Get(group.ID)
	if !ok || failed.State != ShardGroupFailed {
		t.Fatalf("second health result = %+v, want failed", failed)
	}
	if capacity.releases != 1 {
		t.Fatalf("reservation releases = %d, want 1", capacity.releases)
	}
	if got, want := engines.events[len(engines.events)-3:], []string{
		"stop:llama-head", "stop:rpc-2", "stop:rpc-1",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("member-loss stop order = %v, want %v", got, want)
	}
}

func TestShardManagerDetectsManagedProcessLossOnHealthyNode(t *testing.T) {
	manager, _, engines, _, _ := newTestShardManager(t, "")
	group, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	engines.setState("https://node-2:7451", "rpc-2", "failed")

	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	degraded, _ := manager.Get(group.ID)
	if degraded.State != ShardGroupDegraded {
		t.Fatalf("first health state = %q, want degraded", degraded.State)
	}
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	failed, _ := manager.Get(group.ID)
	if failed.State != ShardGroupFailed {
		t.Fatalf("second health state = %q, want failed", failed.State)
	}
}

func TestShardManagerSerializesRequestsAndWaitsBeforeDelete(t *testing.T) {
	manager, _, engines, _, _ := newTestShardManager(t, "")
	group, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	releaseRequest, err := manager.AcquireRequest(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancelWait()
	if _, err := manager.AcquireRequest(waitCtx, group.ID); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second request error = %v, want deadline while the group slot is occupied", err)
	}

	deleteCtx, cancelDelete := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancelDelete()
	if err := manager.Delete(deleteCtx, group.ID); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("delete error = %v, want deadline while inference is in flight", err)
	}
	if group, _ := manager.Get(group.ID); group.State != ShardGroupStopping {
		t.Fatalf("group state after interrupted delete = %q, want stopping", group.State)
	}
	if len(engines.events) != 3 {
		t.Fatalf("engines stopped before request completed: events = %v", engines.events)
	}

	releaseRequest()
	if err := manager.Delete(context.Background(), group.ID); err != nil {
		t.Fatal(err)
	}
	if len(engines.events) != 6 {
		t.Fatalf("teardown did not complete after request release: events = %v", engines.events)
	}
}

func TestGroupForModelPrefersActiveReplacementOverFailedGroup(t *testing.T) {
	manager, _, engines, _, _ := newTestShardManager(t, "")
	previous, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Stop(context.Background(), previous.ID); err != nil {
		t.Fatal(err)
	}
	engines.failStartID = "llama-head"
	if failed, err := manager.Start(context.Background(), previous.ID); err == nil || failed.State != ShardGroupFailed {
		t.Fatalf("previous group = %+v, error = %v, want failed start", failed, err)
	}
	engines.failStartID = ""
	replacement, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	selected, ok := manager.GroupForModel(testShardRequest().Model.Name)
	if !ok || selected.ID != replacement.ID || selected.State != ShardGroupReady {
		t.Fatalf("selected group = %+v, want ready replacement %s (old failed %s)", selected, replacement.ID, previous.ID)
	}
}

func TestShardManagerRecoveryRechecksManagedEngineReadiness(t *testing.T) {
	t.Run("ready engines restore group", func(t *testing.T) {
		manager, _, _, _, store := newTestShardManager(t, "")
		group, err := manager.Create(context.Background(), testShardRequest())
		if err != nil {
			t.Fatal(err)
		}
		recoveredEngines := newTestManagedEngines()
		for address, statuses := range recoveredEngines.statuses {
			for id, status := range statuses {
				status.State = "ready"
				statuses[id] = status
			}
			recoveredEngines.statuses[address] = statuses
		}
		recoveredCapacity := &testShardCapacity{}
		recovered, err := NewShardManager(store, newTestShardRegistry(), recoveredEngines, recoveredCapacity, testShardPlanner)
		if err != nil {
			t.Fatal(err)
		}
		loaded, _ := recovered.Get(group.ID)
		if loaded.State != ShardGroupDegraded {
			t.Fatalf("startup state = %q, want degraded pending verification", loaded.State)
		}
		if err := recovered.Recover(context.Background()); err != nil {
			t.Fatal(err)
		}
		loaded, _ = recovered.Get(group.ID)
		if loaded.State != ShardGroupReady || recoveredCapacity.reservations != 1 {
			t.Fatalf("recovered group = %+v, reservations = %d", loaded, recoveredCapacity.reservations)
		}
	})

	t.Run("stopped engines fail recovery", func(t *testing.T) {
		manager, _, _, _, store := newTestShardManager(t, "")
		group, err := manager.Create(context.Background(), testShardRequest())
		if err != nil {
			t.Fatal(err)
		}
		stoppedEngines := newTestManagedEngines()
		for address, statuses := range stoppedEngines.statuses {
			for id, status := range statuses {
				status.State = "stopped"
				statuses[id] = status
			}
			stoppedEngines.statuses[address] = statuses
		}
		recovered, err := NewShardManager(store, newTestShardRegistry(), stoppedEngines, &testShardCapacity{}, testShardPlanner)
		if err != nil {
			t.Fatal(err)
		}
		if err := recovered.Recover(context.Background()); err == nil {
			t.Fatal("Recover succeeded although persisted member engines were stopped")
		}
		loaded, ok := recovered.Get(group.ID)
		if !ok || loaded.State != ShardGroupFailed {
			t.Fatalf("recovered group = %+v, want failed", loaded)
		}
		if len(stoppedEngines.events) == 0 {
			t.Fatal("recovery did not stop engines that failed readiness verification")
		}
	})
}
