package shardgroup

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/nodeagent/supervisor"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shard"
	"github.com/maistr0/maistr0/internal/workpool"
)

// Shard test doubles shared by the shard-subsystem tests and the orchestrator
// tests that drive a ShardManager. Apart from fakeShardProvisioner, which
// implements the reconciler's unexported provisioner port and returns an
// unexported sentinel, they use only the subsystem's exported API, so a
// package extraction can give each side a copy of this file.

func newTestShardManager(t testing.TB, failStart string) (*ShardManager, *testShardRegistry, *testManagedEngines, *testShardCapacity, *testShardStore) {
	t.Helper()
	return newTestShardManagerWithPlanner(t, failStart, testShardPlanner)
}

func newTestShardManagerWithPlanner(
	t testing.TB,
	failStart string,
	planner ShardPlanner,
) (*ShardManager, *testShardRegistry, *testManagedEngines, *testShardCapacity, *testShardStore) {
	t.Helper()
	registry := newTestShardRegistry()
	engines := newTestManagedEngines()
	engines.failStartID = failStart
	capacity := &testShardCapacity{}
	store := &testShardStore{groups: make(map[string][]byte)}
	manager, err := NewShardManager(store, registry, engines, capacity, planner)
	if err != nil {
		t.Fatal(err)
	}
	return manager, registry, engines, capacity, store
}

func testShardRequest() CreateShardGroupRequest {
	return CreateShardGroupRequest{
		Model: shard.ModelProfile{
			Name: "test-model", Parameters: 1000, LayerCount: 2, HiddenSize: 4,
			KVHeads: 1, HeadDim: 4, Quantization: "q4_0", RequestedContext: 128,
		},
		Mode: shard.ModeLlamaCPPRPC,
	}
}

func testShardPlanner(model shard.ModelProfile, _ []shard.CandidateNode, policy shard.Policy) (shard.ShardPlan, error) {
	return shard.ShardPlan{
		Mode: policy.Mode, Model: model, RPC: "node-1:50052,node-2:50052", TensorSplit: "1,1",
		Nodes: []shard.NodePlan{
			{NodeID: "node-1", StartLayer: 0, EndLayer: 1, Devices: []shard.DeviceAllocation{{Kind: "gpu"}}},
			{NodeID: "node-2", StartLayer: 1, EndLayer: 2, Devices: []shard.DeviceAllocation{{Kind: "gpu"}}},
		},
		Rationale: []string{"test planner selected both nodes"},
	}, nil
}

type testShardStore struct {
	groups map[string][]byte
}

func (store *testShardStore) saveSnapshot(t *testing.T, group ShardGroup) {
	t.Helper()
	payload, err := json.Marshal(group)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveShardGroup(group.ID, payload); err != nil {
		t.Fatal(err)
	}
}

func (store *testShardStore) SaveShardGroup(id string, payload []byte) error {
	store.groups[id] = append([]byte(nil), payload...)
	return nil
}

func (store *testShardStore) ShardGroups() ([][]byte, error) {
	groups := make([][]byte, 0, len(store.groups))
	for _, payload := range store.groups {
		groups = append(groups, append([]byte(nil), payload...))
	}
	return groups, nil
}

func (store *testShardStore) DeleteShardGroup(id string) error {
	delete(store.groups, id)
	return nil
}

type testShardRegistry struct {
	mu    sync.Mutex
	nodes map[string]cluster.NodeStatus
	onGet func(string)
}

func newTestShardRegistry() *testShardRegistry {
	return &testShardRegistry{nodes: map[string]cluster.NodeStatus{
		"node-1": {ID: "node-1", Address: "https://node-1:7451", Healthy: true, Hardware: hardware.Info{OS: "linux"}},
		"node-2": {ID: "node-2", Address: "https://node-2:7451", Healthy: true, Hardware: hardware.Info{OS: "linux"}},
	}}
}

func (registry *testShardRegistry) All() []cluster.NodeStatus {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	nodes := make([]cluster.NodeStatus, 0, len(registry.nodes))
	for _, node := range registry.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

func (registry *testShardRegistry) Get(id string) (cluster.NodeStatus, bool) {
	if registry.onGet != nil {
		registry.onGet(id)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	node, ok := registry.nodes[id]
	return node, ok
}

func (registry *testShardRegistry) setHealthy(id string, healthy bool) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	node := registry.nodes[id]
	node.Healthy = healthy
	registry.nodes[id] = node
}

type testManagedEngines struct {
	mu           sync.Mutex
	statuses     map[string]map[string]supervisor.Status
	events       []string
	failStartID  string
	failStopID   string
	modelError   error
	nodeStatuses map[string]cluster.NodeStatus
}

func (engines *testManagedEngines) NodeStatus(_ context.Context, address string) (cluster.NodeStatus, error) {
	if node, ok := engines.nodeStatuses[address]; ok {
		return node, nil
	}
	for _, node := range newTestShardRegistry().All() {
		if node.Address == address {
			return node, nil
		}
	}
	return cluster.NodeStatus{}, fmt.Errorf("unknown test node %s", address)
}

func (engines *testManagedEngines) VerifyModel(_ context.Context, _, _ string, _ shard.ModelProfile, _ bool) error {
	return engines.modelError
}

func newTestManagedEngines() *testManagedEngines {
	return &testManagedEngines{statuses: map[string]map[string]supervisor.Status{
		"https://node-1:7451": {
			"rpc-1":      {ID: "rpc-1", Kind: "ggml-rpc-server", State: "stopped", Endpoint: "tcp://127.0.0.1:50052", RelayEndpoint: "tcp://192.0.2.11:7452"},
			"llama-head": {ID: "llama-head", Kind: "llama-server", State: "stopped", Endpoint: "http://127.0.0.1:8080"},
		},
		"https://node-2:7451": {
			"rpc-2": {ID: "rpc-2", Kind: "ggml-rpc-server", State: "stopped", Endpoint: "tcp://127.0.0.1:50052", RelayEndpoint: "tcp://192.0.2.12:7452"},
		},
	}}
}

func (engines *testManagedEngines) List(_ context.Context, address string) ([]supervisor.Status, error) {
	engines.mu.Lock()
	defer engines.mu.Unlock()
	statuses := make([]supervisor.Status, 0, len(engines.statuses[address]))
	for _, status := range engines.statuses[address] {
		statuses = append(statuses, status)
	}
	return statuses, nil
}

func (engines *testManagedEngines) Start(_ context.Context, address, id string, _ *supervisor.ShardPlan) (supervisor.Status, error) {
	engines.mu.Lock()
	defer engines.mu.Unlock()
	engines.events = append(engines.events, "start:"+id)
	if id == engines.failStartID {
		return supervisor.Status{}, fmt.Errorf("simulated start failure: %s", id)
	}
	status := engines.statuses[address][id]
	status.State = "ready"
	engines.statuses[address][id] = status
	return status, nil
}

func (engines *testManagedEngines) Stop(_ context.Context, address, id string) (supervisor.Status, error) {
	engines.mu.Lock()
	defer engines.mu.Unlock()
	engines.events = append(engines.events, "stop:"+id)
	if id == engines.failStopID {
		return supervisor.Status{}, fmt.Errorf("simulated stop failure: %s", id)
	}
	status := engines.statuses[address][id]
	status.State = "stopped"
	engines.statuses[address][id] = status
	return status, nil
}

func (engines *testManagedEngines) setState(address, id, state string) {
	engines.mu.Lock()
	defer engines.mu.Unlock()
	status := engines.statuses[address][id]
	status.State = state
	engines.statuses[address][id] = status
}

type testShardCapacity struct {
	reservations int
	releases     int
	targets      []workpool.CapacityTarget
}

func (capacity *testShardCapacity) ReserveShardNodes(_ context.Context, targets []workpool.CapacityTarget) (ShardCapacityReservation, error) {
	capacity.reservations++
	capacity.targets = append([]workpool.CapacityTarget(nil), targets...)
	return &testShardReservation{capacity: capacity}, nil
}

type testShardReservation struct {
	capacity *testShardCapacity
	once     sync.Once
}

func (reservation *testShardReservation) Release() {
	reservation.once.Do(func() { reservation.capacity.releases++ })
}

type fakeShardProvisioner struct {
	requirement func(context.Context, scheduler.Subtask) (ShardGroup, error)
	local       func(context.Context, string) (ShardGroup, error)
	localCalls  atomic.Int64
}

func (p *fakeShardProvisioner) ProvisionRequirement(ctx context.Context, subtask scheduler.Subtask) (ShardGroup, error) {
	return p.requirement(ctx, subtask)
}

func (p *fakeShardProvisioner) ProvisionLocalModel(ctx context.Context, model string) (ShardGroup, error) {
	p.localCalls.Add(1)
	if p.local == nil {
		return ShardGroup{}, errShardModelNotDeployable
	}
	return p.local(ctx, model)
}
