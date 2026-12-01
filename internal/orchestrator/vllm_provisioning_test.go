package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/nodeagent/supervisor"
	"github.com/maistr0/maistr0/internal/shard"
)

const vllmTestModel = "org/model"

// vllmTestProfile needs two of the fixture's 24 GiB GPUs: one node cannot
// hold 30 GiB of weights.
func vllmTestProfile() shard.ModelProfile {
	return shard.ModelProfile{
		Name: vllmTestModel, Architecture: "llama", LayerCount: 32, HiddenSize: 4096,
		KVHeads: 8, HeadDim: 128, Quantization: "BF16", FileSizeBytes: 30 << 30, RequestedContext: 4096,
	}
}

// vllmTestNode is a node with one managed vLLM engine, served over HTTP so
// the production node client and shard manager are exercised unchanged.
type vllmTestNode struct {
	id     string
	server *httptest.Server

	mu           sync.Mutex
	state        string
	current      shard.ModelProfile
	starts       int
	profileReads int
	plans        []supervisor.ShardPlan
}

func newVLLMTestNode(t *testing.T, id string) *vllmTestNode {
	t.Helper()
	node := &vllmTestNode{id: id, state: "stopped", current: vllmTestProfile()}
	node.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		node.mu.Lock()
		defer node.mu.Unlock()
		status := func() supervisor.Status {
			return supervisor.Status{ID: "vllm", Kind: "vllm", State: node.state, Endpoint: "http://127.0.0.1:8000"}
		}
		switch r.URL.Path {
		case "/api/engines/managed":
			_ = json.NewEncoder(w).Encode([]supervisor.Status{status()})
		case "/api/engines/managed/head-models":
			_ = json.NewEncoder(w).Encode(supervisor.LocalHeadModels{Models: []supervisor.LocalHeadModel{}, Warnings: []string{}})
		case "/api/engines/managed/vllm/profile":
			node.profileReads++
			_ = json.NewEncoder(w).Encode(node.current)
		case "/api/engines/managed/vllm/start":
			var request struct {
				Plan supervisor.ShardPlan `json:"shard_plan"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			node.starts++
			node.plans = append(node.plans, request.Plan)
			node.state = "ready"
			_ = json.NewEncoder(w).Encode(status())
		case "/api/engines/managed/vllm/stop":
			node.state = "stopped"
			_ = json.NewEncoder(w).Encode(status())
		default:
			// In particular, nothing may be downloaded or installed.
			t.Errorf("unexpected request to node %s: %s %s", id, r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(node.server.Close)
	return node
}

func (n *vllmTestNode) counts() (starts, profileReads int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.starts, n.profileReads
}

func (n *vllmTestNode) status(models ...cluster.ManagedVLLMModel) cluster.NodeStatus {
	return cluster.NodeStatus{
		ID: n.id, Address: n.server.URL, Healthy: true, TelemetryAt: time.Now(),
		Hardware: hardware.Info{
			OS: "linux", HasGPU: true,
			Devices:      []hardware.Device{{Kind: "gpu", Vendor: "nvidia", Name: "test GPU", MemoryMB: 24 << 10, FreeMemoryMB: 24 << 10}},
			NetworkLinks: []hardware.NetworkLink{{Name: "wg0", Trusted: true, SpeedMbps: 10000}},
		},
		Engines: []engine.Status{{Name: "vllm", Ready: true, Capabilities: engine.Capabilities{
			Devices: []string{"gpu"}, SupportsSharding: []string{string(shard.ModeVLLMMP)}, OS: []string{"linux"},
		}}},
		ManagedVLLMModels:  models,
		MaxConcurrentTasks: 2, AvailableCapacity: 2,
	}
}

func vllmReport(model, revision string) cluster.ManagedVLLMModel {
	profile := vllmTestProfile()
	profile.Name = model
	return cluster.ManagedVLLMModel{
		EngineID: "vllm", Model: model, Revision: revision, WeightsCached: true, Profile: &profile,
	}
}

type vllmProvisionFixture struct {
	provisioner *autoModelProvisioner
	manager     *ShardManager
	registry    *cluster.Registry
	nodes       map[string]*vllmTestNode
}

// newVLLMProvisionFixture registers one node per entry in reports, keyed by
// node ID. A nil report registers a vLLM node that reports no model.
func newVLLMProvisionFixture(t *testing.T, reports map[string]*cluster.ManagedVLLMModel) *vllmProvisionFixture {
	t.Helper()
	registry := cluster.NewRegistry()
	client := newNodeClient(nil, nil, nil)
	manager, err := NewShardManager(&testShardStore{groups: map[string][]byte{}}, registry, client, &testShardCapacity{}, shard.Plan)
	if err != nil {
		t.Fatal(err)
	}
	fixture := &vllmProvisionFixture{manager: manager, registry: registry, nodes: make(map[string]*vllmTestNode)}
	for id, report := range reports {
		node := newVLLMTestNode(t, id)
		fixture.nodes[id] = node
		if report == nil {
			registry.Upsert(node.status())
		} else {
			registry.Upsert(node.status(*report))
		}
	}
	fixture.provisioner = newAutoModelProvisioner(registry, client)
	fixture.provisioner.shards = manager
	fixture.provisioner.vllmOnDemand = true
	return fixture
}

func (f *vllmProvisionFixture) totals() (starts, profileReads int) {
	for _, node := range f.nodes {
		nodeStarts, nodeReads := node.counts()
		starts += nodeStarts
		profileReads += nodeReads
	}
	return starts, profileReads
}

func TestVLLMOnDemandIsOptInAndUnknownNamesCostNothing(t *testing.T) {
	report := vllmReport(vllmTestModel, "sha256:a")
	f := newVLLMProvisionFixture(t, map[string]*cluster.ManagedVLLMModel{"node-a": &report, "node-b": &report})

	f.provisioner.vllmOnDemand = false
	if _, err := f.provisioner.provisionLocalModel(context.Background(), vllmTestModel); !errors.Is(err, errShardModelNotDeployable) {
		t.Fatalf("deployment with the feature off = %v, want not deployable", err)
	}
	f.provisioner.vllmOnDemand = true
	if _, err := f.provisioner.provisionLocalVLLM(context.Background(), "org/unknown"); !errors.Is(err, errShardModelNotDeployable) {
		t.Fatalf("unknown model = %v, want not deployable", err)
	}
	if starts, profileReads := f.totals(); starts != 0 || profileReads != 0 || len(f.manager.List()) != 0 {
		t.Fatalf("starts = %d, profile reads = %d, groups = %d; want no node contact and no record",
			starts, profileReads, len(f.manager.List()))
	}
}

func TestVLLMOnDemandDeploysOnlyAcrossAgreeingHolders(t *testing.T) {
	agreed := vllmReport(vllmTestModel, "sha256:a")
	differs := vllmReport(vllmTestModel, "sha256:b")
	other := vllmReport("org/other", "sha256:a")
	uncached := cluster.ManagedVLLMModel{EngineID: "vllm", Model: vllmTestModel, Error: "model_not_cached"}
	f := newVLLMProvisionFixture(t, map[string]*cluster.ManagedVLLMModel{
		"node-a": &agreed, "node-b": &agreed, "node-c": &agreed,
		"node-d": &differs, "node-e": &other, "node-f": &uncached, "node-g": nil,
	})

	group, err := f.provisioner.provisionLocalModel(context.Background(), "ORG/Model")
	if err != nil {
		t.Fatal(err)
	}
	if group.State != ShardGroupReady || group.Mode != shard.ModeVLLMMP || group.Model.Name != vllmTestModel ||
		group.Model.RequestedContext != 4096 {
		t.Fatalf("created group = %+v", group)
	}
	var members []string
	for _, member := range group.Members {
		members = append(members, member.NodeID)
	}
	sort.Strings(members)
	// The model needs two nodes; the planner takes the smallest fitting set
	// from the three that agree, and the group is pinned to that set.
	pinned := append([]string(nil), group.PinnedNodes...)
	sort.Strings(pinned)
	if strings.Join(members, ",") != "node-a,node-b" || strings.Join(pinned, ",") != "node-a,node-b" {
		t.Fatalf("members = %v, pinned = %v; want the first two agreeing holders", members, pinned)
	}
	for id, node := range f.nodes {
		starts, profileReads := node.counts()
		wantStarts := 0
		if id == "node-a" || id == "node-b" {
			wantStarts = 1
		}
		// Only idle holders with a deployable report are asked for their profile.
		wantReads := 0
		if id <= "node-d" {
			wantReads = 1
		}
		if starts != wantStarts || profileReads != wantReads {
			t.Fatalf("node %s: starts = %d, profile reads = %d; want %d and %d", id, starts, profileReads, wantStarts, wantReads)
		}
	}
	ranks := make(map[int]bool)
	for _, id := range []string{"node-a", "node-b"} {
		plan := f.nodes[id].plans[0]
		if plan.NNodes != 2 || plan.MasterAddr == "" {
			t.Fatalf("node %s start plan = %+v", id, plan)
		}
		ranks[plan.NodeRank] = true
	}
	if !ranks[0] || !ranks[1] {
		t.Fatalf("start ranks = %v, want one head and one worker", ranks)
	}

	again, err := f.provisioner.provisionLocalModel(context.Background(), vllmTestModel)
	if starts, _ := f.totals(); err != nil || again.ID != "" || starts != 2 {
		t.Fatalf("second request = %+v, %v, total starts %d; want no new deployment", again, err, starts)
	}
}

func TestVLLMOnDemandRefusesBeforeStartingAnyEngine(t *testing.T) {
	for _, test := range []struct {
		name      string
		arrange   func(*vllmProvisionFixture)
		wantError string
		wantReads int
	}{
		{
			name: "model changed on disk since it was reported",
			arrange: func(f *vllmProvisionFixture) {
				for _, node := range f.nodes {
					node.current.FileSizeBytes++
				}
			},
			wantError: "no longer matches the reported profile", wantReads: 2,
		},
		{
			name: "holders are running other engines",
			arrange: func(f *vllmProvisionFixture) {
				for _, node := range f.nodes {
					node.state = "ready"
				}
			},
			wantError: "busy",
		},
		{
			name: "holders have work in progress",
			arrange: func(f *vllmProvisionFixture) {
				for _, node := range f.nodes {
					status, _ := f.registry.Get(node.id)
					status.ActiveTasks = 1
					f.registry.Upsert(status)
				}
			},
			wantError: "busy",
		},
		{
			name: "no trusted network between holders",
			arrange: func(f *vllmProvisionFixture) {
				for _, node := range f.nodes {
					status, _ := f.registry.Get(node.id)
					status.Hardware.NetworkLinks = nil
					f.registry.Upsert(status)
				}
			},
			wantError: "trusted network", wantReads: 2,
		},
		{
			name: "holders are not Linux",
			arrange: func(f *vllmProvisionFixture) {
				for _, node := range f.nodes {
					status, _ := f.registry.Get(node.id)
					status.Hardware.OS = "windows"
					f.registry.Upsert(status)
				}
			},
			wantError: "Linux", wantReads: 2,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			report := vllmReport(vllmTestModel, "sha256:a")
			f := newVLLMProvisionFixture(t, map[string]*cluster.ManagedVLLMModel{"node-a": &report, "node-b": &report})
			test.arrange(f)

			group, err := f.provisioner.provisionLocalModel(context.Background(), vllmTestModel)
			if err == nil || errors.Is(err, errShardModelNotDeployable) || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("error = %v, want a refusal mentioning %q for a model the cluster knows", err, test.wantError)
			}
			starts, profileReads := f.totals()
			if group.ID != "" || starts != 0 || profileReads != test.wantReads || len(f.manager.List()) != 0 {
				t.Fatalf("group = %q, starts = %d, profile reads = %d, records = %d; want no engine started and no record left",
					group.ID, starts, profileReads, len(f.manager.List()))
			}
		})
	}
}

func TestVLLMPlanningNeverUsesAnEngineThatReportsAnotherModel(t *testing.T) {
	requested := vllmReport(vllmTestModel, "sha256:a")
	other := vllmReport("org/other", "sha256:a")
	f := newVLLMProvisionFixture(t, map[string]*cluster.ManagedVLLMModel{
		"reports-model": &requested, "reports-other": &other, "reports-nothing": nil,
	})
	request := CreateShardGroupRequest{Mode: shard.ModeVLLMMP, Model: vllmTestProfile()}
	ids := func(request CreateShardGroupRequest) string {
		t.Helper()
		candidates, _, err := f.manager.candidates(context.Background(), request)
		if err != nil {
			t.Fatal(err)
		}
		var nodes []string
		for _, candidate := range candidates {
			nodes = append(nodes, candidate.ID)
		}
		sort.Strings(nodes)
		return strings.Join(nodes, ",")
	}
	// A node that reports nothing (an older node, or a model_path engine)
	// stays eligible for operator-created groups, as before.
	if got := ids(request); got != "reports-model,reports-nothing" {
		t.Fatalf("candidates = %s, want every node except the one serving another model", got)
	}
	request.candidateNodeIDs = []string{"reports-model", "reports-other", "not-registered"}
	if got := ids(request); got != "reports-model" {
		t.Fatalf("filtered candidates = %s, want only the listed node that serves the model", got)
	}
}

func TestShardReconcilerReplansReportedVLLMDeploymentsThroughNodeReports(t *testing.T) {
	for _, test := range []struct {
		name            string
		fromNodeReports bool
	}{
		{name: "deployed from node reports", fromNodeReports: true},
		{name: "created by an operator"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newShardReconcilerFixture(t, availableNodesPlanner)
			f.engines.mu.Lock()
			for address := range f.engines.statuses {
				f.engines.statuses[address]["vllm"] = supervisor.Status{
					ID: "vllm", Kind: "vllm", State: "stopped", Endpoint: "http://127.0.0.1:8000",
				}
			}
			f.engines.mu.Unlock()
			f.registry.mu.Lock()
			for id, node := range f.registry.nodes {
				node.Hardware.NetworkLinks = []hardware.NetworkLink{{Name: "wg0", Trusted: true}}
				f.registry.nodes[id] = node
			}
			f.registry.mu.Unlock()
			request := testShardRequest()
			request.Mode = shard.ModeVLLMMP
			// As in production, an automatic deployment is pinned to the
			// nodes it was planned on.
			pinnedToHealthyNodes := func() CreateShardGroupRequest {
				pinned := request
				for _, node := range f.registry.All() {
					if node.Healthy {
						pinned.PinnedNodes = append(pinned.PinnedNodes, node.ID)
					}
				}
				sort.Strings(pinned.PinnedNodes)
				return pinned
			}
			f.provisioner.local = func(ctx context.Context, _ string) (ShardGroup, error) {
				return f.manager.Create(ctx, pinnedToHealthyNodes())
			}
			var group ShardGroup
			if test.fromNodeReports {
				if err := f.reconciler.EnsureModel(context.Background(), request.Model.Name); err != nil {
					t.Fatal(err)
				}
				group, _ = f.manager.GroupForModel(request.Model.Name)
			} else {
				created, err := f.manager.Create(context.Background(), pinnedToHealthyNodes())
				if err != nil {
					t.Fatal(err)
				}
				if err := f.reconciler.Manage(created); err != nil {
					t.Fatal(err)
				}
				group = created
			}
			if intent := f.intent(t); intent.CatalogOnly != test.fromNodeReports || intent.Mode != shard.ModeVLLMMP {
				t.Fatalf("intent = %+v", intent)
			}
			callsBefore := f.provisioner.localCalls.Load()

			// Losing a member rules out a restart in place, so the deployment
			// is planned again.
			f.registry.setHealthy("node-2", false)
			f.failGroup(t, group.ID)
			if err := f.reconciler.Sweep(context.Background()); err != nil {
				t.Fatal(err)
			}
			replacement, found := f.manager.GroupForModel(request.Model.Name)
			if !found || replacement.State != ShardGroupReady || replacement.ID == group.ID {
				t.Fatalf("replacement = %+v (found %t)", replacement, found)
			}
			wantCalls := callsBefore
			if test.fromNodeReports {
				// Only nodes that report the model may be used, so the
				// replacement goes back through the node reports.
				wantCalls++
			}
			if calls := f.provisioner.localCalls.Load(); calls != wantCalls {
				t.Fatalf("report-based deployments = %d, want %d", calls, wantCalls)
			}
			if intent := f.intent(t); intent.CatalogOnly != test.fromNodeReports || intent.DeploymentID != replacement.ID {
				t.Fatalf("intent after replacement = %+v", intent)
			}
		})
	}
}

func TestAutoDeployVLLMIsOffUnlessConfigured(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		srv, err := NewWithConfig(config.OrchestratorConfig{
			Harness: "deepseek", MemoryPath: filepath.Join(t.TempDir(), "orchestrator.db"),
			DiscoveryEnabled: true, AutoDeployVLLM: enabled,
		})
		if err != nil {
			t.Fatal(err)
		}
		if srv.modelProvisioner.vllmOnDemand != enabled {
			t.Errorf("auto_deploy_vllm = %t: provisioner enabled = %t", enabled, srv.modelProvisioner.vllmOnDemand)
		}
		if err := srv.Close(); err != nil {
			t.Error(err)
		}
	}
}
