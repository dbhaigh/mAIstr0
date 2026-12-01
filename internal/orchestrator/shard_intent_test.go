package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shard"
)

type fakeShardProvisioner struct {
	requirement func(context.Context, scheduler.Subtask) (ShardGroup, error)
	local       func(context.Context, string) (ShardGroup, error)
	localCalls  atomic.Int64
}

func (p *fakeShardProvisioner) provisionRequirement(ctx context.Context, subtask scheduler.Subtask) (ShardGroup, error) {
	return p.requirement(ctx, subtask)
}

func (p *fakeShardProvisioner) provisionLocalModel(ctx context.Context, model string) (ShardGroup, error) {
	p.localCalls.Add(1)
	if p.local == nil {
		return ShardGroup{}, errShardModelNotDeployable
	}
	return p.local(ctx, model)
}

type countingIntentStore struct {
	ShardIntentStore
	saves atomic.Int64
}

func (s *countingIntentStore) SaveShardIntent(model string, intent []byte) error {
	s.saves.Add(1)
	return s.ShardIntentStore.SaveShardIntent(model, intent)
}

type shardReconcilerFixture struct {
	reconciler  *ShardReconciler
	manager     *ShardManager
	registry    *testShardRegistry
	engines     *testManagedEngines
	provisioner *fakeShardProvisioner
	store       *countingIntentStore
	clock       *time.Time
}

// availableNodesPlanner places the model on whichever candidates are offered,
// so a deployment can be planned again after a member is lost.
func availableNodesPlanner(model shard.ModelProfile, candidates []shard.CandidateNode, policy shard.Policy) (shard.ShardPlan, error) {
	if len(candidates) == 0 {
		return shard.ShardPlan{}, errors.New("no candidate nodes")
	}
	plan := shard.ShardPlan{Mode: policy.Mode, Model: model, Rationale: []string{"test planner"}}
	for index, candidate := range candidates {
		if index > 0 {
			plan.RPC += ","
			plan.TensorSplit += ","
		}
		plan.RPC += candidate.ID + ":50052"
		plan.TensorSplit += "1"
		plan.Nodes = append(plan.Nodes, shard.NodePlan{
			NodeID: candidate.ID, StartLayer: index, EndLayer: index + 1,
			Devices: []shard.DeviceAllocation{{Kind: "gpu"}},
		})
	}
	return plan, nil
}

func newShardReconcilerFixture(t *testing.T, planner ShardPlanner) *shardReconcilerFixture {
	t.Helper()
	manager, registry, engines, _, _ := newTestShardManager(t, "")
	if planner != nil {
		manager.planner = planner
	}
	store := &countingIntentStore{ShardIntentStore: memory.NewInMemoryStore().(ShardIntentStore)}
	provisioner := &fakeShardProvisioner{}
	reconciler, err := NewShardReconciler(store, manager, provisioner)
	if err != nil {
		t.Fatal(err)
	}
	clock := time.Now()
	reconciler.now = func() time.Time { return clock }
	return &shardReconcilerFixture{
		reconciler: reconciler, manager: manager, registry: registry, engines: engines,
		provisioner: provisioner, store: store, clock: &clock,
	}
}

func (f *shardReconcilerFixture) deploy(t *testing.T, manage bool, pinnedNodes ...string) ShardGroup {
	t.Helper()
	request := testShardRequest()
	request.PinnedNodes = pinnedNodes
	group, err := f.manager.Create(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if manage {
		if err := f.reconciler.Manage(group); err != nil {
			t.Fatal(err)
		}
	}
	return group
}

// failGroup drives the manager's two-step health check to the failed state.
func (f *shardReconcilerFixture) failGroup(t *testing.T, id string) {
	t.Helper()
	for range 2 {
		if err := f.manager.CheckHealth(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if group, _ := f.manager.Get(id); group.State != ShardGroupFailed {
		t.Fatalf("group state = %q, want failed", group.State)
	}
}

func (f *shardReconcilerFixture) setLastActivity(id string, at time.Time) {
	f.manager.activityMu.Lock()
	f.manager.activity[id] = at
	f.manager.activityMu.Unlock()
}

func (f *shardReconcilerFixture) intent(t *testing.T) ShardIntent {
	t.Helper()
	intents := f.reconciler.Intents()
	if len(intents) != 1 {
		t.Fatalf("intents = %+v, want exactly one", intents)
	}
	return intents[0]
}

func TestShardReconcilerRepairsFailedDeploymentInPlace(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	group := f.deploy(t, true)
	f.engines.setState("https://node-2:7451", "rpc-2", "failed")
	f.failGroup(t, group.ID)

	if err := f.reconciler.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	repaired, ok := f.manager.Get(group.ID)
	if !ok || repaired.State != ShardGroupReady {
		t.Fatalf("repaired group = %+v (found %v), want the same group ready", repaired, ok)
	}
	if groups := f.manager.List(); len(groups) != 1 {
		t.Fatalf("groups = %d, want the repair to reuse the one record", len(groups))
	}
	if intent := f.intent(t); intent.State != ShardIntentReady || intent.DeploymentID != group.ID || intent.Generation != 1 {
		t.Fatalf("intent = %+v, want ready on the original deployment", intent)
	}
}

func TestShardReconcilerReplansWhenAMemberIsLost(t *testing.T) {
	f := newShardReconcilerFixture(t, availableNodesPlanner)
	// Automatic deployments are pinned to the nodes they were planned on, so
	// losing one of them rules out a restart in place.
	group := f.deploy(t, true, "node-1", "node-2")
	f.registry.setHealthy("node-2", false)
	f.failGroup(t, group.ID)

	if err := f.reconciler.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	groups := f.manager.List()
	if len(groups) != 1 || groups[0].State != ShardGroupReady || groups[0].ID == group.ID {
		t.Fatalf("groups = %+v, want one ready replacement for %s", groups, group.ID)
	}
	for _, member := range groups[0].Members {
		if member.NodeID == "node-2" {
			t.Fatalf("replacement still uses the lost node: %+v", groups[0].Members)
		}
	}
	intent := f.intent(t)
	if intent.State != ShardIntentReady || intent.DeploymentID != groups[0].ID || intent.Generation != 2 {
		t.Fatalf("intent = %+v, want ready on replacement %s", intent, groups[0].ID)
	}
}

func TestShardReconcilerKeepsRetryingAfterRepeatedFailure(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	group := f.deploy(t, true)
	f.engines.setState("https://node-2:7451", "rpc-2", "failed")
	f.failGroup(t, group.ID)
	f.engines.mu.Lock()
	f.engines.failStartID = "rpc-2"
	f.engines.mu.Unlock()

	for attempt := range 12 {
		if err := f.reconciler.Sweep(context.Background()); err == nil {
			t.Fatalf("attempt %d: repair unexpectedly succeeded", attempt)
		}
		// A sweep inside the backoff window must not touch the engines again.
		f.engines.mu.Lock()
		before := len(f.engines.events)
		f.engines.mu.Unlock()
		if err := f.reconciler.Sweep(context.Background()); err != nil {
			t.Fatalf("attempt %d: sweep during backoff reported %v", attempt, err)
		}
		f.engines.mu.Lock()
		after := len(f.engines.events)
		f.engines.mu.Unlock()
		if after != before {
			t.Fatalf("attempt %d: sweep during backoff started %d engine operations", attempt, after-before)
		}
		*f.clock = f.clock.Add(shardDemandMaximumBackoff)
		for _, current := range f.manager.List() {
			f.setLastActivity(current.ID, *f.clock)
		}
		f.reconciler.mu.Lock()
		f.reconciler.wanted["test-model"] = *f.clock
		f.reconciler.mu.Unlock()
	}

	f.engines.mu.Lock()
	f.engines.failStartID = ""
	f.engines.mu.Unlock()
	if err := f.reconciler.Sweep(context.Background()); err != nil {
		t.Fatalf("repair after the fault cleared: %v", err)
	}
	groups := f.manager.List()
	if len(groups) != 1 || groups[0].State != ShardGroupReady {
		t.Fatalf("groups = %+v, want one ready deployment and no leftover failed records", groups)
	}
	if intent := f.intent(t); intent.State != ShardIntentReady || intent.Failure != "" {
		t.Fatalf("intent = %+v, want ready with no failure", intent)
	}
}

func TestShardReconcilerLeavesOperatorGroupsAlone(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	group := f.deploy(t, false)
	f.engines.setState("https://node-2:7451", "rpc-2", "failed")
	f.failGroup(t, group.ID)

	if err := f.reconciler.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := f.reconciler.EnsureModel(context.Background(), "test-model"); !errors.Is(err, errShardGroupUnavailable) {
		t.Fatalf("EnsureModel error = %v, want shard group unavailable", err)
	}
	if current, _ := f.manager.Get(group.ID); current.State != ShardGroupFailed {
		t.Fatalf("operator group state = %q, want it left failed", current.State)
	}
	if intents := f.reconciler.Intents(); len(intents) != 0 || f.store.saves.Load() != 0 {
		t.Fatalf("intents = %+v saves = %d, want none for an operator group", intents, f.store.saves.Load())
	}
	if f.provisioner.localCalls.Load() != 0 {
		t.Fatal("reconciler tried to deploy a second copy of an operator-owned model")
	}
}

func TestShardReconcilerRespectsOperatorStop(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	group := f.deploy(t, true)
	if _, err := f.manager.Stop(context.Background(), group.ID); err != nil {
		t.Fatal(err)
	}
	*f.clock = f.clock.Add(time.Hour)

	if err := f.reconciler.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := f.reconciler.EnsureModel(context.Background(), "test-model"); !errors.Is(err, errShardGroupUnavailable) {
		t.Fatalf("EnsureModel error = %v, want shard group unavailable", err)
	}
	if current, ok := f.manager.Get(group.ID); !ok || current.State != ShardGroupStopped {
		t.Fatalf("group = %+v (found %v), want it left stopped", current, ok)
	}
}

func TestShardReconcilerEvictsOnlyIdleDeployments(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	group := f.deploy(t, true)
	sweep := func() {
		t.Helper()
		if err := f.reconciler.Sweep(context.Background()); err != nil {
			t.Fatal(err)
		}
	}

	// A deployment that served a request recently stays, however old it is.
	*f.clock = f.clock.Add(time.Hour)
	f.setLastActivity(group.ID, f.clock.Add(-time.Minute))
	sweep()
	if _, ok := f.manager.Get(group.ID); !ok {
		t.Fatal("a recently used deployment was evicted")
	}

	// A request that is still running counts as use.
	release, err := f.manager.AcquireRequest(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	f.setLastActivity(group.ID, f.clock.Add(-time.Hour))
	sweep()
	if _, ok := f.manager.Get(group.ID); !ok {
		t.Fatal("a deployment with a request in flight was evicted")
	}
	release()

	savesBefore := f.store.saves.Load()
	f.setLastActivity(group.ID, f.clock.Add(-shardIntentDefaultIdle))
	sweep()
	if _, ok := f.manager.Get(group.ID); ok {
		t.Fatal("an idle deployment was not evicted")
	}
	if intent := f.intent(t); intent.State != ShardIntentEvicted || intent.DeploymentID != "" {
		t.Fatalf("intent = %+v, want evicted with no deployment", intent)
	}
	if f.store.saves.Load() != savesBefore+1 {
		t.Fatalf("eviction wrote the store %d times, want 1", f.store.saves.Load()-savesBefore)
	}

	// Demand for the model brings it back without operator action.
	if err := f.reconciler.EnsureModel(context.Background(), "Test-Model"); err != nil {
		t.Fatalf("redeploy on demand: %v", err)
	}
	groups := f.manager.List()
	if len(groups) != 1 || groups[0].State != ShardGroupReady {
		t.Fatalf("groups = %+v, want one ready redeployment", groups)
	}
	if intent := f.intent(t); intent.State != ShardIntentReady || intent.DeploymentID != groups[0].ID || intent.Generation != 2 {
		t.Fatalf("intent = %+v, want ready on %s", intent, groups[0].ID)
	}
}

func TestShardReconcilerUseDoesNotWriteTheStore(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	f.deploy(t, true)
	saves := f.store.saves.Load()
	for range 50 {
		if err := f.reconciler.EnsureModel(context.Background(), "test-model"); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.reconciler.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.store.saves.Load(); got != saves {
		t.Fatalf("store writes while serving = %d, want 0", got-saves)
	}
}

func TestShardReconcilerDoesNotRecordUnknownModels(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	for index := range 4 * shardDemandBackoffEntries {
		err := f.reconciler.EnsureModel(context.Background(), fmt.Sprintf("unknown-model-%d", index))
		if !errors.Is(err, errShardModelNotDeployable) {
			t.Fatalf("EnsureModel error = %v, want not deployable", err)
		}
	}
	stored, err := f.store.ShardIntents()
	if err != nil {
		t.Fatal(err)
	}
	if len(stored) != 0 || len(f.reconciler.Intents()) != 0 || f.store.saves.Load() != 0 {
		t.Fatalf("unknown model names left %d stored and %d in-memory intents", len(stored), len(f.reconciler.Intents()))
	}
	f.reconciler.mu.Lock()
	cached := len(f.reconciler.backoff)
	f.reconciler.mu.Unlock()
	if cached > shardDemandBackoffEntries {
		t.Fatalf("negative cache holds %d entries, want at most %d", cached, shardDemandBackoffEntries)
	}

	// A repeated name is answered from the cache without scanning nodes.
	calls := f.provisioner.localCalls.Load()
	name := fmt.Sprintf("unknown-model-%d", 4*shardDemandBackoffEntries-1)
	if err := f.reconciler.EnsureModel(context.Background(), name); !errors.Is(err, errShardModelNotDeployable) {
		t.Fatalf("cached EnsureModel error = %v, want not deployable", err)
	}
	if f.provisioner.localCalls.Load() != calls {
		t.Fatal("a cached unknown model scanned the nodes again")
	}
}

func TestShardReconcilerRequirementDemandBacksOffAndRecovers(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	var calls atomic.Int64
	var fail atomic.Bool
	fail.Store(true)
	f.provisioner.requirement = func(context.Context, scheduler.Subtask) (ShardGroup, error) {
		calls.Add(1)
		if fail.Load() {
			return ShardGroup{}, errors.New("no capacity")
		}
		return ShardGroup{}, nil
	}
	subtask := scheduler.Subtask{ID: "task-1", TaskType: "general", RequiredCapabilities: []string{"gpu"}}

	for attempt := range 10 {
		if err := f.reconciler.EnsureRequirement(context.Background(), subtask); err == nil {
			t.Fatalf("attempt %d unexpectedly succeeded", attempt)
		}
		// The same requirement from another task shares the backoff.
		other := scheduler.Subtask{ID: "task-2", TaskType: "General", RequiredCapabilities: []string{" GPU "}}
		if err := f.reconciler.EnsureRequirement(context.Background(), other); !errors.Is(err, errShardDemandBackoff) {
			t.Fatalf("attempt %d: error during backoff = %v", attempt, err)
		}
		if got := calls.Load(); got != int64(attempt+1) {
			t.Fatalf("attempt %d: provisioner calls = %d, want one per backoff window", attempt, got)
		}
		*f.clock = f.clock.Add(shardDemandMaximumBackoff)
	}

	fail.Store(false)
	if err := f.reconciler.EnsureRequirement(context.Background(), subtask); err != nil {
		t.Fatalf("demand after capacity returned: %v", err)
	}
	if len(f.reconciler.Intents()) != 0 || f.store.saves.Load() != 0 {
		t.Fatal("requirement demand that created no deployment left a durable intent")
	}
}

func TestShardReconcilerSharesOneAttemptAmongConcurrentCallers(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	var calls atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})
	f.provisioner.requirement = func(context.Context, scheduler.Subtask) (ShardGroup, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		return ShardGroup{}, nil
	}
	subtask := scheduler.Subtask{ID: "task", TaskType: "general"}
	const callers = 8
	errs := make(chan error, callers)
	var wait sync.WaitGroup
	var entered atomic.Int64
	for range callers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			entered.Add(1)
			errs <- f.reconciler.EnsureRequirement(context.Background(), subtask)
		}()
	}
	<-started
	for deadline := time.Now().Add(5 * time.Second); entered.Load() < callers && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	// Every caller has arrived while the first attempt is still running.
	if got := calls.Load(); got != 1 {
		t.Fatalf("provisioner calls during one attempt = %d, want 1", got)
	}
	close(release)
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestShardReconcilerCancelledLeaderDoesNotFailWaiters(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	var calls atomic.Int64
	leaderStarted := make(chan struct{})
	f.provisioner.requirement = func(ctx context.Context, _ scheduler.Subtask) (ShardGroup, error) {
		if calls.Add(1) == 1 {
			close(leaderStarted)
			<-ctx.Done()
			return ShardGroup{}, ctx.Err()
		}
		return ShardGroup{}, nil
	}
	subtask := scheduler.Subtask{ID: "task", TaskType: "general"}
	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- f.reconciler.EnsureRequirement(leaderCtx, subtask) }()
	<-leaderStarted
	followerDone := make(chan error, 1)
	go func() { followerDone <- f.reconciler.EnsureRequirement(context.Background(), subtask) }()
	time.Sleep(20 * time.Millisecond)
	cancelLeader()

	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader error = %v, want cancellation", err)
	}
	select {
	case err := <-followerDone:
		if err != nil {
			t.Fatalf("waiter inherited the leader's cancellation: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter did not complete")
	}
}

func TestShardReconcilerOperatorDeleteStopsManagement(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	group := f.deploy(t, true)
	if err := f.reconciler.DeleteDeployment(context.Background(), group.ID); err != nil {
		t.Fatal(err)
	}
	if err := f.reconciler.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	stored, err := f.store.ShardIntents()
	if err != nil {
		t.Fatal(err)
	}
	if len(f.manager.List()) != 0 || len(f.reconciler.Intents()) != 0 || len(stored) != 0 {
		t.Fatalf("after operator delete: groups=%d intents=%d stored=%d, want none",
			len(f.manager.List()), len(f.reconciler.Intents()), len(stored))
	}
}

func TestShardReconcilerRestoresManagedIntentsAndDropsObsoleteRecords(t *testing.T) {
	f := newShardReconcilerFixture(t, nil)
	group := f.deploy(t, true)
	// Records written by the first intent schema: undeployed requirement
	// demand, and an operator-created group that was tracked as protected.
	for id, record := range map[string]any{
		"requirements:general|gpu": map[string]any{"id": "requirements:general|gpu", "state": "exhausted"},
		"operator-model": map[string]any{
			"id": "operator-model", "model": "operator-model", "deployment_id": group.ID,
			"policy": map[string]any{"protected": true},
		},
	} {
		payload, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.store.ShardIntentStore.SaveShardIntent(id, payload); err != nil {
			t.Fatal(err)
		}
	}

	restored, err := NewShardReconciler(f.store, f.manager, f.provisioner)
	if err != nil {
		t.Fatal(err)
	}
	intents := restored.Intents()
	if len(intents) != 1 || intents[0].ID != "test-model" || intents[0].DeploymentID != group.ID ||
		intents[0].Mode != shard.ModeLlamaCPPRPC || !intents[0].Policy.AutoRepair {
		t.Fatalf("restored intents = %+v, want only the managed deployment", intents)
	}
	stored, err := f.store.ShardIntents()
	if err != nil {
		t.Fatal(err)
	}
	if len(stored) != 1 {
		t.Fatalf("stored intents = %d, want obsolete records removed", len(stored))
	}
}

func TestInferenceRequestsReconcileOnlyWhenAModelIsNotServed(t *testing.T) {
	srv := newTestServer(t)
	if srv.shardIntents == nil {
		t.Fatal("test server has no shard reconciler")
	}
	provisioner := &fakeShardProvisioner{}
	srv.shardIntents.provisioner = provisioner
	srv.registry.Upsert(routerTestNode("node", "http://node-a", 1))
	srv.nodeClient.dispatcher.Transport = routerRoundTripper(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK, Header: make(http.Header),
			Body: io.NopCloser(strings.NewReader("{}")), Request: r,
		}, nil
	})
	route := func(model string) *httptest.ResponseRecorder {
		response := httptest.NewRecorder()
		srv.Mux().ServeHTTP(response, httptest.NewRequest(
			http.MethodPost, "/router/v1/chat/completions", strings.NewReader(`{"model":"`+model+`"}`),
		))
		return response
	}

	if response := route("demo"); response.Code != http.StatusOK {
		t.Fatalf("served model = %d %q, want 200", response.Code, response.Body.String())
	}
	if provisioner.localCalls.Load() != 0 {
		t.Fatal("a request for a model that is already served ran reconciliation")
	}

	// An unknown name keeps the router's ordinary answer and leaves no record.
	for range 3 {
		response := route("missing")
		if response.Code != http.StatusServiceUnavailable ||
			!strings.Contains(response.Body.String(), "no additional compatible inference node is available") {
			t.Fatalf("unknown model = %d %q, want the ordinary 503", response.Code, response.Body.String())
		}
	}
	if got := provisioner.localCalls.Load(); got != 1 {
		t.Fatalf("node scans for a repeated unknown model = %d, want 1", got)
	}
	if intents := srv.shardIntents.Intents(); len(intents) != 0 {
		t.Fatalf("unknown model recorded intents: %+v", intents)
	}

	generate := httptest.NewRecorder()
	srv.Mux().ServeHTTP(generate, httptest.NewRequest(
		http.MethodPost, "/api/generate", strings.NewReader(`{"model":"absent","prompt":"hello"}`),
	))
	if generate.Code != http.StatusNotFound || !strings.Contains(generate.Body.String(), "model not found on any cluster node") {
		t.Fatalf("generate with unknown model = %d %q, want the ordinary 404", generate.Code, generate.Body.String())
	}

	// A model the cluster could deploy, but currently cannot, says why.
	provisioner.local = func(context.Context, string) (ShardGroup, error) {
		return ShardGroup{}, errors.New("insufficient free memory on idle nodes")
	}
	response := route("deployable")
	if response.Code != http.StatusServiceUnavailable ||
		!strings.Contains(response.Body.String(), "automatic shard deployment failed") {
		t.Fatalf("failed deployment = %d %q, want a 503 naming the deployment failure", response.Code, response.Body.String())
	}
}

func TestCreateShardGroupManagesOnlyOnRequest(t *testing.T) {
	for _, autoManage := range []bool{false, true} {
		t.Run(fmt.Sprintf("auto_manage=%v", autoManage), func(t *testing.T) {
			f := newShardReconcilerFixture(t, nil)
			server := &Server{shards: f.manager, shardIntents: f.reconciler}
			request := testShardRequest()
			request.AutoManage = autoManage
			body, err := json.Marshal(request)
			if err != nil {
				t.Fatal(err)
			}
			response := httptest.NewRecorder()
			server.handleCreateShardGroup(response, httptest.NewRequest(http.MethodPost, "/api/shards", bytes.NewReader(body)))
			if response.Code != http.StatusCreated {
				t.Fatalf("create = %d %s", response.Code, response.Body.String())
			}
			var created ShardGroup
			if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
				t.Fatal(err)
			}
			intents := f.reconciler.Intents()
			if autoManage != (len(intents) == 1 && intents[0].DeploymentID == created.ID) {
				t.Fatalf("intents = %+v, want managed=%v", intents, autoManage)
			}

			deleteRequest := httptest.NewRequest(http.MethodDelete, "/api/shards/"+created.ID, nil)
			deleteRequest.SetPathValue("id", created.ID)
			deleted := httptest.NewRecorder()
			server.handleDeleteShardGroup(deleted, deleteRequest)
			if deleted.Code != http.StatusNoContent || len(f.reconciler.Intents()) != 0 {
				t.Fatalf("delete = %d, intents = %+v", deleted.Code, f.reconciler.Intents())
			}
		})
	}
}
