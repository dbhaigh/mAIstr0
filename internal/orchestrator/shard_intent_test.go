package orchestrator

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shard"
)

type recordingShardAdapter struct {
	mode        shard.Mode
	entered     chan struct{}
	release     chan struct{}
	enterOnce   sync.Once
	plans       atomic.Int32
	deploys     atomic.Int32
	deployErr   error
	deployGroup ShardGroup
}

func (a *recordingShardAdapter) Mode() shard.Mode { return a.mode }

func (a *recordingShardAdapter) Plan(context.Context, ShardIntent) (ShardPlanEstimate, error) {
	a.plans.Add(1)
	return ShardPlanEstimate{Mode: a.mode, Nodes: 1, WholeModel: true, Cost: 1}, nil
}

func (a *recordingShardAdapter) Deploy(ctx context.Context, _ ShardIntent) (ShardGroup, error) {
	a.deploys.Add(1)
	a.enterOnce.Do(func() {
		if a.entered != nil {
			close(a.entered)
		}
	})
	if a.release != nil {
		select {
		case <-ctx.Done():
			return ShardGroup{}, ctx.Err()
		case <-a.release:
		}
	}
	return a.deployGroup, a.deployErr
}

func TestShardReconcilerDeduplicatesConcurrentRequestsAndPersistsIntent(t *testing.T) {
	manager, _, _, _, _ := newTestShardManager(t, "")
	store := memory.NewInMemoryStore().(ShardIntentStore)
	adapter := &recordingShardAdapter{
		mode: shard.ModeLlamaCPPRPC, entered: make(chan struct{}), release: make(chan struct{}),
		deployGroup: ShardGroup{
			ID: "group-one", Model: shard.ModelProfile{Name: "deduplicated-model"},
			Mode: shard.ModeLlamaCPPRPC, State: ShardGroupReady,
			Plan: shard.ShardPlan{Mode: shard.ModeLlamaCPPRPC, WholeModel: true},
		},
	}
	reconciler, err := NewShardReconciler(store, manager, adapter)
	if err != nil {
		t.Fatal(err)
	}
	intent := DefaultShardIntent(testShardSubtask())
	intent.Model = "deduplicated-model"

	const callers = 12
	results := make(chan error, callers)
	started := make(chan struct{}, callers)
	for range callers {
		go func() {
			started <- struct{}{}
			_, err := reconciler.Ensure(context.Background(), intent)
			results <- err
		}()
	}
	<-adapter.entered
	for range callers {
		<-started
	}
	time.Sleep(20 * time.Millisecond)
	close(adapter.release)
	for range callers {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if adapter.plans.Load() != 1 || adapter.deploys.Load() != 1 {
		t.Fatalf("plans=%d deploys=%d, want one reconciliation", adapter.plans.Load(), adapter.deploys.Load())
	}
	payloads, err := store.ShardIntents()
	if err != nil || len(payloads) != 1 {
		t.Fatalf("persisted intents=%d error=%v", len(payloads), err)
	}

	restored, err := NewShardReconciler(store, manager, adapter)
	if err != nil {
		t.Fatal(err)
	}
	restored.mu.Lock()
	restoredIntent, ok := restored.intents["deduplicated-model"]
	restored.mu.Unlock()
	if !ok || restoredIntent.State != ShardIntentReady || restoredIntent.DeploymentID != "group-one" {
		t.Fatalf("restored intent = %+v, exists=%t", restoredIntent, ok)
	}
}

func TestShardReconcilerReusesReadyCompatibleGroup(t *testing.T) {
	manager, _, _, _, _ := newTestShardManager(t, "")
	group, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	adapter := &recordingShardAdapter{
		mode: shard.ModeLlamaCPPRPC, deployErr: errors.New("adapter must not run"),
	}
	reconciler, err := NewShardReconciler(memory.NewInMemoryStore().(ShardIntentStore), manager, adapter)
	if err != nil {
		t.Fatal(err)
	}
	intent := DefaultShardIntent(testShardSubtask())
	intent.Model = group.Model.Name
	intent.Profile = group.Model
	got, err := reconciler.Ensure(context.Background(), intent)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != group.ID || adapter.plans.Load() != 0 || adapter.deploys.Load() != 0 {
		t.Fatalf("group=%q plans=%d deploys=%d", got.ID, adapter.plans.Load(), adapter.deploys.Load())
	}
}

func TestShardReconcilerRepairsFailedGroupAndEvictsIdleDeployment(t *testing.T) {
	manager, registry, _, _, _ := newTestShardManager(t, "")
	group, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	adapter := &recordingShardAdapter{
		mode: shard.ModeLlamaCPPRPC, deployErr: errors.New("repair denied in test"),
	}
	reconciler, err := NewShardReconciler(memory.NewInMemoryStore().(ShardIntentStore), manager, adapter)
	if err != nil {
		t.Fatal(err)
	}
	if err := reconciler.RememberGroup(group, false); err != nil {
		t.Fatal(err)
	}
	key := group.Model.Name
	reconciler.mu.Lock()
	intent := reconciler.intents[key]
	intent.Policy.AutoRepair = true
	intent.Policy.AutoEvict = true
	intent.Policy.IdleTimeoutSeconds = 1
	intent.LastUsedAt = reconciler.now().Add(-time.Minute)
	reconciler.intents[key] = intent
	reconciler.mu.Unlock()

	if err := reconciler.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := manager.Get(group.ID); ok {
		t.Fatal("idle group was not evicted")
	}

	group, err = manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	if err := reconciler.RememberGroup(group, false); err != nil {
		t.Fatal(err)
	}
	registry.setHealthy("node-2", false)
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	reconciler.mu.Lock()
	repairIntent := reconciler.intents[key]
	repairIntent.NextReconcileAt = time.Time{}
	reconciler.intents[key] = repairIntent
	reconciler.mu.Unlock()
	if err := reconciler.Sweep(context.Background()); err == nil {
		t.Fatal("repair failure was not reported")
	}
	if adapter.deploys.Load() == 0 {
		t.Fatal("failed group did not trigger adapter repair")
	}
}

func testShardSubtask() scheduler.Subtask {
	return scheduler.Subtask{
		ID: "work", TaskType: "general", RequiredCapabilities: []string{"writer"},
	}
}
