package shardgroup

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/maistr0/maistr0/internal/scheduler"
)

// arrivalContext reports a caller's first Done call. demand makes that call
// only after registering its attempt (leader) or finding the attempt in
// flight (follower), so an attempt that waits for every arrival cannot finish
// before a slow caller joins it.
type arrivalContext struct {
	context.Context
	arrived atomic.Bool
	arrive  func()
}

func (c *arrivalContext) Done() <-chan struct{} {
	if c.arrived.CompareAndSwap(false, true) {
		c.arrive()
	}
	return c.Context.Done()
}

func BenchmarkShardReconcilerIntentDeduplication(b *testing.B) {
	const callers = 8
	manager, _, _, _, _ := newTestShardManager(b, "")
	provisioner := &fakeShardProvisioner{}
	reconciler, err := NewShardReconciler(nil, manager, provisioner)
	if err != nil {
		b.Fatal(err)
	}
	var provisions, remaining atomic.Int64
	var allArrived chan struct{}
	arrive := func() {
		if remaining.Add(-1) == 0 {
			close(allArrived)
		}
	}
	contexts := make([]arrivalContext, callers)
	for i := range contexts {
		contexts[i] = arrivalContext{Context: context.Background(), arrive: arrive}
	}
	provisioner.requirement = func(context.Context, scheduler.Subtask) (ShardGroup, error) {
		provisions.Add(1)
		<-allArrived
		return ShardGroup{}, nil
	}
	subtask := scheduler.Subtask{TaskType: "general", RequiredCapabilities: []string{"gpu"}}
	errs := make(chan error, callers)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		before := provisions.Load()
		remaining.Store(callers)
		allArrived = make(chan struct{})
		start := make(chan struct{})
		var wait sync.WaitGroup
		wait.Add(callers)
		for i := range callers {
			ctx := &contexts[i]
			ctx.arrived.Store(false)
			go func() {
				defer wait.Done()
				<-start
				errs <- reconciler.EnsureRequirement(ctx, subtask)
			}()
		}
		close(start)
		wait.Wait()
		for range callers {
			if err := <-errs; err != nil {
				b.Fatal(err)
			}
		}
		if got := provisions.Load() - before; got != 1 {
			b.Fatalf("provisioner calls for %d concurrent callers = %d, want 1", callers, got)
		}
	}
	b.StopTimer()
	b.ReportMetric(callers, "callers/op")
	b.ReportMetric(float64(provisions.Load())/float64(b.N), "provisions/op")
}
