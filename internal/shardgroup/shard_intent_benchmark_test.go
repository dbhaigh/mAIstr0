package shardgroup

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/scheduler"
)

func BenchmarkShardReconcilerIntentDeduplication(b *testing.B) {
	const callers = 8
	manager, _, _, _, _ := newTestShardManager(b, "")
	provisioner := &fakeShardProvisioner{}
	reconciler, err := NewShardReconciler(nil, manager, provisioner)
	if err != nil {
		b.Fatal(err)
	}
	var provisions atomic.Int64
	provisioner.requirement = func(context.Context, scheduler.Subtask) (ShardGroup, error) {
		provisions.Add(1)
		time.Sleep(time.Millisecond)
		return ShardGroup{}, nil
	}
	subtask := scheduler.Subtask{TaskType: "general", RequiredCapabilities: []string{"gpu"}}
	errs := make(chan error, callers)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		before := provisions.Load()
		start := make(chan struct{})
		var wait sync.WaitGroup
		wait.Add(callers)
		for range callers {
			go func() {
				defer wait.Done()
				<-start
				errs <- reconciler.EnsureRequirement(context.Background(), subtask)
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
