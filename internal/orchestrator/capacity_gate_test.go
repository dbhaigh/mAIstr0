package orchestrator

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/workpool"
)

type capacityProbeFunc func(context.Context, string) (cluster.NodeStatus, error)

func (f capacityProbeFunc) discoveredNodeStatusContext(ctx context.Context, addr string) (cluster.NodeStatus, error) {
	return f(ctx, addr)
}

func TestDelayedCapacityProbeCannotOverrideNewerMembership(t *testing.T) {
	for _, change := range []string{"removed", "unhealthy", "new heartbeat", "late failure"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				registry := cluster.NewRegistry()
				node := routerTestNode("a", "http://a", 10)
				registry.Upsert(node)
				time.Sleep(nodeCapacityFreshnessWindow + time.Second)
				probe := capacityProbeFunc(func(context.Context, string) (cluster.NodeStatus, error) {
					switch change {
					case "removed":
						registry.Remove(node.ID)
					case "unhealthy":
						registry.MarkUnhealthy(node.ID)
					default:
						newer := node
						newer.MaxConcurrentTasks, newer.AvailableCapacity = 4, 4
						registry.Upsert(newer)
						if change == "late failure" {
							return cluster.NodeStatus{}, errors.New("old probe failed")
						}
					}
					return node, nil
				})
				gate := newDispatchCapacityGate(registry, probe, 4)
				res, err := gate.Reserve(t.Context(), []workpool.CapacityTarget{{NodeID: node.ID, Address: node.Address}})
				if res != nil {
					res.Release()
				}
				got, found := registry.Get(node.ID)
				if change == "removed" || change == "unhealthy" {
					if err == nil || got.Healthy || found != (change == "unhealthy") {
						t.Fatalf("stale probe readmitted node: found=%v healthy=%v err=%v", found, got.Healthy, err)
					}
				} else if err != nil || !got.Healthy || got.MaxConcurrentTasks != 4 {
					t.Fatalf("new heartbeat lost: healthy=%v capacity=%d err=%v", got.Healthy, got.MaxConcurrentTasks, err)
				}
			})
		})
	}
}

func TestDispatchCapacityGateReservesAnyAvailableNodeConcurrently(t *testing.T) {
	t.Parallel()
	registry := cluster.NewRegistry()
	registry.Upsert(cluster.NodeStatus{
		ID: "node-a", Address: "http://node-a", MaxConcurrentTasks: 1, AvailableCapacity: 1,
	})
	registry.Upsert(cluster.NodeStatus{
		ID: "node-b", Address: "http://node-b", MaxConcurrentTasks: 1, AvailableCapacity: 1,
	})
	gate := newDispatchCapacityGate(registry, nil, 2)
	candidates := []workpool.CapacityTarget{
		{NodeID: "node-a", Address: "http://node-a"},
		{NodeID: "node-b", Address: "http://node-b"},
	}

	start := make(chan struct{})
	type result struct {
		reservation workpool.CapacityReservation
		err         error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			reservation, err := gate.Reserve(context.Background(), candidates)
			results <- result{reservation: reservation, err: err}
		}()
	}
	close(start)

	reservations := make([]workpool.CapacityReservation, 0, 2)
	targets := make(map[string]bool)
	for range 2 {
		select {
		case got := <-results:
			if got.err != nil {
				t.Fatalf("reserve capacity: %v", got.err)
			}
			reservations = append(reservations, got.reservation)
			targets[got.reservation.Target().NodeID] = true
		case <-time.After(time.Second):
			t.Fatal("concurrent reservations did not complete")
		}
	}
	defer func() {
		for _, reservation := range reservations {
			reservation.Release()
		}
	}()
	if len(targets) != 2 {
		t.Fatalf("concurrent reservations chose nodes %v, want both available nodes", targets)
	}
	if got := gate.Active(); got != 2 {
		t.Fatalf("active reservations = %d, want global limit 2", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := gate.Reserve(ctx, candidates); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("oversubscribed reservation error = %v, want deadline exceeded", err)
	}
	if got := gate.Active(); got != 2 {
		t.Fatalf("active reservations after rejection = %d, want 2", got)
	}
}

func TestDispatchCapacityGateReleasesNodeReservationOnGlobalWaitCancellation(t *testing.T) {
	t.Parallel()
	registry := cluster.NewRegistry()
	registry.Upsert(cluster.NodeStatus{
		ID: "node", Address: "http://node", MaxConcurrentTasks: 2, AvailableCapacity: 2,
	})
	gate := newDispatchCapacityGate(registry, nil, 1)
	target := []workpool.CapacityTarget{{NodeID: "node", Address: "http://node"}}
	first, err := gate.Reserve(context.Background(), target)
	if err != nil {
		t.Fatalf("reserve first slot: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := gate.Reserve(ctx, target)
		result <- err
	}()
	nodeGate := gate.nodeDispatchGate("node", 2)
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for {
		nodeGate.mu.Lock()
		active := nodeGate.active
		nodeGate.mu.Unlock()
		if active == 2 {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("second reservation did not acquire its node slot")
		case <-poll.C:
		}
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled reservation error = %v, want context canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("reservation did not stop after context cancellation")
	}

	nodeGate.mu.Lock()
	active := nodeGate.active
	nodeGate.mu.Unlock()
	if active != 1 {
		t.Fatalf("node reservations after cancellation = %d, want 1", active)
	}
	if got := gate.Active(); got != 1 {
		t.Fatalf("global reservations after cancellation = %d, want 1", got)
	}

	first.Release()
	next, err := gate.Reserve(context.Background(), target)
	if err != nil {
		t.Fatalf("reserve after cancellation cleanup: %v", err)
	}
	next.Release()
}
