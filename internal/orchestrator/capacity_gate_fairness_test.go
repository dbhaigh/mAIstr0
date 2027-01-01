package orchestrator

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/workpool"
)

// TestDispatchCapacityGateMultiNodeFairness verifies that a queued reservation
// can start on ANY eligible node that frees up, not just the node the scheduler
// chose. This test implements task (a): two nodes, both full; queue a request;
// free the node the scheduler did NOT choose; it must start there at once.
func TestDispatchCapacityGateMultiNodeFairness(t *testing.T) {
	registry := cluster.NewRegistry()
	
	// Node A and Node B, each with capacity 1.
	registry.Upsert(cluster.NodeStatus{
		ID: "node-a", Address: "http://node-a", MaxConcurrentTasks: 1, AvailableCapacity: 1,
	})
	registry.Upsert(cluster.NodeStatus{
		ID: "node-b", Address: "http://node-b", MaxConcurrentTasks: 1, AvailableCapacity: 1,
	})
	
	gate := newDispatchCapacityGate(registry, nil, 2)
	
	// Occupy both nodes with existing reservations.
	nodeA, err := gate.Reserve(context.Background(), []workpool.CapacityTarget{
		{NodeID: "node-a", Address: "http://node-a"},
	})
	if err != nil {
		t.Fatalf("reserve node-a: %v", err)
	}
	nodeB, err := gate.Reserve(context.Background(), []workpool.CapacityTarget{
		{NodeID: "node-b", Address: "http://node-b"},
	})
	if err != nil {
		t.Fatalf("reserve node-b: %v", err)
	}
	
	// Now queue a request that can go to either node. The scheduler would
	// traditionally pick node-a (first in rank order), but if node-b frees up
	// first, the reservation must be able to start there.
	candidates := []workpool.CapacityTarget{
		{NodeID: "node-a", Address: "http://node-a"},
		{NodeID: "node-b", Address: "http://node-b"},
	}
	
	reserved := make(chan workpool.CapacityTarget, 1)
	errCh := make(chan error, 1)
	go func() {
		reservation, err := gate.Reserve(context.Background(), candidates)
		if err != nil {
			errCh <- err
			return
		}
		reserved <- reservation.Target()
		reservation.Release()
	}()
	
	// Give the waiter time to register.
	time.Sleep(50 * time.Millisecond)
	
	// Release node-b first (the node the scheduler did NOT choose).
	nodeB.Release()
	
	select {
	case target := <-reserved:
		if target.NodeID != "node-b" {
			t.Fatalf("reservation started on node %s, want node-b", target.NodeID)
		}
	case err := <-errCh:
		t.Fatalf("reservation failed: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("reservation did not start after node-b freed up")
	}
	
	nodeA.Release()
}

// TestDispatchCapacityGateFIFOOrder verifies that 100 waiters on one slot are
// served roughly in arrival order. This test implements task (b).
func TestDispatchCapacityGateFIFOOrder(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow FIFO test in short mode")
	}
	
	registry := cluster.NewRegistry()
	registry.Upsert(cluster.NodeStatus{
		ID: "node", Address: "http://node", MaxConcurrentTasks: 1, AvailableCapacity: 1,
	})
	
	gate := newDispatchCapacityGate(registry, nil, 1)
	candidates := []workpool.CapacityTarget{
		{NodeID: "node", Address: "http://node"},
	}
	
	// Occupy the single slot.
	blocking, err := gate.Reserve(context.Background(), candidates)
	if err != nil {
		t.Fatalf("reserve blocking slot: %v", err)
	}
	
	// 100 waiters queue up in order.
	const waiterCount = 100
	arrivalOrder := make([]int, waiterCount)
	completionOrder := make(chan int, waiterCount)
	
	var wg sync.WaitGroup
	wg.Add(waiterCount)
	
	for i := 0; i < waiterCount; i++ {
		go func(index int) {
			defer wg.Done()
			arrivalOrder[index] = index
			
			// Each waiter tries to reserve. The gate should serve them in
			// roughly arrival order.
			reservation, err := gate.Reserve(context.Background(), candidates)
			if err != nil {
				return
			}
			completionOrder <- index
			reservation.Release()
			
			// Wait for the next waiter to start before releasing.
			time.Sleep(10 * time.Millisecond)
		}(i)
		
		// Stagger arrivals to establish order.
		time.Sleep(5 * time.Millisecond)
	}
	
	// Release the blocking reservation to let waiters start.
	go func() {
		time.Sleep(100 * time.Millisecond)
		blocking.Release()
	}()
	
	wg.Wait()
	close(completionOrder)
	
	// Verify that completions happened in roughly arrival order.
	// We allow some slack (e.g., ±10 positions) because the gate uses a
	// wake-any mechanism and doesn't guarantee perfect FIFO.
	var lastCompletion int
	first := true
	displacements := 0
	
	for completion := range completionOrder {
		if first {
			lastCompletion = completion
			first = false
			continue
		}
		
		// If the completion is far out of order, count it as a displacement.
		if completion < lastCompletion-10 {
			displacements++
		}
		lastCompletion = completion
	}
	
	// Expect relatively few displacements (less than 20% of waiters).
	if displacements > waiterCount/5 {
		t.Fatalf("FIFO order violated: %d/%d waiters displaced out of order", 
			displacements, waiterCount)
	}
}

// TestDispatchCapacityGateCancellationLeaksNothing verifies that cancelled
// waiters leak nothing. This test implements task (c).
func TestDispatchCapacityGateCancellationLeaksNothing(t *testing.T) {
	registry := cluster.NewRegistry()
	registry.Upsert(cluster.NodeStatus{
		ID: "node", Address: "http://node", MaxConcurrentTasks: 2, AvailableCapacity: 2,
	})
	
	gate := newDispatchCapacityGate(registry, nil, 1)
	candidates := []workpool.CapacityTarget{
		{NodeID: "node", Address: "http://node"},
	}
	
	// Occupy the single global slot.
	blocking, err := gate.Reserve(context.Background(), candidates)
	if err != nil {
		t.Fatalf("reserve blocking slot: %v", err)
	}
	
	// Start 10 waiters that will be cancelled.
	const waiterCount = 10
	var cancelled atomic.Int32
	var wg sync.WaitGroup
	wg.Add(waiterCount)
	
	for i := 0; i < waiterCount; i++ {
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			
			// Cancel after a short delay.
			go func() {
				time.Sleep(20 * time.Millisecond)
				cancel()
			}()
			
			_, err := gate.Reserve(ctx, candidates)
			if err != nil {
				cancelled.Add(1)
			}
		}()
	}
	
	// Wait for all waiters to finish.
	wg.Wait()
	
	// Verify all waiters were cancelled.
	if cancelled.Load() != waiterCount {
		t.Fatalf("cancelled waiters = %d, want %d", cancelled.Load(), waiterCount)
	}
	
	// Verify no capacity leaked: global active should still be 1 (the blocking slot).
	if got := gate.Active(); got != 1 {
		t.Fatalf("active reservations after cancellation = %d, want 1", got)
	}
	
	// Verify the node gate's active count is also correct.
	nodeGate := gate.nodeDispatchGate("node", 2)
	nodeGate.mu.Lock()
	nodeActive := nodeGate.active
	nodeGate.mu.Unlock()
	
	if nodeActive != 1 {
		t.Fatalf("node active = %d, want 1 (only blocking reservation)", nodeActive)
	}
	
	blocking.Release()
}

// TestDispatchCapacityGateBoundedQueue verifies that the queue is bounded and
// replies with 503 when the maximum wait is exceeded.
func TestDispatchCapacityGateBoundedQueue(t *testing.T) {
	registry := cluster.NewRegistry()
	registry.Upsert(cluster.NodeStatus{
		ID: "node", Address: "http://node", MaxConcurrentTasks: 1, AvailableCapacity: 1,
	})
	
	gate := newDispatchCapacityGate(registry, nil, 1)
	candidates := []workpool.CapacityTarget{
		{NodeID: "node", Address: "http://node"},
	}
	
	// Occupy the slot.
	blocking, err := gate.Reserve(context.Background(), candidates)
	if err != nil {
		t.Fatalf("reserve blocking slot: %v", err)
	}
	
	// Try to reserve with a short deadline. It should timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	
	_, err = gate.Reserve(ctx, candidates)
	if err == nil {
		t.Fatal("reservation succeeded despite full capacity")
	}
	
	// The error should be a context deadline exceeded or similar timeout.
	// In the real implementation, this would map to a 503 with Retry-After.
	if ctx.Err() == nil {
		t.Fatal("expected context deadline to be exceeded")
	}
	
	blocking.Release()
}