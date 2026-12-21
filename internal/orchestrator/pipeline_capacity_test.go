package orchestrator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/pipeline"
	"github.com/maistr0/maistr0/internal/workpool"
)

func TestShardAndPipelineShareNodeSlotsNotGlobalSlots(t *testing.T) {
	registry := cluster.NewRegistry()
	targets := []workpool.CapacityTarget{{NodeID: "b", Address: "https://b"}, {NodeID: "a", Address: "https://a"}}
	for _, target := range targets {
		registry.Upsert(cluster.NodeStatus{ID: target.NodeID, Address: target.Address, MaxConcurrentTasks: 2, AvailableCapacity: 2})
	}
	gate := newDispatchCapacityGate(registry, nil, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := gate.ReservePipeline(ctx, targets)
	if err != nil {
		t.Fatal(err)
	}
	defer request.Release()
	group, err := gate.ReserveShardNodes(ctx, targets)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Release()
	if targets[0].NodeID != "b" || gate.Active() != 1 {
		t.Fatal("reservation reordered caller targets or consumed a second global slot")
	}
	request.Release()
	request.Release()
	if gate.Active() != 0 {
		t.Fatal("persistent shard must not occupy global capacity")
	}
	for _, target := range targets {
		if n, _ := gate.nodeDispatchGate(target.NodeID, 2).occupancy(); n != 1 {
			t.Fatalf("lost persistent reservation on %s: active=%d", target.NodeID, n)
		}
	}
	group.Release()
	group.Release()
	for _, target := range targets {
		if n, _ := gate.nodeDispatchGate(target.NodeID, 2).occupancy(); n != 0 {
			t.Fatalf("node %s released incorrectly: active=%d", target.NodeID, n)
		}
	}
}

func TestMultiNodeReservationRejectsInvalidOrStaleTargets(t *testing.T) {
	gate := newDispatchCapacityGate(cluster.NewRegistry(), nil, 1)
	target := workpool.CapacityTarget{NodeID: "one", Address: "https://one"}
	ctx := context.Background()
	duplicates := []workpool.CapacityTarget{target, target}
	if got, err := gate.ReserveShardNodes(ctx, duplicates); got != nil || err == nil || err.Error() != `shard capacity candidate "one" is duplicated` {
		t.Fatalf("duplicate shard: %v, %v", got, err)
	}
	if got, err := gate.ReservePipeline(ctx, duplicates); got != nil || err == nil || err.Error() != `pipeline capacity candidate "one" is duplicated` {
		t.Fatalf("duplicate pipeline: %v, %v", got, err)
	}
	if got, err := gate.ReserveShardNodes(ctx, duplicates[:1]); got != nil || err == nil || err.Error() != "a shard member is no longer available" {
		t.Fatalf("unavailable shard: %v, %v", got, err)
	}
	if got, err := gate.ReservePipeline(ctx, []workpool.CapacityTarget{target, {NodeID: "two", Address: "https://two"}}); got != nil || !errors.Is(err, pipeline.ErrNodeUnavailable) {
		t.Fatalf("unavailable pipeline: %v, %v", got, err)
	}
}

func BenchmarkMultiNodeReservation(b *testing.B) {
	for _, kind := range []string{"pipeline", "shard"} {
		b.Run(kind, func(b *testing.B) {
			registry := cluster.NewRegistry()
			targets := []workpool.CapacityTarget{{NodeID: "b", Address: "https://b"}, {NodeID: "a", Address: "https://a"}}
			for _, target := range targets {
				registry.Upsert(cluster.NodeStatus{ID: target.NodeID, Address: target.Address, MaxConcurrentTasks: 1, AvailableCapacity: 1})
			}
			gate := newDispatchCapacityGate(registry, nil, 1)
			ctx := context.Background()
			b.ReportAllocs()
			for b.Loop() {
				if kind == "pipeline" {
					r, err := gate.ReservePipeline(ctx, targets)
					if err != nil {
						b.Fatal(err)
					}
					r.Release()
				} else {
					r, err := gate.ReserveShardNodes(ctx, targets)
					if err != nil {
						b.Fatal(err)
					}
					r.Release()
				}
			}
		})
	}
}

func TestBusyNodeSetWaitsForFirstBlockerWithoutPartialAcquisition(t *testing.T) {
	free, first, second := newNodeDispatchGate(1), newNodeDispatchGate(1), newNodeDispatchGate(1)
	first.setCapacity(1, 0, 1)
	second.setCapacity(1, 0, 1)
	gates := []*nodeDispatchGate{free, first, second}
	if changed := tryReserveNodeSet(gates); changed != first.changed || free.active != 0 {
		t.Fatal("did not select the first blocked node atomically")
	}
	first.setCapacity(1, 1, 0)
	if changed := tryReserveNodeSet(gates); changed != second.changed || free.active != 0 || first.active != 0 {
		t.Fatal("partially acquired while the second node was blocked")
	}
}

func TestPipelineCapacityReservationIsAtomicAcrossNodes(t *testing.T) {
	registry := cluster.NewRegistry()
	for _, nodeID := range []string{"node-a", "node-b"} {
		registry.Upsert(cluster.NodeStatus{
			ID: nodeID, Address: "https://" + nodeID,
			MaxConcurrentTasks: 1, AvailableCapacity: 1,
		})
	}
	gate := newDispatchCapacityGate(registry, nil, 2)
	targets := []workpool.CapacityTarget{
		{NodeID: "node-b", Address: "https://node-b"},
		{NodeID: "node-a", Address: "https://node-a"},
	}

	reservation, err := gate.ReservePipeline(context.Background(), targets)
	if err != nil {
		t.Fatal(err)
	}
	if gate.Active() != 1 {
		t.Fatalf("global active reservations = %d, want one pipeline slot", gate.Active())
	}
	for _, nodeID := range []string{"node-a", "node-b"} {
		nodeGate := gate.nodeDispatchGate(nodeID, 1)
		if active, _ := nodeGate.occupancy(); active != 1 {
			t.Fatalf("node %s active reservations = %d, want one", nodeID, active)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := gate.ReservePipeline(ctx, targets); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("over-capacity reservation error = %v, want deadline exceeded", err)
	}
	if gate.Active() != 1 {
		t.Fatalf("failed pipeline reservation leaked global capacity: %d", gate.Active())
	}
	reservation.Release()
	if gate.Active() != 0 {
		t.Fatalf("released pipeline still occupies global capacity: %d", gate.Active())
	}
	for _, nodeID := range []string{"node-a", "node-b"} {
		nodeGate := gate.nodeDispatchGate(nodeID, 1)
		if active, _ := nodeGate.occupancy(); active != 0 {
			t.Fatalf("released pipeline still occupies node %s capacity: %d", nodeID, active)
		}
	}
}

func TestPipelineCapacityDoesNotKeepPartialNodeReservation(t *testing.T) {
	registry := cluster.NewRegistry()
	registry.Upsert(cluster.NodeStatus{
		ID: "available", Address: "https://available",
		MaxConcurrentTasks: 1, AvailableCapacity: 1,
	})
	registry.Upsert(cluster.NodeStatus{
		ID: "busy", Address: "https://busy",
		MaxConcurrentTasks: 1, ActiveTasks: 1, AvailableCapacity: 0,
	})
	gate := newDispatchCapacityGate(registry, nil, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := gate.ReservePipeline(ctx, []workpool.CapacityTarget{
		{NodeID: "available", Address: "https://available"},
		{NodeID: "busy", Address: "https://busy"},
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("busy pipeline reservation error = %v, want deadline exceeded", err)
	}
	for _, nodeID := range []string{"available", "busy"} {
		nodeGate := gate.nodeDispatchGate(nodeID, 1)
		nodeGate.mu.Lock()
		active := nodeGate.active
		nodeGate.mu.Unlock()
		if active != 0 {
			t.Fatalf("failed reservation kept %d local slots on %s", active, nodeID)
		}
	}
	if gate.Active() != 0 {
		t.Fatalf("failed reservation leaked global capacity: %d", gate.Active())
	}
}
