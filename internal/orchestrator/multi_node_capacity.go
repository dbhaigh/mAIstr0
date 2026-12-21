package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/pipeline"
	"github.com/maistr0/maistr0/internal/workpool"
)

var errShardMemberUnavailable = errors.New("a shard member is no longer available")

type nodeSetReservation struct {
	gates []*nodeDispatchGate
	// Only a pipeline request holds a global dispatch slot. Shard groups
	// hold node capacity across requests, until the group is stopped.
	slots chan struct{}
	once  sync.Once
}

// ReserveShardNodes reserves every member until the shard group releases it.
func (g *dispatchCapacityGate) ReserveShardNodes(ctx context.Context, candidates []workpool.CapacityTarget) (ShardCapacityReservation, error) {
	if len(candidates) == 0 {
		return nil, errors.New("shard capacity reservation requires at least one node")
	}
	targets, err := orderedCapacityTargets(candidates, "shard")
	if err != nil {
		return nil, err
	}
	reservation, err := g.reserveNodeSet(ctx, targets, nil, "shard_reservation", errShardMemberUnavailable)
	if err != nil {
		return nil, err
	}
	return reservation, nil
}

// ReservePipeline atomically reserves dispatch capacity for every pipeline
// candidate. At least two candidates with unique, nonempty node IDs and
// addresses are required.
//
// Parameters: ctx (context.Context) controls waiting; candidates
// ([]workpool.CapacityTarget) lists all pipeline nodes.
// Returns: a reservation for all candidates, or an error for invalid input,
// unavailable nodes, or cancellation.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [pipeline_capacity_test.go](pipeline_capacity_test.go).
func (g *dispatchCapacityGate) ReservePipeline(
	ctx context.Context,
	candidates []workpool.CapacityTarget,
) (pipeline.Reservation, error) {
	if len(candidates) < 2 {
		return nil, errors.New("pipeline capacity reservation requires at least two nodes")
	}
	targets, err := orderedCapacityTargets(candidates, "pipeline")
	if err != nil {
		return nil, err
	}
	reservation, err := g.reserveNodeSet(ctx, targets, g.slots, "pipeline_reservation", pipeline.ErrNodeUnavailable)
	if err != nil {
		return nil, err
	}
	return reservation, nil
}

func orderedCapacityTargets(candidates []workpool.CapacityTarget, kind string) ([]workpool.CapacityTarget, error) {
	targets := slices.Clone(candidates)
	slices.SortFunc(targets, func(a, b workpool.CapacityTarget) int { return strings.Compare(a.NodeID, b.NodeID) })
	for i, target := range targets {
		if target.NodeID == "" || target.Address == "" {
			return nil, fmt.Errorf("%s capacity candidate requires a node ID and address", kind)
		}
		if i > 0 && targets[i-1].NodeID == target.NodeID {
			return nil, fmt.Errorf("%s capacity candidate %q is duplicated", kind, target.NodeID)
		}
	}
	return targets, nil
}

func (g *dispatchCapacityGate) reserveNodeSet(
	ctx context.Context, targets []workpool.CapacityTarget, slots chan struct{}, stage string, unavailable error,
) (*nodeSetReservation, error) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	gates := make([]*nodeDispatchGate, len(targets))
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		healthy := true
		for i, target := range targets {
			status, exists := g.registry.Get(target.NodeID)
			if !exists || !status.Healthy || status.Address != target.Address {
				healthy = false
				break
			}
			limit := status.MaxConcurrentTasks
			if limit <= 0 {
				limit = g.fallbackLimit
			}
			gate := g.nodeDispatchGate(target.NodeID, limit)
			nodeLimit, available, reportedActive, ok := g.dispatchCapacity(ctx, gate, target.NodeID, target.Address)
			if !ok {
				healthy = false
				break
			}
			gate.setCapacity(nodeLimit, available, reportedActive)
			gates[i] = gate
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !healthy {
			g.logCapacityTargets(stage, "member_unavailable", targets)
			return nil, unavailable
		}

		if slots != nil {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-ticker.C:
				continue
			}
		}

		for _, target := range targets {
			status, exists := g.registry.Get(target.NodeID)
			if !exists || !status.Healthy || status.Address != target.Address {
				if slots != nil {
					<-slots
				}
				return nil, unavailable
			}
		}

		changed := tryReserveNodeSet(gates)
		if changed == nil {
			reservation := &nodeSetReservation{gates: gates, slots: slots}
			if err := ctx.Err(); err != nil {
				reservation.Release()
				return nil, err
			}
			g.logCapacityTargets(stage, "reserved", targets)
			return reservation, nil
		}
		if slots != nil {
			<-slots
		}
		g.logCapacityTargets(stage, "node_capacity_wait", targets)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		case <-ticker.C:
		}
	}
}

// tryReserveNodeSet locks unique gates in ascending node ID order, after
// all probes. It reserves all gates or returns the first busy gate's signal.
func tryReserveNodeSet(gates []*nodeDispatchGate) <-chan struct{} {
	for _, gate := range gates {
		gate.mu.Lock()
	}
	var changed <-chan struct{}
	for _, gate := range gates {
		if gate.active+gate.external >= gate.limit {
			changed = gate.changed
			break
		}
	}
	if changed == nil {
		for _, gate := range gates {
			gate.active++
		}
	}
	for i := len(gates) - 1; i >= 0; i-- {
		gates[i].mu.Unlock()
	}
	return changed
}

// Release returns every node gate and any global slot exactly once.
func (reservation *nodeSetReservation) Release() {
	if reservation == nil {
		return
	}
	reservation.once.Do(func() {
		for _, gate := range reservation.gates {
			gate.release()
		}
		if reservation.slots != nil {
			<-reservation.slots
		}
	})
}
