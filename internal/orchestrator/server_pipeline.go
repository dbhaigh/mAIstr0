package orchestrator

import (
	"context"
	"strings"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/pipeline"
	"github.com/maistr0/maistr0/internal/workpool"
)

// pipelineHost adapts the dispatcher to the pipeline coordinator's port. The
// capacity gate is read on each call so a replaced gate takes effect.
type pipelineHost struct {
	dispatcher *dispatcherComponent
}

func (h pipelineHost) SchedulerNodes() []cluster.NodeStatus {
	return h.dispatcher.schedulerNodes()
}

func (h pipelineHost) PipelineCapacity() (pipeline.CapacityReserver, bool) {
	gate, ok := h.dispatcher.capacityGate.(*dispatchCapacityGate)
	if !ok {
		return nil, false
	}
	return pipelineCapacity{gate: gate}, true
}

type pipelineCapacity struct {
	gate *dispatchCapacityGate
}

func (c pipelineCapacity) ReservePipeline(
	ctx context.Context,
	targets []workpool.CapacityTarget,
) (pipeline.Reservation, error) {
	reservation, err := c.gate.ReservePipeline(ctx, targets)
	if err != nil {
		return nil, err
	}
	return reservation, nil
}

func (s *Server) shardedModel(logicalID string) (config.ShardedModelConfig, bool) {
	model, ok := s.shardedModels[strings.TrimSpace(logicalID)]
	return model, ok
}

func (s *Server) shardedSourceModel(sourceModelID string) (config.ShardedModelConfig, bool) {
	for _, model := range s.shardedModels {
		if strings.EqualFold(sourceModelID, model.SourceModelID) {
			return model, true
		}
	}
	return config.ShardedModelConfig{}, false
}
