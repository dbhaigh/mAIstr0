package orchestrator

import (
	"strings"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/pipeline"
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
	gate, ok := h.dispatcher.capacityGate.(pipeline.CapacityReserver)
	return gate, ok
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
