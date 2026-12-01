package nodeagent

import (
	"context"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/background"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/logging"
)

// managedVLLMModelInterval is how often the cached vLLM model report is read
// again from disk. A status request never reads the disk itself.
const managedVLLMModelInterval = 30 * time.Second

// managedVLLMModelReport caches the models this node's managed vLLM engines
// are configured to serve, for the node status. The refresh loop, owned by
// the agent's background group, is its only writer.
type managedVLLMModelReport struct {
	read func() []cluster.ManagedVLLMModel
	// mu protects models. It is not held while read runs.
	mu     sync.RWMutex
	models []cluster.ManagedVLLMModel
}

func newManagedVLLMModelReport(read func() []cluster.ManagedVLLMModel) *managedVLLMModelReport {
	return &managedVLLMModelReport{read: read}
}

func (r *managedVLLMModelReport) refresh() {
	models := r.read()
	r.mu.Lock()
	previous := r.models
	r.models = models
	r.mu.Unlock()
	reasons := make(map[string]string, len(previous))
	for _, model := range previous {
		reasons[model.EngineID] = model.Error
	}
	for _, model := range models {
		if model.Error != "" && reasons[model.EngineID] != model.Error {
			logging.Warnf("nodeagent", "managed vLLM engine %s cannot be deployed on demand: %s", model.EngineID, model.Error)
		}
	}
}

// snapshot returns an independent copy of the last report.
func (r *managedVLLMModelReport) snapshot() []cluster.ManagedVLLMModel {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.models) == 0 {
		return nil
	}
	models := make([]cluster.ManagedVLLMModel, len(r.models))
	for index, model := range r.models {
		if model.Profile != nil {
			profile := *model.Profile
			model.Profile = &profile
		}
		models[index] = model
	}
	return models
}

func (r *managedVLLMModelReport) refreshLoopContext(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	r.refresh()
	background.RunEvery(ctx, managedVLLMModelInterval, func(context.Context) {
		r.refresh()
	})
}
