package pipeline

import (
	"context"
	"sync"
	"time"
)

// StageMetricKey identifies one stage of one pipeline plan for transfer
// metrics.
type StageMetricKey struct {
	LogicalID  string
	StageIndex int
	NodeID     string
	StartLayer int
	EndLayer   int
}

// StageMetric is a point-in-time sample of one pipeline stage's in-flight
// requests and most recent successful activation transfer.
type StageMetric struct {
	Active            int
	HasActivation     bool
	ActivationBytes   int
	ActivationLatency time.Duration
	LastForwardAt     time.Time
}

// pipelineStageMetrics owns the per-stage samples; mu protects metrics and is
// a leaf lock.
type pipelineStageMetrics struct {
	mu      sync.RWMutex
	metrics map[StageMetricKey]StageMetric
}

func newPipelineStageMetrics() *pipelineStageMetrics {
	return &pipelineStageMetrics{metrics: make(map[StageMetricKey]StageMetric)}
}

func (metrics *pipelineStageMetrics) begin(key StageMetricKey) func(int, time.Duration, bool) {
	metrics.mu.Lock()
	sample := metrics.metrics[key]
	sample.Active++
	metrics.metrics[key] = sample
	metrics.mu.Unlock()

	return func(activationBytes int, activationLatency time.Duration, succeeded bool) {
		metrics.mu.Lock()
		sample := metrics.metrics[key]
		if sample.Active > 0 {
			sample.Active--
		}
		if succeeded && activationBytes > 0 {
			sample.HasActivation = true
			sample.ActivationBytes = activationBytes
			sample.ActivationLatency = activationLatency
		}
		sample.LastForwardAt = time.Now()
		metrics.metrics[key] = sample
		metrics.mu.Unlock()
	}
}

func (metrics *pipelineStageMetrics) snapshot(key StageMetricKey) StageMetric {
	metrics.mu.RLock()
	sample := metrics.metrics[key]
	metrics.mu.RUnlock()
	return sample
}

// pipelinePlanLocker serializes plan changes per logical model. mu protects
// only the locks map and is released before a per-model lock is taken.
type pipelinePlanLocker struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func newPipelinePlanLocker() *pipelinePlanLocker {
	return &pipelinePlanLocker{locks: make(map[string]*sync.Mutex)}
}

func (locker *pipelinePlanLocker) lock(logicalID string) func() {
	locker.mu.Lock()
	lock := locker.locks[logicalID]
	if lock == nil {
		lock = &sync.Mutex{}
		locker.locks[logicalID] = lock
	}
	locker.mu.Unlock()
	lock.Lock()
	return lock.Unlock
}

type pipelineRequestState struct {
	mu         sync.Mutex
	active     int
	resharding bool
	changed    chan struct{}
}

// pipelineRequestGate admits inference requests and resharding exclusively
// per logical model. Gate mu protects only the states map and is released
// before a state's mu, which protects active, resharding, and changed.
type pipelineRequestGate struct {
	mu     sync.Mutex
	states map[string]*pipelineRequestState
}

func newPipelineRequestGate() *pipelineRequestGate {
	return &pipelineRequestGate{states: make(map[string]*pipelineRequestState)}
}

func (gate *pipelineRequestGate) state(logicalID string) *pipelineRequestState {
	gate.mu.Lock()
	state := gate.states[logicalID]
	if state == nil {
		state = &pipelineRequestState{changed: make(chan struct{})}
		gate.states[logicalID] = state
	}
	gate.mu.Unlock()
	return state
}

func (gate *pipelineRequestGate) begin(ctx context.Context, logicalID string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	state := gate.state(logicalID)
	for {
		state.mu.Lock()
		if err := ctx.Err(); err != nil {
			state.mu.Unlock()
			return nil, err
		}
		if !state.resharding {
			state.active++
			state.mu.Unlock()
			return func() {
				state.mu.Lock()
				state.active--
				state.signalLocked()
				state.mu.Unlock()
			}, nil
		}
		changed := state.changed
		state.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (gate *pipelineRequestGate) beginReshard(ctx context.Context, logicalID string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	state := gate.state(logicalID)
	for {
		state.mu.Lock()
		if err := ctx.Err(); err != nil {
			state.mu.Unlock()
			return nil, err
		}
		if state.resharding {
			changed := state.changed
			state.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-changed:
			}
			continue
		}

		state.resharding = true
		for state.active > 0 {
			changed := state.changed
			state.mu.Unlock()
			select {
			case <-ctx.Done():
				state.mu.Lock()
				state.resharding = false
				state.signalLocked()
				state.mu.Unlock()
				return nil, ctx.Err()
			case <-changed:
				state.mu.Lock()
			}
		}
		if err := ctx.Err(); err != nil {
			state.resharding = false
			state.signalLocked()
			state.mu.Unlock()
			return nil, err
		}
		state.mu.Unlock()
		return func() {
			state.mu.Lock()
			state.resharding = false
			state.signalLocked()
			state.mu.Unlock()
		}, nil
	}
}

func (state *pipelineRequestState) signalLocked() {
	close(state.changed)
	state.changed = make(chan struct{})
}
