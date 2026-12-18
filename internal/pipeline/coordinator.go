// Package pipeline coordinates sharded-model pipeline inference for the
// orchestrator: it places and persists per-model stage plans, admits requests
// exclusively against resharding, reserves cross-node capacity through a host
// port, drives the node-agent stage load/open/prefill/decode protocol, and
// records per-stage transfer metrics. HTTP routing, request validation, and
// response shaping stay in the orchestrator.
//
// Lock order: request admission (the per-model request gate) may be held
// while taking a per-model plan lock, never the reverse. A plan lock is
// released before capacity waits and stage-node calls but is held across plan
// persistence. Within the plan store, persistMu precedes mu; the metrics,
// locker-map, gate-map, and request-state mutexes are leaves.
package pipeline

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/workpool"
)

type resolvedPipelineStage struct {
	spec       config.StageSpec
	nodeID     string
	address    string
	assignment engine.StageAssignment
}

const (
	maxPipelineGeneratedTokens   = 4096
	maxPipelinePlanStartAttempts = 3
)

var (
	// ErrPlanPersistence reports that a pipeline plan could not be saved.
	ErrPlanPersistence = errors.New("pipeline plan persistence failed")
	// ErrNodeUnavailable reports that a planned stage node is no longer
	// healthy or reachable at its planned address.
	ErrNodeUnavailable = errors.New("pipeline node is no longer available")
)

// Host is the narrow port the coordinator uses to reach orchestrator state.
type Host interface {
	// SchedulerNodes returns the current node snapshot used for placement.
	SchedulerNodes() []cluster.NodeStatus
	// PipelineCapacity returns the cross-node capacity reserver, or false
	// when the dispatcher's capacity gate cannot reserve pipelines.
	PipelineCapacity() (CapacityReserver, bool)
}

// CapacityReserver atomically reserves dispatch capacity on every stage node.
type CapacityReserver interface {
	// ReservePipeline blocks until every target has capacity, ctx ends, or a
	// target becomes unavailable.
	ReservePipeline(ctx context.Context, targets []workpool.CapacityTarget) (Reservation, error)
}

// Reservation is held capacity for one pipeline request or reshard.
type Reservation interface {
	// Release returns the held capacity; repeated calls are safe.
	Release()
}

// Coordinator owns pipeline plan storage, per-model plan locking, request
// admission, and per-stage transfer metrics, and executes pipeline requests
// and reshards against stage nodes.
type Coordinator struct {
	host     Host
	stages   *stageClient
	epoch    string
	plans    *PlanStore
	locker   *pipelinePlanLocker
	metrics  *pipelineStageMetrics
	requests *pipelineRequestGate
}

// New returns a coordinator that persists plans in plans, stamps them with
// the coordinator epoch, and sends stage requests through dispatcher.
func New(host Host, dispatcher Dispatcher, plans *PlanStore, epoch string) *Coordinator {
	return &Coordinator{
		host:     host,
		stages:   &stageClient{Dispatcher: dispatcher},
		epoch:    epoch,
		plans:    plans,
		locker:   newPipelinePlanLocker(),
		metrics:  newPipelineStageMetrics(),
		requests: newPipelineRequestGate(),
	}
}

// Plan returns a copy of the current plan for logicalID, if one is placed.
func (c *Coordinator) Plan(logicalID string) (config.PipelinePlan, bool) {
	return c.plans.Get(logicalID)
}

// StageMetric returns the current transfer sample for one plan stage.
func (c *Coordinator) StageMetric(key StageMetricKey) StageMetric {
	return c.metrics.snapshot(key)
}

func (c *Coordinator) pipelineForModel(
	ctx context.Context,
	model config.ShardedModelConfig,
) (config.PipelinePlan, []resolvedPipelineStage, error) {
	for {
		unlock := c.locker.lock(model.LogicalID)
		cached, hasCached := c.plans.Get(model.LogicalID)
		previousPlan, hadPreviousPlan := cached, hasCached
		nodes := c.host.SchedulerNodes()
		if hasCached && cached.Model == model {
			if stages, err := resolvePipelineStages(cached, nodes); err == nil {
				if cached.CoordinatorEpoch != c.epoch {
					cached.CoordinatorEpoch = c.epoch
					if err := c.plans.set(cached); err != nil {
						unlock()
						return config.PipelinePlan{}, nil, fmt.Errorf("%w: persist current epoch: %v", ErrPlanPersistence, err)
					}
				}
				unlock()
				return cached, stages, nil
			}
		}
		unlock()

		var releaseRequests func()
		if hasCached {
			var err error
			releaseRequests, err = c.requests.beginReshard(ctx, model.LogicalID)
			if err != nil {
				return config.PipelinePlan{}, nil, err
			}
		}

		unlock = c.locker.lock(model.LogicalID)
		cached, hasCached = c.plans.Get(model.LogicalID)
		if !hasCached && hadPreviousPlan {
			cached, hasCached = previousPlan, true
		}
		nodes = c.host.SchedulerNodes()
		if hasCached && cached.Model == model {
			if stages, err := resolvePipelineStages(cached, nodes); err == nil {
				if cached.CoordinatorEpoch != c.epoch {
					cached.CoordinatorEpoch = c.epoch
					if err := c.plans.set(cached); err != nil {
						unlock()
						if releaseRequests != nil {
							releaseRequests()
						}
						return config.PipelinePlan{}, nil, fmt.Errorf("%w: persist current epoch: %v", ErrPlanPersistence, err)
					}
				}
				unlock()
				if releaseRequests != nil {
					releaseRequests()
				}
				return cached, stages, nil
			}
		}
		if hasCached && releaseRequests == nil {
			unlock()
			continue
		}

		plan, err := scheduler.PlacePipeline(model, nodes, c.epoch)
		if err != nil {
			unlock()
			if releaseRequests != nil {
				releaseRequests()
			}
			return config.PipelinePlan{}, nil, err
		}
		if hasCached {
			plan.PlanVersion = cached.PlanVersion + 1
		}
		stages, err := resolvePipelineStages(plan, nodes)
		if err != nil {
			unlock()
			if releaseRequests != nil {
				releaseRequests()
			}
			return config.PipelinePlan{}, nil, fmt.Errorf("%w: %v", ErrNodeUnavailable, err)
		}
		if hasCached {
			unlock()
			if err := c.unloadPipelinePlanStages(ctx, cached, nodes); err != nil {
				if releaseRequests != nil {
					releaseRequests()
				}
				return config.PipelinePlan{}, nil, err
			}
			unlock = c.locker.lock(model.LogicalID)
		}
		if err := c.plans.set(plan); err != nil {
			unlock()
			if releaseRequests != nil {
				releaseRequests()
			}
			return config.PipelinePlan{}, nil, fmt.Errorf("%w: %v", ErrPlanPersistence, err)
		}
		unlock()
		if releaseRequests != nil {
			releaseRequests()
		}
		return plan, stages, nil
	}
}

// Reshard recomputes the plan for model while new requests are held off,
// unloads the previous stages, loads the new ones, and persists the plan.
func (c *Coordinator) Reshard(
	ctx context.Context,
	model config.ShardedModelConfig,
) (config.PipelinePlan, error) {
	releaseRequests, err := c.requests.beginReshard(ctx, model.LogicalID)
	if err != nil {
		return config.PipelinePlan{}, err
	}
	defer releaseRequests()

	unlock := c.locker.lock(model.LogicalID)
	nodes := c.host.SchedulerNodes()
	previous, hadPrevious := c.plans.Get(model.LogicalID)
	plan, err := scheduler.PlacePipeline(model, nodes, c.epoch)
	if err != nil {
		unlock()
		return config.PipelinePlan{}, err
	}
	if hadPrevious {
		plan.PlanVersion = previous.PlanVersion + 1
	}
	stages, err := resolvePipelineStages(plan, nodes)
	if err != nil {
		unlock()
		return config.PipelinePlan{}, fmt.Errorf("%w: %v", ErrNodeUnavailable, err)
	}
	unlock()

	gate, ok := c.host.PipelineCapacity()
	if !ok {
		return config.PipelinePlan{}, errors.New("pipeline capacity gate is unavailable")
	}
	targetsByNode := make(map[string]workpool.CapacityTarget, len(stages))
	for _, stage := range stages {
		targetsByNode[stage.nodeID] = workpool.CapacityTarget{NodeID: stage.nodeID, Address: stage.address}
	}
	if hadPrevious {
		for _, stage := range previous.Stages {
			node, exists := findNodeStatus(nodes, stage.NodeID)
			if exists && node.Healthy && node.Address != "" {
				targetsByNode[node.ID] = workpool.CapacityTarget{NodeID: node.ID, Address: node.Address}
			}
		}
	}
	targets := make([]workpool.CapacityTarget, 0, len(targetsByNode))
	for _, target := range targetsByNode {
		targets = append(targets, target)
	}
	reservation, err := gate.ReservePipeline(ctx, targets)
	if err != nil {
		return config.PipelinePlan{}, fmt.Errorf("reserve pipeline capacity for reshard: %w", err)
	}
	defer reservation.Release()

	if hadPrevious {
		if err := c.unloadPipelinePlanStages(ctx, previous, nodes); err != nil {
			return config.PipelinePlan{}, err
		}
	}
	for _, stage := range stages {
		if err := c.stages.loadPipelineStage(ctx, stage.nodeID, stage.address, stage.assignment); err != nil {
			return config.PipelinePlan{}, fmt.Errorf("load pipeline stage on node %s: %w", stage.nodeID, err)
		}
	}
	if err := c.plans.set(plan); err != nil {
		return config.PipelinePlan{}, fmt.Errorf("%w: %v", ErrPlanPersistence, err)
	}
	return plan, nil
}

func findNodeStatus(nodes []cluster.NodeStatus, nodeID string) (cluster.NodeStatus, bool) {
	for _, node := range nodes {
		if node.ID == nodeID {
			return node, true
		}
	}
	return cluster.NodeStatus{}, false
}

func (c *Coordinator) unloadPipelinePlanStages(
	ctx context.Context,
	plan config.PipelinePlan,
	nodes []cluster.NodeStatus,
) error {
	for i, stage := range plan.Stages {
		node, exists := findNodeStatus(nodes, stage.NodeID)
		if !exists || !node.Healthy || node.Address == "" {
			continue
		}
		assignment := engine.StageAssignment{
			ModelID: plan.Model.SourceModelID, StartLayer: stage.StartLayer,
			EndLayer: stage.EndLayer, Engine: stage.Engine, IsFinal: i == len(plan.Stages)-1,
		}
		if err := c.stages.unloadPipelineStage(ctx, node.ID, node.Address, assignment); err != nil {
			var stageErr *pipelineStageHTTPError
			if errors.As(err, &stageErr) && strings.HasPrefix(stageErr.status, "404 ") {
				continue
			}
			return fmt.Errorf("unload prior pipeline stage on node %s: %w", node.ID, err)
		}
	}
	return nil
}

func resolvePipelineStages(
	plan config.PipelinePlan,
	nodes []cluster.NodeStatus,
) ([]resolvedPipelineStage, error) {
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	byID := make(map[string]cluster.NodeStatus, len(nodes))
	for _, node := range nodes {
		byID[node.ID] = node
	}
	stages := make([]resolvedPipelineStage, len(plan.Stages))
	for i, spec := range plan.Stages {
		node, exists := byID[spec.NodeID]
		if !exists || !node.Healthy || node.Address == "" ||
			node.MaxLayersItCanHost < spec.EndLayer-spec.StartLayer ||
			!NodeSupportsShardedModel(node, plan.Model) ||
			!NodeHasReadyStageEngine(node, spec.Engine, plan.Model.SourceModelID, spec.EndLayer-spec.StartLayer) {
			return nil, fmt.Errorf("pipeline stage node %q is no longer ready", spec.NodeID)
		}
		nextAddress := ""
		if i+1 < len(plan.Stages) {
			nextNode, ok := byID[plan.Stages[i+1].NodeID]
			if !ok || !nextNode.Healthy || nextNode.Address == "" {
				return nil, fmt.Errorf("next pipeline stage node %q is no longer available", plan.Stages[i+1].NodeID)
			}
			if strings.HasPrefix(strings.ToLower(nextNode.Address), "https://") {
				nextAddress = strings.TrimRight(nextNode.Address, "/") + engine.StageForwardPath
			}
		}
		stages[i] = resolvedPipelineStage{
			spec: spec, nodeID: node.ID, address: strings.TrimRight(node.Address, "/"),
			assignment: engine.StageAssignment{
				ModelID: plan.Model.SourceModelID, StartLayer: spec.StartLayer, EndLayer: spec.EndLayer,
				Engine: spec.Engine, NextStageAddr: nextAddress, IsFinal: i == len(plan.Stages)-1,
			},
		}
	}
	return stages, nil
}

// NodeSupportsShardedModel reports whether node advertises model by source or
// logical ID.
func NodeSupportsShardedModel(node cluster.NodeStatus, model config.ShardedModelConfig) bool {
	for _, candidate := range node.SupportedShardModels {
		if strings.EqualFold(candidate, model.SourceModelID) ||
			strings.EqualFold(candidate, model.LogicalID) {
			return true
		}
	}
	return false
}

// NodeHasReadyStageEngine reports whether node has a ready engine named
// engineName that speaks the current stage protocol for modelID and layers.
func NodeHasReadyStageEngine(node cluster.NodeStatus, engineName, modelID string, layers int) bool {
	for _, status := range node.Engines {
		if status.Ready && strings.EqualFold(status.Name, engineName) &&
			status.PipelineStage != nil &&
			status.PipelineStage.ProtocolVersion == engine.PipelineStageProtocolVersion &&
			status.PipelineStage.SupportsModel(modelID, layers) {
			return true
		}
	}
	return false
}

// Run executes one prompt through the pipeline for model, placing or
// replacing the plan as needed, and returns the generated text. onToken, when
// set, receives each token as it is decoded; its error aborts the request.
func (c *Coordinator) Run(
	requestCtx context.Context,
	model config.ShardedModelConfig,
	prompt string,
	options engine.GenerationOptions,
	onToken func(string) error,
) (string, error) {
	ctx, cancel := context.WithCancel(requestCtx)
	defer cancel()

	var releasePipelineRequest func()
	var stages []resolvedPipelineStage
	for attempt := 0; attempt < maxPipelinePlanStartAttempts; attempt++ {
		if _, _, err := c.pipelineForModel(ctx, model); err != nil {
			return "", err
		}
		release, err := c.requests.begin(ctx, model.LogicalID)
		if err != nil {
			return "", err
		}
		plan, exists := c.plans.Get(model.LogicalID)
		if exists {
			stages, err = resolvePipelineStages(plan, c.host.SchedulerNodes())
		}
		if exists && err == nil {
			releasePipelineRequest = release
			break
		}
		release()
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	if releasePipelineRequest == nil {
		return "", errors.New("pipeline plan changed repeatedly before request start")
	}
	defer releasePipelineRequest()

	gate, ok := c.host.PipelineCapacity()
	if !ok {
		return "", errors.New("pipeline capacity gate is unavailable")
	}
	targets := make([]workpool.CapacityTarget, len(stages))
	for i, stage := range stages {
		targets[i] = workpool.CapacityTarget{NodeID: stage.nodeID, Address: stage.address}
	}
	reservation, err := gate.ReservePipeline(ctx, targets)
	if err != nil {
		return "", fmt.Errorf("reserve pipeline capacity: %w", err)
	}
	defer reservation.Release()

	for _, stage := range stages {
		if err := c.stages.loadPipelineStage(ctx, stage.nodeID, stage.address, stage.assignment); err != nil {
			if ctx.Err() == nil {
				c.invalidatePipelinePlan(model.LogicalID, err)
			}
			return "", fmt.Errorf("load pipeline stage on node %s: %w", stage.nodeID, err)
		}
	}

	requestID, err := newPipelineRequestID()
	if err != nil {
		return "", fmt.Errorf("create pipeline request ID: %w", err)
	}
	opened := make([]resolvedPipelineStage, 0, len(stages))
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for i := len(opened) - 1; i >= 0; i-- {
			stage := opened[i]
			if err := c.stages.closePipelineStageRequest(
				closeCtx, stage.nodeID, stage.address, stage.assignment, requestID,
			); err != nil {
				logging.Errorf("orchestrator", "orchestrator: close pipeline request %s on node %s failed: %v", requestID, stage.nodeID, err)
			}
		}
	}()
	for _, stage := range stages {
		if err := c.stages.openPipelineStageRequest(
			ctx, stage.nodeID, stage.address, stage.assignment, requestID,
		); err != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			closeErr := c.stages.closePipelineStageRequest(
				closeCtx, stage.nodeID, stage.address, stage.assignment, requestID,
			)
			closeCancel()
			if closeErr != nil {
				var stageErr *pipelineStageHTTPError
				if !errors.As(closeErr, &stageErr) || !strings.HasPrefix(stageErr.status, "404 ") {
					logging.Errorf("orchestrator", "orchestrator: close uncertain pipeline request %s on node %s failed: %v", requestID, stage.nodeID, closeErr)
				}
			}
			if ctx.Err() == nil {
				c.invalidatePipelinePlan(model.LogicalID, err)
			}
			return "", fmt.Errorf("open pipeline request on node %s: %w", stage.nodeID, err)
		}
		opened = append(opened, stage)
	}

	var output strings.Builder
	var activation *engine.ActivationTensor
	var token *engine.PipelineToken
	promptTokens := 0
	for i, stage := range stages {
		request := engine.PipelineStageRequest{
			ProtocolVersion: engine.PipelineStageProtocolVersion,
			RequestID:       requestID,
			Assignment:      stage.assignment,
			Temperature:     options.Temperature,
			MaxTokens:       options.MaxTokens,
		}
		activationBytes := 0
		if i == 0 {
			request.Prompt = prompt
			activationBytes = len(prompt)
		} else {
			request.Activation = activation
			if activation != nil {
				activationBytes = len(activation.Data)
			}
		}
		metricKey := StageMetricKey{
			LogicalID: model.LogicalID, StageIndex: i, NodeID: stage.nodeID,
			StartLayer: stage.spec.StartLayer, EndLayer: stage.spec.EndLayer,
		}
		finishMetrics := c.metrics.begin(metricKey)
		stageOutput, activationTransferLatency, err := c.stages.prefillPipelineStage(
			ctx, stage.nodeID, stage.address, request,
		)
		finishMetrics(activationBytes, activationTransferLatency, err == nil)
		if err != nil {
			if ctx.Err() == nil {
				c.invalidatePipelinePlan(model.LogicalID, err)
			}
			return "", fmt.Errorf("prefill pipeline stage on node %s: %w", stage.nodeID, err)
		}
		if i+1 == len(stages) {
			token = stageOutput.Token
			promptTokens = stageOutput.PromptTokens
		} else {
			activation = stageOutput.Activation
		}
	}
	if token == nil || promptTokens <= 0 {
		return "", errors.New("final pipeline prefill returned no token or prompt length")
	}

	generatedTokens := 0
	position := int64(promptTokens)
	for {
		if token.Text != "" {
			output.WriteString(token.Text)
			if onToken != nil {
				if err := onToken(token.Text); err != nil {
					return "", err
				}
			}
		}
		generatedTokens++
		if token.Done || (options.MaxTokens > 0 && generatedTokens >= options.MaxTokens) {
			break
		}
		if generatedTokens >= maxPipelineGeneratedTokens {
			return "", fmt.Errorf("pipeline exceeded the %d-token safety limit", maxPipelineGeneratedTokens)
		}

		inputTokenID := token.ID
		activation = nil
		for i, stage := range stages {
			request := engine.PipelineStageRequest{
				ProtocolVersion: engine.PipelineStageProtocolVersion,
				RequestID:       requestID,
				Assignment:      stage.assignment,
				Position:        position,
				Temperature:     options.Temperature,
				MaxTokens:       options.MaxTokens,
			}
			activationBytes := 8
			if i == 0 {
				request.InputTokenID = &inputTokenID
			} else {
				request.Activation = activation
				if activation != nil {
					activationBytes = len(activation.Data)
				}
			}
			metricKey := StageMetricKey{
				LogicalID: model.LogicalID, StageIndex: i, NodeID: stage.nodeID,
				StartLayer: stage.spec.StartLayer, EndLayer: stage.spec.EndLayer,
			}
			finishMetrics := c.metrics.begin(metricKey)
			stageOutput, transferLatency, err := c.stages.decodePipelineStage(
				ctx, stage.nodeID, stage.address, request,
			)
			finishMetrics(activationBytes, transferLatency, err == nil)
			if err != nil {
				if ctx.Err() == nil {
					c.invalidatePipelinePlan(model.LogicalID, err)
				}
				return "", fmt.Errorf("decode pipeline stage on node %s: %w", stage.nodeID, err)
			}
			if i+1 == len(stages) {
				token = stageOutput.Token
			} else {
				activation = stageOutput.Activation
			}
		}
		if token == nil {
			return "", errors.New("final pipeline decode returned no token")
		}
		position++
	}
	return output.String(), nil
}

func newPipelineRequestID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

func (c *Coordinator) invalidatePipelinePlan(logicalID string, cause error) {
	if err := c.plans.remove(logicalID); err != nil {
		logging.Errorf("orchestrator", "orchestrator: remove failed pipeline plan %s after %v: %v", logicalID, cause, err)
	}
}

// HTTPStatus maps a pipeline execution error to the orchestrator's HTTP
// status: 502 for stage failures, 500 for persistence, and 503 when no
// placement or node is available or the request was canceled or timed out.
func HTTPStatus(err error) int {
	var stageErr *pipelineStageHTTPError
	if errors.As(err, &stageErr) {
		return http.StatusBadGateway
	}
	if errors.Is(err, ErrPlanPersistence) {
		return http.StatusInternalServerError
	}
	if errors.Is(err, scheduler.ErrNoPipelinePlacement) ||
		errors.Is(err, ErrNodeUnavailable) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) {
		return http.StatusServiceUnavailable
	}
	return http.StatusBadGateway
}
