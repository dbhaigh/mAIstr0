package provisioning

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/nodeagent/supervisor"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shard"
	"github.com/maistr0/maistr0/internal/shardgroup"
)

func (p *Provisioner) provisioningNodes() []cluster.NodeStatus {
	nodes := p.registry.Active()
	if p.shards != nil {
		nodes = shardgroup.SchedulerNodes(nodes, p.shards.List())
	}
	return scheduler.LocalTaskNodes(nodes)
}

// ggufProvisionOptions narrows managed GGUF acquisition. A non-empty
// exactModel deploys only an already-present local model with that name and
// never downloads; the zero value keeps task-driven acquisition unchanged.
type ggufProvisionOptions struct {
	exactModel string
}

// ProvisionGGUF runs task-driven managed GGUF acquisition for subtask: it loads
// suitable local weights onto idle nodes or downloads a curated GGUF. It
// returns the shard group it created, or a zero group when the subtask became
// assignable without creating one.
func (p *Provisioner) ProvisionGGUF(ctx context.Context, subtask scheduler.Subtask) (shardgroup.ShardGroup, error) {
	return p.provisionGGUF(ctx, subtask, ggufProvisionOptions{})
}

// provisionGGUF returns the shard group it created, or a zero group when the
// subtask became assignable without creating one.
func (p *Provisioner) provisionGGUF(ctx context.Context, subtask scheduler.Subtask, options ggufProvisionOptions) (shardgroup.ShardGroup, error) {
	select {
	case p.ggufGate <- struct{}{}:
		defer func() { <-p.ggufGate }()
	case <-ctx.Done():
		return shardgroup.ShardGroup{}, ctx.Err()
	}
	if options.exactModel == "" {
		if _, err := scheduler.Assign([]scheduler.Subtask{subtask}, p.provisioningNodes()); err == nil {
			return shardgroup.ShardGroup{}, nil
		}
	} else if group, found := p.shards.GroupForModel(options.exactModel); found && group.State == shardgroup.ShardGroupReady {
		// A concurrent request deployed it while this one waited for the gate.
		return shardgroup.ShardGroup{}, nil
	}
	client, ok := p.client.(interface {
		ManagedJSON(ctx context.Context, method, endpoint string, body, result any) error
	})
	if !ok {
		return shardgroup.ShardGroup{}, errors.New("managed GGUF model acquisition is unavailable")
	}
	call := func(node cluster.NodeStatus, method, path string, body any, result any) error {
		return client.ManagedJSON(ctx, method, strings.TrimRight(node.Address, "/")+path, body, result)
	}
	const contextSize = 4096
	var failures []error
	type availableNode struct {
		node   cluster.NodeStatus
		models []supervisor.LocalHeadModel
	}
	var available []availableNode
	runtimeInstalled := make(map[string]bool)
	for _, node := range p.registry.Active() {
		if !node.Healthy || node.Draining || node.ActiveTasks > 0 {
			continue
		}
		busy := false
		for _, group := range p.shards.List() {
			for _, member := range group.Members {
				if member.NodeID == node.ID && group.State != shardgroup.ShardGroupStopped && group.State != shardgroup.ShardGroupFailed {
					busy = true
				}
			}
		}
		if busy {
			continue
		}
		var statuses []supervisor.Status
		if err := call(node, http.MethodGet, "/api/engines/managed", nil, &statuses); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", node.ID, err))
			continue
		}
		for _, status := range statuses {
			if status.State != "stopped" && status.State != "failed" {
				busy = true
			}
			if status.Kind == "llama-server" && status.ID != "maistr0-auto-head" {
				busy = true
			}
			if status.Kind == "ggml-rpc-server" && status.ID == "maistr0-auto-rpc" {
				runtimeInstalled[node.ID] = true
			}
		}
		if busy {
			continue
		}
		var inventory supervisor.LocalHeadModels
		if err := call(node, http.MethodGet, "/api/engines/managed/head-models?requested_context=4096", nil, &inventory); err != nil {
			failures = append(failures, fmt.Errorf("%s local models: %w", node.ID, err))
			continue
		}
		available = append(available, availableNode{node, inventory.Models})
	}
	ensureRuntime := func(node cluster.NodeStatus) error {
		if runtimeInstalled[node.ID] {
			return nil
		}
		var installed supervisor.WorkerInstallResult
		if err := call(node, http.MethodPost, "/api/engines/managed/install-worker", map[string]string{"source": "official"}, &installed); err != nil {
			return fmt.Errorf("install compatible runtime: %w", err)
		}
		if len(installed.Devices) > 0 && !p.registry.UpdateDevices(node.ID, node.Address, installed.Devices) {
			return errors.New("node changed while installing the runtime")
		}
		runtimeInstalled[node.ID] = true
		return nil
	}
	var created shardgroup.ShardGroup
	start := func(node cluster.NodeStatus, model supervisor.LocalHeadModel) error {
		current, ok := p.registry.Get(node.ID)
		if !ok || !current.Healthy || current.Address != node.Address {
			return errors.New("model target node changed or became unavailable")
		}
		workerNodes := make([]cluster.NodeStatus, 0, len(available))
		prepareWorker := func(candidate cluster.NodeStatus) error {
			if containsNode(workerNodes, candidate.ID) {
				return nil
			}
			if err := ensureRuntime(candidate); err != nil {
				return fmt.Errorf("%s install worker runtime: %w", candidate.ID, err)
			}
			current, ok := p.registry.Get(candidate.ID)
			if !ok || !current.Healthy || current.Address != candidate.Address {
				return fmt.Errorf("%s: node changed while preparing shard capacity", candidate.ID)
			}
			workerNodes = append(workerNodes, current)
			return nil
		}
		if err := prepareWorker(node); err != nil {
			return err
		}
		plan, planErr := p.PlanGGUF(ctx, model.Profile, workerNodes)
		var preparationErrors []error
		// Compare already-installed workers together before installing anything
		// else. A fitting local model must not trigger remote preparation.
		if planErr != nil {
			for _, candidate := range available {
				if candidate.node.ID != node.ID && runtimeInstalled[candidate.node.ID] {
					if err := prepareWorker(candidate.node); err != nil {
						preparationErrors = append(preparationErrors, err)
					}
				}
			}
			if len(workerNodes) > 1 {
				plan, planErr = p.PlanGGUF(ctx, model.Profile, workerNodes)
			}
		}
		for _, candidate := range available {
			if planErr == nil {
				break
			}
			if candidate.node.ID == node.ID || runtimeInstalled[candidate.node.ID] {
				continue
			}
			if err := prepareWorker(candidate.node); err != nil {
				preparationErrors = append(preparationErrors, err)
				continue
			}
			plan, planErr = p.PlanGGUF(ctx, model.Profile, workerNodes)
		}
		if planErr != nil {
			return errors.Join(
				fmt.Errorf("plan model across idle cluster nodes: %w", planErr),
				errors.Join(preparationErrors...),
			)
		}
		if !compatibleGGUF(subtask, model, plan) {
			return errors.New("selected GGUF does not satisfy the task requirements")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		current, ok = p.registry.Get(node.ID)
		if !ok || !current.Healthy || current.Address != node.Address {
			return errors.New("model target node changed or became unavailable")
		}
		var status supervisor.Status
		if err := call(node, http.MethodPost, "/api/engines/managed/configure-head", map[string]any{"model_id": model.ID, "requested_context": contextSize}, &status); err != nil {
			return fmt.Errorf("configure local model: %w", err)
		}
		pinnedNodes := make([]string, 0, len(plan.Nodes)+1)
		for _, plannedNode := range plan.Nodes {
			pinnedNodes = append(pinnedNodes, plannedNode.NodeID)
		}
		if !slices.Contains(pinnedNodes, node.ID) {
			pinnedNodes = append(pinnedNodes, node.ID)
		}
		group, err := p.shards.Create(ctx, shardgroup.CreateShardGroupRequest{
			Model: model.Profile, Mode: shard.ModeLlamaCPPRPC, PinnedNodes: pinnedNodes,
			HeadNodeID: node.ID, HeadEngineID: status.ID,
		})
		if err != nil {
			err = fmt.Errorf("start model group %s: %w", group.ID, err)
			if group.ID != "" {
				// Each failed automatic attempt would otherwise leave another
				// failed record behind; its cause is carried in the error.
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				err = errors.Join(err, p.shards.Delete(cleanupCtx, group.ID))
				cancel()
			}
			return err
		}
		created = group
		if _, err := scheduler.Assign([]scheduler.Subtask{subtask}, p.provisioningNodes()); err != nil {
			return fmt.Errorf("loaded model is not eligible for requested task: %w", err)
		}
		return nil
	}
	matchedLocalModel := false
	for _, candidate := range available {
		for _, model := range candidate.models {
			if !compatibleGGUFTask(subtask) {
				continue
			}
			if options.exactModel != "" && !strings.EqualFold(model.Profile.Name, options.exactModel) {
				continue
			}
			matchedLocalModel = true
			logging.Infof("orchestrator", "loading compatible local GGUF %s on node %s", model.Name, candidate.node.ID)
			if err := start(candidate.node, model); err == nil {
				return created, nil
			} else {
				failures = append(failures, fmt.Errorf("%s local GGUF: %w", candidate.node.ID, err))
			}
		}
	}
	if options.exactModel != "" {
		if !matchedLocalModel {
			return created, errors.Join(shardgroup.ErrModelNotDeployable, errors.Join(failures...))
		}
		return created, errors.Join(failures...)
	}
	for _, recommendation := range supervisor.RecommendedGGUF() {
		if !compatibleGGUFTask(subtask) {
			continue
		}
		for _, candidate := range available {
			logging.Infof("orchestrator", "downloading recommended Hugging Face GGUF %s on node %s", recommendation.ID, candidate.node.ID)
			var model supervisor.LocalHeadModel
			if err := call(candidate.node, http.MethodPost, "/api/engines/managed/download-model", map[string]any{"model": recommendation.ID, "requested_context": contextSize}, &model); err != nil {
				failures = append(failures, fmt.Errorf("%s download: %w", candidate.node.ID, err))
				continue
			}
			if err := start(candidate.node, model); err == nil {
				return created, nil
			} else {
				failures = append(failures, fmt.Errorf("%s downloaded GGUF: %w", candidate.node.ID, err))
			}
		}
	}
	if len(failures) == 0 {
		return created, errors.New("no idle managed node has the required capabilities and memory for a local or recommended GGUF; active groups are never replaced")
	}
	return created, errors.Join(failures...)
}

// PlanGGUF plans a llama.cpp RPC deployment of model with candidates pinned to
// nodes and appends any network warnings to the plan's rationale.
func (p *Provisioner) PlanGGUF(
	ctx context.Context,
	model shard.ModelProfile,
	nodes []cluster.NodeStatus,
) (shard.ShardPlan, error) {
	pinnedNodes := make([]string, 0, len(nodes))
	for _, node := range nodes {
		pinnedNodes = append(pinnedNodes, node.ID)
	}
	request := shardgroup.CreateShardGroupRequest{
		Model: model, Mode: shard.ModeLlamaCPPRPC, PinnedNodes: pinnedNodes, AllowHeadlessPlanning: true,
	}
	candidates, _, err := p.shards.Candidates(ctx, request)
	if err != nil {
		return shard.ShardPlan{}, fmt.Errorf("collect compatible managed workers: %w", err)
	}
	plan, err := p.shards.Plan(model, candidates, shard.Policy{
		Mode: shard.ModeLlamaCPPRPC, SafetyMarginMB: shardgroup.ManagedSafetyMarginMB,
	})
	if err != nil {
		return shard.ShardPlan{}, err
	}
	warnings, err := shardgroup.PlanNetworkWarnings(plan, candidates)
	if err != nil {
		return shard.ShardPlan{}, err
	}
	plan.Rationale = append(plan.Rationale, warnings...)
	return plan, nil
}

func compatibleGGUFTask(subtask scheduler.Subtask) bool {
	if subtask.TaskType == "vision" {
		return false
	}
	for _, capability := range subtask.RequiredCapabilities {
		if strings.EqualFold(strings.TrimSpace(capability), "vision") {
			return false
		}
	}
	return true
}

func compatibleGGUF(subtask scheduler.Subtask, model supervisor.LocalHeadModel, plan shard.ShardPlan) bool {
	weights, err := model.Profile.EffectiveWeightsSizeBytes()
	if err != nil || weights == 0 {
		return false
	}
	node := cluster.NodeStatus{
		ID: "gguf-candidate", Address: "http://gguf-candidate", Healthy: true,
		Models: []engine.Model{{
			Name: model.Name, Engine: "gguf-candidate", Tags: shardgroup.TextTags(model.Name),
			SizeGB: float64(weights) / (1 << 30),
		}},
		Engines: []engine.Status{{Name: "gguf-candidate", Ready: true}},
	}
	node.Capabilities = shardgroup.HardwareCapabilities(shardgroup.ShardGroup{Plan: plan})
	for _, capability := range node.EffectiveCapabilities() {
		if !slices.ContainsFunc(node.Capabilities, func(existing string) bool { return strings.EqualFold(existing, capability) }) {
			node.Capabilities = append(append([]string(nil), node.Capabilities...), capability)
		}
	}
	_, err = scheduler.Assign([]scheduler.Subtask{subtask}, []cluster.NodeStatus{node})
	return err == nil
}

func containsNode(nodes []cluster.NodeStatus, id string) bool {
	for _, node := range nodes {
		if node.ID == id {
			return true
		}
	}
	return false
}
