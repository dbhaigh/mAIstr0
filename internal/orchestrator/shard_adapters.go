package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shard"
)

type managedShardAdapter struct {
	mode    shard.Mode
	manager *ShardManager
}

func (a managedShardAdapter) Mode() shard.Mode { return a.mode }

func (a managedShardAdapter) Plan(ctx context.Context, intent ShardIntent) (ShardPlanEstimate, error) {
	if a.manager == nil {
		return ShardPlanEstimate{}, errors.New("managed shard adapter is unavailable")
	}
	model := intent.Profile
	if model.Name == "" {
		model.Name = intent.PreferredModelName()
	}
	if model.Name == "" {
		return ShardPlanEstimate{}, errors.New("managed shard planning requires a model profile")
	}
	request := CreateShardGroupRequest{Model: model, Mode: a.mode}
	request.allowHeadlessPlanning = a.mode == shard.ModeVLLMMP
	candidates, _, err := a.manager.candidates(ctx, request)
	if err != nil {
		return ShardPlanEstimate{}, fmt.Errorf("collect candidates: %w", err)
	}
	plan, err := a.manager.planner(model, candidates, shard.Policy{
		Mode: a.mode, SafetyMarginMB: managedShardSafetyMarginMB,
		VLLMParallelism: shard.VLLMParallelismAuto,
	})
	if err != nil {
		return ShardPlanEstimate{}, fmt.Errorf("plan deployment: %w", err)
	}
	if intent.Policy.MaxNodes > 0 && len(plan.Nodes) > intent.Policy.MaxNodes {
		return ShardPlanEstimate{}, fmt.Errorf("plan requires %d nodes, policy maximum is %d", len(plan.Nodes), intent.Policy.MaxNodes)
	}
	return estimateShardPlan(plan), nil
}

func (a managedShardAdapter) Deploy(ctx context.Context, intent ShardIntent) (ShardGroup, error) {
	model := intent.Profile
	if model.Name == "" {
		model.Name = intent.PreferredModelName()
	}
	group, err := a.manager.Create(ctx, CreateShardGroupRequest{
		Model: model, Mode: a.mode,
	})
	if err != nil {
		if group.ID != "" {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			err = errors.Join(err, a.manager.Delete(cleanupCtx, group.ID))
		}
		return group, fmt.Errorf("create %s shard group: %w", a.mode, err)
	}
	return group, nil
}

type automaticGGUFShardAdapter struct {
	provisioner *autoModelProvisioner
}

func (a automaticGGUFShardAdapter) Mode() shard.Mode { return shard.ModeLlamaCPPRPC }

func (a automaticGGUFShardAdapter) Plan(_ context.Context, intent ShardIntent) (ShardPlanEstimate, error) {
	if a.provisioner == nil || a.provisioner.shards == nil {
		return ShardPlanEstimate{}, errors.New("automatic GGUF provisioning is unavailable")
	}
	estimate := ShardPlanEstimate{Mode: shard.ModeLlamaCPPRPC, Nodes: intent.Policy.MaxNodes, Cost: math.MaxInt64}
	if estimate.Nodes <= 0 {
		estimate.Nodes = 1
	}
	return estimate, nil
}

func (a automaticGGUFShardAdapter) Deploy(ctx context.Context, intent ShardIntent) (ShardGroup, error) {
	subtask := scheduler.Subtask{
		ID: "shard-intent", TaskType: intent.Requirement.TaskType,
		RequiredCapabilities: append([]string(nil), intent.Requirement.RequiredCapabilities...),
		PreferredModel:       intent.PreferredModelName(),
		MinModelSizeGB:       intent.Requirement.MinModelSizeGB,
	}
	before := make(map[string]struct{})
	for _, group := range a.provisioner.shards.List() {
		before[group.ID] = struct{}{}
	}
	if err := a.provisioner.provisionDirect(ctx, []scheduler.Subtask{subtask}); err != nil {
		var cleanupErr error
		for _, group := range a.provisioner.shards.List() {
			if _, existed := before[group.ID]; !existed && group.State == ShardGroupFailed {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				cleanupErr = errors.Join(cleanupErr, a.provisioner.shards.Delete(cleanupCtx, group.ID))
				cancel()
			}
		}
		return ShardGroup{}, fmt.Errorf("provision compatible model: %w", errors.Join(err, cleanupErr))
	}
	assignments, err := scheduler.Assign(
		[]scheduler.Subtask{subtask}, a.provisioner.provisioningNodes(),
	)
	if err == nil && len(assignments) == 1 && !strings.HasPrefix(assignments[0].Engine, "shard-group:") {
		now := time.Now().UTC()
		return ShardGroup{
			ID: "whole-model:" + assignments[0].NodeID, Model: shard.ModelProfile{
				Name: assignments[0].Model, RequestedContext: intent.Requirement.RequestedContext,
			},
			Mode: shard.ModeLlamaCPPRPC, State: ShardGroupReady,
			Plan: shard.ShardPlan{
				Mode: shard.ModeLlamaCPPRPC, WholeModel: true,
				Nodes: []shard.NodePlan{{NodeID: assignments[0].NodeID}},
			},
			CreatedAt: now, UpdatedAt: now,
		}, nil
	}
	if intent.Model != "" {
		if group, ok := a.provisioner.shards.GroupForModel(intent.Model); ok && group.State == ShardGroupReady {
			return group, nil
		}
		return ShardGroup{}, fmt.Errorf("provisioned model did not create requested group %q", intent.Model)
	}
	groups := a.provisioner.shards.List()
	sortGroupsNewest(groups)
	for _, group := range groups {
		if _, existed := before[group.ID]; !existed && group.State == ShardGroupReady {
			return group, nil
		}
	}
	for _, group := range groups {
		if group.State == ShardGroupReady {
			return group, nil
		}
	}
	return ShardGroup{}, errors.New("automatic provisioning completed without a ready shard group")
}

func estimateShardPlan(plan shard.ShardPlan) ShardPlanEstimate {
	nodeCount := len(plan.Nodes)
	estimate := ShardPlanEstimate{
		Mode: plan.Mode, Nodes: nodeCount, WholeModel: plan.WholeModel,
		Cost: int64(nodeCount*1000 + len(plan.Rationale)),
	}
	if plan.Mode == shard.ModeVLLMMP && plan.PipelineParallelSize > 1 {
		estimate.Cost += int64(plan.PipelineParallelSize * 250)
	}
	return estimate
}

func sortGroupsNewest(groups []ShardGroup) {
	slices.SortFunc(groups, func(left, right ShardGroup) int {
		if left.CreatedAt.Equal(right.CreatedAt) {
			return strings.Compare(right.ID, left.ID)
		}
		if left.CreatedAt.After(right.CreatedAt) {
			return -1
		}
		return 1
	})
}

func shardIntentFromGroup(group ShardGroup, protected bool) ShardIntent {
	now := time.Now().UTC()
	return ShardIntent{
		ID: strings.ToLower(group.Model.Name), Model: group.Model.Name, Profile: group.Model,
		Policy: ShardIntentPolicy{
			AllowedModes: []shard.Mode{group.Mode}, AutoCreate: true, AutoRepair: true,
			AutoEvict: !protected, Protected: protected, PreferWholeModel: true,
			MaxNodes: max(4, len(group.Plan.Nodes)),
		},
		State: ShardIntentReady, DeploymentID: group.ID, Generation: 1,
		LastUsedAt: now, CreatedAt: group.CreatedAt, UpdatedAt: now,
	}
}
