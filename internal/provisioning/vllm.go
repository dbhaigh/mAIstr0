package provisioning

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/shard"
	"github.com/maistr0/maistr0/internal/shardgroup"
)

// vllmHolder is a node whose managed vLLM engine reports a requested model as
// deployable: a readable profile and weights in its cache.
type vllmHolder struct {
	node  cluster.NodeStatus
	entry cluster.ManagedVLLMModel
}

// vllmCatalogHolders derives the nodes that hold model from node status alone,
// in node-ID order. It makes no node request, so an unknown name costs
// nothing and leaves no record.
func vllmCatalogHolders(nodes []cluster.NodeStatus, model string) []vllmHolder {
	var holders []vllmHolder
	for _, node := range nodes {
		if !node.Healthy {
			continue
		}
		for _, entry := range node.ManagedVLLMModels {
			if strings.EqualFold(entry.Model, model) && entry.Error == "" && entry.WeightsCached &&
				entry.Profile != nil && entry.Revision != "" && entry.EngineID != "" {
				holders = append(holders, vllmHolder{node: node, entry: entry})
				break
			}
		}
	}
	sort.Slice(holders, func(i, j int) bool { return holders[i].node.ID < holders[j].node.ID })
	return holders
}

// vllmAgreementKey identifies what a node would load. Nodes are planned
// together only when their keys are equal.
func vllmAgreementKey(entry cluster.ManagedVLLMModel) string {
	profile := entry.Profile
	return fmt.Sprintf("%s|%s|%d|%d|%d|%d|%d|%d|%s|%d|%d|%d",
		entry.Revision, strings.ToLower(profile.Architecture), profile.Parameters, profile.LayerCount,
		profile.HiddenSize, profile.KVHeads, profile.HeadDim, profile.VocabSize,
		strings.ToLower(profile.Quantization), profile.FileSizeBytes, profile.WeightsSizeBytes,
		profile.RequestedContext)
}

// sameVLLMProfile reports whether a node's profile, read again when a
// deployment is about to be planned, is the one it reported.
func sameVLLMProfile(reported, current shard.ModelProfile) bool {
	return shardgroup.ModelMatches(reported, current) && shardgroup.ModelMatches(current, reported) &&
		reported.Parameters == current.Parameters && reported.RequestedContext == current.RequestedContext
}

// ProvisionLocalVLLM deploys the named model for the first time across idle
// nodes whose managed vLLM engines report it with cached weights. It never
// downloads. Placement, homogeneity, and network checks are the shard
// manager's and planner's: this only decides which nodes may be planned.
// shardgroup.ErrModelNotDeployable means no node reports the model.
func (p *Provisioner) ProvisionLocalVLLM(ctx context.Context, model string) (shardgroup.ShardGroup, error) {
	if !p.vllmOnDemand || p.shards == nil {
		return shardgroup.ShardGroup{}, shardgroup.ErrModelNotDeployable
	}
	if len(vllmCatalogHolders(p.registry.Active(), model)) == 0 {
		return shardgroup.ShardGroup{}, shardgroup.ErrModelNotDeployable
	}
	profiles, ok := p.client.(interface {
		ManagedModelProfile(context.Context, string, string, int) (shard.ModelProfile, error)
	})
	if !ok {
		return shardgroup.ShardGroup{}, errors.New("managed vLLM model verification is unavailable")
	}
	// Shares the GGUF gate: both paths claim idle nodes.
	select {
	case p.ggufGate <- struct{}{}:
		defer func() { <-p.ggufGate }()
	case <-ctx.Done():
		return shardgroup.ShardGroup{}, ctx.Err()
	}
	if group, found := p.shards.GroupForModel(model); found && group.State == shardgroup.ShardGroupReady {
		// A concurrent request deployed it while this one waited for the gate.
		return shardgroup.ShardGroup{}, nil
	}

	inGroup := make(map[string]bool)
	for _, group := range p.shards.List() {
		if group.State == shardgroup.ShardGroupStopped || group.State == shardgroup.ShardGroupFailed {
			continue
		}
		for _, member := range group.Members {
			inGroup[member.NodeID] = true
		}
	}
	var failures []error
	agreeing := make(map[string][]vllmHolder)
	for _, holder := range vllmCatalogHolders(p.registry.Active(), model) {
		if holder.node.ActiveTasks > 0 || inGroup[holder.node.ID] {
			continue
		}
		statuses, err := p.shards.ManagedEngineStatuses(ctx, holder.node.Address)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", holder.node.ID, err))
			continue
		}
		idle, configured := true, false
		for _, status := range statuses {
			if status.State != "stopped" && status.State != "failed" {
				idle = false
			}
			if status.ID == holder.entry.EngineID && strings.EqualFold(status.Kind, "vllm") {
				configured = true
			}
		}
		if !idle || !configured {
			continue
		}
		// The report can be up to a refresh interval old. Read the profile
		// again so a model changed on disk since then is not loaded.
		current, err := profiles.ManagedModelProfile(
			ctx, holder.node.Address, holder.entry.EngineID, holder.entry.Profile.RequestedContext,
		)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: read model profile: %w", holder.node.ID, err))
			continue
		}
		if !sameVLLMProfile(*holder.entry.Profile, current) {
			failures = append(failures, fmt.Errorf("%s: the model on disk no longer matches the reported profile", holder.node.ID))
			continue
		}
		key := vllmAgreementKey(holder.entry)
		agreeing[key] = append(agreeing[key], holder)
	}
	if len(agreeing) == 0 {
		if len(failures) == 0 {
			return shardgroup.ShardGroup{}, fmt.Errorf("every node that holds model %q is busy; active groups are never replaced", model)
		}
		return shardgroup.ShardGroup{}, errors.Join(failures...)
	}
	// Try the largest set of agreeing nodes first; the key breaks ties so the
	// choice does not depend on map order.
	keys := make([]string, 0, len(agreeing))
	for key := range agreeing {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if len(agreeing[keys[i]]) != len(agreeing[keys[j]]) {
			return len(agreeing[keys[i]]) > len(agreeing[keys[j]])
		}
		return keys[i] < keys[j]
	})
	for _, key := range keys {
		holders := agreeing[key]
		nodeIDs := make([]string, 0, len(holders))
		for _, holder := range holders {
			nodeIDs = append(nodeIDs, holder.node.ID)
		}
		profile := *holders[0].entry.Profile
		profile.Name = holders[0].entry.Model
		plan, err := p.planVLLM(ctx, profile, nodeIDs)
		if err != nil {
			failures = append(failures, fmt.Errorf("plan model across idle nodes that hold it: %w", err))
			continue
		}
		// Like an automatic GGUF deployment, the group is pinned to the nodes
		// it was planned on: a restart in place keeps them, and anything else
		// is planned again from node reports.
		pinnedNodes := make([]string, 0, len(plan.Nodes))
		for _, planned := range plan.Nodes {
			pinnedNodes = append(pinnedNodes, planned.NodeID)
		}
		logging.Infof("orchestrator", "deploying vLLM model %s from the cache of %d idle node(s)", profile.Name, len(pinnedNodes))
		group, err := p.shards.Create(ctx, shardgroup.CreateShardGroupRequest{
			Model: profile, Mode: shard.ModeVLLMMP, PinnedNodes: pinnedNodes,
		})
		if err == nil {
			return group, nil
		}
		err = fmt.Errorf("start model group %s: %w", group.ID, err)
		if group.ID != "" {
			// Each failed automatic attempt would otherwise leave another
			// failed record behind; its cause is carried in the error.
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			err = errors.Join(err, p.shards.Delete(cleanupCtx, group.ID))
			cancel()
		}
		failures = append(failures, err)
		if ctx.Err() != nil {
			break
		}
	}
	return shardgroup.ShardGroup{}, errors.Join(failures...)
}

// planVLLM plans model across nodeIDs only, with the shard manager's own
// candidate rules and planner, without creating a group.
func (p *Provisioner) planVLLM(ctx context.Context, model shard.ModelProfile, nodeIDs []string) (shard.ShardPlan, error) {
	candidates, _, err := p.shards.Candidates(ctx, shardgroup.CreateShardGroupRequest{
		Model: model, Mode: shard.ModeVLLMMP, CandidateNodeIDs: nodeIDs,
	})
	if err != nil {
		return shard.ShardPlan{}, err
	}
	plan, err := p.shards.Plan(model, candidates, shard.Policy{
		Mode: shard.ModeVLLMMP, SafetyMarginMB: shardgroup.ManagedSafetyMarginMB,
	})
	if err != nil {
		return shard.ShardPlan{}, err
	}
	if _, err := shardgroup.PlanNetworkWarnings(plan, candidates); err != nil {
		return shard.ShardPlan{}, err
	}
	return plan, nil
}
