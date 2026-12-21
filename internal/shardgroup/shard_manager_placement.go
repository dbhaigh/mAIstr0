package shardgroup

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/nodeagent/supervisor"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shard"
	"github.com/maistr0/maistr0/internal/workpool"
)

// candidates lists the nodes eligible for request and their managed engines.
// Engines in owners belong to other groups and are never selected. A node
// whose only engine for the requested mode is owned is returned in owned
// rather than candidates, so the caller can tell a placement blocked by
// another group from one the cluster cannot satisfy. A nil owners map
// disables the filter.
func (m *ShardManager) candidates(
	ctx context.Context,
	request CreateShardGroupRequest,
	owners map[shardEngineKey]string,
) ([]shard.CandidateNode, map[string]map[string]supervisor.Status, []shard.CandidateNode, error) {
	pinned := make(map[string]struct{}, len(request.PinnedNodes))
	for _, id := range request.PinnedNodes {
		pinned[id] = struct{}{}
	}
	nodes := m.registry.All()
	modeKind := ""
	switch request.Mode {
	case shard.ModeLlamaCPPRPC:
		modeKind = "ggml-rpc-server"
	case shard.ModeVLLMMP:
		modeKind = "vllm"
	}
	seenPinned := make(map[string]bool, len(pinned))
	var candidates, owned []shard.CandidateNode
	engineByNode := make(map[string]map[string]supervisor.Status)
	ownedHead := false
	for _, node := range nodes {
		if snapshot, ok := request.nodeSnapshots[node.ID]; ok {
			node = snapshot
		}
		if !node.Healthy || node.Draining {
			continue
		}
		if len(request.CandidateNodeIDs) > 0 && !slices.Contains(request.CandidateNodeIDs, node.ID) {
			continue
		}
		if len(pinned) > 0 {
			if _, ok := pinned[node.ID]; !ok {
				continue
			}
			seenPinned[node.ID] = true
		}
		started := time.Now()
		statuses, err := m.engines.List(ctx, node.Address)
		latency := time.Since(started)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("list managed engines on node %s: %w", node.ID, err)
		}
		servingVLLM, otherVLLM := reportedVLLMEngines(node, request.Model.Name)
		byKind := make(map[string]supervisor.Status)
		var ownedByKind map[string]supervisor.Status
		for _, status := range statuses {
			kind := strings.ToLower(status.Kind)
			if kind == "llama-server" && request.HeadNodeID != "" &&
				(node.ID != request.HeadNodeID || status.ID != request.HeadEngineID) {
				continue
			}
			// A vLLM engine serves the one model it is configured for. Never
			// place a model on an engine that reports another, and prefer the
			// engine that reports this one. An engine with no report (an older
			// node, or a model_path engine) is eligible as before.
			if kind == "vllm" && (otherVLLM[status.ID] || (servingVLLM != "" && status.ID != servingVLLM)) {
				continue
			}
			if owner, ok := owners[shardEngineKey{node.ID, status.ID}]; ok {
				if kind == "llama-server" && request.HeadNodeID != "" {
					return nil, nil, nil, fmt.Errorf("%w: head engine %s on node %s belongs to group %s", errShardGroupConflict, status.ID, node.ID, owner)
				}
				if ownedByKind == nil {
					ownedByKind = make(map[string]supervisor.Status)
				}
				if _, exists := ownedByKind[kind]; !exists {
					ownedByKind[kind] = status
				}
				continue
			}
			if _, exists := byKind[kind]; !exists {
				byKind[kind] = status
			}
		}
		engineByNode[node.ID] = byKind
		if modeKind == "" {
			continue
		}
		modeEngine, ownedOnly := byKind[modeKind], false
		if modeEngine.ID == "" {
			modeEngine = ownedByKind[modeKind]
			if modeEngine.ID == "" {
				continue
			}
			if _, ok := pinned[node.ID]; ok {
				return nil, nil, nil, fmt.Errorf("%w: pinned node %q engine %s belongs to group %s", errShardGroupConflict, node.ID, modeEngine.ID, owners[shardEngineKey{node.ID, modeEngine.ID}])
			}
			ownedOnly = true
		}
		ownedHead = ownedHead || ownedByKind["llama-server"].ID != "" || (ownedOnly && byKind["llama-server"].ID != "")
		capabilities := managedShardCapabilities(node, request.Mode)
		rpcAddress := ""
		switch request.Mode {
		case shard.ModeLlamaCPPRPC:
			rpcAddress = modeEngine.RelayEndpoint
		case shard.ModeVLLMMP:
			rpcAddress = advertisedEndpointAddress(modeEngine.Endpoint, node.Address)
		}
		rpcProtected := request.Mode != shard.ModeLlamaCPPRPC ||
			validRemoteRPCRelayAddress(modeEngine.RelayEndpoint)
		candidate := shard.CandidateNode{
			ID: node.ID, OS: strings.ToLower(node.Hardware.OS),
			RPCAddress: rpcAddress, RPCProtected: rpcProtected,
			AllowInsecureShardNetwork: node.AllowInsecureShardNetwork,
			Devices:                   append([]hardware.Device(nil), node.Hardware.Devices...),
			NetworkLinks:              append([]hardware.NetworkLink(nil), node.Hardware.NetworkLinks...),
			Capabilities:              capabilities,
			ManagedHead:               request.Mode == shard.ModeLlamaCPPRPC && !request.AllowHeadlessPlanning && byKind["llama-server"].ID != "",
			ControlLatency:            latency,
		}
		if ownedOnly {
			owned = append(owned, candidate)
		} else {
			candidates = append(candidates, candidate)
		}
	}
	for id := range pinned {
		if !seenPinned[id] {
			return nil, nil, nil, fmt.Errorf("%w: pinned node %q is not healthy, is draining or is not registered", errShardGroupUnavailable, id)
		}
	}
	if len(candidates) == 0 {
		if len(owned) > 0 {
			return nil, nil, nil, fmt.Errorf("%w: every eligible node's %s engine belongs to another group", errShardGroupConflict, modeKind)
		}
		return nil, nil, nil, fmt.Errorf("%w: no healthy nodes have the managed engines required by the requested shard mode", errShardGroupUnavailable)
	}
	if request.Mode == shard.ModeLlamaCPPRPC && !request.AllowHeadlessPlanning {
		hasHead := false
		for _, candidate := range candidates {
			if engineByNode[candidate.ID]["llama-server"].ID != "" {
				hasHead = true
				break
			}
		}
		if !hasHead {
			if ownedHead {
				return nil, nil, nil, fmt.Errorf("%w: every eligible llama-server head belongs to another group", errShardGroupConflict)
			}
			return nil, nil, nil, fmt.Errorf("%w: no candidate node has a configured llama-server head engine", errShardGroupUnavailable)
		}
	}
	if !request.RequireAllNodes && len(candidates) > 1 && request.Model.Name != "" {
		if history, ok := m.store.(scheduler.ThroughputSnapshotter); ok {
			rate := history.ThroughputSnapshot()
			for i := range candidates {
				candidates[i].ModelTokensPerSecond = rate(candidates[i].ID, request.Model.Name, "general")
			}
		}
	}
	return candidates, engineByNode, owned, nil
}

// Candidates returns the eligible nodes and their managed engine statuses for
// a shard-group request. It does not exclude engines held by existing groups;
// group startup applies that filter and re-checks ownership when it claims
// members.
func (m *ShardManager) Candidates(
	ctx context.Context,
	request CreateShardGroupRequest,
) ([]shard.CandidateNode, map[string]map[string]supervisor.Status, error) {
	candidates, engineByNode, _, err := m.candidates(ctx, request, nil)
	return candidates, engineByNode, err
}

// Plan runs the planner configured for this manager.
func (m *ShardManager) Plan(
	model shard.ModelProfile,
	candidates []shard.CandidateNode,
	policy shard.Policy,
) (shard.ShardPlan, error) {
	return m.planner(model, candidates, policy)
}

// ManagedEngineStatuses lists the managed engine statuses reported by one node.
func (m *ShardManager) ManagedEngineStatuses(
	ctx context.Context,
	address string,
) ([]supervisor.Status, error) {
	return m.engines.List(ctx, address)
}

// reportedVLLMEngines reads a node's managed vLLM model report for model. It
// returns the engine that reports model, if any, and the engines that report
// a different one.
func reportedVLLMEngines(node cluster.NodeStatus, model string) (string, map[string]bool) {
	serving := ""
	var other map[string]bool
	for _, entry := range node.ManagedVLLMModels {
		if strings.EqualFold(entry.Model, model) {
			if serving == "" {
				serving = entry.EngineID
			}
			continue
		}
		if other == nil {
			other = make(map[string]bool)
		}
		other[entry.EngineID] = true
	}
	return serving, other
}

func managedShardCapabilities(node cluster.NodeStatus, mode shard.Mode) engine.Capabilities {
	var capabilities engine.Capabilities
	expectedName := "llamacpp"
	devices := []string{"gpu"}
	if mode == shard.ModeVLLMMP {
		expectedName = "vllm"
	}
	for _, status := range node.Engines {
		if strings.EqualFold(status.Name, expectedName) {
			capabilities = engine.CloneCapabilities(status.Capabilities)
			break
		}
	}
	if len(capabilities.Devices) == 0 {
		capabilities.Devices = devices
	}
	capabilities.SupportsSharding = appendUniqueString(capabilities.SupportsSharding, string(mode))
	if mode == shard.ModeVLLMMP {
		capabilities.HomogeneousOnly = true
		capabilities.OS = appendUniqueString(capabilities.OS, "linux")
	}
	return capabilities
}

func appendUniqueString(values []string, value string) []string {
	for _, existing := range values {
		if strings.EqualFold(existing, value) {
			return values
		}
	}
	return append(values, value)
}

func buildShardMembers(
	plan shard.ShardPlan,
	engineByNode map[string]map[string]supervisor.Status,
	registry ShardNodeRegistry,
	selectedHead string,
) ([]ShardGroupMember, error) {
	if len(plan.Nodes) == 0 {
		return nil, errors.New("shard planner returned an empty node list")
	}
	var members []ShardGroupMember
	switch plan.Mode {
	case shard.ModeLlamaCPPRPC:
		for _, node := range plan.Nodes {
			status := engineByNode[node.NodeID]["ggml-rpc-server"]
			if status.ID == "" {
				return nil, fmt.Errorf("node %s has no managed ggml-rpc-server", node.NodeID)
			}
			members = append(members, ShardGroupMember{
				NodeID: node.NodeID, Role: "worker", EngineID: status.ID,
				EngineKind: status.Kind, RPCRelayEndpoint: status.RelayEndpoint,
				RPCBackendAddress: status.Endpoint,
			})
		}
		var head ShardGroupMember
		if selectedHead != "" {
			status := engineByNode[selectedHead]["llama-server"]
			head = ShardGroupMember{NodeID: selectedHead, Role: "head", EngineID: status.ID, EngineKind: status.Kind}
		}
		for _, node := range plan.Nodes {
			if selectedHead != "" {
				break
			}
			if status := engineByNode[node.NodeID]["llama-server"]; status.ID != "" {
				head = ShardGroupMember{
					NodeID: node.NodeID, Role: "head", EngineID: status.ID,
					EngineKind: status.Kind,
				}
				break
			}
		}
		if head.EngineID == "" {
			return nil, errors.New("planned nodes do not include a managed llama-server head")
		}
		members = append(members, head)
	case shard.ModeVLLMMP:
		headNode := plan.Nodes[0]
		headStatus := engineByNode[headNode.NodeID]["vllm"]
		if headStatus.ID == "" {
			return nil, fmt.Errorf("node %s has no managed vllm engine", headNode.NodeID)
		}
		for rank, node := range plan.Nodes[1:] {
			status := engineByNode[node.NodeID]["vllm"]
			if status.ID == "" {
				return nil, fmt.Errorf("node %s has no managed vllm engine", node.NodeID)
			}
			members = append(members, ShardGroupMember{
				NodeID: node.NodeID, Role: "worker", EngineID: status.ID,
				EngineKind: status.Kind, Rank: rank + 1,
			})
		}
		members = append(members, ShardGroupMember{
			NodeID: headNode.NodeID, Role: "head", EngineID: headStatus.ID,
			EngineKind: headStatus.Kind, Rank: 0,
		})
	default:
		return nil, fmt.Errorf("unsupported shard mode %q", plan.Mode)
	}
	for i := range members {
		node, ok := registry.Get(members[i].NodeID)
		if !ok || !node.Healthy || node.Draining || strings.TrimSpace(node.Address) == "" {
			return nil, fmt.Errorf("node %s is no longer healthy or has no address", members[i].NodeID)
		}
		members[i].Address = node.Address
	}
	if plan.Mode == shard.ModeVLLMMP {
		headNode := plan.Nodes[0]
		headStatus := engineByNode[headNode.NodeID]["vllm"]
		head, ok := registry.Get(headNode.NodeID)
		if !ok || !head.Healthy || head.Draining || strings.TrimSpace(head.Address) == "" {
			return nil, fmt.Errorf("node %s is no longer healthy or has no address", headNode.NodeID)
		}
		masterAddr := advertisedNodeHost(head.Address)
		if masterAddr == "" || headStatus.Endpoint == "" {
			return nil, fmt.Errorf("vllm head node %s does not have a routable endpoint", headNode.NodeID)
		}
		for i := range members {
			members[i].MasterAddr = masterAddr
		}
	}
	for _, member := range members {
		if member.Address == "" {
			return nil, fmt.Errorf("no node address is available for member %s", member.NodeID)
		}
	}
	return members, nil
}

func memberStartPlan(plan shard.ShardPlan, member ShardGroupMember, members []ShardGroupMember) *supervisor.ShardPlan {
	switch plan.Mode {
	case shard.ModeLlamaCPPRPC:
		if member.Role != "head" {
			return nil
		}
		targets := make([]supervisor.RPCRelayTarget, 0, len(plan.Nodes))
		for _, node := range plan.Nodes {
			var worker *ShardGroupMember
			for index := range members {
				if members[index].NodeID == node.NodeID && members[index].Role == "worker" {
					worker = &members[index]
					break
				}
			}
			if worker == nil {
				return nil
			}
			target := supervisor.RPCRelayTarget{PeerID: worker.NodeID}
			if worker.NodeID == member.NodeID {
				target.Address = worker.RPCBackendAddress
			} else {
				target.Address = worker.RPCRelayEndpoint
			}
			targets = append(targets, target)
		}
		return &supervisor.ShardPlan{TensorSplit: plan.TensorSplit, RPCRelays: targets}
	case shard.ModeVLLMMP:
		if member.MasterAddr == "" || len(plan.Nodes) == 0 {
			return nil
		}
		return &supervisor.ShardPlan{
			NNodes: len(plan.Nodes), NodeRank: member.Rank,
			MasterAddr:           member.MasterAddr,
			TensorParallelSize:   plan.TensorParallelSize,
			PipelineParallelSize: plan.PipelineParallelSize,
		}
	default:
		return nil
	}
}

func capacityTargets(members []ShardGroupMember) []workpool.CapacityTarget {
	seen := make(map[string]bool, len(members))
	targets := make([]workpool.CapacityTarget, 0, len(members))
	for _, member := range members {
		if seen[member.NodeID] {
			continue
		}
		seen[member.NodeID] = true
		targets = append(targets, workpool.CapacityTarget{
			NodeID: member.NodeID, Address: member.Address,
		})
	}
	return targets
}
