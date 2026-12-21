package shard

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/hardware"
)

type eligibleNode struct {
	node    CandidateNode
	devices []hardware.Device
}

func planVLLMMP(
	model ModelProfile,
	weightsBytes, kvBytes, marginBytes uint64,
	nodes []CandidateNode,
	policy Policy,
) (ShardPlan, error) {
	rationale := make([]string, 0, len(nodes)*2)
	var eligible []eligibleNode
	var hasLinuxCandidate bool
	untrustedNetworkRejected := false
	otherCandidateAcceptedNetwork := false
	for _, node := range nodes {
		if !strings.EqualFold(strings.TrimSpace(node.OS), "linux") {
			rationale = append(rationale, fmt.Sprintf(
				"node %q rejected: vllm-mp requires Linux, got %q", node.ID, node.OS,
			))
			continue
		}
		hasLinuxCandidate = true
		if reason, ok := nodeModeRejection(node, string(ModeVLLMMP)); !ok {
			rationale = append(rationale, fmt.Sprintf("node %q rejected: %s", node.ID, reason))
			continue
		}
		if !hasTrustedNetworkLink(node) && !node.AllowInsecureShardNetwork {
			untrustedNetworkRejected = true
			rationale = append(rationale, fmt.Sprintf(
				"node %q rejected: vllm-mp requires a trusted network interface; configure trusted_network_interfaces or explicitly allow insecure shard networking",
				node.ID,
			))
			continue
		}
		otherCandidateAcceptedNetwork = true
		if !hasTrustedNetworkLink(node) {
			rationale = append(rationale, fmt.Sprintf(
				"WARNING: node %q permits untrusted vllm-mp traffic because allow_insecure_shard_network is enabled",
				node.ID,
			))
		}
		var gpus []hardware.Device
		for _, device := range sortedDevices(node.Devices) {
			if normalizeDeviceKind(device.Kind) != "gpu" {
				rationale = append(rationale, fmt.Sprintf(
					"node %q device %s:%d excluded: vllm-mp requires GPU devices",
					node.ID, device.Kind, device.Index,
				))
				continue
			}
			if !deviceSupportedByEngine(node.Capabilities, device) ||
				!engine.BackendsOverlap(node.Capabilities.Backends, device.Backends) {
				rationale = append(rationale, fmt.Sprintf(
					"node %q GPU device %d rejected: device or backend is not supported by the engine capability",
					node.ID, device.Index,
				))
				continue
			}
			if device.FreeMemoryMB == 0 {
				rationale = append(rationale, fmt.Sprintf(
					"node %q GPU device %d rejected: free device memory is unavailable",
					node.ID, device.Index,
				))
				continue
			}
			gpus = append(gpus, device)
		}
		if len(gpus) == 0 {
			rationale = append(rationale, fmt.Sprintf("node %q rejected: no compatible GPU devices", node.ID))
			continue
		}
		eligible = append(eligible, eligibleNode{node: node, devices: gpus})
		rationale = append(rationale, fmt.Sprintf(
			"node %q accepted with %d compatible GPU device(s)", node.ID, len(gpus),
		))
	}
	if len(eligible) == 0 {
		code := RefusalNoCompatibleNodes
		message := "no Linux nodes have compatible GPU devices for vllm-mp"
		if !hasLinuxCandidate {
			code = RefusalUnsupportedOS
			message = "vllm-mp is supported only on Linux nodes"
		} else if untrustedNetworkRejected && !otherCandidateAcceptedNetwork {
			code = RefusalUntrustedNetwork
			message = "vllm-mp requires an operator-trusted network interface on each node"
		}
		return ShardPlan{}, &Refusal{Code: code, Message: message, Rationale: rationale}
	}
	selectedHomogeneous := false
	if !policy.RequireAllNodes {
		// An explicit cross-node tensor request refuses a selection with a slow
		// link, so select among nodes that meet the minimum when they can hold
		// the model; otherwise the full pool produces the refusal.
		selected, selectedRationale, ok := smallestVLLMPlacement(
			nodesMeetingTensorLinkMinimum(eligible, policy), model, weightsBytes, kvBytes, marginBytes,
		)
		if ok {
			rationale = append(rationale, fmt.Sprintf(
				"selection limited to nodes with a link meeting the %d Mbps cross-node tensor minimum",
				policy.MinimumLinkSpeedMbps,
			))
		} else {
			selected, selectedRationale, ok = smallestVLLMPlacement(eligible, model, weightsBytes, kvBytes, marginBytes)
		}
		if ok {
			eligible = selected
			selectedHomogeneous = true
			rationale = append(rationale, selectedRationale)
		}
	}
	if len(eligible) > model.LayerCount {
		return ShardPlan{}, &Refusal{
			Code: RefusalInvalidPolicy,
			Message: fmt.Sprintf(
				"vllm-mp cannot pipeline %d nodes across only %d model layers",
				len(eligible), model.LayerCount,
			),
			Rationale: append(rationale, "pipeline parallelism requires at least one model layer per node"),
		}
	}
	// minimumVLLMNodeSet already checked every GPU signature. Pinned and
	// fallback pools have not been classified and still need the check.
	if !selectedHomogeneous {
		if reason := homogeneityViolation(eligible); reason != "" {
			return ShardPlan{}, &Refusal{
				Code:      RefusalHeterogeneity,
				Message:   "vllm-mp requires homogeneous GPU nodes: " + reason,
				Rationale: append(rationale, reason),
			}
		}
	}

	topology, linkRationale, refusal := chooseVLLMParallelism(eligible, policy)
	rationale = append(rationale, linkRationale...)
	if refusal != nil {
		refusal.Rationale = rationale
		return ShardPlan{}, refusal
	}

	nodeCount := len(eligible)
	devicesPerNode := len(eligible[0].devices)
	tensorParallelSize, pipelineParallelSize := devicesPerNode, nodeCount
	if topology == VLLMParallelismTensorAcrossNodes {
		tensorParallelSize, pipelineParallelSize = nodeCount*devicesPerNode, 1
	}
	nodePlans := make([]NodePlan, 0, nodeCount)
	for nodeIndex, candidate := range eligible {
		startLayer, endLayer := 0, model.LayerCount
		if topology != VLLMParallelismTensorAcrossNodes {
			startLayer, endLayer = layerRange(model.LayerCount, nodeCount, nodeIndex)
		}
		layerCount := endLayer - startLayer
		weightPart, err := multiplyDivideCeil(weightsBytes, uint64(layerCount), uint64(model.LayerCount))
		if err != nil {
			return ShardPlan{}, &Refusal{
				Code: RefusalInvalidModel, Message: "weight allocation overflows memory calculations",
				Rationale: rationale,
			}
		}
		kvPart, err := multiplyDivideCeil(kvBytes, uint64(layerCount), uint64(model.LayerCount))
		if err != nil {
			return ShardPlan{}, &Refusal{
				Code: RefusalInvalidModel, Message: "KV allocation overflows memory calculations",
				Rationale: rationale,
			}
		}
		nodePlan := NodePlan{
			NodeID: candidate.node.ID, StartLayer: startLayer, EndLayer: endLayer,
		}
		for _, device := range candidate.devices {
			freeBytes, ok := mbToBytes(device.FreeMemoryMB)
			if !ok {
				return ShardPlan{}, &Refusal{
					Code:      RefusalInsufficientMemory,
					Message:   fmt.Sprintf("node %q GPU %d has an invalid free-memory value", candidate.node.ID, device.Index),
					Rationale: rationale,
				}
			}
			devicesInGroup := uint64(devicesPerNode)
			if topology == VLLMParallelismTensorAcrossNodes {
				devicesInGroup = uint64(nodeCount * devicesPerNode)
			}
			deviceWeights, err := multiplyDivideCeil(weightPart, 1, devicesInGroup)
			if err != nil {
				return ShardPlan{}, &Refusal{
					Code: RefusalInvalidModel, Message: "tensor weight allocation overflows",
					Rationale: rationale,
				}
			}
			deviceKV, err := multiplyDivideCeil(kvPart, 1, devicesInGroup)
			if err != nil {
				return ShardPlan{}, &Refusal{
					Code: RefusalInvalidModel, Message: "tensor KV allocation overflows",
					Rationale: rationale,
				}
			}
			allocation := makeAllocation(device, startLayer, endLayer, deviceWeights, deviceKV, marginBytes, freeBytes)
			if allocation.RequiredBytes > freeBytes {
				return ShardPlan{}, &Refusal{
					Code: RefusalInsufficientMemory,
					Message: fmt.Sprintf(
						"node %q GPU %d requires %s including safety margin but has %s free",
						candidate.node.ID, device.Index, humanBytes(allocation.RequiredBytes), humanBytes(freeBytes),
					),
					Rationale: append(rationale, fmt.Sprintf(
						"node %q GPU %d rejected: memory requirement exceeds free device memory",
						candidate.node.ID, device.Index,
					)),
				}
			}
			nodePlan.Devices = append(nodePlan.Devices, allocation)
		}
		nodePlans = append(nodePlans, nodePlan)
		rationale = append(rationale, fmt.Sprintf(
			"node %q assigned pipeline layers [%d,%d) across %d local GPU(s)",
			nodePlan.NodeID, nodePlan.StartLayer, nodePlan.EndLayer, devicesPerNode,
		))
	}
	if topology == VLLMParallelismTensorAcrossNodes {
		rationale = append(rationale, "all GPUs participate in tensor parallelism because every node link meets the configured minimum")
	}
	return ShardPlan{
		Mode: ModeVLLMMP, Model: model, Nodes: nodePlans,
		TensorParallelSize: tensorParallelSize, PipelineParallelSize: pipelineParallelSize,
		VLLMParallelism: topology, WholeModel: nodeCount == 1, Rationale: rationale,
	}, nil
}

// smallestVLLMPlacement prefers a single node that holds the complete model,
// then the smallest homogeneous set that fits.
func smallestVLLMPlacement(
	nodes []eligibleNode,
	model ModelProfile,
	weightsBytes, kvBytes, marginBytes uint64,
) ([]eligibleNode, string, bool) {
	if len(nodes) == 0 {
		return nil, "", false
	}
	if whole, ok := wholeModelVLLMNode(nodes, weightsBytes, kvBytes, marginBytes); ok {
		return []eligibleNode{whole}, fmt.Sprintf(
			"node %q selected for whole-model execution; cross-node vLLM parallelism is unnecessary", whole.node.ID,
		), true
	}
	if subset, ok := minimumVLLMNodeSet(nodes, model, weightsBytes, kvBytes, marginBytes); ok {
		return subset, fmt.Sprintf(
			"selected the smallest homogeneous fitting set of %d node(s); additional eligible nodes were not needed",
			len(subset),
		), true
	}
	return nil, "", false
}

// nodesMeetingTensorLinkMinimum returns the nodes whose fastest usable link
// meets the minimum for an explicit cross-node tensor-parallel request, or
// nil for any other request.
func nodesMeetingTensorLinkMinimum(nodes []eligibleNode, policy Policy) []eligibleNode {
	if policy.VLLMParallelism != VLLMParallelismTensorAcrossNodes {
		return nil
	}
	var qualified []eligibleNode
	for _, candidate := range nodes {
		if speed := nodeLinkSpeed(candidate.node); speed > 0 && speed >= policy.MinimumLinkSpeedMbps {
			qualified = append(qualified, candidate)
		}
	}
	return qualified
}

func wholeModelVLLMNode(
	nodes []eligibleNode,
	weightsBytes, kvBytes, marginBytes uint64,
) (eligibleNode, bool) {
	sort.Slice(nodes, placementLess(len(nodes), func(i int) *CandidateNode { return &nodes[i].node }, false))
	for _, candidate := range nodes {
		deviceCount := uint64(len(candidate.devices))
		weights, weightErr := multiplyDivideCeil(weightsBytes, 1, deviceCount)
		kv, kvErr := multiplyDivideCeil(kvBytes, 1, deviceCount)
		required, ok := addThree(weights, kv, marginBytes)
		if weightErr != nil || kvErr != nil || !ok {
			continue
		}
		fits := true
		for _, device := range candidate.devices {
			free, valid := mbToBytes(device.FreeMemoryMB)
			if !valid || required > free {
				fits = false
				break
			}
		}
		if fits {
			return candidate, true
		}
	}
	return eligibleNode{}, false
}

// minimumVLLMNodeSet returns the fewest homogeneous nodes (at least two) that
// can each hold their pipeline share of the model. Among sets of that size it
// returns the first in deterministic placement order.
//
// Whether a node fits depends only on the set size, and homogeneity partitions
// nodes into classes, so the first set of a given size is the first size
// fitting members of the earliest class that has that many.
func minimumVLLMNodeSet(
	nodes []eligibleNode,
	model ModelProfile,
	weightsBytes, kvBytes, marginBytes uint64,
) ([]eligibleNode, bool) {
	sort.Slice(nodes, placementLess(len(nodes), func(i int) *CandidateNode { return &nodes[i].node }, true))
	classes := make([]string, len(nodes))
	for i, candidate := range nodes {
		classes[i] = vllmHomogeneityClass(candidate)
	}
	for size := 2; size <= len(nodes) && size <= model.LayerCount; size++ {
		members := make(map[string][]eligibleNode)
		var order []string
		for i, candidate := range nodes {
			class := classes[i]
			if class == "" || len(members[class]) == size ||
				!vllmNodeFitsPipelineShare(candidate, size, model, weightsBytes, kvBytes, marginBytes) {
				continue
			}
			if len(members[class]) == 0 {
				order = append(order, class)
			}
			members[class] = append(members[class], candidate)
		}
		for _, class := range order {
			if len(members[class]) == size {
				return members[class], true
			}
		}
	}
	return nil, false
}

// vllmHomogeneityClass identifies the nodes a node can be combined with under
// homogeneityViolation. It is empty for a node whose own GPUs differ, which
// can never join a multi-node set.
func vllmHomogeneityClass(candidate eligibleNode) string {
	if len(candidate.devices) == 0 {
		return ""
	}
	signature := deviceSignature(candidate.devices[0])
	for _, device := range candidate.devices[1:] {
		if deviceSignature(device) != signature {
			return ""
		}
	}
	return fmt.Sprintf("%d|%s", len(candidate.devices), signature)
}

// vllmNodeFitsPipelineShare reports whether every GPU on the node can hold its
// part of the largest layer range in a pipeline of the given number of nodes.
func vllmNodeFitsPipelineShare(
	candidate eligibleNode,
	partitions int,
	model ModelProfile,
	weightsBytes, kvBytes, marginBytes uint64,
) bool {
	_, maxLayers := layerRange(model.LayerCount, partitions, 0)
	weights, weightErr := multiplyDivideCeil(weightsBytes, uint64(maxLayers), uint64(model.LayerCount))
	kv, kvErr := multiplyDivideCeil(kvBytes, uint64(maxLayers), uint64(model.LayerCount))
	if weightErr != nil || kvErr != nil {
		return false
	}
	deviceCount := uint64(len(candidate.devices))
	deviceWeights, err := multiplyDivideCeil(weights, 1, deviceCount)
	if err != nil {
		return false
	}
	deviceKV, err := multiplyDivideCeil(kv, 1, deviceCount)
	if err != nil {
		return false
	}
	required, ok := addThree(deviceWeights, deviceKV, marginBytes)
	if !ok {
		return false
	}
	for _, device := range candidate.devices {
		free, valid := mbToBytes(device.FreeMemoryMB)
		if !valid || required > free {
			return false
		}
	}
	return true
}
func chooseVLLMParallelism(nodes []eligibleNode, policy Policy) (VLLMParallelism, []string, *Refusal) {
	requested := policy.VLLMParallelism
	if requested == "" {
		requested = VLLMParallelismPipeline
	}
	if requested == VLLMParallelismPipeline {
		return VLLMParallelismPipeline, []string{
			"selected pipeline parallelism: tensor parallelism stays within each node",
		}, nil
	}
	linkSpeed := minimumNodeLinkSpeed(nodes)
	linkOK := linkSpeed > 0 && linkSpeed >= policy.MinimumLinkSpeedMbps
	switch requested {
	case VLLMParallelismAuto:
		if policy.MinimumLinkSpeedMbps > 0 && linkOK {
			return VLLMParallelismTensorAcrossNodes, []string{
				fmt.Sprintf(
					"selected cross-node tensor parallelism: slowest node link is %d Mbps, meeting the %d Mbps minimum",
					linkSpeed, policy.MinimumLinkSpeedMbps,
				),
			}, nil
		}
		if policy.MinimumLinkSpeedMbps > 0 {
			return VLLMParallelismPipeline, []string{
				fmt.Sprintf(
					"node links do not meet the %d Mbps minimum (slowest advertised node link: %d Mbps); preferring pipeline parallelism",
					policy.MinimumLinkSpeedMbps, linkSpeed,
				),
			}, nil
		}
		return VLLMParallelismPipeline, []string{
			"no cross-node tensor-parallel link minimum was configured; preferring pipeline parallelism",
		}, nil
	case VLLMParallelismTensorAcrossNodes:
		if !linkOK {
			return "", []string{fmt.Sprintf(
				"cross-node tensor parallelism requires at least %d Mbps on every node; slowest advertised node link is %d Mbps",
				policy.MinimumLinkSpeedMbps, linkSpeed,
			)}, &Refusal{
				Code: RefusalLinkTooSlow,
				Message: fmt.Sprintf(
					"cannot use cross-node tensor parallelism: node links do not meet the %d Mbps minimum",
					policy.MinimumLinkSpeedMbps,
				),
			}
		}
		return VLLMParallelismTensorAcrossNodes, []string{
			fmt.Sprintf(
				"cross-node tensor parallelism requested and link minimum met: slowest node link is %d Mbps",
				linkSpeed,
			),
		}, nil
	default:
		return "", nil, &Refusal{
			Code: RefusalInvalidPolicy, Message: fmt.Sprintf("unsupported vLLM parallelism mode %q", requested),
		}
	}
}

func minimumNodeLinkSpeed(nodes []eligibleNode) uint64 {
	minimum := uint64(math.MaxUint64)
	for _, candidate := range nodes {
		fastest := nodeLinkSpeed(candidate.node)
		if fastest == 0 {
			return 0
		}
		if fastest < minimum {
			minimum = fastest
		}
	}
	if minimum == math.MaxUint64 {
		return 0
	}
	return minimum
}

// nodeLinkSpeed is the node's fastest advertised link, considering only
// trusted links when the node has any.
func nodeLinkSpeed(node CandidateNode) uint64 {
	trustedOnly := hasTrustedNetworkLink(node)
	fastest := uint64(0)
	for _, link := range node.NetworkLinks {
		if trustedOnly && !link.Trusted {
			continue
		}
		fastest = max(fastest, link.SpeedMbps)
	}
	return fastest
}

func hasTrustedNetworkLink(node CandidateNode) bool {
	for _, link := range node.NetworkLinks {
		if link.Trusted {
			return true
		}
	}
	return false
}

func homogeneityViolation(nodes []eligibleNode) string {
	if len(nodes) < 2 {
		return ""
	}
	referenceCount := len(nodes[0].devices)
	referenceSignature := deviceSignature(nodes[0].devices[0])
	for _, candidate := range nodes {
		if len(candidate.devices) != referenceCount {
			return fmt.Sprintf(
				"node %q has %d GPU(s), but node %q has %d",
				candidate.node.ID, len(candidate.devices), nodes[0].node.ID, referenceCount,
			)
		}
		for _, device := range candidate.devices {
			if deviceSignature(device) != referenceSignature {
				return fmt.Sprintf(
					"node %q GPU %d differs from the homogeneous GPU signature %q",
					candidate.node.ID, device.Index, referenceSignature,
				)
			}
		}
	}
	return ""
}

func deviceSignature(device hardware.Device) string {
	backends := append([]string(nil), device.Backends...)
	sort.Strings(backends)
	for i := range backends {
		backends[i] = strings.ToLower(strings.TrimSpace(backends[i]))
	}
	return fmt.Sprintf("%s|%s|%s|%d|%s",
		normalizeDeviceKind(device.Kind),
		strings.ToLower(strings.TrimSpace(device.Vendor)),
		strings.ToLower(strings.TrimSpace(device.Name)),
		device.MemoryMB,
		strings.Join(backends, ","),
	)
}
