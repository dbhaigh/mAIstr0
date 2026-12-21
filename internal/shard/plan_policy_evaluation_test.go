package shard

import (
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/testutil"
)

// This file compares llama.cpp RPC placement policies on fixed fixtures. It
// is evaluation evidence, not production code. Every policy's placement is
// checked with the production memory model (buildLlamaPlan), and every
// placement is scored with the same explicit cost model:
//
//   - per-token decode time is the time to read each device's weights and its
//     full-context KV cache at that device's memory bandwidth, plus, for every
//     node after the head, one round trip and the f32 activations out and back;
//   - cold-load time is the weight bytes sent from the head to other nodes;
//   - the head is the first planned node, as buildShardMembers selects it
//     when every node has a llama-server engine;
//   - the network path runs at the slower of the two nodes' advertised links.
//
// Memory bandwidth is not telemetry: no node reports it, so the values below
// are spec-sheet assumptions. Only the "oracle" policy reads them. It shows
// what that missing telemetry could be worth, not something production can do.
// The estimates are not measurements; real-hardware results are recorded in
// docs/hardware-validation.md.

const (
	evalSafetyMarginMB = 512
	// evalRoundTripSeconds is an assumed wired-LAN round trip per remote node
	// per token.
	evalRoundTripSeconds = 0.0003
	evalOutputTokens     = 256
	// evalRequestsPerLoad amortizes one cold load over this many requests in
	// the multi-objective cost.
	evalRequestsPerLoad = 100
	// evalUniformBandwidthGBs stands in for unknown bandwidth in the policy
	// that uses only observable inputs.
	evalUniformBandwidthGBs = 500
)

// evalBandwidthGBs is the assumed peak memory bandwidth by device name.
var evalBandwidthGBs = map[string]float64{
	"NVIDIA GeForce RTX 2070": 448,
	"NVIDIA GeForce RTX 3090": 936,
	"NVIDIA GeForce RTX 4090": 1008,
	"AMD Radeon RX 7900 XTX":  960,
	"AMD Radeon 890M":         120,
	"Intel Arc A770":          560,
}

type placementFixture struct {
	name  string
	nodes []CandidateNode
}

func placementNode(id string, linkMbps uint64, device hardware.Device) CandidateNode {
	node := llamaNode(id, id+":50052", device)
	node.NetworkLinks = []hardware.NetworkLink{{Name: "eth0", SpeedMbps: linkMbps, Trusted: true}}
	return node
}

func placementFixtures() []placementFixture {
	const gib = 1024
	rtx3090 := func(index int) hardware.Device {
		return gpu("nvidia", "NVIDIA GeForce RTX 3090", index, 24*gib, 22*gib)
	}
	uma := gpu("amd", "AMD Radeon 890M", 0, 48*gib, 40*gib)
	uma.UnifiedMemory, uma.Backends = true, []string{"vulkan"}
	return []placementFixture{
		{name: "homogeneous-10gbe", nodes: []CandidateNode{
			placementNode("node-a", 10000, rtx3090(0)),
			placementNode("node-b", 10000, rtx3090(0)),
			placementNode("node-c", 10000, rtx3090(0)),
			placementNode("node-d", 10000, rtx3090(0)),
		}},
		{name: "homogeneous-mixed-links", nodes: []CandidateNode{
			placementNode("node-a", 1000, rtx3090(0)),
			placementNode("node-b", 1000, rtx3090(0)),
			placementNode("node-c", 10000, rtx3090(0)),
			placementNode("node-d", 10000, rtx3090(0)),
		}},
		{name: "heterogeneous", nodes: []CandidateNode{
			placementNode("node-a", 1000, gpu("nvidia", "NVIDIA GeForce RTX 2070", 0, 8*gib, 7*gib)),
			placementNode("node-b", 2500, gpu("intel", "Intel Arc A770", 0, 16*gib, 15*gib)),
			placementNode("node-c", 2500, uma),
			placementNode("node-d", 10000, gpu("nvidia", "NVIDIA GeForce RTX 4090", 0, 24*gib, 22*gib)),
			placementNode("node-e", 10000, gpu("amd", "AMD Radeon RX 7900 XTX", 0, 24*gib, 22*gib)),
		}},
	}
}

func placementModels() []ModelProfile {
	model := func(name string, layers, hidden int, weights uint64) ModelProfile {
		return ModelProfile{
			Name: name, Architecture: "llama", LayerCount: layers, HiddenSize: hidden,
			KVHeads: 8, HeadDim: 128, Quantization: "Q4_K_M",
			WeightsSizeBytes: weights, RequestedContext: 8192,
		}
	}
	return []ModelProfile{
		model("8b-q4", 32, 4096, 4_920_000_000),
		model("32b-q4", 64, 5120, 19_850_000_000),
		model("70b-q4", 80, 8192, 42_520_000_000),
	}
}

func TestPlanPrefersFasterFittingLinks(t *testing.T) {
	for _, mode := range []Mode{ModeLlamaCPPRPC, ModeVLLMMP} {
		nodes := placementFixtures()[1].nodes
		nodes[0].NetworkLinks = append(nodes[0].NetworkLinks, hardware.NetworkLink{SpeedMbps: 100000})
		model := placementModels()[2]
		for range 2 {
			plan, err := Plan(model, nodes, Policy{Mode: mode, SafetyMarginMB: evalSafetyMarginMB})
			if err != nil {
				t.Fatal(err)
			}
			if len(plan.Nodes) != 2 || plan.Nodes[0].NodeID != "node-c" || plan.Nodes[1].NodeID != "node-d" {
				t.Errorf("%s: want the two fast trusted links, got %s", mode, describePlacement(plan))
			}
			assertPlanWithinDeviceMemory(t, plan)
			slices.Reverse(nodes)
		}
	}
}

func BenchmarkPlanMixedLinks(b *testing.B) {
	nodes := placementFixtures()[1].nodes
	model := placementModels()[2]
	for _, mode := range []Mode{ModeLlamaCPPRPC, ModeVLLMMP} {
		b.Run(string(mode), func(b *testing.B) {
			for b.Loop() {
				if _, err := Plan(model, nodes, Policy{Mode: mode, SafetyMarginMB: evalSafetyMarginMB}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type placementInput struct {
	model                        ModelProfile
	nodes                        []CandidateNode
	weights, kv, margin          uint64
	resources                    []memoryDevice
	nodeLinks                    map[string]uint64
	subsetsBySizeThenNodeIDOrder [][]memoryDevice
}

func newPlacementInput(t *testing.T, model ModelProfile, candidates []CandidateNode) placementInput {
	t.Helper()
	weights, err := model.EffectiveWeightsSizeBytes()
	if err != nil {
		t.Fatal(err)
	}
	kv, ok := modelKVBytes(model, 2)
	if !ok {
		t.Fatal("KV cache size overflowed")
	}
	nodes, err := normalizeCandidates(candidates)
	if err != nil {
		t.Fatal(err)
	}
	input := placementInput{
		model: model, nodes: nodes, weights: weights, kv: kv,
		margin: evalSafetyMarginMB * mebibyte, nodeLinks: make(map[string]uint64),
	}
	byNode := make(map[string][]memoryDevice)
	var ids []string
	for _, node := range nodes {
		input.nodeLinks[node.ID] = node.NetworkLinks[0].SpeedMbps
		for _, device := range sortedDevices(node.Devices) {
			entry, ok := makeMemoryDevice(node, device, input.margin)
			if !ok {
				continue
			}
			entry.maxLayers = maximumLayersThatFit(entry.usableBytes, weights, kv, model.LayerCount)
			input.resources = append(input.resources, entry)
			if byNode[node.ID] == nil {
				ids = append(ids, node.ID)
			}
			byNode[node.ID] = append(byNode[node.ID], entry)
		}
	}
	sortMemoryDevices(input.resources)
	// Preserve the original minimum-node, ID-first reference policy.
	var combine func(start int, chosen []string, size int)
	combine = func(start int, chosen []string, size int) {
		if len(chosen) == size {
			var subset []memoryDevice
			for _, id := range chosen {
				subset = append(subset, byNode[id]...)
			}
			input.subsetsBySizeThenNodeIDOrder = append(input.subsetsBySizeThenNodeIDOrder, subset)
			return
		}
		for i := start; i < len(ids); i++ {
			combine(i+1, append(chosen, ids[i]), size)
		}
	}
	for size := 1; size <= len(ids); size++ {
		combine(0, nil, size)
	}
	return input
}

func (input placementInput) proportional(subset []memoryDevice) (ShardPlan, bool) {
	assignments, ok := proportionalLayerAssignments(subset, input.model.LayerCount)
	if !ok {
		return ShardPlan{}, false
	}
	plan, err := buildLlamaPlan(input.model, input.weights, input.kv, input.margin, subset, assignments, nil)
	return plan, err == nil
}

// feasible returns the proportional plan for every subset that fits.
func (input placementInput) feasible() []ShardPlan {
	var plans []ShardPlan
	for _, subset := range input.subsetsBySizeThenNodeIDOrder {
		if plan, ok := input.proportional(subset); ok {
			plans = append(plans, plan)
		}
	}
	return plans
}

type placementCost struct {
	tokenSeconds float64
	loadSeconds  float64
	headroom     uint64
}

func (cost placementCost) objective() float64 {
	return cost.tokenSeconds*evalOutputTokens + cost.loadSeconds/evalRequestsPerLoad
}

func (input placementInput) estimate(plan ShardPlan, bandwidthGBs func(string) float64) placementCost {
	headLink := input.nodeLinks[plan.Nodes[0].NodeID]
	activationBits := float64(plan.Model.HiddenSize) * 4 * 2 * 8
	cost := placementCost{headroom: math.MaxUint64}
	for i, node := range plan.Nodes {
		pathBitsPerSecond := float64(min(headLink, input.nodeLinks[node.NodeID])) * 1e6
		for _, device := range node.Devices {
			cost.tokenSeconds += float64(device.WeightsBytes+device.KVCacheBytes) / (bandwidthGBs(device.Name) * 1e9)
			cost.headroom = min(cost.headroom, device.FreeMemoryBytes-device.RequiredBytes)
			if i > 0 {
				cost.loadSeconds += float64(device.WeightsBytes) * 8 / pathBitsPerSecond
			}
		}
		if i > 0 {
			cost.tokenSeconds += evalRoundTripSeconds + activationBits/pathBitsPerSecond
		}
	}
	return cost
}

func assumedBandwidth(name string) float64 { return evalBandwidthGBs[name] }

func uniformBandwidth(string) float64 { return evalUniformBandwidthGBs }

// bottleneckLinkMbps is the slowest advertised link among the plan's nodes;
// a single-node plan has no network path.
func (input placementInput) bottleneckLinkMbps(plan ShardPlan) uint64 {
	if len(plan.Nodes) == 1 {
		return math.MaxUint64
	}
	slowest := uint64(math.MaxUint64)
	for _, node := range plan.Nodes {
		slowest = min(slowest, input.nodeLinks[node.NodeID])
	}
	return slowest
}

type placementPolicy struct {
	name  string
	place func(placementInput) (ShardPlan, bool)
}

func placementPolicies() []placementPolicy {
	production := func(requireAll bool) func(placementInput) (ShardPlan, bool) {
		return func(input placementInput) (ShardPlan, bool) {
			plan, err := Plan(input.model, input.nodes, Policy{
				Mode: ModeLlamaCPPRPC, SafetyMarginMB: evalSafetyMarginMB, RequireAllNodes: requireAll,
			})
			return plan, err == nil
		}
	}
	minimumBy := func(better func(placementInput, ShardPlan, ShardPlan) bool) func(placementInput) (ShardPlan, bool) {
		return func(input placementInput) (ShardPlan, bool) {
			var best ShardPlan
			found := false
			for _, plan := range input.feasible() {
				if !found || better(input, plan, best) {
					best, found = plan, true
				}
			}
			return best, found
		}
	}
	return []placementPolicy{
		{name: "single-node", place: func(input placementInput) (ShardPlan, bool) {
			for _, node := range input.nodes {
				if plan, err := Plan(input.model, []CandidateNode{node}, Policy{Mode: ModeLlamaCPPRPC, SafetyMarginMB: evalSafetyMarginMB}); err == nil {
					return plan, true
				}
			}
			return ShardPlan{}, false
		}},
		{name: "greedy-largest-free", place: func(input placementInput) (ShardPlan, bool) {
			order := slices.Clone(input.resources)
			sort.SliceStable(order, func(i, j int) bool { return order[i].freeBytes > order[j].freeBytes })
			assignments := make([]int, len(order))
			remaining := input.model.LayerCount
			for i := range order {
				assignments[i] = min(order[i].maxLayers, remaining)
				remaining -= assignments[i]
			}
			if remaining > 0 {
				return ShardPlan{}, false
			}
			plan, err := buildLlamaPlan(input.model, input.weights, input.kv, input.margin, order, assignments, nil)
			return plan, err == nil
		}},
		{name: "best-fit", place: minimumBy(func(input placementInput, plan, best ShardPlan) bool {
			if planDevices(plan) != planDevices(best) {
				return planDevices(plan) < planDevices(best)
			}
			return planSlack(plan) < planSlack(best)
		})},
		{name: "minimum-node (ID baseline)", place: minimumBy(func(_ placementInput, plan, best ShardPlan) bool {
			return len(plan.Nodes) < len(best.Nodes)
		})},
		{name: "minimum-node (production)", place: production(false)},
		{name: "capacity-weighted (require_all_nodes)", place: production(true)},
		{name: "network-aware", place: minimumBy(func(input placementInput, plan, best ShardPlan) bool {
			if len(plan.Nodes) != len(best.Nodes) {
				return len(plan.Nodes) < len(best.Nodes)
			}
			return input.bottleneckLinkMbps(plan) > input.bottleneckLinkMbps(best)
		})},
		{name: "multi-objective (observable)", place: minimumBy(func(input placementInput, plan, best ShardPlan) bool {
			return input.estimate(plan, uniformBandwidth).objective() < input.estimate(best, uniformBandwidth).objective()
		})},
		{name: "oracle (assumed bandwidth)", place: minimumBy(func(input placementInput, plan, best ShardPlan) bool {
			return input.estimate(plan, assumedBandwidth).objective() < input.estimate(best, assumedBandwidth).objective()
		})},
	}
}

func planDevices(plan ShardPlan) int {
	count := 0
	for _, node := range plan.Nodes {
		count += len(node.Devices)
	}
	return count
}

func planSlack(plan ShardPlan) uint64 {
	slack := uint64(0)
	for _, node := range plan.Nodes {
		for _, device := range node.Devices {
			slack += device.FreeMemoryBytes - device.RequiredBytes
		}
	}
	return slack
}

type placementResult struct {
	Fixture               string  `json:"fixture"`
	Model                 string  `json:"model"`
	Policy                string  `json:"policy"`
	Placement             string  `json:"placement"`
	Nodes                 int     `json:"nodes,omitempty"`
	DecodeTokensPerSecond float64 `json:"estimated_decode_tokens_per_second,omitempty"`
	ColdLoadSeconds       float64 `json:"estimated_remote_load_seconds,omitempty"`
	MinimumHeadroomMiB    uint64  `json:"minimum_headroom_mib,omitempty"`
}

func describePlacement(plan ShardPlan) string {
	parts := make([]string, 0, len(plan.Nodes))
	for _, node := range plan.Nodes {
		for _, device := range node.Devices {
			parts = append(parts, fmt.Sprintf("%s %s [%d,%d)", node.NodeID, device.Name, device.StartLayer, device.EndLayer))
		}
	}
	return strings.Join(parts, " + ")
}

func roundTenth(value float64) float64 { return math.Round(value*10) / 10 }

func identicalDevices(nodes []CandidateNode) bool {
	for _, node := range nodes {
		for _, device := range node.Devices {
			if device.Name != nodes[0].Devices[0].Name {
				return false
			}
		}
	}
	return true
}

// TestPlacementPolicyEvaluation records every policy's placement and estimated
// cost, and checks the properties the shard-planner documentation relies on.
// Run with -update-shard-goldens to rewrite the table after a deliberate change.
func TestPlacementPolicyEvaluation(t *testing.T) {
	var results []placementResult
	for _, fixture := range placementFixtures() {
		for _, model := range placementModels() {
			input := newPlacementInput(t, model, fixture.nodes)
			plans := make(map[string]ShardPlan)
			costs := make(map[string]placementCost)
			for _, policy := range placementPolicies() {
				result := placementResult{Fixture: fixture.name, Model: model.Name, Policy: policy.name, Placement: "refused"}
				if plan, ok := policy.place(input); ok {
					cost := input.estimate(plan, assumedBandwidth)
					plans[policy.name], costs[policy.name] = plan, cost
					result.Placement, result.Nodes = describePlacement(plan), len(plan.Nodes)
					result.DecodeTokensPerSecond = roundTenth(1 / cost.tokenSeconds)
					result.ColdLoadSeconds = roundTenth(cost.loadSeconds)
					result.MinimumHeadroomMiB = cost.headroom / mebibyte
				}
				results = append(results, result)
			}

			name := fixture.name + "/" + model.Name
			production, ok := plans["minimum-node (production)"]
			if !ok {
				t.Fatalf("%s: production planner refused a feasible fixture", name)
			}
			if single, ok := plans["single-node"]; ok && describePlacement(single) != describePlacement(production) {
				t.Errorf("%s: production = %s, want the single-node plan %s", name, describePlacement(production), describePlacement(single))
			}
			for policy, plan := range plans {
				if len(plan.Nodes) < len(production.Nodes) {
					t.Errorf("%s: %s uses %d node(s), fewer than production's %d", name, policy, len(plan.Nodes), len(production.Nodes))
				}
			}
			// Spreading layers over every node adds memory, not speed, for a
			// single request stream: on identical devices it is never faster,
			// and it never loads faster. On mixed devices it can decode faster
			// when compute history is missing.
			spread, minimum := costs["capacity-weighted (require_all_nodes)"], costs["minimum-node (production)"]
			if spread.loadSeconds < minimum.loadSeconds ||
				identicalDevices(fixture.nodes) && spread.tokenSeconds < minimum.tokenSeconds {
				t.Errorf("%s: capacity-weighted cost %+v beat production %+v", name, spread, minimum)
			}
			oracle := costs["oracle (assumed bandwidth)"].objective()
			for policy, cost := range costs {
				if cost.objective() < oracle {
					t.Errorf("%s: %s objective %.6f is below the oracle's %.6f", name, policy, cost.objective(), oracle)
				}
			}
		}
	}
	for _, result := range results {
		t.Logf("%-24s %-7s %-38s nodes=%d tok/s=%6.1f load=%6.1fs headroom=%5dMiB %s",
			result.Fixture, result.Model, result.Policy, result.Nodes,
			result.DecodeTokensPerSecond, result.ColdLoadSeconds, result.MinimumHeadroomMiB, result.Placement)
	}
	testutil.AssertJSONGolden(t, filepath.Join("testdata", "golden", "placement-evaluation.json"), results, *updateShardGoldens)
}
