package shard

import (
	"fmt"
	"testing"

	"github.com/maistr0/maistr0/internal/hardware"
)

// minimumNodeSetBenchmarkNodes returns count single-GPU nodes that can each
// hold only a few layers of minimumNodeSetBenchmarkModel.
func minimumNodeSetBenchmarkNodes(mode Mode, count int) []CandidateNode {
	nodes := make([]CandidateNode, 0, count)
	for index := range count {
		id := fmt.Sprintf("node-%02d", index)
		device := gpu("nvidia", "A10", 0, 4096, 4096)
		if mode == ModeVLLMMP {
			nodes = append(nodes, vllmNodeWithDevices(id, []hardware.Device{device}, 10000))
			continue
		}
		nodes = append(nodes, llamaNode(id, id+":50052", device))
	}
	return nodes
}

// BenchmarkPlanMinimumNodeSet measures planning when no single node fits the
// model. "subset" needs roughly half the nodes; "refused" exceeds the whole
// cluster, which is the case automatic provisioning hits on every retry.
func BenchmarkPlanMinimumNodeSet(b *testing.B) {
	for _, mode := range []Mode{ModeLlamaCPPRPC, ModeVLLMMP} {
		for _, count := range []int{8, 16, 20} {
			nodes := minimumNodeSetBenchmarkNodes(mode, count)
			for _, scenario := range []struct {
				name   string
				layers int
			}{
				{"subset", count},
				{"refused", 8 * count},
			} {
				// One GiB of weights per layer against 4 GiB devices.
				model := profileWithWeights(scenario.layers, uint64(scenario.layers)<<30)
				b.Run(fmt.Sprintf("%s/%s/nodes=%d", mode, scenario.name, count), func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						_, _ = Plan(model, nodes, Policy{Mode: mode})
					}
				})
			}
		}
	}
}
