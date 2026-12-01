package shard

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"github.com/maistr0/maistr0/internal/hardware"
)

// exhaustiveMinimumLlamaNodeSet is the original subset enumeration. It is
// exponential in the node count and is kept only as the reference that the
// polynomial selection must match.
func exhaustiveMinimumLlamaNodeSet(nodeIDs []string, byNode map[string][]memoryDevice, layerCount int) ([]string, bool) {
	for size := 2; size <= len(nodeIDs); size++ {
		var found []string
		chosen := make([]string, 0, size)
		var choose func(int, int)
		choose = func(index, remaining int) {
			if found != nil {
				return
			}
			if remaining == 0 {
				var candidate []memoryDevice
				for _, nodeID := range chosen {
					candidate = append(candidate, byNode[nodeID]...)
				}
				if _, fits := proportionalLayerAssignments(candidate, layerCount); fits {
					found = append([]string{}, chosen...)
				}
				return
			}
			for i := index; i <= len(nodeIDs)-remaining; i++ {
				chosen = append(chosen, nodeIDs[i])
				choose(i+1, remaining-1)
				chosen = chosen[:len(chosen)-1]
			}
		}
		choose(0, size)
		if found != nil {
			return found, true
		}
	}
	return nil, false
}

// exhaustiveMinimumVLLMNodeSet is the original subset enumeration for vLLM.
func exhaustiveMinimumVLLMNodeSet(
	nodes []eligibleNode, model ModelProfile, weightsBytes, kvBytes, marginBytes uint64,
) ([]eligibleNode, bool) {
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].node.ID < nodes[j].node.ID })
	var found []eligibleNode
	for size := 2; size <= len(nodes) && size <= model.LayerCount; size++ {
		chosen := make([]eligibleNode, 0, size)
		var choose func(int, int)
		choose = func(index, remaining int) {
			if len(found) > 0 {
				return
			}
			if remaining == 0 {
				fits := homogeneityViolation(chosen) == ""
				for _, candidate := range chosen {
					fits = fits && vllmNodeFitsPipelineShare(candidate, size, model, weightsBytes, kvBytes, marginBytes)
				}
				if fits {
					found = append([]eligibleNode(nil), chosen...)
				}
				return
			}
			for i := index; i <= len(nodes)-remaining; i++ {
				chosen = append(chosen, nodes[i])
				choose(i+1, remaining-1)
				chosen = chosen[:len(chosen)-1]
			}
		}
		choose(0, size)
		if len(found) > 0 {
			return found, true
		}
	}
	return nil, false
}

func TestMinimumLlamaNodeSetMatchesExhaustiveSearch(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	outcomes := make(map[bool]int)
	for trial := range 4000 {
		nodeCount := 1 + random.Intn(9)
		layerCount := 1 + random.Intn(40)
		byNode := make(map[string][]memoryDevice, nodeCount)
		nodeIDs := make([]string, 0, nodeCount)
		for index := range nodeCount {
			id := fmt.Sprintf("node-%d", index)
			nodeIDs = append(nodeIDs, id)
			for device := range 1 + random.Intn(3) {
				maxLayers := random.Intn(12)
				entry := memoryDevice{
					node: CandidateNode{ID: id}, device: hardware.Device{Kind: "gpu", Index: device},
					maxLayers: maxLayers,
				}
				if maxLayers > 0 {
					// A device that holds layers always has free memory.
					entry.freeBytes = uint64(1+random.Intn(8)) << 30
				}
				byNode[id] = append(byNode[id], entry)
			}
		}
		want, wantOK := exhaustiveMinimumLlamaNodeSet(nodeIDs, byNode, layerCount)
		got, gotOK := minimumLlamaNodeSet(nodeIDs, byNode, layerCount)
		outcomes[wantOK]++
		if gotOK != wantOK || !reflect.DeepEqual(got, want) {
			t.Fatalf("trial %d (layers=%d, nodes=%+v): got %v %v, want %v %v",
				trial, layerCount, byNode, got, gotOK, want, wantOK)
		}
	}
	requireBothOutcomes(t, outcomes)
}

func TestMinimumVLLMNodeSetMatchesExhaustiveSearch(t *testing.T) {
	random := rand.New(rand.NewSource(2))
	outcomes := make(map[bool]int)
	names := []string{"A10", "L4"}
	for trial := range 4000 {
		nodeCount := 1 + random.Intn(9)
		model := profileWithWeights(1+random.Intn(12), uint64(4+random.Intn(60))<<30)
		weightsBytes, err := model.EffectiveWeightsSizeBytes()
		if err != nil {
			t.Fatal(err)
		}
		kvBytes, ok := modelKVBytes(model, 2)
		if !ok {
			t.Fatal("KV size overflow")
		}
		nodes := make([]eligibleNode, 0, nodeCount)
		for index := range nodeCount {
			var devices []hardware.Device
			for device := range 1 + random.Intn(2) {
				name := names[random.Intn(len(names))]
				devices = append(devices, gpu("nvidia", name, device, 24576, uint64(2+random.Intn(23))<<10))
			}
			nodes = append(nodes, eligibleNode{
				node: CandidateNode{ID: fmt.Sprintf("node-%d", random.Intn(1000)*10+index)}, devices: devices,
			})
		}
		want, wantOK := exhaustiveMinimumVLLMNodeSet(append([]eligibleNode(nil), nodes...), model, weightsBytes, kvBytes, 1<<30)
		outcomes[wantOK]++
		got, gotOK := minimumVLLMNodeSet(append([]eligibleNode(nil), nodes...), model, weightsBytes, kvBytes, 1<<30)
		if gotOK != wantOK || !reflect.DeepEqual(got, want) {
			t.Fatalf("trial %d (model=%+v nodes=%+v): got %+v %v, want %+v %v",
				trial, model, nodes, got, gotOK, want, wantOK)
		}
	}
	requireBothOutcomes(t, outcomes)
}

// requireBothOutcomes guards against generated inputs that only ever exercise
// one branch of the selection.
func requireBothOutcomes(t *testing.T, outcomes map[bool]int) {
	t.Helper()
	t.Logf("sets found: %d, not found: %d", outcomes[true], outcomes[false])
	if outcomes[true] < 500 || outcomes[false] < 500 {
		t.Fatalf("generated cases are unbalanced: %v", outcomes)
	}
}
