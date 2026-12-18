package provisioning

import (
	"testing"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/scheduler"
)

func TestModelCandidatesRespectNodeMemoryAndSubtaskCapabilities(t *testing.T) {
	node := cluster.NodeStatus{
		ID: "worker", Address: "http://worker", Healthy: true,
		Hardware: hardware.Info{TotalRAMMB: 4 * 1024, MemoryStatsAvailable: true, MemoryUsage: 10},
		Engines:  []engine.Status{{Name: "ollama", Ready: true, LocalOnly: true}},
	}
	subtask := scheduler.Subtask{
		ID: "code", TaskType: "code", RequiredCapabilities: []string{"coder"},
	}

	candidates := modelCandidates(subtask, []cluster.NodeStatus{node})
	if len(candidates) == 0 {
		t.Fatal("expected at least one fitting code model")
	}
	for _, candidate := range candidates {
		if candidate.model.SizeGB*modelMemoryReserve*1024 > 4*1024*0.9 {
			t.Errorf("candidate %q exceeds available memory", candidate.model.Name)
		}
		candidateNode := node
		candidateNode.Models = []engine.Model{candidate.model}
		if _, err := scheduler.Assign([]scheduler.Subtask{subtask}, []cluster.NodeStatus{candidateNode}); err != nil {
			t.Errorf("candidate %q is not compatible with the requested task: %v", candidate.model.Name, err)
		}
	}

	node.Hardware.TotalRAMMB = 512
	if got := modelCandidates(subtask, []cluster.NodeStatus{node}); len(got) != 0 {
		t.Fatalf("models were offered to an undersized node: %+v", got)
	}
}

func TestModelCandidatesTreatTextRolesAsAdvisory(t *testing.T) {
	node := cluster.NodeStatus{
		ID: "worker", Address: "http://worker", Healthy: true,
		Hardware: hardware.Info{TotalRAMMB: 4 * 1024},
		Engines:  []engine.Status{{Name: "ollama", Ready: true, LocalOnly: true}},
	}
	for _, capability := range []string{"researcher", "translator", "editor"} {
		t.Run(capability, func(t *testing.T) {
			candidates := modelCandidates(scheduler.Subtask{
				ID: "text", TaskType: "general", RequiredCapabilities: []string{capability},
			}, []cluster.NodeStatus{node})
			if len(candidates) == 0 {
				t.Fatalf("no general Ollama model considered for advisory %q capability", capability)
			}
			for _, candidate := range candidates {
				if candidate.model.Engine != "ollama" {
					t.Errorf("candidate engine = %q, want ollama", candidate.model.Engine)
				}
			}
		})
	}
}

func TestModelCandidatesIgnoreRemoteOllamaEndpoints(t *testing.T) {
	node := cluster.NodeStatus{
		ID: "remote-worker", Address: "https://api.example", Healthy: true,
		Hardware: hardware.Info{TotalRAMMB: 4 * 1024, MemoryStatsAvailable: true, MemoryUsage: 10},
		Engines:  []engine.Status{{Name: "ollama", Ready: true}},
	}
	if candidates := modelCandidates(scheduler.Subtask{
		ID: "code", TaskType: "code", RequiredCapabilities: []string{"coder"},
	}, []cluster.NodeStatus{node}); len(candidates) != 0 {
		t.Fatalf("remote Ollama endpoint was offered for download: %+v", candidates)
	}
}

func TestEstimatedModelSizeUsesParameterCount(t *testing.T) {
	size, ok := estimatedModelSizeGB("qwen3:30b-a3b")
	if !ok || size < 19.7 || size > 19.9 {
		t.Fatalf("estimated size = %.2f GB, ok=%v; want about 19.8 GB", size, ok)
	}
	if _, ok := estimatedModelSizeGB("unknown-model"); ok {
		t.Fatal("unknown model size was treated as assessable")
	}
	if size, ok := estimatedModelSizeGB("phi4-mini"); !ok || size != 2.8 {
		t.Fatalf("phi4-mini estimated size = %.1f GB, ok=%v", size, ok)
	}
}
