package shardgroup

import (
	"strings"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
)

// SchedulerNodes returns the scheduler's view of nodes once shard groups are
// applied. Models served by a shard group are removed from every node, and
// each ready group is advertised as one local-only model and ready engine on
// its head node, carrying the group's hardware capabilities. Only a healthy
// node whose ID and address both match the head member is enriched.
//
// It rewrites the elements of nodes and returns that slice. Each node's model,
// engine, and capability slices are replaced rather than modified, so slices
// shared with a registry snapshot stay intact. The orchestrator's scheduling
// view and model provisioning both use it, so they agree on which shard
// models are schedulable.
func SchedulerNodes(nodes []cluster.NodeStatus, groups []ShardGroup) []cluster.NodeStatus {
	if len(groups) == 0 {
		return nodes
	}
	names := make(map[string]bool, len(groups))
	for _, group := range groups {
		names[strings.ToLower(group.Model.Name)] = true
	}
	for i := range nodes {
		models := make([]engine.Model, 0, len(nodes[i].Models))
		for _, model := range nodes[i].Models {
			if !names[strings.ToLower(model.Name)] {
				models = append(models, model)
			}
		}
		nodes[i].Models = models
	}
	for _, group := range groups {
		if group.State != ShardGroupReady {
			continue
		}
		groupCapabilities := HardwareCapabilities(group)
		for _, head := range group.Members {
			if head.Role != "head" {
				continue
			}
			for i := range nodes {
				if nodes[i].ID != head.NodeID || nodes[i].Address != head.Address || !nodes[i].Healthy {
					continue
				}
				name := "shard-group:" + group.ID
				weights := group.Model.FileSizeBytes
				if group.Model.WeightsSizeBytes != 0 {
					weights = group.Model.WeightsSizeBytes
				}
				nodes[i].Models = append(nodes[i].Models, engine.Model{
					Name: group.Model.Name, Engine: name, LocalOnly: true, Tags: TextTags(group.Model.Name),
					SizeGB:    float64(weights) / (1 << 30),
					Protocols: []string{"openai"}, ContextLength: group.Model.RequestedContext,
					Quantization: group.Model.Quantization,
				})
				nodes[i].Engines = append(append([]engine.Status(nil), nodes[i].Engines...), engine.Status{Name: name, Ready: true, Protocols: []string{"openai"}})
				derived := cluster.NodeStatus{Models: []engine.Model{nodes[i].Models[len(nodes[i].Models)-1]}}.EffectiveCapabilities()
				capabilities := append([]string(nil), nodes[i].EffectiveCapabilities()...)
				for _, capability := range append(derived, groupCapabilities...) {
					if !containsCapability(capabilities, capability) {
						capabilities = append(capabilities, capability)
					}
				}
				nodes[i].Capabilities = capabilities
			}

		}
	}
	return nodes
}

// HardwareCapabilities returns the scheduling capabilities that group's
// planned devices provide: "gpu" or "npu" for each accelerator kind present,
// plus "fast" when there is any accelerator. Device kinds match case-insensitively.
func HardwareCapabilities(group ShardGroup) []string {
	var capabilities []string
	for _, node := range group.Plan.Nodes {
		for _, device := range node.Devices {
			switch strings.ToLower(device.Kind) {
			case "gpu":
				capabilities = appendUniqueString(capabilities, "gpu")
				capabilities = appendUniqueString(capabilities, "fast")
			case "npu":
				capabilities = appendUniqueString(capabilities, "npu")
				capabilities = appendUniqueString(capabilities, "fast")
			}
		}
	}
	return capabilities
}

// TextTags returns the scheduler tags advertised for a sharded text model
// named name. Every sharded model gets the general text tags; names that
// contain "qwen", "coder", or "phi4" (case-insensitively) also get "code"
// and "math".
func TextTags(name string) []string {
	tags := []string{"general", "sharded", "creative", "summarize", "translate"}
	lower := strings.ToLower(name)
	if strings.Contains(lower, "qwen") || strings.Contains(lower, "coder") || strings.Contains(lower, "phi4") {
		tags = append(tags, "code", "math")
	}
	return tags
}

func containsCapability(capabilities []string, target string) bool {
	for _, capability := range capabilities {
		if strings.EqualFold(capability, target) {
			return true
		}
	}
	return false
}
