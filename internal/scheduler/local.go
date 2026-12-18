package scheduler

import (
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
)

// LocalTaskNodes returns a copy of nodes in which each node lists only its
// models marked LocalOnly. Task planning, dispatch, and model provisioning
// assign against this view, so task workflows fail closed to models served
// from the cluster's own endpoints. The input slices are not modified.
func LocalTaskNodes(nodes []cluster.NodeStatus) []cluster.NodeStatus {
	local := make([]cluster.NodeStatus, 0, len(nodes))
	for _, node := range nodes {
		models := make([]engine.Model, 0, len(node.Models))
		for _, model := range node.Models {
			if model.LocalOnly {
				models = append(models, model)
			}
		}
		node.Models = models
		local = append(local, node)
	}
	return local
}
