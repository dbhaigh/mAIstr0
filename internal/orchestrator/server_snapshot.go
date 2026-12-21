package orchestrator

import (
	"context"
	"encoding/json"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/router"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/agent"
	"github.com/maistr0/maistr0/internal/background"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/hub"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/pipeline"
	"github.com/maistr0/maistr0/internal/taskmgr"
	"github.com/maistr0/maistr0/internal/version"
)

func (s *Server) healthSweepLoop(ctx context.Context) {
	background.RunEvery(ctx, 5*time.Second, func(ctx context.Context) {
		current := s.WriteFence()
		if !current() {
			return
		}
		cutoff := time.Now().Add(-30 * time.Second)
		for _, node := range s.registry.All() {
			if node.Healthy && node.LastSeen.Before(cutoff) && current() {
				s.registry.MarkUnhealthyBefore(node.ID, cutoff)
				logging.Errorf("orchestrator", "orchestrator: node %s is offline after missing heartbeats", node.ID)
			}
		}
		if s.shards != nil && current() {
			if err := s.shards.CheckHealth(httpx.WithWriteFence(ctx, current)); err != nil {
				logging.Errorf("orchestrator", "orchestrator: shard group health check failed: %v", err)
			}

		}
		s.publishSnapshot()
	})
}

// shardReconcileLoop repairs and evicts managed shard deployments. It is
// separate from the health sweep because a repair can take as long as a model
// load and must not delay offline detection or snapshots.
func (s *Server) shardReconcileLoop(ctx context.Context) {
	background.RunEvery(ctx, 5*time.Second, func(ctx context.Context) {
		current := s.WriteFence()
		if !current() {
			return
		}
		if err := s.shardIntents.Sweep(httpx.WithWriteFence(ctx, current)); err != nil && ctx.Err() == nil {
			logging.Errorf("orchestrator", "orchestrator: shard intent reconciliation failed: %v", err)
		}
	})
}

// clusterSnapshot is the payload pushed over /api/events; the GUI applies
// it directly instead of polling the individual REST endpoints.
type clusterSnapshot struct {
	Nodes                 []cluster.NodeStatus     `json:"nodes"`
	Tasks                 []*taskmgr.Task          `json:"tasks"`
	Discovery             []discovery.Peer         `json:"discovery"`
	BuildVersion          string                   `json:"build_version"`
	LeaderID              string                   `json:"leader_id,omitempty"`
	MemberCount           int                      `json:"member_count"`
	AgentStats            *agent.AgentStats        `json:"agent_stats,omitempty"`
	Memory                *memory.Insights         `json:"memory,omitempty"`
	Dispatch              *dispatchSnapshot        `json:"dispatch"`
	ClusterHealth         ClusterHealth            `json:"cluster_health"`
	RouterEvents          []router.Event           `json:"router_events,omitempty"`
	RouterCircuitBreakers []router.BreakerSnapshot `json:"router_circuit_breakers,omitempty"`
	ModelInventory        []dashboardModelEntry    `json:"model_inventory"`
	PipelinePlans         []dashboardPipelinePlan  `json:"pipeline_plans"`
}

type dashboardModelEntry struct {
	ModelID string   `json:"model_id"`
	Kind    string   `json:"kind"`
	Nodes   []string `json:"nodes,omitempty"`
}

type dashboardPipelinePlan struct {
	ModelID string                   `json:"model_id"`
	Status  string                   `json:"status"`
	Plan    *config.PipelinePlan     `json:"plan,omitempty"`
	Stages  []dashboardPipelineStage `json:"stages"`
}

type dashboardPipelineStage struct {
	Stage                int      `json:"stage"`
	NodeID               string   `json:"node_id"`
	StartLayer           int      `json:"start_layer"`
	EndLayer             int      `json:"end_layer"`
	Engine               string   `json:"engine"`
	Status               string   `json:"status"`
	Active               int      `json:"active"`
	Capacity             int      `json:"capacity,omitempty"`
	UtilizationPercent   *float64 `json:"utilization_percent,omitempty"`
	ActivationTransferMS *float64 `json:"activation_transfer_ms,omitempty"`
	ActivationBytes      int      `json:"activation_bytes,omitempty"`
}

func (s *Server) snapshot() clusterSnapshot {
	nodes := s.registry.All()
	activeNodes := 0
	leaderID := ""
	for _, node := range nodes {
		if node.Healthy {
			activeNodes++
		}
		if node.Leader && leaderID == "" {
			leaderID = node.ID
		}
	}
	dispatch := s.dispatcher.snapshot()
	snapshot := clusterSnapshot{
		Nodes:                 nodes,
		Tasks:                 s.tasks.Recent(50),
		Discovery:             s.electionPort().DiscoverySnapshot(),
		BuildVersion:          version.String(),
		LeaderID:              leaderID,
		MemberCount:           activeNodes,
		Dispatch:              dispatch,
		ClusterHealth:         s.clusterHealthFor(nodes, dispatch),
		RouterEvents:          s.routerPort().Events(),
		RouterCircuitBreakers: s.routerPort().BreakerSnapshots(nodes),
		ModelInventory:        s.dashboardModelInventory(nodes),
		PipelinePlans:         s.dashboardPipelinePlans(nodes),
	}
	if s.harness != nil {
		stats := s.agentStats()
		snapshot.AgentStats = &stats
	}
	if s.mem != nil {
		insights := s.mem.Insights()
		snapshot.Memory = &insights
	}
	return snapshot
}

func (s *Server) dashboardModelInventory(nodes []cluster.NodeStatus) []dashboardModelEntry {
	shardedSources := make(map[string]struct{}, len(s.shardedModels))
	shardedLogicalIDs := make(map[string]struct{}, len(s.shardedModels))
	entries := make(map[string]dashboardModelEntry)
	for logicalID, model := range s.shardedModels {
		key := strings.ToLower(logicalID)
		shardedLogicalIDs[key] = struct{}{}
		shardedSources[strings.ToLower(model.SourceModelID)] = struct{}{}
		entries[key] = dashboardModelEntry{ModelID: logicalID, Kind: "sharded"}
	}

	wholeNodes := make(map[string]map[string]struct{})
	wholeNames := make(map[string]string)
	for _, node := range nodes {
		for _, model := range node.Models {
			modelID := strings.TrimSpace(model.Name)
			key := strings.ToLower(modelID)
			if key == "" {
				continue
			}
			if _, isLogicalShardedModel := shardedLogicalIDs[key]; isLogicalShardedModel {
				continue
			}
			if _, isShardedSource := shardedSources[key]; isShardedSource {
				continue
			}
			if wholeNodes[key] == nil {
				wholeNodes[key] = make(map[string]struct{})
				wholeNames[key] = modelID
			}
			wholeNodes[key][node.ID] = struct{}{}
		}
	}
	for key, nodeIDs := range wholeNodes {
		nodes := make([]string, 0, len(nodeIDs))
		for nodeID := range nodeIDs {
			nodes = append(nodes, nodeID)
		}
		sort.Strings(nodes)
		entries[key] = dashboardModelEntry{ModelID: wholeNames[key], Kind: "whole", Nodes: nodes}
	}

	inventory := make([]dashboardModelEntry, 0, len(entries))
	for _, entry := range entries {
		inventory = append(inventory, entry)
	}
	sort.Slice(inventory, func(i, j int) bool {
		if inventory[i].ModelID != inventory[j].ModelID {
			return strings.ToLower(inventory[i].ModelID) < strings.ToLower(inventory[j].ModelID)
		}
		return inventory[i].Kind < inventory[j].Kind
	})
	return inventory
}

func (s *Server) dashboardPipelinePlans(nodes []cluster.NodeStatus) []dashboardPipelinePlan {
	if len(s.shardedModels) == 0 {
		return []dashboardPipelinePlan{}
	}

	byNode := make(map[string]cluster.NodeStatus, len(nodes))
	for _, node := range nodes {
		byNode[node.ID] = node
	}
	logicalIDs := make([]string, 0, len(s.shardedModels))
	for logicalID := range s.shardedModels {
		logicalIDs = append(logicalIDs, logicalID)
	}
	sort.Strings(logicalIDs)

	pipelines := make([]dashboardPipelinePlan, 0, len(logicalIDs))
	for _, logicalID := range logicalIDs {
		entry := dashboardPipelinePlan{
			ModelID: logicalID,
			Status:  "not_placed",
			Stages:  []dashboardPipelineStage{},
		}
		plan, exists := s.pipeline.Plan(logicalID)
		if !exists {
			pipelines = append(pipelines, entry)
			continue
		}
		planCopy := plan
		entry.Plan = &planCopy
		entry.Status = "ready"
		for i, spec := range plan.Stages {
			stage := dashboardPipelineStage{
				Stage: i, NodeID: spec.NodeID, StartLayer: spec.StartLayer,
				EndLayer: spec.EndLayer, Engine: spec.Engine, Status: "unavailable",
			}
			node, found := byNode[spec.NodeID]
			if !found || !node.Healthy {
				stage.Status = "offline"
			} else if node.MaxLayersItCanHost >= spec.EndLayer-spec.StartLayer &&
				pipeline.NodeSupportsShardedModel(node, plan.Model) &&
				pipeline.NodeHasReadyStageEngine(node, spec.Engine, plan.Model.SourceModelID, spec.EndLayer-spec.StartLayer) {
				stage.Status = "ready"
			}
			if stage.Status != "ready" {
				entry.Status = "degraded"
			}
			if found {
				stage.Capacity = node.MaxConcurrentTasks
				if stage.Capacity > 0 {
					utilization := float64(stage.Active) / float64(stage.Capacity) * 100
					stage.UtilizationPercent = &utilization
				}
			}
			metric := s.pipeline.StageMetric(pipeline.StageMetricKey{
				LogicalID: logicalID, StageIndex: i, NodeID: spec.NodeID,
				StartLayer: spec.StartLayer, EndLayer: spec.EndLayer,
			})
			stage.Active = metric.Active
			if stage.Capacity > 0 {
				utilization := float64(stage.Active) / float64(stage.Capacity) * 100
				stage.UtilizationPercent = &utilization
			}
			if metric.HasActivation {
				latency := float64(metric.ActivationLatency) / float64(time.Millisecond)
				stage.ActivationTransferMS = &latency
				stage.ActivationBytes = metric.ActivationBytes
			}
			entry.Stages = append(entry.Stages, stage)
		}
		pipelines = append(pipelines, entry)
	}
	return pipelines
}

func (s *Server) publishSnapshot() {
	if !s.events.HasSubscribers() {
		return
	}
	s.snapshotPublisher().Request()
}

func (s *Server) snapshotPublisher() *hub.Publisher {
	s.publisherOnce.Do(func() {
		s.publisher = hub.NewPublisher(s.events, func(context.Context) ([]byte, error) {
			return json.Marshal(s.snapshot())
		})
		s.background.Go(s.publisher.Run)
	})
	return s.publisher
}

func (s *Server) serveEvents(w http.ResponseWriter, r *http.Request) {
	s.snapshotPublisher()
	s.events.ServeHTTP(w, r)
}

func (s *Server) leaderLogLoop(ctx context.Context) {
	background.RunEvery(ctx, time.Second, func(context.Context) {
		leader, _ := s.registry.Leader()
		s.electionPort().RecordLeader(leader.ID)
	})
}
