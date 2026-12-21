// Package evaluation compares ranking policies using synthetic data only.
// It is not used by production routing.
package evaluation

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/scheduler/score"
)

type Policy string

const (
	RoundRobin       Policy = "round_robin"
	Random           Policy = "random"
	LeastConnections Policy = "least_connections"
	LeastLoad        Policy = "least_loaded"
	Capability       Policy = "capability_aware"
	Latency          Policy = "latency_aware"
	Residency        Policy = "residency_aware"
	Existing         Policy = "existing_scorer"
	Adaptive         Policy = "adaptive_scorer"
)

func Policies() []Policy {
	return []Policy{RoundRobin, Random, LeastConnections, LeastLoad, Capability, Latency, Residency, Existing, Adaptive}
}

type Selection struct {
	Node     int
	Examined int
	Eligible int
}

type selector struct {
	policy       Policy
	cursor       int
	capabilities [][]string
	config       score.ScoringConfig
	random       *rand.Rand
	resident     []string
	history      memory.Store
	costs        map[serviceKey]serviceCost
}

type serviceKey struct {
	node, model, task string
}

type serviceCost struct {
	ewmaUS float64
	count  int
	at     time.Time
}

func newSelector(policy Policy, nodes []cluster.NodeStatus, seed int64) (*selector, error) {
	s := &selector{policy: policy, config: score.DefaultScoringConfig(), resident: make([]string, len(nodes))}
	switch policy {
	case RoundRobin, LeastConnections, LeastLoad, Capability, Residency, Existing:
	case Random:
		s.random = rand.New(rand.NewPCG(uint64(seed), 1))
	case Adaptive:
		s.history = memory.NewInMemoryStore()
	case Latency:
		s.costs = make(map[serviceKey]serviceCost)
	default:
		return nil, fmt.Errorf("unknown evaluation policy %q", policy)
	}
	for _, node := range nodes {
		s.capabilities = append(s.capabilities, node.EffectiveCapabilities())
	}
	return s, nil
}

// Only finished executions provide observations. Queue time, future output
// length and the trace's underlying service rates are not selector inputs.
func (s *selector) observe(key serviceKey, success bool, elapsedUS int64, now time.Time) error {
	if s.history != nil {
		_, err := s.history.Record(memory.Experience{
			NodeID: key.node, Model: key.model, TaskType: key.task, Success: success,
			DurationMs: elapsedUS / 1000, CreatedAt: now,
		})
		return err
	}
	if s.costs != nil && success {
		cost := s.costs[key]
		if cost.count == 0 || now.Sub(cost.at) > 30*time.Second {
			cost = serviceCost{ewmaUS: float64(elapsedUS)}
		} else {
			cost.ewmaUS += (float64(elapsedUS) - cost.ewmaUS) / 4
		}
		cost.count++
		cost.at = now
		s.costs[key] = cost
	}
	return nil
}

// All policies use production model/capability/resource eligibility and model
// preparation. Full nodes may be planned, but the simulator must queue them.
func (s *selector) choose(nodes []cluster.NodeStatus, task score.Subtask, excluded []bool, now time.Time) Selection {
	result := Selection{Node: -1}
	if s.policy == RoundRobin {
		for offset := range len(nodes) {
			i := (s.cursor + offset) % len(nodes)
			result.Examined++
			if len(excluded) > 0 && excluded[i] {
				continue
			}
			if _, ok := score.PrepareWithCapabilitiesForScoring(nodes[i], task, s.capabilities[i]); ok {
				result.Node, result.Eligible = i, 1
				s.cursor = (i + 1) % len(nodes)
				return result
			}
		}
		return result
	}
	best := math.Inf(-1)
	for i := range nodes {
		result.Examined++
		if len(excluded) > 0 && excluded[i] {
			continue
		}
		node := nodes[i]
		candidate, ok := score.PrepareWithCapabilitiesForScoring(node, task, s.capabilities[i])
		if !ok {
			continue
		}
		result.Eligible++
		load := node.ActiveTasks + node.QueuedTasks
		var value float64
		switch s.policy {
		case Random:
			// Reservoir sampling over eligible nodes, without an index slice.
			if s.random.IntN(result.Eligible) == 0 {
				result.Node = i
			}
			continue
		case LeastConnections:
			value = -float64(node.ActiveTasks)
		case LeastLoad:
			value = -float64(load) / float64(max(1, node.MaxConcurrentTasks))
		case Latency:
			cost := s.costs[serviceKey{node.ID, candidate.Model(), task.TaskType}]
			estimate := 1e6
			if cost.count >= 2 && now.Sub(cost.at) <= 30*time.Second {
				estimate += (cost.ewmaUS - estimate) * float64(cost.count) / float64(cost.count+5)
			}
			value = -estimate * (1 + float64(load)/float64(node.MaxConcurrentTasks))
		case Residency:
			value = -float64(load) / float64(max(1, node.MaxConcurrentTasks))
			if s.resident[i] == candidate.Model() {
				value += 0.5
			}
		case Capability:
			value = node.Hardware.Score*s.config.HardwareWeight +
				float64(len(task.RequiredCapabilities))*s.config.RequiredCapMatchBonus
			if node.Hardware.HasGPU {
				value += s.config.GPUCompatibilityBonus
			}
			for _, preferred := range task.PreferredCapabilities {
				for _, capability := range s.capabilities[i] {
					if strings.EqualFold(strings.TrimSpace(preferred), capability) {
						value += s.config.PreferredCapMatchBonus
						break
					}
				}
			}
		case Existing, Adaptive:
			var experience score.Experience
			if s.history != nil {
				experience.LearnedBias = s.history.LearnedBias(node.ID, candidate.Model(), task.TaskType)
			}
			value = score.ScorePreparedValue(node, task, candidate, load, 0, experience, s.config, now)
		}
		// Strict improvement preserves the production input-order tie break.
		if value > best {
			best, result.Node = value, i
		}
	}
	return result
}
