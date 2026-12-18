// Package provisioning makes models schedulable for tasks and named model
// requests. It loads GGUF weights already on idle nodes, downloads curated
// GGUF or Ollama models for task demand, and deploys vLLM models from node
// caches when enabled. Named requests never download.
//
// Concurrency: mu guards inFlight, which deduplicates concurrent Ollama pulls
// of one model on one node; it is never held across node requests. ggufGate
// is a one-slot semaphore that serializes managed GGUF and vLLM acquisition
// across node requests, because both claim the same idle nodes; waiting for
// it honors context cancellation. The shard manager, reconciler, and vLLM
// setting are configured with the setters before the provisioner is shared
// and are not synchronized. The provisioner starts no goroutines.
package provisioning

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shardgroup"
)

const modelMemoryReserve = 1.2

var modelParameterCount = regexp.MustCompile(`(?i)(?:^|[^0-9.])(\d+(?:\.\d+)?)b(?:$|[^a-z])`)

// Client is the node API the provisioner needs. Managed GGUF acquisition also
// requires a client with ManagedJSON, and vLLM deployment one with
// ManagedModelProfile; without them those paths report that they are
// unavailable.
type Client interface {
	// DoModelPull sends a long-running model-pull request to a node.
	//
	// Parameters: request (*http.Request) is the model download or installation
	// request.
	// Returns: the response, or an error if the request fails.
	//
	// References: [request paths](../../docs/architecture.md#request-paths).
	DoModelPull(*http.Request) (*http.Response, error)
	// NodeStatus fetches the current status of the node at address.
	NodeStatus(ctx context.Context, address string) (cluster.NodeStatus, error)
}

type modelPullAttempt struct {
	done chan struct{}
	err  error
}

// Provisioner acquires models for task requirements and named model requests.
type Provisioner struct {
	shards *shardgroup.ShardManager
	// reconciler, when set, deduplicates and backs off task-driven demand and
	// tracks the deployments that demand creates.
	reconciler *shardgroup.ShardReconciler
	// vllmOnDemand enables first-time vLLM deployment for named requests. It
	// is set once from configuration before the server runs.
	vllmOnDemand bool
	// ggufGate serializes managed GGUF acquisition: concurrent attempts would
	// otherwise configure heads and workers on the same idle nodes.
	ggufGate chan struct{}
	registry *cluster.Registry
	client   Client

	mu       sync.Mutex
	inFlight map[string]*modelPullAttempt
}

// New returns a provisioner that reads nodes from registry, records refreshed
// node status there after a pull, and reaches nodes through client. Until
// SetShards is called it can only pull Ollama models.
func New(registry *cluster.Registry, client Client) *Provisioner {
	return &Provisioner{
		registry: registry,
		client:   client,
		inFlight: make(map[string]*modelPullAttempt),
		ggufGate: make(chan struct{}, 1),
	}
}

// SetShards enables managed GGUF and vLLM deployment through manager.
func (p *Provisioner) SetShards(manager *shardgroup.ShardManager) {
	p.shards = manager
}

// SetReconciler routes task-driven demand through reconciler, which
// deduplicates and backs off requests and tracks the deployments they create.
func (p *Provisioner) SetReconciler(reconciler *shardgroup.ShardReconciler) {
	p.reconciler = reconciler
}

// SetVLLMOnDemand enables or disables first-time vLLM deployment for named
// model requests.
func (p *Provisioner) SetVLLMOnDemand(enabled bool) {
	p.vllmOnDemand = enabled
}

// VLLMOnDemand reports whether first-time vLLM deployment is enabled.
func (p *Provisioner) VLLMOnDemand() bool {
	return p.vllmOnDemand
}

// Provision makes each subtask's requirement schedulable, in order, and stops
// at the first error. With a reconciler set, demand goes through it.
func (p *Provisioner) Provision(ctx context.Context, subtasks []scheduler.Subtask) error {
	for _, subtask := range subtasks {
		if p.reconciler != nil {
			if err := p.reconciler.EnsureRequirement(ctx, subtask); err != nil {
				return err
			}
			continue
		}
		if _, err := p.ProvisionRequirement(ctx, subtask); err != nil {
			return err
		}
	}
	return nil
}

// ProvisionRequirement makes some model that satisfies subtask schedulable.
// It prefers models already on disk, then curated downloads, and returns the
// managed shard group it created, if any.
func (p *Provisioner) ProvisionRequirement(ctx context.Context, subtask scheduler.Subtask) (shardgroup.ShardGroup, error) {
	nodes := p.provisioningNodes()
	if _, err := scheduler.Assign([]scheduler.Subtask{subtask}, nodes); err == nil {
		return shardgroup.ShardGroup{}, nil
	}
	var ggufErr error
	if p.shards != nil {
		var created shardgroup.ShardGroup
		created, ggufErr = p.provisionGGUF(ctx, subtask, ggufProvisionOptions{})
		if ggufErr == nil {
			return created, nil
		}
		if ctx.Err() != nil {
			return created, ctx.Err()
		}
	}

	candidates := modelCandidates(subtask, nodes)
	if len(candidates) == 0 {
		return shardgroup.ShardGroup{}, fmt.Errorf("no compatible local or recommended model fits subtask %s (required capabilities: %v); GGUF recovery: %v; no curated Ollama model fits the reported node capabilities", subtask.ID, subtask.RequiredCapabilities, ggufErr)
	}

	triedNodes := make(map[string]bool)
	var pullErrors []string
	for _, candidate := range candidates {
		if triedNodes[candidate.node.ID] {
			continue
		}
		triedNodes[candidate.node.ID] = true
		if err := p.pull(ctx, candidate.node, candidate.model); err != nil {
			pullErrors = append(pullErrors, fmt.Sprintf("%s on %s: %v", candidate.model.Name, candidate.node.ID, err))
			continue
		}
		return shardgroup.ShardGroup{}, nil
	}
	return shardgroup.ShardGroup{}, fmt.Errorf("could not provision a model for subtask %s: %s", subtask.ID, strings.Join(pullErrors, "; "))
}

// ProvisionLocalModel deploys the named model from weights already present on
// an idle node: a local GGUF first, then, when enabled, a model that idle
// nodes' managed vLLM engines report in their cache. It never downloads: a
// request that merely names a model must not start a multi-gigabyte transfer.
// shardgroup.ErrModelNotDeployable reports that no idle node holds the model.
func (p *Provisioner) ProvisionLocalModel(ctx context.Context, model string) (shardgroup.ShardGroup, error) {
	if p.shards == nil {
		return shardgroup.ShardGroup{}, shardgroup.ErrModelNotDeployable
	}
	subtask := scheduler.Subtask{ID: "model-demand", TaskType: "general", PreferredModel: model}
	group, err := p.provisionGGUF(ctx, subtask, ggufProvisionOptions{exactModel: model})
	if !errors.Is(err, shardgroup.ErrModelNotDeployable) {
		return group, err
	}
	vllmGroup, vllmErr := p.ProvisionLocalVLLM(ctx, model)
	if errors.Is(vllmErr, shardgroup.ErrModelNotDeployable) {
		return group, err
	}
	return vllmGroup, vllmErr
}

type modelCandidate struct {
	node  cluster.NodeStatus
	model engine.Model
	score float64
}

func modelCandidates(subtask scheduler.Subtask, nodes []cluster.NodeStatus) []modelCandidate {
	var candidates []modelCandidate
	catalog := engine.ModelCatalog("ollama", "")
	for _, node := range nodes {
		if !node.Healthy || !localEngineReady(node, "ollama") {
			continue
		}
		for _, catalogModel := range catalog {
			sizeGB, ok := estimatedModelSizeGB(catalogModel.Name)
			if !ok || !nodeCanFitModel(node, sizeGB) || nodeHasModel(node, catalogModel.Name) {
				continue
			}
			model := engine.Model{
				Name: catalogModel.Name, Engine: catalogModel.Engine, LocalOnly: true,
				Tags: append([]string(nil), catalogModel.Tags...), SizeGB: sizeGB,
			}
			candidateNode := node
			candidateNode.Models = []engine.Model{model}
			assignments, err := scheduler.Assign([]scheduler.Subtask{subtask}, []cluster.NodeStatus{candidateNode})
			if err != nil || len(assignments) != 1 {
				continue
			}
			candidates = append(candidates, modelCandidate{
				node: node, model: model, score: assignments[0].Score,
			})
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].score != candidates[j].score {
			return candidates[i].score > candidates[j].score
		}
		if candidates[i].model.SizeGB != candidates[j].model.SizeGB {
			return candidates[i].model.SizeGB < candidates[j].model.SizeGB
		}
		if candidates[i].node.ID != candidates[j].node.ID {
			return candidates[i].node.ID < candidates[j].node.ID
		}
		return candidates[i].model.Name < candidates[j].model.Name
	})
	return candidates
}

func localEngineReady(node cluster.NodeStatus, name string) bool {
	for _, status := range node.Engines {
		if strings.EqualFold(status.Name, name) {
			return status.Ready && status.LocalOnly
		}
	}
	return false
}

func estimatedModelSizeGB(name string) (float64, bool) {
	if strings.EqualFold(name, "phi4-mini") {
		return 2.8, true
	}
	match := modelParameterCount.FindStringSubmatch(name)
	if len(match) != 2 {
		return 0, false
	}
	parameters, err := strconv.ParseFloat(match[1], 64)
	if err != nil || parameters <= 0 {
		return 0, false
	}
	return parameters*0.65 + 0.3, true
}

func nodeCanFitModel(node cluster.NodeStatus, sizeGB float64) bool {
	if sizeGB <= 0 {
		return false
	}
	now := time.Now()
	telemetryFresh := !node.TelemetryAt.IsZero() &&
		!node.TelemetryAt.After(now) &&
		now.Sub(node.TelemetryAt) <= 30*time.Second
	if node.Hardware.HasGPU && telemetryFresh &&
		float64(node.Hardware.GPUMemoryFreeMB) >= sizeGB*1024*modelMemoryReserve {
		return true
	}

	// Fall back to host CPU memory when fresh GPU memory stats are unavailable or insufficient.
	totalRAM := node.Hardware.TotalRAMMB
	if totalRAM == 0 {
		return false
	}
	availableRAM := float64(totalRAM) * 0.7
	if telemetryFresh && node.Hardware.MemoryStatsAvailable && node.Hardware.MemoryUsage >= 0 && node.Hardware.MemoryUsage <= 100 {
		availableRAM = float64(totalRAM) * float64(100-node.Hardware.MemoryUsage) / 100
	}
	return availableRAM >= sizeGB*1024*modelMemoryReserve
}

func nodeHasModel(node cluster.NodeStatus, name string) bool {
	for _, model := range node.Models {
		if strings.EqualFold(model.Engine, "ollama") && strings.EqualFold(model.Name, name) {
			return true
		}
	}
	return false
}

func (p *Provisioner) pull(ctx context.Context, node cluster.NodeStatus, model engine.Model) error {
	key := node.ID + "\x00" + model.Name
	p.mu.Lock()
	if attempt, ok := p.inFlight[key]; ok {
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-attempt.done:
			return attempt.err
		}
	}
	attempt := &modelPullAttempt{done: make(chan struct{})}
	p.inFlight[key] = attempt
	p.mu.Unlock()

	err := p.pullAndRefresh(ctx, node, model)

	p.mu.Lock()
	attempt.err = err
	delete(p.inFlight, key)
	close(attempt.done)
	p.mu.Unlock()
	return err
}

func (p *Provisioner) pullAndRefresh(ctx context.Context, node cluster.NodeStatus, model engine.Model) error {
	logging.Infof("orchestrator", "orchestrator: auto-pulling model %s on node %s", model.Name, node.ID)
	body, err := json.Marshal(map[string]string{"model": model.Name, "engine": model.Engine})
	if err != nil {
		return fmt.Errorf("encode model pull request: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, node.Address+"/models/pull", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create model pull request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := p.client.DoModelPull(request)
	if err != nil {
		if response != nil {
			_ = response.Body.Close()
		}
		return fmt.Errorf("request model pull: %w", err)
	}
	if response == nil {
		return errors.New("model pull returned no response")
	}
	defer closeutil.Discard(response.Body)
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		detail, readErr := io.ReadAll(io.LimitReader(response.Body, 4096))
		if readErr != nil {
			return fmt.Errorf("model pull returned %s and its error body could not be read: %w", response.Status, readErr)
		}
		return fmt.Errorf("model pull returned %s: %s", response.Status, strings.TrimSpace(string(detail)))
	}

	status, err := p.client.NodeStatus(ctx, node.Address)
	if err != nil {
		return fmt.Errorf("refresh node inventory after pulling %s: %w", model.Name, err)
	}
	if status.ID != node.ID {
		return fmt.Errorf("refreshed node identity %q does not match target %q", status.ID, node.ID)
	}
	if !nodeHasModel(status, model.Name) {
		return fmt.Errorf("node %s completed the pull but did not report model %s as available", node.ID, model.Name)
	}
	p.registry.Upsert(status)
	return nil
}
