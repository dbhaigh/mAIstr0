package integration

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/orchestrator"
	"github.com/maistr0/maistr0/internal/shard"
)

// With 3 GiB free per node and the 2 GiB safety margin, this model's KV cache
// (1.5 GiB at its declared context) needs both fixture nodes.
const onDemandVLLMConfig = `{
  "model_type": "llama",
  "num_hidden_layers": 8,
  "hidden_size": 128,
  "num_attention_heads": 2,
  "num_key_value_heads": 2,
  "head_dim": 64,
  "vocab_size": 1024,
  "max_position_embeddings": 393216,
  "torch_dtype": "float16"
}`

// A request that names a model no group serves deploys it across the nodes
// whose managed vLLM engines report it, using real supervisors and fake vLLM
// processes. Nothing is created by an operator and nothing is downloaded.
func TestOnDemandVLLMDeploymentFromNodeReports(t *testing.T) {
	if testing.Short() {
		t.Skip("fake-process lifecycle is covered by full qualification")
	}
	if runtime.GOOS != "linux" {
		t.Skip("managed vLLM distributed launch requires Linux; no native Windows support")
	}
	cacheRoot := t.TempDir()
	t.Setenv("HF_HUB_CACHE", cacheRoot)
	t.Setenv("HF_HOME", "")
	snapshot := filepath.Join(cacheRoot, "models--fake-sharded", "snapshots", "fixture")
	if err := os.MkdirAll(snapshot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapshot, "config.json"), []byte(onDemandVLLMConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapshot, "model.safetensors"), make([]byte, 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}

	binaries := buildShardFakes(t)
	address := freeTCPAddress(t)
	process := startOrchestratorProcess(
		t, address, filepath.Join(t.TempDir(), "shards.db"), "MAISTR0_PROCESS_TEST_AUTO_DEPLOY_VLLM=1",
	)
	baseURL := "http://" + address
	client := &http.Client{Timeout: 30 * time.Second}
	nodes := newShardFixtureNodes(t, shard.ModeVLLMMP, binaries)
	// Stop the producer before fixture cleanup, including assertion failures.
	t.Cleanup(func() { process.stop(t) })
	for i, node := range nodes {
		reported := node.manager.VLLMModels()
		if len(reported) != 1 || reported[0].Error != "" || !reported[0].WeightsCached || reported[0].Model != "fake-sharded" {
			t.Fatalf("node %d model report = %+v, want the cached fixture model", i, reported)
		}
		registerPipelineNode(t, client, baseURL, cluster.NodeStatus{
			ID: fmt.Sprintf("node-%d", i), Address: node.http.URL,
			Hardware: hardware.Info{
				OS: "linux", Devices: []hardware.Device{{
					Kind: "gpu", Vendor: "nvidia", Name: "fixture GPU", Index: 0, FreeMemoryMB: 3072,
				}},
				NetworkLinks: []hardware.NetworkLink{{Name: "fixture", Trusted: true, SpeedMbps: 10000}},
			},
			Engines: []engine.Status{{
				Name: "vllm", Ready: true, Capabilities: engine.Capabilities{
					Devices: []string{"gpu"}, SupportsSharding: []string{string(shard.ModeVLLMMP)}, OS: []string{"linux"},
				},
			}},
			ManagedVLLMModels:  reported,
			MaxConcurrentTasks: 2, AvailableCapacity: 2, TelemetryAt: time.Now(),
		})
	}
	var list struct {
		Groups []orchestrator.ShardGroup `json:"groups"`
	}
	shardJSON(t, client, http.MethodGet, baseURL+"/api/shards", nil, http.StatusOK, &list)
	if len(list.Groups) != 0 {
		t.Fatalf("groups before any request = %+v", list.Groups)
	}

	assertShardChat(t, client, baseURL, http.StatusOK)

	shardJSON(t, client, http.MethodGet, baseURL+"/api/shards", nil, http.StatusOK, &list)
	if len(list.Groups) != 1 {
		t.Fatalf("groups after the request = %+v, want the one on-demand deployment", list.Groups)
	}
	group := list.Groups[0]
	if group.State != orchestrator.ShardGroupReady || group.Mode != shard.ModeVLLMMP ||
		group.Model.Name != "fake-sharded" || group.Model.RequestedContext != 393216 ||
		len(group.Plan.Nodes) != 2 || len(group.PinnedNodes) != 2 {
		t.Fatalf("on-demand group = %+v", group)
	}
	for _, node := range nodes {
		for _, status := range node.manager.Statuses() {
			if status.State != "ready" {
				t.Fatalf("member engine is not running: %+v", status)
			}
		}
	}
	shardJSON(t, client, http.MethodDelete, baseURL+"/api/shards/"+group.ID, nil, http.StatusNoContent, nil)
	process.stop(t)
}
