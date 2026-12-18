package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/scheduler"
)

func TestAutomaticModelProvisioningPullsAndRefreshesBeforeTaskAssignment(t *testing.T) {
	var mu sync.Mutex
	var installed []engine.Model
	var pullCount atomic.Int32
	var nodeAddress string
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/models/pull":
			var request struct {
				Model  string `json:"model"`
				Engine string `json:"engine"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			var tags []string
			for _, catalogModel := range engine.ModelCatalog("ollama", "") {
				if strings.EqualFold(catalogModel.Name, request.Model) {
					tags = append([]string(nil), catalogModel.Tags...)
					break
				}
			}
			codeCapable := false
			for _, tag := range tags {
				if tag == "code" {
					codeCapable = true
				}
			}
			if request.Engine != "ollama" || !codeCapable {
				http.Error(w, "unexpected model pull", http.StatusBadRequest)
				return
			}
			mu.Lock()
			installed = append(installed, engine.Model{
				Name: request.Model, Engine: request.Engine, LocalOnly: true, Tags: tags,
			})
			mu.Unlock()
			pullCount.Add(1)
			w.WriteHeader(http.StatusOK)
		case "/status":
			mu.Lock()
			models := append([]engine.Model(nil), installed...)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(cluster.NodeStatus{
				ID: "provisioning-worker", Address: nodeAddress,
				Hardware: hardware.Info{TotalRAMMB: 4 * 1024, MemoryStatsAvailable: true, MemoryUsage: 10},
				Engines:  []engine.Status{{Name: "ollama", Ready: true, LocalOnly: true}},
				Models:   models,
			})
		case "/execute":
			_ = json.NewEncoder(w).Encode(map[string]string{"output": "done"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer worker.Close()
	nodeAddress = worker.URL

	srv := newTestServer(t)
	srv.registry.Upsert(cluster.NodeStatus{
		ID: "provisioning-worker", Address: worker.URL, Healthy: true,
		Hardware: hardware.Info{TotalRAMMB: 4 * 1024, MemoryStatsAvailable: true, MemoryUsage: 10},
		Engines:  []engine.Status{{Name: "ollama", Ready: true, LocalOnly: true}},
	})

	_, err := srv.createTask(context.Background(), createTaskRequest{
		Description: "Write code",
		Subtasks: []scheduler.Subtask{{
			ID: "code", Description: "Write code", TaskType: "code",
			RequiredCapabilities: []string{"coder"},
		}},
	})
	if err != nil {
		t.Fatalf("create task after provisioning: %v", err)
	}
	if pullCount.Load() != 1 {
		t.Fatalf("automatic model pulls = %d, want 1", pullCount.Load())
	}
	status, ok := srv.registry.Get("provisioning-worker")
	if !ok || len(status.Models) != 1 {
		t.Fatalf("node inventory was not refreshed after pull: %+v", status)
	}
	assignments, err := scheduler.Assign([]scheduler.Subtask{{
		ID: "code", Description: "Write code", TaskType: "code",
		RequiredCapabilities: []string{"coder"},
	}}, []cluster.NodeStatus{status})
	if err != nil || len(assignments) != 1 {
		t.Fatalf("task was not assignable after model pull: assignments=%+v err=%v", assignments, err)
	}
}
