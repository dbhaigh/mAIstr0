package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/quick"
	"time"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/hardware"
	"github.com/maistr0/maistr0/internal/inferroute"
	"github.com/maistr0/maistr0/internal/nodeagent/supervisor"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/shard"
	"github.com/maistr0/maistr0/internal/taskmgr"
	"github.com/stretchr/testify/assert"
)

type taskShardGroupOptions struct {
	model          shard.ModelProfile
	headEngineID   string
	state          ShardGroupState
	blockHeadStart bool
}

type taskShardGroupFixture struct {
	group    ShardGroup
	manager  *ShardManager
	registry *testShardRegistry
	engines  *testManagedEngines
}

type taskBlockingManagedEngines struct {
	*testManagedEngines
	entered     chan struct{}
	release     chan struct{}
	once        sync.Once
	releaseOnce sync.Once
}

func (engines *taskBlockingManagedEngines) Start(ctx context.Context, address, id string, plan *supervisor.ShardPlan) (supervisor.Status, error) {
	if id == "managed-head" {
		engines.once.Do(func() { close(engines.entered) })
		select {
		case <-engines.release:
		case <-ctx.Done():
			return supervisor.Status{}, ctx.Err()
		}
	}
	return engines.testManagedEngines.Start(ctx, address, id, plan)
}

func addTaskTestShardGroup(t *testing.T, s *Server, address string, options ...taskShardGroupOptions) *taskShardGroupFixture {
	t.Helper()
	option := taskShardGroupOptions{headEngineID: "managed-head"}
	if len(options) > 0 {
		option = options[0]
		if option.headEngineID == "" {
			option.headEngineID = "managed-head"
		}
	}
	if option.model.Name == "" {
		option.model = testShardRequest().Model
		option.model.Name = "cluster-model"
		option.model.RequestedContext = 4096
	}
	registry := newTestShardRegistry()
	headStatus := cluster.NodeStatus{
		ID: "head", Address: address, Healthy: true,
		Hardware: hardware.Info{OS: "linux"},
	}
	registry.nodes = map[string]cluster.NodeStatus{"head": headStatus}
	engines := newTestManagedEngines()
	engines.statuses = map[string]map[string]supervisor.Status{
		address: {
			"rpc-1": {
				ID: "rpc-1", Kind: "ggml-rpc-server", State: "stopped",
				Endpoint: "tcp://127.0.0.1:50052", RelayEndpoint: "tcp://192.0.2.11:7452",
			},
			option.headEngineID: {
				ID: option.headEngineID, Kind: "llama-server", State: "stopped",
				Endpoint: "http://127.0.0.1:8080",
			},
		},
	}
	engines.nodeStatuses = map[string]cluster.NodeStatus{address: headStatus}
	var control ManagedEngineControl = engines
	var blocker *taskBlockingManagedEngines
	if option.blockHeadStart {
		blocker = &taskBlockingManagedEngines{
			testManagedEngines: engines, entered: make(chan struct{}), release: make(chan struct{}),
		}
		control = blocker
	}
	planner := func(model shard.ModelProfile, candidates []shard.CandidateNode, policy shard.Policy) (shard.ShardPlan, error) {
		candidate := candidates[0]
		return shard.ShardPlan{
			Mode: policy.Mode, Model: model, RPC: candidate.RPCAddress, TensorSplit: "1",
			Nodes: []shard.NodePlan{{NodeID: candidate.ID, StartLayer: 0, EndLayer: model.LayerCount,
				Devices: []shard.DeviceAllocation{{Kind: "gpu"}}}},
		}, nil
	}
	manager, err := NewShardManager(
		&testShardStore{groups: make(map[string][]byte)}, registry, control, &testShardCapacity{}, planner,
	)
	if err != nil {
		t.Fatal(err)
	}
	s.shards = manager
	s.shardRequests = manager
	s.nodeClient.shards = manager
	s.dispatcher.shards = manager
	s.dispatcher.shardModel = s.nodeClient
	s.modelProvisioner.shards = manager
	intentStore, _ := s.mem.(ShardIntentStore)
	reconciler, err := NewShardReconciler(intentStore, manager, s.modelProvisioner)
	if err != nil {
		t.Fatal(err)
	}
	s.shardIntents = reconciler
	s.modelProvisioner.reconciler = reconciler
	s.registry.Upsert(cluster.NodeStatus{
		ID: "head", Address: address, Healthy: true, MaxConcurrentTasks: 1,
		Engines: []engine.Status{{Name: "unrelated", Ready: false}},
	})
	fixture := &taskShardGroupFixture{manager: manager, registry: registry, engines: engines}
	request := CreateShardGroupRequest{
		Model: option.model, Mode: shard.ModeLlamaCPPRPC,
		HeadNodeID: "head", HeadEngineID: option.headEngineID,
	}
	if option.state == ShardGroupFailed {
		engines.failStartID = option.headEngineID
	}
	if blocker != nil {
		done := make(chan ShardGroup, 1)
		go func() {
			group, _ := manager.Create(context.Background(), request)
			done <- group
		}()
		t.Cleanup(func() {
			blocker.releaseOnce.Do(func() { close(blocker.release) })
			<-done
		})
		select {
		case <-blocker.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("shard group did not reach its blocked head start")
		}
		fixture.group = manager.List()[0]
	} else {
		group, createErr := manager.Create(context.Background(), request)
		if option.state != ShardGroupFailed && createErr != nil {
			t.Fatal(createErr)
		}
		fixture.group = group
	}
	if option.state == ShardGroupDegraded {
		engines.setState(address, "rpc-1", "failed")
		if err := manager.CheckHealth(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	return fixture
}

func TestShardOnlyClusterPlansExecutesAndSynthesizes(t *testing.T) {
	var calls atomic.Int32
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/engines/managed/managed-head/proxy/v1/chat/completions" || r.Method != http.MethodPost {
			t.Errorf("unexpected standalone request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		var request struct {
			Model    string `json:"model"`
			Stream   bool   `json:"stream"`
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Model != "cluster-model" || len(request.Messages) != 1 || !request.Stream {
			t.Errorf("invalid managed request: %+v, error %v", request, err)
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		call := calls.Add(1)
		if call == 2 || call == 3 {
			if !strings.HasPrefix(r.Header.Get(inferroute.HeaderRequestID), "task-1:") ||
				!strings.HasPrefix(r.Header.Get(inferroute.HeaderAttemptID), "task-1:") {
				t.Errorf("managed task request lost dispatch IDs: %v", r.Header)
			}
		}
		output := "Completed composer research"
		if strings.Contains(request.Messages[0].Content, "mAIstr0 workflow planner") {
			output = `{"subtasks":[{"id":"research","description":"Research ten composers","task_type":"general","expected_output":"Composer biographies"},{"id":"rank","description":"Rank the composers","task_type":"general","depends_on":["research"],"expected_output":"Ranked biographies"}]}`
		}
		chunk, _ := json.Marshal(map[string]any{
			"choices": []any{map[string]any{"delta": map[string]string{"content": output}}},
		})
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", chunk)
	}))
	defer worker.Close()
	s := newTestServer(t)
	addTaskTestShardGroup(t, s, worker.URL)
	// Simulate the persistent reservation held by the ready shard group.
	gate := s.dispatcher.capacityGate.(*dispatchCapacityGate).nodeDispatchGate("head", 1)
	gate.mu.Lock()
	gate.active = 1
	gate.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	task, err := s.createTask(ctx, createTaskRequest{
		Description: "Generate biographies of the ten best classical composers, ranked with examples",
		PlanMode:    "auto",
	})
	if err != nil {
		t.Fatal(err)
	}
	completed, err := s.tasks.Wait(ctx, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != taskmgr.StatusCompleted || completed.Result != "Completed composer research" {
		t.Fatalf("shard workflow failed: %+v", completed)
	}
	s.dispatcher.pool.Close()
	if calls.Load() != 4 {
		t.Fatalf("managed calls = %d, want planning, two subtasks, synthesis", calls.Load())
	}
	if s.dispatcher.capacityGate.(*dispatchCapacityGate).Active() != 0 {
		t.Fatal("global capacity leaked")
	}
	gate.mu.Lock()
	defer gate.mu.Unlock()
	if gate.active != 1 {
		t.Fatalf("group member reservation changed: %d", gate.active)
	}
}

func TestShardTaskAvailabilityAndNoStandaloneFallback(t *testing.T) {
	for _, state := range []ShardGroupState{ShardGroupFailed, ShardGroupDegraded, ShardGroupStartingHead} {
		t.Run(string(state), func(t *testing.T) {
			s := newTestServer(t)
			options := taskShardGroupOptions{state: state}
			if state == ShardGroupStartingHead {
				options.blockHeadStart = true
			}
			fixture := addTaskTestShardGroup(t, s, "http://127.0.0.1:1", options)
			group := fixture.group
			node, _ := s.registry.Get("head")
			node.Models = []engine.Model{{Name: group.Model.Name, Tags: []string{"general"}}}
			s.registry.Upsert(node)
			_, err := s.createTask(context.Background(), createTaskRequest{Description: "Write composer biographies", PlanMode: "auto"})
			if err == nil || !strings.Contains(err.Error(), "shard group is ready") {
				t.Fatalf("missing actionable availability error: %v", err)
			}
			_, err = s.nodeClient.callNodeGenerateWithOptionsContext(context.Background(), node.Address, group.Model.Name, "hello", 0, 0)
			if err == nil || !strings.Contains(err.Error(), string(state)) {
				t.Fatalf("unavailable group fell through to standalone generation: %v", err)
			}
		})
	}
}

func TestShardTaskRequestCancellation(t *testing.T) {
	s := newTestServer(t)
	fixture := addTaskTestShardGroup(t, s, "http://127.0.0.1:1")
	group := fixture.group
	release, err := s.shards.AcquireRequest(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = s.nodeClient.callNodeGenerateWithOptionsContext(ctx, group.Members[0].Address, group.Model.Name, "hello", 0, 0)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled queued generation: %v", err)
	}
}

func TestShardTaskUpstreamFailureClassification(t *testing.T) {
	var status atomic.Int32
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code := int(status.Load()); code != 0 {
			http.Error(w, "upstream failure", code)
			return
		}
		_, _ = w.Write([]byte(`{"choices":[]}`))
	}))
	defer worker.Close()
	s := newTestServer(t)
	fixture := addTaskTestShardGroup(t, s, worker.URL)
	group := fixture.group
	assignment := scheduler.Assignment{NodeID: "head", Address: worker.URL, Model: group.Model.Name, Engine: "shard-group:" + group.ID}
	for _, code := range []int{http.StatusBadRequest, http.StatusServiceUnavailable, 0} {
		status.Store(int32(code))
		out := s.dispatcher.executeSubtaskWithIDs(context.Background(), assignment, "hello", "request", "attempt")
		if out.err == nil {
			t.Fatalf("upstream %d unexpectedly succeeded", code)
		}
		if code == 0 {
			if !strings.Contains(out.err.Error(), "no assistant content") {
				t.Fatalf("empty response error = %v", out.err)
			}
			continue
		}
		_, retryable := classifyUpstreamStatus(code, []byte("upstream failure"))
		if out.httpStatus != code || out.retryable != retryable {
			t.Fatalf("upstream %d classification = %+v", code, out)
		}
	}
}

func TestShardGenerationHonorsThirtyMinuteConfiguration(t *testing.T) {
	s, err := NewWithConfig(config.OrchestratorConfig{
		Harness: "deepseek", MemoryPath: filepath.Join(t.TempDir(), "orchestrator.db"),
		DiscoveryEnabled:       true,
		DispatchTimeoutSeconds: 1800,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	if s.nodeClient.dispatcher.Timeout != 30*time.Minute || s.dispatcher.dispatchTimeout != 30*time.Minute {
		t.Fatalf("configured timeout was not propagated: client=%s dispatch=%s", s.nodeClient.dispatcher.Timeout, s.dispatcher.dispatchTimeout)
	}
	fixture := addTaskTestShardGroup(t, s, "http://head")
	group := fixture.group
	s.nodeClient.dispatcher.Transport = shardGenerationTransport(func(r *http.Request) (*http.Response, error) {
		deadline, ok := r.Context().Deadline()
		if !ok || time.Until(deadline) < 29*time.Minute || time.Until(deadline) > 30*time.Minute {
			t.Errorf("generation deadline = %v, want configured thirty minutes", deadline)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"spring\"}}]}\n\ndata: [DONE]\n\n")),
		}, nil
	})
	output, err := s.nodeClient.generateShardGroup(context.Background(), group, "http://head", "hello", 0, 100)
	if err != nil || output != "spring" {
		t.Fatalf("configured generation=%q %v", output, err)
	}
}

type shardGenerationTransport func(*http.Request) (*http.Response, error)

func (f shardGenerationTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestShardGenerationStreamValidation(t *testing.T) {
	for _, test := range []struct {
		name, stream, want, wantErr string
	}{
		{"content and reasoning", "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"private reasoning\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"hello \"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"spring\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", "hello spring", ""},
		{"CRLF and comments", ": keepalive\r\n\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\r\n\r\ndata: [DONE]\r\n\r\n", "hi", ""},
		{"multiline data", "data: {\"choices\":\ndata: [{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]", "hi", ""},
		{"truncated stream", "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n", "", "ended before completion"},
		{"token limit", "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"},\"finish_reason\":\"length\"}]}\n\n", "", "token limit"},
		{"upstream error", "data: {\"error\":{\"message\":\"private upstream details\"}}\n\n", "", "stream error"},
		{"invalid JSON", "data: invalid\n\n", "", "decode shard stream event"},
		{"reasoning without answer", "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"private reasoning\"}}]}\n\ndata: [DONE]\n\n", "", "no assistant content"},
		{"oversized event", "data: " + strings.Repeat("x", 1<<20) + "\n\n", "", "read shard generation stream"},
		{"oversized response", strings.Repeat(": "+strings.Repeat("x", 1020)+"\n\n", 21000), "", "response size limit"},
	} {
		t.Run(test.name, func(t *testing.T) {
			completed := false
			got, err := readShardGenerationStream(strings.NewReader(test.stream), func(chunks, output, reasoning int, done bool) { completed = done })
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) || got != "" {
					t.Fatalf("result=%q error=%v", got, err)
				}
				return
			}
			if err != nil || got != test.want || !completed {
				t.Fatalf("result=%q completed=%v error=%v", got, completed, err)
			}
		})
	}
}

func TestShardGenerationReadsProgressBeforeCompletion(t *testing.T) {
	reader, writer := io.Pipe()
	defer closeutil.Discard(reader)
	defer closeutil.Discard(writer)
	progress := make(chan int, 2)
	done := make(chan error, 1)
	go func() {
		output, err := readShardGenerationStream(reader, func(chunks, output, reasoning int, finished bool) {
			if !finished {
				progress <- output
			}
		})
		if err == nil && output != "spring" {
			err = fmt.Errorf("output=%q", output)
		}
		done <- err
	}()
	_, err := io.WriteString(writer, "data: {\"choices\":[{\"delta\":{\"content\":\"spring\"}}]}\n\n")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-progress:
		if n != 6 {
			t.Fatalf("progress bytes=%d", n)
		}
	case <-time.After(time.Second):
		t.Fatal("stream buffered until generation finished")
	}
	if _, err := io.WriteString(writer, "data: [DONE]\n\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("stream did not complete")
	}
}

func TestShardGenerationBudgetIncludesQueueAndCallerCancellation(t *testing.T) {
	s := newTestServer(t)
	fixture := addTaskTestShardGroup(t, s, "http://127.0.0.1:1")
	group := fixture.group
	s.nodeClient.dispatcher.Timeout = 25 * time.Millisecond
	release, err := s.shards.AcquireRequest(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	_, err = s.nodeClient.generateShardGroup(context.Background(), group, group.Members[0].Address, "hi", 0, 0)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "request slot") {
		t.Fatalf("queue was not bounded: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = s.nodeClient.generateShardGroup(ctx, group, group.Members[0].Address, "hi", 0, 0)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("caller cancellation=%v", err)
	}
}

func TestShardGenerationSlowHeadAndReadDeadline(t *testing.T) {
	var hold atomic.Bool
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush()
		if hold.Load() {
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(60 * time.Millisecond):
		}
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"spring\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer worker.Close()
	s := newTestServer(t)
	fixture := addTaskTestShardGroup(t, s, worker.URL)
	group := fixture.group
	s.nodeClient.dispatcher.Timeout = time.Second
	output, err := s.nodeClient.generateShardGroup(context.Background(), group, worker.URL, "hello", 0, 100)
	if err != nil || output != "spring" {
		t.Fatalf("slow successful head=%q %v", output, err)
	}
	hold.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	output, err = s.nodeClient.generateShardGroup(ctx, group, worker.URL, "hello", 0, 100)
	if !errors.Is(err, context.DeadlineExceeded) || output != "" || !strings.Contains(err.Error(), "dispatch_timeout_seconds") {
		t.Fatalf("stream read timeout=%q %v", output, err)
	}
	release, err := s.shards.AcquireRequest(context.Background(), group.ID)
	if err != nil {
		t.Fatalf("request gate leaked: %v", err)
	}
	release()
}

func BenchmarkShardGenerationStream(b *testing.B) {
	payload := "data: {\"choices\":[{\"delta\":{\"content\":\"spring\"}}]}\n\ndata: [DONE]\n\n"
	b.ReportAllocs()
	for b.Loop() {
		if _, err := readShardGenerationStream(strings.NewReader(payload), func(int, int, int, bool) {}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkShardSchedulerNodes(b *testing.B) {
	groups := []ShardGroup{{ID: "group", State: ShardGroupReady, Model: shard.ModelProfile{Name: "model"}, Members: []ShardGroupMember{{Role: "head", NodeID: "head", Address: "http://head"}}}}
	node := cluster.NodeStatus{ID: "head", Address: "http://head", Healthy: true}
	b.ReportAllocs()
	for b.Loop() {
		shardSchedulerNodes([]cluster.NodeStatus{node}, groups)
	}
}

func TestShardGroupHardwareCapabilitiesProperties(t *testing.T) {
	err := quick.Check(func(rawKinds []byte) bool {
		devices := make([]shard.DeviceAllocation, len(rawKinds))
		hasGPU, hasNPU := false, false
		for i, raw := range rawKinds {
			switch raw % 6 {
			case 0:
				devices[i].Kind, hasGPU = "GPU", true
			case 1:
				devices[i].Kind, hasGPU = "gpu", true
			case 2:
				devices[i].Kind, hasNPU = "NPU", true
			case 3:
				devices[i].Kind, hasNPU = "npu", true
			case 4:
				devices[i].Kind = "cpu"
			default:
				devices[i].Kind = "unknown"
			}
		}
		group := ShardGroup{Plan: shard.ShardPlan{Nodes: []shard.NodePlan{{Devices: devices}}}}
		want := make([]string, 0, 3)
		if hasGPU {
			want = append(want, "gpu")
		}
		if hasNPU {
			want = append(want, "npu")
		}
		if hasGPU || hasNPU {
			want = append(want, "fast")
		}
		return assert.ElementsMatch(t, want, shardGroupHardwareCapabilities(group))
	}, &quick.Config{MaxCount: 500, Rand: rand.New(rand.NewSource(17))})
	assert.NoError(t, err)
}

func TestShardTextTagsProperties(t *testing.T) {
	base := []string{"general", "sharded", "creative", "summarize", "translate"}
	check := func(name string) bool {
		tags := shardTextTags(name)
		if !assert.GreaterOrEqual(t, len(tags), len(base)) || !assert.Equal(t, base, tags[:len(base)]) {
			return false
		}
		lower := strings.ToLower(name)
		wantsCode := strings.Contains(lower, "qwen") || strings.Contains(lower, "coder") || strings.Contains(lower, "phi4")
		if wantsCode {
			return assert.Equal(t, []string{"code", "math"}, tags[len(base):])
		}
		return assert.Empty(t, tags[len(base):])
	}
	err := quick.Check(func(name string) bool {
		for _, candidate := range []string{name, "QWEN-" + name, "prefix-CODER-" + name, "prefix-PHI4-" + name} {
			if !check(candidate) {
				return false
			}
		}
		return true
	}, &quick.Config{MaxCount: 300, Rand: rand.New(rand.NewSource(29))})
	assert.NoError(t, err)
}

func TestContainsCapabilityProperties(t *testing.T) {
	err := quick.Check(func(capabilities []string, target string) bool {
		want := false
		for _, capability := range capabilities {
			if strings.EqualFold(capability, target) {
				want = true
				break
			}
		}
		got := containsCapability(capabilities, target)
		return assert.Equal(t, want, got) && assert.Equal(t, got, containsCapability(capabilities, strings.ToUpper(target)))
	}, &quick.Config{MaxCount: 500, Rand: rand.New(rand.NewSource(43))})
	assert.NoError(t, err)
}

func TestShardSchedulerNodesUsesWeightOverrideAndExactHead(t *testing.T) {
	nodes := []cluster.NodeStatus{
		{
			ID: "head", Address: "http://head", Healthy: true,
			Models:  []engine.Model{{Name: "CLUSTER-MODEL"}, {Name: "local-model"}},
			Engines: []engine.Status{{Name: "local-engine", Ready: true}},
		},
		{ID: "head", Address: "http://stale", Healthy: true, Models: []engine.Model{{Name: "cluster-model"}}},
		{ID: "offline", Address: "http://offline", Healthy: false, Models: []engine.Model{{Name: "cluster-model"}}},
	}
	group := ShardGroup{
		ID: "placement", State: ShardGroupReady,
		Model: shard.ModelProfile{
			Name: "cluster-model", FileSizeBytes: 8 << 30, WeightsSizeBytes: 3 << 30,
			RequestedContext: 4096, Quantization: "Q4_K_M",
		},
		Plan: shard.ShardPlan{Nodes: []shard.NodePlan{{
			Devices: []shard.DeviceAllocation{{Kind: "GPU"}, {Kind: "NPU"}},
		}}},
		Members: []ShardGroupMember{{NodeID: "head", Address: "http://head", Role: "head"}},
	}

	got := shardSchedulerNodes(nodes, []ShardGroup{group})
	if len(got[0].Models) != 2 || got[0].Models[0].Name != "local-model" {
		t.Fatalf("head models after filtering = %+v", got[0].Models)
	}
	model := got[0].Models[1]
	if model.Name != group.Model.Name || model.Engine != "shard-group:placement" ||
		model.SizeGB != 3 || model.ContextLength != group.Model.RequestedContext ||
		model.Quantization != group.Model.Quantization {
		t.Fatalf("derived shard model = %+v", model)
	}
	if len(got[0].Engines) != 2 || !got[0].Engines[1].Ready {
		t.Fatalf("head engines = %+v", got[0].Engines)
	}
	for _, capability := range []string{"gpu", "npu", "fast"} {
		if !containsCapability(got[0].Capabilities, capability) {
			t.Errorf("head capabilities %v omit %q", got[0].Capabilities, capability)
		}
	}
	for i := 1; i < len(got); i++ {
		for _, model := range got[i].Models {
			if model.Name == group.Model.Name {
				t.Errorf("non-head node %q retained sharded model: %+v", got[i].ID, model)
			}
		}
	}
}

func BenchmarkShardGenerationStreamManyChunks(b *testing.B) {
	var stream strings.Builder
	const chunkCount = 64
	for i := 0; i < chunkCount; i++ {
		fmt.Fprintf(&stream, "data: {\"choices\":[{\"delta\":{\"content\":\"chunk-%02d \"}}]}\n\n", i)
	}
	stream.WriteString("data: [DONE]\n\n")
	payload := stream.String()
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := readShardGenerationStream(strings.NewReader(payload), func(int, int, int, bool) {}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestShardGenerationCancelledOnDegradedGroupIsARetryableFailure(t *testing.T) {
	streaming := make(chan struct{}, 1)
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
		w.(http.Flusher).Flush()
		streaming <- struct{}{}
		<-r.Context().Done()
	}))
	defer worker.Close()
	// A failed assertion must not leave Close waiting for the held stream.
	defer worker.CloseClientConnections()
	s := newTestServer(t)
	fixture := addTaskTestShardGroup(t, s, worker.URL)
	group := fixture.group
	assignment := scheduler.Assignment{NodeID: "head", Address: worker.URL, Model: group.Model.Name, Engine: "shard-group:" + group.ID}
	done := make(chan dispatchOutcome, 1)
	go func() {
		done <- s.dispatcher.executeSubtaskWithIDs(context.Background(), assignment, "hello", "request", "attempt")
	}()
	select {
	case <-streaming:
	case <-time.After(2 * time.Second):
		t.Fatal("generation did not reach the shard head")
	}

	fixture.engines.setState(worker.URL, "rpc-1", "failed")
	if err := fixture.manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(shardDegradedRequestGrace)
	if err := fixture.manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-done:
		// Shard generation is inference only, so this is reported like a
		// broken stream: retryable, and neither a caller cancellation nor an
		// unknown outcome.
		if !errors.Is(out.err, errShardGroupDegraded) || errors.Is(out.err, context.Canceled) ||
			out.failureClass != "shard_execution_failure" || !out.retryable || out.outcomeUnknown {
			t.Fatalf("cancelled generation outcome = %+v", out)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("generation kept running on the degraded group")
	}
	if s.shards.RequestInFlight(group.ID) {
		t.Fatal("cancelled generation did not release the group's request slot")
	}
}
