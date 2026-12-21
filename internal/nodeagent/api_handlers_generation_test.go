package nodeagent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/inferroute"
	"github.com/maistr0/maistr0/internal/taskmgr"
)

func TestHandleGeneratePreservesJSONResponse(t *testing.T) {
	agent := mustNewTestAgent(t, config.NodeConfig{
		NodeID:     "generation-handler-test",
		MemoryPath: filepath.Join(t.TempDir(), "node.db"),
	})
	t.Cleanup(func() {
		if err := agent.Close(); err != nil {
			t.Errorf("close test agent: %v", err)
		}
	})
	agent.engines = []engine.Engine{engine.NewSimulated()}

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/generate", strings.NewReader(
		`{"model":"simulated-general","prompt":"hello"}`,
	))
	agent.handleGenerate(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("POST /generate returned %d: %s", response.Code, response.Body.String())
	}

	var body map[string]json.RawMessage
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode generation response: %v", err)
	}
	for _, field := range []string{"model", "output", "duration_ms"} {
		if _, ok := body[field]; !ok {
			t.Errorf("generation response omitted %q: %s", field, response.Body.String())
		}
	}

	if len(body) != 3 {
		t.Errorf("generation response fields = %v, want model, output, duration_ms", body)
	}
	var output string
	if err := json.Unmarshal(body["output"], &output); err != nil || output == "" {
		t.Errorf("generation output = %q (decode error %v), want non-empty output", output, err)
	}
}

type countingGenerateEngine struct {
	engine.Engine
	calls atomic.Int32
	fail  bool
	large bool
}

func (e *countingGenerateEngine) Generate(string, string) (string, error) {
	n := e.calls.Add(1)
	if e.fail {
		return "", io.ErrUnexpectedEOF
	}
	if e.large {
		return strings.Repeat("x", generateIdempotencyMaxResultBytes+1), nil
	}
	return fmt.Sprintf("generated-%d", n), nil
}

func (e *countingGenerateEngine) Chat(string, []engine.ChatMessage) (string, error) {
	return "", io.ErrUnexpectedEOF
}

func TestExecuteConcurrentDuplicateAndCancelledWaiter(t *testing.T) {
	a := newTestAgent(t, "singleflight")
	store := a.mem
	defer func() { a.mem = store }()
	a.mem = nil
	synctest.Test(t, func(t *testing.T) {
		eng := &blockingExecutionEngine{started: make(chan struct{}, 3), release: make(chan struct{})}
		a.engines = []engine.Engine{eng}
		call := func(ctx context.Context) <-chan *httptest.ResponseRecorder {
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/execute", strings.NewReader(`{"model":"model","subtask_id":"work"}`))
				req.Header.Set(inferroute.HeaderAttemptID, "task:work:1")
				w := httptest.NewRecorder()
				a.handleExecute(w, req)
				done <- w
			}()
			return done
		}
		owner := call(t.Context())
		synctest.Wait()
		waiter := call(t.Context())
		ctx, cancel := context.WithCancel(t.Context())
		cancelled := call(ctx)
		synctest.Wait()
		cancel()
		synctest.Wait()
		if len(cancelled) != 1 || len(owner) != 0 || len(waiter) != 0 {
			t.Error("cancellation did not isolate the duplicate waiter")
		}
		close(eng.release)
		first, second := <-owner, <-waiter
		if (<-cancelled).Code != http.StatusRequestTimeout || first.Code != http.StatusOK ||
			first.Body.String() != second.Body.String() || len(eng.started) != 1 {
			t.Errorf("owner=%d duplicate=%d starts=%d", first.Code, second.Code, len(eng.started))
		}
	})
}

func TestAttemptPanicDoesNotStrandDuplicates(t *testing.T) {
	cache := newGenerateIdempotencyCache()
	key := executeAttemptKey(httptest.NewRequest(http.MethodPost, "/execute", nil), "task:work:1")
	func() {
		defer func() {
			if recover() != "engine stopped" {
				t.Error("engine panic did not propagate")
			}
		}()
		_, _ = cache.do(t.Context(), key, [32]byte{}, func() (generateIdempotencyResult, error) {
			panic("engine stopped")
		})
	}()
	select {
	case <-cache.entries[key].done:
	default:
		t.Fatal("panicking owner stranded in-flight entry")
	}
	_, err := cache.do(t.Context(), key, [32]byte{}, func() (generateIdempotencyResult, error) {
		t.Fatal("replayed a panicking attempt")
		return generateIdempotencyResult{}, nil
	})
	if !errors.Is(err, taskmgr.ErrOutcomeUnknown) {
		t.Fatalf("duplicate error = %v", err)
	}
}

func TestExecuteAttemptIdentityAndAmbiguousChat(t *testing.T) {
	f := newAuthorityFixture(t, "execute-worker")
	eng := &countingGenerateEngine{Engine: engine.NewSimulated()}
	f.agent.engines = []engine.Engine{eng}
	handler := f.agent.identityComponent.requireTrustedPeer(f.agent.currentCoordinatorWriteFence(http.HandlerFunc(f.agent.handleExecute)))
	execute := func(cert, attempt, taskType string, status int) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/execute", strings.NewReader(
			`{"model":"simulated-general","subtask_id":"work","task_type":"`+taskType+`"}`))
		req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{certificateFromPEM(t, cert)}}
		if attempt != "" {
			req.Header.Set(inferroute.HeaderRequestID, "task:work")
			req.Header.Set(inferroute.HeaderAttemptID, "task:work:"+attempt)
		}
		resp := httptest.NewRecorder()
		handler.ServeHTTP(resp, req)
		if resp.Code != status {
			t.Errorf("attempt %s: status=%d want=%d", attempt, resp.Code, status)
		}
		return resp.Body.String()
	}
	cert := f.current.CertificatePEM()
	first := execute(cert, "1", "general", http.StatusOK)
	if got := execute(cert, "1", "general", http.StatusOK); got != first {
		t.Error("duplicate attempt did not replay first response")
	}
	execute(cert, "1", "code", http.StatusConflict)
	execute(f.worker.CertificatePEM(), "1", "general", http.StatusOK)
	execute(cert, "2", "general", http.StatusOK)
	execute(cert, "", "general", http.StatusOK)
	execute(cert, "", "general", http.StatusOK)
	eng.fail = true
	execute(cert, "3", "general", http.StatusInternalServerError)
	eng.fail = false
	execute(cert, "3", "general", http.StatusConflict)
	eng.large = true
	execute(cert, "4", "general", http.StatusOK)
	eng.large = false
	execute(cert, "4", "general", http.StatusConflict)
	if got := eng.calls.Load(); got != 7 {
		t.Errorf("engine executions=%d, want 7", got)
	}
	before := eng.calls.Load()
	resp := httptest.NewRecorder()
	f.agent.handleChat(resp, httptest.NewRequest(http.MethodPost, "/chat", strings.NewReader(`{"model":"simulated-general"}`)))
	if resp.Code != http.StatusInternalServerError || eng.calls.Load() != before {
		t.Errorf("ambiguous chat fell back to generate: status=%d calls=%d", resp.Code, eng.calls.Load()-before)
	}
}

type loseFirstGenerateResponse struct {
	base    http.RoundTripper
	dropped atomic.Bool
}

func (t *loseFirstGenerateResponse) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.base.RoundTrip(request)
	if err != nil {
		return response, err
	}
	if t.dropped.CompareAndSwap(false, true) {
		_, copyErr := io.Copy(io.Discard, response.Body)
		closeErr := response.Body.Close()
		if copyErr != nil {
			return nil, copyErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		return nil, errors.New("simulated dropped response after worker completion")
	}
	return response, nil
}

func TestGenerateIdempotencyKeyReplaysCompletedWorkerResult(t *testing.T) {
	agent := mustNewTestAgent(t, config.NodeConfig{
		NodeID:     "generation-idempotency-test",
		MemoryPath: filepath.Join(t.TempDir(), "node.db"),
	})
	t.Cleanup(func() {
		if err := agent.Close(); err != nil {
			t.Errorf("close test agent: %v", err)
		}
	})
	eng := &countingGenerateEngine{Engine: engine.NewSimulated()}
	agent.engines = []engine.Engine{eng}
	server := httptest.NewServer(http.HandlerFunc(agent.handleGenerate))
	defer server.Close()

	client := &http.Client{Transport: &loseFirstGenerateResponse{base: http.DefaultTransport}}
	generate := func(prompt string) *http.Request {
		t.Helper()
		body := `{"model":"simulated-general","prompt":"` + prompt + `"}`
		request, err := http.NewRequest(http.MethodPost, server.URL+"/generate", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", "same-logical-request")
		return request
	}

	if _, err := client.Do(generate("hello")); err == nil {
		t.Fatal("first response was not dropped by the test transport")
	}
	response, err := client.Do(generate("hello"))
	if err != nil {
		t.Fatalf("retry after dropped response failed: %v", err)
	}
	defer closeutil.Discard(response.Body)
	var result generateResponse
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || result.Output != "generated-1" || eng.calls.Load() != 1 {
		t.Fatalf("retry response = status %d, body %+v, engine calls %d", response.StatusCode, result, eng.calls.Load())
	}

	conflict, err := client.Do(generate("different prompt"))
	if err != nil {
		t.Fatal(err)
	}
	defer closeutil.Discard(conflict.Body)
	if conflict.StatusCode != http.StatusConflict || eng.calls.Load() != 1 {
		t.Fatalf("different request with reused key = status %d, engine calls %d", conflict.StatusCode, eng.calls.Load())
	}

	streaming := generate("streaming")
	streaming.URL.RawQuery = "stream=true"
	streamResponse, err := client.Do(streaming)
	if err != nil {
		t.Fatal(err)
	}
	defer closeutil.Discard(streamResponse.Body)
	if streamResponse.StatusCode != http.StatusBadRequest || eng.calls.Load() != 1 {
		t.Fatalf("streaming request with key = status %d, engine calls %d", streamResponse.StatusCode, eng.calls.Load())
	}
}
