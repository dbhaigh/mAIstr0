package orchestrator

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/maistr0/maistr0/internal/router"
)

// TestRequestNeverDispatchedClassification pins the httptrace evidence rules:
// only a proven no-op dispatch authorizes replay on another candidate.
func TestRequestNeverDispatchedClassification(t *testing.T) {
	if requestNeverDispatched(context.Background()) {
		t.Fatal("missing trace state must be treated as ambiguous")
	}
	traced, state := attachDispatchTrace(httptest.NewRequest(http.MethodPost, "http://node", nil))
	if !requestNeverDispatched(traced.Context()) {
		t.Fatal("fresh trace with no milestones must authorize failover")
	}
	state.gotConn = true
	if requestNeverDispatched(traced.Context()) {
		t.Fatal("connection obtained must block failover")
	}
	state.gotConn = false
	state.wroteRequest = true
	if requestNeverDispatched(traced.Context()) {
		t.Fatal("written request must block failover")
	}
	state.wroteRequest = false
	state.gotFirstResponseByte = true
	if requestNeverDispatched(traced.Context()) {
		t.Fatal("first response byte must block failover")
	}
}

// TestRouterFailsOverWhenRequestNeverDispatched covers the core fix: a
// connection-refused candidate is retried on another node because the trace
// proved the request never left the process.
func TestRouterFailsOverWhenRequestNeverDispatched(t *testing.T) {
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadURL := "http://" + dead.Addr().String()
	dead.Close() // nothing is listening now: dial fails with connection refused

	var secondCalls atomic.Int32
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("routed"))
	}))
	defer second.Close()

	srv := newTestServer(t)
	srv.registry.Upsert(routerTestNode("a-dead", deadURL, 100))
	srv.registry.Upsert(routerTestNode("b-second", second.URL, 1))

	rec := httptest.NewRecorder()
	srv.Mux().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/router/v1/completions",
		strings.NewReader(`{"model":"demo","prompt":"test"}`)))
	if rec.Code != http.StatusOK || rec.Body.String() != "routed" {
		t.Fatalf("failover response = %d %q, want 200 routed from second node", rec.Code, rec.Body.String())
	}
	if secondCalls.Load() != 1 {
		t.Fatalf("second node calls = %d, want exactly 1", secondCalls.Load())
	}
	requestID := rec.Header().Get("X-Request-ID")
	if !routerHasEvent(srv.router.Events(), requestID, "attempt_succeeded", "") &&
		!hasEventOnNode(srv.router.Events(), requestID, "b-second", "attempt_succeeded") {
		t.Fatalf("failover success event missing for second node: %+v", srv.router.Events())
	}
	if !hasEventOnNode(srv.router.Events(), requestID, "a-dead", "attempt_failed") {
		t.Fatalf("dead-node failure event missing: %+v", srv.router.Events())
	}
}

// TestRouterDoesNotFailOverAfterConnectionEstablished proves the guard is
// evidence-driven: once a connection was obtained, an ambiguous failure keeps
// the existing 502 behavior even if another candidate exists.
func TestRouterDoesNotFailOverAfterConnectionEstablished(t *testing.T) {
	var secondCalls atomic.Int32
	hostile := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// Accept the request, then kill the connection without responding:
		// the trace shows a connection and written bytes, so replay is unsafe.
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("test server does not support hijacking")
			return
		}
		conn, _, err := hijacker.Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}))
	defer hostile.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		secondCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer second.Close()

	srv := newTestServer(t)
	srv.registry.Upsert(routerTestNode("a-hostile", hostile.URL, 100))
	srv.registry.Upsert(routerTestNode("b-second", second.URL, 1))

	rec := httptest.NewRecorder()
	srv.Mux().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/router/v1/completions",
		strings.NewReader(`{"model":"demo","prompt":"test"}`)))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("ambiguous transport failure status = %d, want 502: %s", rec.Code, rec.Body.String())
	}
	if secondCalls.Load() != 0 {
		t.Fatalf("ambiguous failure replayed on second node %d times", secondCalls.Load())
	}
}

func hasEventOnNode(events []router.Event, requestID, nodeID, phase string) bool {
	for _, event := range events {
		if event.RequestID == requestID && event.NodeID == nodeID && event.Phase == phase {
			return true
		}
	}
	return false
}
