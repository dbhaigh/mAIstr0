package orchestrator

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/scheduler"
	"github.com/maistr0/maistr0/internal/taskmgr"
)

func TestDelayedBodylessMutationsAfterReinstatement(t *testing.T) {
	f := newTrustFixture(t)
	s := f.srv
	s.registry.Upsert(cluster.NodeStatus{ID: "worker", Address: "https://worker:7451"})
	if _, err := s.mem.PutFact(memory.Fact{Key: "saved", Scope: "cluster"}); err != nil {
		t.Fatal(err)
	}
	assignments := []scheduler.Assignment{{Subtask: scheduler.Subtask{ID: "step", Description: "Do the step"}}}
	pending, err := s.tasks.CreateChecked("pending", assignments)
	if err != nil {
		t.Fatal(err)
	}
	waiting, err := s.tasks.CreateWithOptionsChecked("approval", assignments, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.tasks.CompleteSubtaskChecked(waiting.ID, "step", "result", nil); err != nil {
		t.Fatal(err)
	}
	mux := s.Mux()
	handler := s.fenceStateChangingRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.Retire()
		s.Reinstate()
		mux.ServeHTTP(w, r)
	}))
	for _, path := range []string{
		"/api/tasks/" + pending.ID + "/cancel",
		"/api/tasks/" + waiting.ID + "/approve",
		"/api/nodes/worker/eject",
		"/api/pairing/pin",
		"/api/memory/prune",
		"/api/memory/facts/saved?scope=cluster",
	} {
		method := http.MethodPost
		if strings.HasPrefix(path, "/api/memory/facts/") {
			method = http.MethodDelete
		}
		r := httptest.NewRequest(method, path, nil)
		r.Host = "localhost"
		r.RemoteAddr = "127.0.0.1:1234"
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s returned %d for retired admission", path, w.Code)
		}
	}
	if got, _ := s.tasks.Get(pending.ID); got.Status != pending.Status {
		t.Error("stale request cancelled task")
	}
	if got, _ := s.tasks.Get(waiting.ID); got.Status != taskmgr.StatusAwaitingApproval {
		t.Error("stale request approved task")
	}
	if _, ok := s.registry.Get("worker"); !ok || len(f.identity.BlockedNodeIDs()) != 0 {
		t.Error("stale request revoked worker")
	}
	if pin, _, _ := f.identity.ActivePairingPIN(); pin != f.pin || len(s.mem.Facts("cluster")) != 1 {
		t.Error("stale request changed pairing or memory state")
	}
}

func TestRetirementInvalidatesOldViewAndPendingWrites(t *testing.T) {
	s := newTestServer(t)
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("stale write reached peer")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer peer.Close()
	s.nodeClient.setTransport(func() *http.Transport { return &http.Transport{} })
	defer s.nodeClient.dispatcher.CloseIdleConnections()
	handler := s.fenceStateChangingRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.Retire()
		s.Reinstate()
		req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, peer.URL+"/execute", nil)
		if err != nil {
			t.Fatal(err)
		}
		if resp, err := s.nodeClient.dispatcher.Do(req); err == nil {
			closeutil.Discard(resp.Body)
			t.Error("outbound dispatch accepted after loss of local authority")
		}
		s.registry.Upsert(cluster.NodeStatus{ID: "peer", Address: peer.URL})
		r.SetPathValue("id", "peer")
		s.handleNodePeerConverse(httptest.NewRecorder(), r)
		w.WriteHeader(http.StatusNoContent)
	}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/tasks", nil))
	request := httptest.NewRequest(http.MethodPost, "/api/tasks", nil)
	request.Header = rec.Header().Clone()
	fresh := httptest.NewRecorder()
	s.fenceStateChangingRequests(http.NotFoundHandler()).ServeHTTP(fresh, request)
	if fresh.Code != http.StatusConflict || fresh.Header().Get(HeaderOrchestratorEpoch) == rec.Header().Get(HeaderOrchestratorEpoch) {
		t.Errorf("stale view after reinstatement: status=%d epoch=%q", fresh.Code, fresh.Header().Get(HeaderOrchestratorEpoch))
	}
	s.SetQuorumReadOnly(true)
	if resp, err := s.nodeClient.managed.Post(peer.URL, "application/json", http.NoBody); err == nil {
		closeutil.Discard(resp.Body)
		t.Error("read-only coordinator sent managed-engine mutation")
	}
}

func TestRegistrationFencedWhileReadingBody(t *testing.T) {
	s := newTestServer(t)
	body := io.MultiReader(retiringReader{s}, strings.NewReader(`{"id":"delayed","address":"https://worker:7451"}`))
	rec := httptest.NewRecorder()
	s.fenceStateChangingRequests(s.Mux()).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/nodes/register", body))
	if _, ok := s.registry.Get("delayed"); ok || rec.Code < 400 {
		t.Fatalf("late registration committed: status=%d registered=%t", rec.Code, ok)
	}
}

type retiringReader struct{ s *Server }

func (r retiringReader) Read([]byte) (int, error) {
	r.s.Retire()
	return 0, io.EOF
}

func TestStateChangingRequestsRejectStaleOrIncompleteViews(t *testing.T) {
	srv := newTestServer(t)
	handler := srv.fenceStateChangingRequests(srv.Mux())
	tests := []struct {
		name  string
		id    string
		epoch string
	}{
		{name: "different orchestrator", id: "orchestrator-old", epoch: srv.orchestratorEpoch},
		{name: "different epoch", id: srv.SelfID(), epoch: "stale-epoch"},
		{name: "incomplete view", id: srv.SelfID()},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/api/agent/sessions",
				strings.NewReader(`{"title":"must not be created","max_steps":1}`))
			request.Header.Set(HeaderOrchestratorID, test.id)
			if test.epoch != "" {
				request.Header.Set(HeaderOrchestratorEpoch, test.epoch)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)

			if response.Code != http.StatusConflict {
				t.Fatalf("POST with stale view returned %d, want 409: %s", response.Code, response.Body.String())
			}
			if !strings.Contains(response.Body.String(), "orchestrator view is stale or incomplete") {
				t.Fatalf("conflict response did not identify the stale view: %s", response.Body.String())
			}
			if response.Header().Get(HeaderOrchestratorID) != srv.SelfID() ||
				response.Header().Get(HeaderOrchestratorEpoch) != srv.orchestratorEpoch {
				t.Fatalf("conflict response omitted current view headers: %#v", response.Header())
			}
		})
	}
}

func TestStateChangingRequestsWithoutViewRemainCompatible(t *testing.T) {
	srv := newTestServer(t)
	handler := srv.fenceStateChangingRequests(srv.Mux())
	request := httptest.NewRequest(http.MethodPost, "/api/agent/sessions",
		strings.NewReader(`{"title":"legacy client","max_steps":1}`))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusCreated {
		t.Fatalf("legacy POST returned %d, want 201: %s", response.Code, response.Body.String())
	}

	request = httptest.NewRequest(http.MethodPost, "/api/agent/sessions",
		strings.NewReader(`{"title":"current client","max_steps":1}`))
	request.Header.Set(HeaderOrchestratorID, srv.SelfID())
	request.Header.Set(HeaderOrchestratorEpoch, srv.orchestratorEpoch)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("POST with current view returned %d, want 201: %s", response.Code, response.Body.String())
	}
}

func TestSystemStatusExposesOrchestratorView(t *testing.T) {
	srv := newTestServer(t)
	handler := srv.fenceStateChangingRequests(srv.Mux())
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/status", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("GET /api/status returned %d: %s", response.Code, response.Body.String())
	}
	if response.Header().Get(HeaderOrchestratorID) != srv.SelfID() ||
		response.Header().Get(HeaderOrchestratorEpoch) != srv.orchestratorEpoch {
		t.Fatalf("status response omitted current view headers: %#v", response.Header())
	}
	if strings.Contains(response.Body.String(), `"orchestrator_id"`) ||
		strings.Contains(response.Body.String(), `"orchestrator_epoch"`) {
		t.Fatalf("status body changed from its existing wire shape: %s", response.Body.String())
	}
}

func TestQuorumReadOnlyRejectsMutationsIncludingPairing(t *testing.T) {
	srv := newTestServer(t)
	srv.SetQuorumReadOnly(true)
	handler := srv.fenceStateChangingRequests(srv.Mux())
	for _, path := range []string{"/api/agent/sessions", "/api/pairing/join"} {
		request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusServiceUnavailable {
			t.Errorf("POST %s status = %d, want 503: %s", path, response.Code, response.Body.String())
		}
	}
	request := httptest.NewRequest(http.MethodGet, "/api/status", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("GET /api/status status = %d, want 200: %s", response.Code, response.Body.String())
	}
}
