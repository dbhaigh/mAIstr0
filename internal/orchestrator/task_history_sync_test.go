package orchestrator

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/taskmgr"
)

func TestTaskListSyncNegotiatesEmptyAndGzip(t *testing.T) {
	srv := newTestServer(t)
	for _, test := range []struct {
		version int
		status  int
	}{
		{version: memory.SyncPageProtocolVersion, status: http.StatusOK},
		{version: memory.SyncProtocolVersion, status: http.StatusNoContent},
	} {
		request := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
		if err := memory.SetSyncHeadersVersion(request.Header, nil, test.version); err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		srv.Mux().ServeHTTP(response, request)
		if response.Code != test.status {
			t.Fatalf("protocol %d empty task status = %d, want %d", test.version, response.Code, test.status)
		}
		version, _, err := memory.ReadSyncHeaders(response.Header())
		if err != nil {
			t.Fatal(err)
		}
		if version != test.version {
			t.Fatalf("protocol %d task response version = %d", test.version, version)
		}
	}

	if _, err := srv.tasks.CreateChecked(strings.Repeat("task-data ", 300), nil); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	if err := memory.SetSyncHeadersVersion(request.Header, nil, memory.SyncProtocolVersion); err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Accept-Encoding", "gzip")
	response := httptest.NewRecorder()
	srv.Mux().ServeHTTP(response, request)
	if got := response.Header().Get("Content-Encoding"); got != "gzip" {
		t.Fatalf("task sync Content-Encoding = %q, want gzip", got)
	}
	reader, err := gzip.NewReader(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	var tasks []*taskmgr.Task
	if err := json.Unmarshal(body, &tasks); err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 {
		t.Fatalf("decoded task count = %d, want 1", len(tasks))
	}
}

func TestSyncTaskHistoryImportsAndReplicatesCompleteHistory(t *testing.T) {
	peerTasks := taskmgr.NewManager()
	for _, description := range []string{"Older task", "Recent task"} {
		if _, err := peerTasks.CreateChecked(description, nil); err != nil {
			t.Fatal(err)
		}
	}

	var replicated []*taskmgr.Task
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/tasks":
			_ = json.NewEncoder(w).Encode(peerTasks.All())
		case "/tasks/replica":
			if err := json.NewDecoder(r.Body).Decode(&replicated); err != nil {
				t.Errorf("decode replicated task history: %v", err)
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer peer.Close()

	server := &Server{
		registry: cluster.NewRegistry(),
		tasks:    taskmgr.NewManager(),
		nodeClient: &nodeClient{
			client: peer.Client(),
			sync:   peer.Client(),
		},
	}
	server.registry.Upsert(cluster.NodeStatus{ID: "worker", Address: peer.URL})
	server.syncTaskHistory()

	if got := len(server.tasks.All()); got != 2 {
		t.Fatalf("coordinator imported %d tasks, want full history of 2", got)
	}
	if len(replicated) != 2 {
		t.Fatalf("replica received %d tasks, want full history of 2", len(replicated))
	}
}

func TestTaskHistorySyncCommitsOnlyAfterAllPages(t *testing.T) {
	const maxPageBytes = 1024
	remoteTasks := make([]*taskmgr.Task, 4)
	for i := range remoteTasks {
		remoteTasks[i] = &taskmgr.Task{
			ID:          fmt.Sprintf("task-%d", i+1),
			Origin:      "task:worker",
			Sequence:    uint64(i + 1),
			Description: strings.Repeat("history ", 50),
			Status:      taskmgr.StatusCompleted,
		}
	}
	watermarks := taskmgr.SnapshotWatermarks(remoteTasks)
	remote := taskmgr.NewManager()
	if err := remote.ReplaceFromSyncFrom(remoteTasks, "task:worker"); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name         string
		failSecond   bool
		repeatCursor bool
	}{
		{name: "completed transfer"},
		{name: "interrupted transfer", failSecond: true},
		{name: "repeated cursor", repeatCursor: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			followupPages := 0
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/tasks" {
					http.NotFound(w, r)
					return
				}
				cursor, upper, err := memory.ReadSyncPageRequestHeaders(r)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if cursor != nil {
					followupPages++
					if tc.failSecond || (tc.repeatCursor && followupPages > 1) {
						http.Error(w, "injected page failure", http.StatusInternalServerError)
						return
					}
				} else {
					upper = watermarks
				}
				page, err := remote.SyncPageForPeer(memory.SyncPageProtocolVersion, nil, cursor, upper, maxPageBytes)
				if err != nil {
					http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
					return
				}
				nextCursor, more := page.Next, page.More
				if err := memory.SetSyncHeadersVersion(w.Header(), upper, memory.SyncPageProtocolVersion); err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				if more {
					if tc.repeatCursor && cursor != nil {
						nextCursor = cursor
					}
					if err := memory.SetSyncPageResponseHeader(w, nextCursor); err != nil {
						http.Error(w, err.Error(), http.StatusInternalServerError)
						return
					}
				}
				if err := json.NewEncoder(w).Encode(page.Tasks); err != nil {
					t.Errorf("encode task page: %v", err)
				}
			}))
			defer peer.Close()

			registry := cluster.NewRegistry()
			registry.Upsert(cluster.NodeStatus{ID: "worker", Address: peer.URL, Healthy: true})
			store := memory.NewInMemoryStore()
			manager := taskmgr.NewManager()
			syncer := newSyncerComponent(registry, manager, peer.Client(), store, nil)
			syncer.maxBytes = maxPageBytes
			syncer.syncTaskHistory()

			if followupPages == 0 {
				t.Fatal("transfer did not request a follow-up page")
			}
			gotTasks := len(manager.All())
			gotWatermarks := store.PeerWatermarks("worker")
			if tc.failSecond || tc.repeatCursor {
				if followupPages != 1 {
					t.Fatalf("requested %d follow-up pages after a bad second page, want 1", followupPages)
				}
				if gotTasks != 0 || len(gotWatermarks) != 0 {
					t.Fatalf("interrupted transfer applied %d tasks and watermarks %v", gotTasks, gotWatermarks)
				}
				return
			}
			if gotTasks != len(remoteTasks) {
				t.Fatalf("completed transfer applied %d tasks, want %d", gotTasks, len(remoteTasks))
			}
			if gotWatermarks["task:worker"] != uint64(len(remoteTasks)) {
				t.Fatalf("completed transfer watermarks = %v, want task:worker=%d", gotWatermarks, len(remoteTasks))
			}
		})
	}
}

func TestTaskHistoryRejectsRetiredFetchAndAcknowledgesOnlySentSnapshot(t *testing.T) {
	for _, retire := range []bool{true, false} {
		t.Run(fmt.Sprintf("retire=%t", retire), func(t *testing.T) {
			s := newTestServer(t)
			if _, err := s.tasks.CreateChecked("initial", nil); err != nil {
				t.Fatal(err)
			}
			before := s.tasks.Watermarks()
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					if retire {
						s.Retire()
						s.Reinstate()
					}
					if err := memory.SetSyncHeadersVersion(w.Header(), map[string]uint64{"task:worker": 1}, memory.SyncProtocolVersion); err != nil {
						t.Error(err)
					}
					_, _ = io.WriteString(w, `[{"id":"remote","status":"completed","origin":"task:worker","sequence":1}]`)
					return
				}
				if _, err := s.tasks.CreateChecked("new during push", nil); err != nil {
					t.Error(err)
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer peer.Close()
			s.registry.Upsert(cluster.NodeStatus{ID: "worker", Address: peer.URL})
			s.syncTaskHistory()
			_, imported := s.tasks.Get("remote")
			got := s.mem.PeerWatermarks("worker")
			if retire {
				if imported || len(got) != 0 {
					t.Fatalf("stale fetch applied: imported=%t marks=%v", imported, got)
				}
				return
			}
			for origin, sequence := range before {
				if !imported || got[origin] != sequence || s.tasks.Watermarks()[origin] <= sequence {
					t.Fatalf("acknowledged unsent task: before=%v ack=%v current=%v", before, got, s.tasks.Watermarks())
				}
			}
		})
	}
}

func TestSyncTaskHistorySkipsPeersWhenNotElected(t *testing.T) {
	requests := 0
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
	}))
	defer peer.Close()

	syncer := newSyncerComponent(
		cluster.NewRegistry(),
		taskmgr.NewManager(),
		&nodeClient{client: peer.Client()},
		nil,
		func() bool { return false },
	)
	syncer.registry.Upsert(cluster.NodeStatus{ID: "worker", Address: peer.URL, Healthy: true})
	syncer.syncTaskHistory()
	if requests != 0 {
		t.Fatalf("yielded orchestrator made %d peer requests, want none", requests)
	}
}

func TestTaskListDoesNotWaitForPeerHistoryRecovery(t *testing.T) {
	requestStarted := make(chan struct{}, 1)
	releasePeer := make(chan struct{})
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/tasks":
			requestStarted <- struct{}{}
			<-releasePeer
			_ = json.NewEncoder(w).Encode([]*taskmgr.Task{})
		case "/tasks/replica":
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer peer.Close()
	defer close(releasePeer)

	server := &Server{
		registry: cluster.NewRegistry(),
		tasks:    taskmgr.NewManager(),
		nodeClient: &nodeClient{
			client: peer.Client(),
			sync:   peer.Client(),
		},
	}
	server.registry.Upsert(cluster.NodeStatus{ID: "worker", Address: peer.URL})

	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		server.handleListTasks(response, httptest.NewRequest(http.MethodGet, "/api/tasks", nil))
		close(done)
	}()

	select {
	case <-requestStarted:
	case <-time.After(time.Second):
		t.Fatal("task history recovery did not contact the peer")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("task list waited for peer history recovery")
	}
	if response.Code != http.StatusOK {
		t.Fatalf("task list returned %d: %s", response.Code, strings.TrimSpace(response.Body.String()))
	}
}
