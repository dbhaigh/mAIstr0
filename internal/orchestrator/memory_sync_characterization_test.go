package orchestrator

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/memory"
)

func TestMemorySyncGetNegotiationErrorsAndContinuation(t *testing.T) {
	srv := newTestServer(t)
	for _, test := range []struct {
		name, version, cursor, upper string
		status                       int
		prefix                       string
	}{
		{"invalid version", "bad", "", "", 400, "invalid memory sync headers:"},
		{"partial cursor", "3", "e30", "", 400, "invalid memory sync page headers:"},
		{"legacy cursor", "1", "e30", "e30", 400, "memory sync pagination requires protocol version 2"},
		{"empty continuation", "3", "e30", "e30", 200, `{"experiences":[]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/memory/sync", nil)
			req.Header.Set(memory.SyncVersionHeader, test.version)
			req.Header.Set(memory.SyncPageCursorHeader, test.cursor)
			req.Header.Set(memory.SyncPageUpperHeader, test.upper)
			w := httptest.NewRecorder()
			srv.handleMemorySyncGet(w, req)
			if w.Code != test.status || !strings.HasPrefix(w.Body.String(), test.prefix) {
				t.Fatalf("got %d %q", w.Code, w.Body.String())
			}
		})
	}
	if got := srv.metrics.snapshot().syncPages; got != 1 {
		t.Fatalf("counted %d pages, want just the continuation", got)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/memory/sync", nil)
	req.Header.Set(memory.SyncVersionHeader, "bad")
	w := httptest.NewRecorder()
	(&Server{}).handleMemorySyncGet(w, req)
	if w.Code != 200 || w.Header().Get(memory.SyncVersionHeader) != "1" || w.Body.String() != `{"experiences":null,"facts":null,"performances":null,"dialogues":null}` {
		t.Fatalf("absent store: %d %v %s", w.Code, w.Header(), w.Body.String())
	}
}

// Regression for F8: an unreadable memory store must fail node pulls instead
// of answering "no changes", so nodes keep their previous resume point.
func TestMemorySyncGetReportsUnreadableStore(t *testing.T) {
	for _, test := range []struct {
		name       string
		versioned  bool
		watermarks map[string]uint64
	}{
		{name: "protocol v3 incremental", versioned: true, watermarks: map[string]uint64{}},
		{name: "protocol v3 reset fallback", versioned: true, watermarks: map[string]uint64{"orchestrator": 99}},
		{name: "legacy full snapshot"},
	} {
		t.Run(test.name, func(t *testing.T) {
			srv := newTestServer(t)
			store, err := memory.Open(filepath.Join(t.TempDir(), "unreadable.db"), "orchestrator")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.Record(memory.Experience{Description: "hidden"}); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			original := srv.mem
			srv.mem = store
			defer func() { srv.mem = original }()

			request := httptest.NewRequest(http.MethodGet, "/api/memory/sync", nil)
			if test.versioned {
				if err := memory.SetSyncRequestHeaders(request, test.watermarks); err != nil {
					t.Fatal(err)
				}
			}
			response := httptest.NewRecorder()
			srv.Mux().ServeHTTP(response, request)
			if response.Code != http.StatusInternalServerError {
				t.Fatalf("unreadable store sync status = %d body %q, want %d", response.Code, response.Body.String(), http.StatusInternalServerError)
			}
			if got := response.Header().Get(memory.SyncWatermarksHeader); got != "" {
				t.Fatalf("failed sync advertised watermarks %q", got)
			}
		})
	}
}
