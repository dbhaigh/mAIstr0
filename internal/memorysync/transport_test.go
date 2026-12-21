package memorysync

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/memory"
)

// fakeClient serves canned responses and records requests.
type fakeClient struct {
	responses []*http.Response
	errs      []error
	requests  []*http.Request
}

func (c *fakeClient) Do(req *http.Request) (*http.Response, error) {
	c.requests = append(c.requests, req)
	idx := len(c.requests) - 1
	if idx < len(c.errs) && c.errs[idx] != nil {
		return nil, c.errs[idx]
	}
	if idx < len(c.responses) {
		return c.responses[idx], nil
	}
	return &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(strings.NewReader(""))}, nil
}

func snapshotResponse(t *testing.T, snapshot memory.Snapshot, version int, cursor map[string]uint64, watermarks map[string]uint64) *http.Response {
	t.Helper()
	body, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	response := &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body)), Header: make(http.Header)}
	response.Header.Set(memory.SyncVersionHeader, itoa(version))
	if watermarks != nil {
		encoded, err := json.Marshal(watermarks)
		if err != nil {
			t.Fatal(err)
		}
		response.Header.Set(memory.SyncWatermarksHeader, base64.RawURLEncoding.EncodeToString(encoded))
	}
	if cursor != nil {
		encoded, err := json.Marshal(cursor)
		if err != nil {
			t.Fatal(err)
		}
		response.Header.Set(memory.SyncPageCursorHeader, base64.RawURLEncoding.EncodeToString(encoded))
	}
	return response
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	digits := ""
	for v > 0 {
		digits = string(rune('0'+v%10)) + digits
		v /= 10
	}
	return digits
}

func sampleSnapshot(n int) memory.Snapshot {
	snapshot := emptySnapshot()
	for i := 0; i < n; i++ {
		snapshot.Experiences = append(snapshot.Experiences, memory.Experience{
			ID:          uint64(i + 1),
			Kind:        "tool",
			Description: strings.Repeat("x", 40),
			CreatedAt:   time.Unix(int64(i), 0).UTC(),
		})
		snapshot.Facts = append(snapshot.Facts, memory.Fact{
			Key:       "k" + itoa(i),
			Value:     "v",
			Hits:      i,
			CreatedAt: time.Unix(int64(i), 0).UTC(),
			UpdatedAt: time.Unix(int64(i), 0).UTC(),
		})
	}
	return snapshot
}

func TestServeSnapshotPinsUpperAcrossConcurrentAppend(t *testing.T) {
	store := memory.NewInMemoryStore()
	record := func(label string) {
		t.Helper()
		if _, err := store.Record(memory.Experience{Description: label + strings.Repeat("x", 700)}); err != nil {
			t.Fatal(err)
		}
	}
	record("first")
	record("second")
	upper := store.Watermarks()
	request := httptest.NewRequest(http.MethodGet, "/memory/sync", nil)
	if err := memory.SetSyncRequestHeaders(request, nil); err != nil {
		t.Fatal(err)
	}
	transfer := Transfer{MaxBytes: 1200}
	for i, label := range []string{"first", "second"} {
		parsed, _, err := ParseSnapshotRequest(request, "memory")
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		result, err := transfer.ServeSnapshotRequest(w, request, parsed, store, nil)
		if err != nil || w.Code != 200 || w.Body.Len() != result.Bytes || result.Records != 1 {
			t.Fatalf("page %d: %+v, %v, status=%d", i, result, err, w.Code)
		}
		var page memory.Snapshot
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || len(page.Experiences) != 1 || !strings.HasPrefix(page.Experiences[0].Description, label) {
			t.Fatalf("page %d: incorrect records: %v", i, err)
		}
		_, through, err := memory.ReadSyncHeaders(w.Header())
		if err != nil || !maps.Equal(upper, through) {
			t.Fatalf("page %d: upper changed to %v: %v", i, through, err)
		}
		cursor, more, err := memory.ReadSyncPageResponseHeader(w.Result())
		if err != nil || more != (i == 0) {
			t.Fatalf("page %d: more=%v: %v", i, more, err)
		}
		if more {
			record("later")
			if err := memory.SetSyncPageRequestHeaders(request, cursor, through); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestFetchSinglePage(t *testing.T) {
	snapshot := sampleSnapshot(3)
	snapshot.SyncVersion = memory.SyncProtocolVersion
	snapshot.Watermarks = map[string]uint64{"experiences": 3}
	client := &fakeClient{responses: []*http.Response{
		snapshotResponse(t, snapshot, memory.SyncProtocolVersion, nil, snapshot.Watermarks),
	}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	got, bodyBytes, status, err := transfer.Fetch(context.Background(), client, "https://peer.example/memory/sync", nil)
	if err != nil {
		t.Fatal(err)
	}
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200", status)
	}
	if bodyBytes == 0 {
		t.Fatal("body bytes not charged")
	}
	if len(got.Experiences) != 3 || len(got.Facts) != 3 {
		t.Fatalf("unexpected merge: %+v", got)
	}
	if got.SyncVersion != memory.SyncProtocolVersion {
		t.Fatalf("sync version = %d", got.SyncVersion)
	}
}

func TestFetchPagination(t *testing.T) {
	first := sampleSnapshot(2)
	second := sampleSnapshot(1)
	for i := range second.Experiences {
		second.Experiences[i].ID = first.Experiences[len(first.Experiences)-1].ID + 1
	}
	watermarks := map[string]uint64{"experiences": 3, "facts": 3}
	nextCursor := map[string]uint64{"experiences": 2, "facts": 2}
	client := &fakeClient{responses: []*http.Response{
		snapshotResponse(t, first, memory.SyncPageProtocolVersion, nextCursor, watermarks),
		snapshotResponse(t, second, memory.SyncPageProtocolVersion, nil, watermarks),
	}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	got, _, _, err := transfer.Fetch(context.Background(), client, "https://peer.example/memory/sync", map[string]uint64{"experiences": 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Experiences) != 3 || len(got.Facts) != 3 {
		t.Fatalf("expected merged 3+3 records, got %d/%d", len(got.Experiences), len(got.Facts))
	}
	if len(client.requests) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(client.requests))
	}
	// The second request must carry the page cursor and upper watermarks.
	cursor, upper, err := memory.ReadSyncPageRequestHeaders(client.requests[1])
	if err != nil {
		t.Fatal(err)
	}
	if cursor["experiences"] != nextCursor["experiences"] || upper["experiences"] != watermarks["experiences"] {
		t.Fatalf("second request headers wrong: cursor=%v upper=%v", cursor, upper)
	}
	// The first request must carry the initial watermarks.
	_, initialWatermarks, err := memory.ReadSyncRequestHeaders(client.requests[0])
	if err != nil {
		t.Fatal(err)
	}
	if initialWatermarks["experiences"] != 1 {
		t.Fatalf("initial watermarks not sent: %v", initialWatermarks)
	}
}

func TestFetchRejectsInconsistentContinuation(t *testing.T) {
	upper := map[string]uint64{"a": 3, "b": 2}
	changed := map[string]uint64{"a": 4, "b": 2}
	cursor := map[string]uint64{"a": 2}
	for _, tc := range []struct {
		name   string
		next   map[string]uint64
		header map[string]uint64
		body   map[string]uint64
	}{
		{"repeated", cursor, upper, nil},
		{"regression with progress", map[string]uint64{"a": 1, "b": 1}, upper, nil},
		{"lost origin", map[string]uint64{"b": 1}, upper, nil},
		{"beyond upper", map[string]uint64{"a": 4}, upper, nil},
		{"changed upper", map[string]uint64{"a": 3}, changed, nil},
		{"changed final header", nil, changed, upper},
		{"changed final body", nil, upper, changed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := sampleSnapshot(1)
			page.Watermarks = tc.body
			client := &fakeClient{responses: []*http.Response{
				snapshotResponse(t, sampleSnapshot(1), memory.SyncPageProtocolVersion, cursor, upper),
				snapshotResponse(t, page, memory.SyncPageProtocolVersion, tc.next, tc.header),
				snapshotResponse(t, sampleSnapshot(1), memory.SyncPageProtocolVersion, nil, upper),
			}}
			transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
			got, charged, status, err := transfer.Fetch(t.Context(), client, "https://peer.example/sync", nil)
			if err == nil || !strings.Contains(err.Error(), "peer") || !strings.Contains(err.Error(), "memory snapshot") {
				t.Fatalf("expected attributed protocol error, got %v", err)
			}
			if len(client.requests) != 2 || RecordCount(got) != 0 || got.Watermarks != nil {
				t.Fatalf("invalid transfer: requests=%d records=%d watermarks=%v", len(client.requests), RecordCount(got), got.Watermarks)
			}
			if status != http.StatusOK || charged == 0 {
				t.Fatalf("lost response accounting: status=%d bytes=%d", status, charged)
			}
		})
	}
}

func TestFetchProgressAcrossOriginsWithFinalBodyWatermarks(t *testing.T) {
	upper := map[string]uint64{"a": 2, "b": 3}
	last := sampleSnapshot(1)
	last.Watermarks = upper
	last.SyncVersion = memory.SyncPageProtocolVersion
	final := snapshotResponse(t, last, memory.SyncPageProtocolVersion, nil, nil)
	final.Header.Del(memory.SyncVersionHeader)
	client := &fakeClient{responses: []*http.Response{
		snapshotResponse(t, sampleSnapshot(1), memory.SyncPageProtocolVersion, map[string]uint64{"a": 2}, upper),
		snapshotResponse(t, sampleSnapshot(1), memory.SyncPageProtocolVersion, map[string]uint64{"a": 2, "b": 1, "legacy": 1}, upper),
		final,
	}}
	transfer := Transfer{MaxBytes: 1 << 20}
	got, _, _, err := transfer.Fetch(t.Context(), client, "https://peer.example/sync", map[string]uint64{"a": 9})
	if err != nil || !maps.Equal(got.Watermarks, upper) || len(got.Experiences) != 3 || got.SyncVersion != memory.SyncPageProtocolVersion {
		t.Fatalf("valid full snapshot fallback: count=%d upper=%v version=%d err=%v", len(got.Experiences), got.Watermarks, got.SyncVersion, err)
	}
}

func TestFetchPaginationWithoutVersionIsRejected(t *testing.T) {
	snapshot := sampleSnapshot(1)
	client := &fakeClient{responses: []*http.Response{
		snapshotResponse(t, snapshot, memory.FirstSyncProtocolVersion, map[string]uint64{"experiences": 1}, map[string]uint64{"experiences": 1}),
	}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	_, _, _, err := transfer.Fetch(context.Background(), client, "https://peer.example/memory/sync", nil)
	if err == nil || !strings.Contains(err.Error(), "without protocol version 2") {
		t.Fatalf("expected pagination protocol error, got %v", err)
	}
}

func TestFetchEmptyCursorIsRejected(t *testing.T) {
	snapshot := sampleSnapshot(1)
	response := snapshotResponse(t, snapshot, memory.SyncProtocolVersion, map[string]uint64{}, map[string]uint64{"experiences": 1})
	client := &fakeClient{responses: []*http.Response{response}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	_, _, _, err := transfer.Fetch(context.Background(), client, "https://peer.example/memory/sync", nil)
	if !strings.Contains(err.Error(), "empty memory snapshot page cursor") {
		t.Fatalf("expected empty-cursor error, got %v", err)
	}
	if !strings.Contains(err.Error(), "peer returned") {
		t.Fatalf("expected peer attribution in error, got %v", err)
	}
}

func TestFetchNoContentEmptySync(t *testing.T) {
	response := &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(strings.NewReader("")), Header: make(http.Header)}
	response.Header.Set(memory.SyncVersionHeader, itoa(memory.SyncCompressionProtocolVersion))
	client := &fakeClient{responses: []*http.Response{response}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	got, bodyBytes, status, err := transfer.Fetch(context.Background(), client, "https://peer.example/memory/sync", nil)
	if err != nil {
		t.Fatal(err)
	}
	if status != http.StatusNoContent || bodyBytes != 0 {
		t.Fatalf("status=%d bytes=%d", status, bodyBytes)
	}
	checkEmptyFetchArrays(t, got)
}

func TestFetchEmptyPageEncodesArrays(t *testing.T) {
	client := &fakeClient{responses: []*http.Response{
		snapshotResponse(t, memory.Snapshot{}, memory.SyncProtocolVersion, nil, nil),
	}}
	got, bodyBytes, status, err := (Transfer{MaxBytes: 1 << 20}).Fetch(t.Context(), client, "https://peer.example/memory/sync", nil)
	if err != nil || status != http.StatusOK || bodyBytes == 0 {
		t.Fatalf("status=%d bytes=%d err=%v", status, bodyBytes, err)
	}
	checkEmptyFetchArrays(t, got)
}

func checkEmptyFetchArrays(t *testing.T, got memory.Snapshot) {
	t.Helper()
	body, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"experiences", "facts", "performances", "dialogues"} {
		if !bytes.Contains(body, []byte(`"`+field+`":[]`)) {
			t.Errorf("expected an empty array for %s", field)
		}
	}
}

func TestFetchNoContentWithoutVersionRejected(t *testing.T) {
	response := &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(strings.NewReader("")), Header: make(http.Header)}
	client := &fakeClient{responses: []*http.Response{response}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	_, _, _, err := transfer.Fetch(context.Background(), client, "https://peer.example/memory/sync", nil)
	if err == nil || !strings.Contains(err.Error(), "empty sync response") {
		t.Fatalf("expected empty-sync protocol error, got %v", err)
	}
}

func TestFetchErrorStatusPropagates(t *testing.T) {
	response := &http.Response{StatusCode: http.StatusInternalServerError, Status: "500 Internal Server Error", Body: io.NopCloser(strings.NewReader("boom")), Header: make(http.Header)}
	response.Header.Set(memory.SyncVersionHeader, itoa(memory.SyncProtocolVersion))
	client := &fakeClient{responses: []*http.Response{response}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	_, _, _, err := transfer.Fetch(context.Background(), client, "https://peer.example/memory/sync", nil)
	if err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("expected status error, got %v", err)
	}
}

func TestFetchTransportErrorPropagates(t *testing.T) {
	client := &fakeClient{errs: []error{context.DeadlineExceeded}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	_, _, _, err := transfer.Fetch(context.Background(), client, "https://peer.example/memory/sync", nil)
	if err == nil {
		t.Fatal("expected transport error")
	}
}

func TestFetchRespectsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	client := &fakeClient{}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	_, _, _, err := transfer.Fetch(ctx, client, "https://peer.example/memory/sync", nil)
	if err == nil {
		t.Fatal("expected cancellation error")
	}
	if len(client.requests) != 0 {
		t.Fatalf("canceled context should not issue requests, got %d", len(client.requests))
	}
}

func TestFetchBodySizeCharged(t *testing.T) {
	snapshot := sampleSnapshot(5)
	client := &fakeClient{responses: []*http.Response{
		snapshotResponse(t, snapshot, memory.SyncProtocolVersion, nil, snapshot.Watermarks),
	}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	_, bodyBytes, _, err := transfer.Fetch(context.Background(), client, "https://peer.example/memory/sync", nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(snapshot)
	if bodyBytes != int64(len(body)) {
		t.Fatalf("charged %d bytes, want %d", bodyBytes, len(body))
	}
}

func TestDispatchSendsAllBodies(t *testing.T) {
	bodies := [][]byte{[]byte(`{"a":1}`), []byte(`{"b":2}`)}
	var sent [][]byte
	client := &fakeClient{}
	// Record request bodies by wrapping Do.
	recording := &recordingClient{inner: client, sent: &sent}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	total, err := transfer.Dispatch(context.Background(), recording, "https://peer.example/memory/sync", bodies, map[string]uint64{"experiences": 2}, memory.SyncProtocolVersion)
	if err != nil {
		t.Fatal(err)
	}
	if len(sent) != 2 {
		t.Fatalf("expected 2 sends, got %d", len(sent))
	}
	if total != int64(len(sent[0])+len(sent[1])) {
		t.Fatalf("total bytes = %d", total)
	}
}

func TestDispatchErrorStatus(t *testing.T) {
	response := &http.Response{StatusCode: http.StatusConflict, Status: "409 Conflict", Body: io.NopCloser(strings.NewReader("busy")), Header: make(http.Header)}
	client := &fakeClient{responses: []*http.Response{response}}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	_, err := transfer.Dispatch(context.Background(), client, "https://peer.example/memory/sync", [][]byte{[]byte("{}")}, nil, memory.SyncProtocolVersion)
	if err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected status error, got %v", err)
	}
}

func TestDispatchContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	client := &fakeClient{}
	transfer := Transfer{MaxBytes: 1 << 20, RemoteName: "peer"}
	_, err := transfer.Dispatch(ctx, client, "https://peer.example/memory/sync", [][]byte{[]byte("{}")}, nil, memory.SyncProtocolVersion)
	if err == nil {
		t.Fatal("expected cancellation error")
	}
}

type recordingClient struct {
	inner *fakeClient
	sent  *[][]byte
}

func (c *recordingClient) Do(req *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(req.Body)
	*c.sent = append(*c.sent, body)
	req.Body = io.NopCloser(bytes.NewReader(body))
	return c.inner.Do(req)
}

func TestMarshalBodyLimit(t *testing.T) {
	snapshot := sampleSnapshot(2)
	body, err := MarshalBody(snapshot, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var decoded memory.Snapshot
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Experiences) != 2 {
		t.Fatalf("round-trip lost records")
	}
	_, err = MarshalBody(snapshot, 1)
	if err == nil || !strings.Contains(err.Error(), "sync limit") {
		t.Fatalf("expected limit error, got %v", err)
	}
}

func TestMarshalPagesSplitsAndEnvelopes(t *testing.T) {
	snapshot := sampleSnapshot(10)
	snapshot.SyncVersion = memory.SyncProtocolVersion
	snapshot.Watermarks = map[string]uint64{"experiences": 10}
	wrap := func(s memory.Snapshot) ([]byte, error) { return json.Marshal(s) }
	pages, err := MarshalPages(snapshot, 600, wrap)
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) < 2 {
		t.Fatalf("expected multiple pages for a small limit, got %d", len(pages))
	}
	for i, page := range pages {
		if int64(len(page)) > 600 {
			t.Fatalf("page %d exceeds limit: %d", i, len(page))
		}
	}
	// Reconstructing the merged record set must preserve all experiences.
	total := 0
	for _, page := range pages {
		var decoded memory.Snapshot
		if err := json.Unmarshal(page, &decoded); err != nil {
			t.Fatal(err)
		}
		total += len(decoded.Experiences)
	}
	if total != 10 {
		t.Fatalf("pages lost records: %d of 10", total)
	}
}

func TestMarshalPagesRejectsOversizedWrapper(t *testing.T) {
	snapshot := sampleSnapshot(1)
	// A wrap that inflates beyond the limit must be rejected.
	wrap := func(s memory.Snapshot) ([]byte, error) {
		body, err := json.Marshal(s)
		if err != nil {
			return nil, err
		}
		return append(body, bytes.Repeat([]byte("x"), 100)...), nil
	}
	_, err := MarshalPages(snapshot, 50, wrap)
	if err == nil {
		t.Fatal("expected oversized-page error")
	}
}

func TestRecordCount(t *testing.T) {
	snapshot := sampleSnapshot(2)
	snapshot.Performances = append(snapshot.Performances, memory.Performance{NodeID: "n1"})
	snapshot.Dialogues = append(snapshot.Dialogues, memory.DialogueRecord{ID: "d1"})
	if got := RecordCount(snapshot); got != 6 {
		t.Fatalf("RecordCount = %d, want 6", got)
	}
}
