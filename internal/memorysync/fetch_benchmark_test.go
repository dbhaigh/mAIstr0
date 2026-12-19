package memorysync

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/memory"
)

const fetchPageBytes = 1 << 20

func mixedFetchSnapshot(count int) memory.Snapshot {
	const origin = "benchmark"
	s := memory.Snapshot{
		SyncVersion: memory.SyncProtocolVersion,
		Watermarks:  map[string]uint64{origin: uint64(count)},
	}
	at := time.Unix(1_700_000_000, 0).UTC()
	for i := range count / 4 {
		id := strconv.Itoa(i + 1)
		seq := uint64(4*i + 1)
		s.Experiences = append(s.Experiences, memory.Experience{
			ID: uint64(i + 1), Origin: origin, Sequence: seq, Kind: "result",
			Description: strings.Repeat("x", 80) + id, CreatedAt: at,
		})
		s.Facts = append(s.Facts, memory.Fact{
			Key: id, Origin: origin, Sequence: seq + 1, Scope: "cluster",
			Value: "synthetic fact", CreatedAt: at, UpdatedAt: at,
		})
		s.Performances = append(s.Performances, memory.Performance{
			NodeID: id, Origin: origin, Sequence: seq + 2, Model: "synthetic-model",
			TaskType: "general", AvgDurationMs: int64(i), LastUsed: at,
		})
		s.Dialogues = append(s.Dialogues, memory.DialogueRecord{
			ID: id, Origin: origin, Sequence: seq + 3, Participants: []string{origin},
			Turns:     []memory.Turn{{Speaker: origin, Content: "synthetic dialogue", At: at}},
			CreatedAt: at, UpdatedAt: at,
		})
	}
	return s
}

func fetchFixture(tb testing.TB, count int) (*fakeClient, [][]byte, int64) {
	tb.Helper()
	snapshot := mixedFetchSnapshot(count)
	pages, err := memory.SplitSnapshot(snapshot, fetchPageBytes, 0)
	if err != nil {
		tb.Fatal(err)
	}
	client := &fakeClient{requests: make([]*http.Request, 0, len(pages))}
	bodies := make([][]byte, len(pages))
	var total int64
	var position uint64
	for i, page := range pages {
		bodies[i], err = MarshalBody(page, fetchPageBytes)
		if err != nil {
			tb.Fatal(err)
		}
		total += int64(len(bodies[i]))
		headers := httptest.NewRecorder()
		if err := memory.SetSyncResponseHeaders(headers, snapshot.Watermarks); err != nil {
			tb.Fatal(err)
		}
		// One origin with consecutive sequences makes the record count the cursor.
		position += uint64(RecordCount(page))
		if i+1 < len(pages) {
			if err := memory.SetSyncPageResponseHeader(headers, map[string]uint64{"benchmark": position}); err != nil {
				tb.Fatal(err)
			}
		}
		client.responses = append(client.responses, &http.Response{StatusCode: http.StatusOK, Header: headers.Header()})
	}
	return client, bodies, total
}

func BenchmarkMemorySnapshotFetch(b *testing.B) {
	for _, count := range []int{10_000, 100_000} {
		b.Run(strconv.Itoa(count/1000)+"K", func(b *testing.B) {
			client, bodies, total := fetchFixture(b, count)
			transfer := Transfer{MaxBytes: fetchPageBytes}
			fetch := func() memory.Snapshot {
				client.requests = client.requests[:0]
				for i, body := range bodies {
					client.responses[i].Body = io.NopCloser(bytes.NewReader(body))
				}
				got, charged, status, err := transfer.Fetch(b.Context(), client, "https://peer.example/memory/sync", nil)
				if err != nil {
					b.Fatal(err)
				}
				if status != http.StatusOK || charged != total || len(client.requests) != len(bodies) || RecordCount(got) != count {
					b.Fatalf("status=%d bytes=%d pages=%d records=%d", status, charged, len(client.requests), RecordCount(got))
				}
				return got
			}
			if !reflect.DeepEqual(fetch(), mixedFetchSnapshot(count)) {
				b.Fatal("fetched records, order, version or watermarks differ from the source snapshot")
			}
			runtime.GC()
			b.ReportAllocs()
			b.SetBytes(total)
			for b.Loop() {
				fetch()
			}
			b.ReportMetric(float64(len(bodies)), "pages/op")
			b.ReportMetric(float64(count), "records/op")
		})
	}
}
