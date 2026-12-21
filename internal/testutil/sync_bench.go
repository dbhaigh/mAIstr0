package testutil

import (
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
)

// SyncScaleEnv enables the 500K and 1M record sync benchmarks, which need
// several GiB of memory and minutes per sample.
const SyncScaleEnv = "MAISTR0_SYNC_BENCH_LARGE"

// SyncBenchmarkSizes returns the record counts shared by sync benchmarks.
func SyncBenchmarkSizes() []int {
	sizes := []int{10_000, 100_000}
	if os.Getenv(SyncScaleEnv) == "1" {
		sizes = append(sizes, 500_000, 1_000_000)
	}
	return sizes
}

// SizeName formats a record count as a benchmark name such as "10K" or "1M".
func SizeName(count int) string {
	if count >= 1_000_000 && count%1_000_000 == 0 {
		return strconv.Itoa(count/1_000_000) + "M"
	}
	if count >= 1_000 && count%1_000 == 0 {
		return strconv.Itoa(count/1_000) + "K"
	}
	return strconv.Itoa(count)
}

// HandlerClient serves requests in process through an http.Handler. Each
// response is fully buffered, as it would be after a network round trip.
type HandlerClient struct {
	Handler http.Handler
}

func (c HandlerClient) Do(request *http.Request) (*http.Response, error) {
	recorder := httptest.NewRecorder()
	c.Handler.ServeHTTP(recorder, request)
	return recorder.Result(), nil
}

// RoundTrip lets an http.Client use the handler as its transport.
func (c HandlerClient) RoundTrip(request *http.Request) (*http.Response, error) {
	return c.Do(request)
}

// BenchmarkSyncNetwork measures a complete pull over loopback TCP/TLS, then
// isolates transport by replaying the same GETs and compressed responses
// without page generation, compression, decompression or JSON decoding.
func BenchmarkSyncNetwork(b *testing.B, count int, handler http.Handler, cursorHeader string,
	fetch func(*testing.B, *http.Client, string) any,
) {
	var requests []*http.Request
	pages := make(map[string]*httptest.ResponseRecorder)
	var wire int64
	capture := HandlerClient{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
		page := w.(*httptest.ResponseRecorder)
		requests = append(requests, r)
		pages[r.Header.Get(cursorHeader)] = page
		wire += int64(page.Body.Len())
	})}
	fetch(b, &http.Client{Transport: capture}, "https://peer")
	if len(requests) != len(pages) || wire == 0 {
		b.Fatal("missing page body or repeated request cursor")
	}

	run := func(b *testing.B, op func() any) {
		op() // Establish the TLS connection outside the measurement.
		usage := MeasureHeap(op)
		var latencies Latencies
		var gcs GCCount
		gcs.Start()
		b.SetBytes(wire)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			start := b.Elapsed()
			op()
			latencies.Record(b.Elapsed() - start)
		}
		b.StopTimer()
		gcs.Report(b)
		usage.Report(b)
		latencies.Report(b, len(pages))
		b.ReportMetric(float64(len(pages)), "pages/op")
		b.ReportMetric(float64(wire), "wire-bytes/op")
		b.ReportMetric(float64(count)*float64(b.N)/b.Elapsed().Seconds(), "records/s")
	}
	b.Run("pull", func(b *testing.B) {
		server := httptest.NewTLSServer(handler)
		defer server.Close()
		run(b, func() any { return fetch(b, server.Client(), server.URL) })
	})
	b.Run("wire", func(b *testing.B) {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			page := pages[r.Header.Get(cursorHeader)]
			if page == nil {
				http.Error(w, "unknown cursor", http.StatusBadRequest)
				return
			}
			maps.Copy(w.Header(), page.Header())
			w.WriteHeader(page.Code)
			if _, err := w.Write(page.Body.Bytes()); err != nil {
				b.Error(err)
			}
		}))
		defer server.Close()
		run(b, func() any {
			var read int64
			for _, original := range requests {
				req, err := http.NewRequestWithContext(b.Context(), http.MethodGet, server.URL+original.URL.Path, nil)
				if err != nil {
					b.Fatal(err)
				}
				req.Header = original.Header.Clone()
				resp, err := server.Client().Do(req)
				if err != nil {
					b.Fatal(err)
				}
				n, readErr := io.Copy(io.Discard, resp.Body)
				closeErr := resp.Body.Close()
				if readErr != nil || closeErr != nil || resp.StatusCode != http.StatusOK {
					b.Fatalf("status=%d read=%v close=%v", resp.StatusCode, readErr, closeErr)
				}
				read += n
			}
			if read != wire {
				b.Fatalf("received %d body bytes, want %d", read, wire)
			}
			return nil
		})
	})
}
