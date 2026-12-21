package memorysync

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/syncinterval"
)

// Exchange is the record-type-agnostic slice of the cluster sync wire
// protocol: the cursor-paged GET pull loop and the multi-page POST push
// loop. The memory-snapshot and task-history transports share it so protocol
// fixes (pagination rules, empty-sync semantics, body charging, cancellation)
// land in one place.
type Exchange struct {
	// MaxBytes bounds the decoded body size charged per sync exchange.
	MaxBytes int64
	// RemoteName labels the peer in error messages ("peer", "node").
	RemoteName string
	// Kind nouns the payload in error messages ("memory snapshot",
	// "task history").
	Kind string
}

// FetchResult carries what one complete paged pull produced.
type FetchResult[R any] struct {
	// Records is the caller's accumulated record collection.
	Records R
	// Version is the protocol version the peer negotiated.
	Version int
	// Watermarks are the peer's watermarks for the whole pull.
	Watermarks map[string]uint64
	// TotalBytes is the total decoded body bytes read across pages.
	TotalBytes int64
	// LastStatus is the peer's HTTP status from the final page.
	LastStatus int
}

// FetchOptions tunes FetchPages for the caller's record type.
type FetchOptions[R any] struct {
	// DecodePage turns one decoded body into the caller's page records.
	DecodePage func(body []byte) (R, error)
	// Merge folds a page into the accumulated records.
	Merge func(acc, page R) R
	// VersionOf recovers the protocol version from a page when the peer's
	// response omitted the version header; nil means no fallback.
	VersionOf func(page R) int
	// FinalWatermarks chooses the watermarks reported for the whole pull;
	// nil means the last page's response watermarks.
	FinalWatermarks func(page R, responseWatermarks map[string]uint64) map[string]uint64
}

// FetchPages pulls the peer's snapshot page by page until the peer stops
// paginating. It enforces the shared pagination invariants: page cursors
// require protocol version 2, cursors advance against a fixed upper watermark,
// and 204 empty responses require protocol version 3.
func (exchange Exchange) FetchPages[R any](
	ctx context.Context,
	client Client,
	endpoint string,
	watermarks map[string]uint64,
	opts FetchOptions[R],
) (FetchResult[R], error) {
	var result FetchResult[R]
	var cursor, upper map[string]uint64
	for {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return result, err
		}
		if err := memory.SetSyncRequestHeaders(request, watermarks); err != nil {
			return result, err
		}
		memory.SetSyncCompressionRequestHeader(request)
		if cursor != nil {
			if err := memory.SetSyncPageRequestHeaders(request, cursor, upper); err != nil {
				return result, err
			}
		}
		response, err := client.Do(request)
		if err != nil {
			return result, err
		}
		result.LastStatus = response.StatusCode
		version, responseWatermarks, err := memory.ReadSyncResponseHeaders(response)
		if err != nil {
			_ = response.Body.Close()
			return result, err
		}
		nextCursor, more, err := memory.ReadSyncPageResponseHeader(response)
		if err != nil {
			_ = response.Body.Close()
			return result, err
		}
		page, bodyBytes, err := exchange.decodePage(response, version, opts)
		result.TotalBytes += bodyBytes
		if err != nil {
			return result, err
		}
		if version == 0 && opts.VersionOf != nil {
			version = opts.VersionOf(page)
		}
		if more && !memory.SupportsSyncPages(version) {
			return result, fmt.Errorf("%s paginated a %s without protocol version 2", exchange.remoteName(), exchange.kind())
		}
		if more && len(nextCursor) == 0 {
			return result, fmt.Errorf("%s returned an empty %s page cursor", exchange.remoteName(), exchange.kind())
		}
		if more && len(responseWatermarks) == 0 {
			return result, fmt.Errorf("%s omitted %s watermarks during pagination", exchange.remoteName(), exchange.kind())
		}
		if upper != nil && response.Header.Get(memory.SyncWatermarksHeader) != "" && !maps.Equal(upper, responseWatermarks) {
			return result, fmt.Errorf("%s changed %s watermarks during pagination", exchange.remoteName(), exchange.kind())
		}
		if more {
			if upper == nil {
				upper = responseWatermarks
			}
			if !cursorAdvances(cursor, nextCursor, upper) {
				return result, fmt.Errorf("%s returned a non-advancing or out-of-bounds %s page cursor", exchange.remoteName(), exchange.kind())
			}
		} else {
			if opts.FinalWatermarks != nil {
				responseWatermarks = opts.FinalWatermarks(page, responseWatermarks)
			}
			if upper != nil && !maps.Equal(upper, responseWatermarks) {
				return result, fmt.Errorf("%s returned inconsistent final %s watermarks", exchange.remoteName(), exchange.kind())
			}
		}
		result.Records = opts.Merge(result.Records, page)
		result.Version = version
		if !more {
			result.Watermarks = responseWatermarks
			return result, nil
		}
		cursor = nextCursor
	}
}

func cursorAdvances(previous, next, upper map[string]uint64) bool {
	if syncinterval.WatermarksAdvanced(next, previous) {
		return false
	}
	advanced := false
	for origin, sequence := range next {
		// The pager assigns synthetic positions to legacy records outside the stored watermarks.
		if origin != "legacy" && sequence > upper[origin] {
			return false
		}
		advanced = advanced || sequence > previous[origin]
	}
	return advanced
}

// DispatchBodies pushes pre-encoded wire bodies one request per body,
// charging every body against the peer protocol's compression rules. It
// returns the total body bytes sent and any transport error.
func (exchange Exchange) DispatchBodies(
	ctx context.Context,
	client Client,
	endpoint string,
	bodies [][]byte,
	watermarks map[string]uint64,
	peerVersion int,
) (int64, error) {
	var totalBytes int64
	for _, body := range bodies {
		if err := ctx.Err(); err != nil {
			return totalBytes, err
		}
		body, compressed, err := memory.EncodeSyncBody(body, peerVersion, true)
		if err != nil {
			return totalBytes, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return totalBytes, err
		}
		request.Header.Set("Content-Type", "application/json")
		if compressed {
			request.Header.Set("Content-Encoding", "gzip")
		}
		if err := memory.SetSyncRequestHeaders(request, watermarks); err != nil {
			return totalBytes, err
		}
		if err := httpx.CheckWriteFence(ctx); err != nil {
			return totalBytes, err
		}
		response, err := client.Do(request)
		if err != nil {
			return totalBytes, err
		}
		if response.StatusCode < 200 || response.StatusCode >= 300 {
			message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
			_ = response.Body.Close()
			return totalBytes, fmt.Errorf("%s returned %s: %s", exchange.remoteName(), response.Status, strings.TrimSpace(string(message)))
		}
		_, copyErr := io.Copy(io.Discard, response.Body)
		closeErr := response.Body.Close()
		totalBytes += int64(len(body))
		if copyErr != nil {
			return totalBytes, copyErr
		}
		if closeErr != nil {
			return totalBytes, closeErr
		}
	}
	return totalBytes, nil
}

func (exchange Exchange) decodePage[R any](response *http.Response, version int, opts FetchOptions[R]) (R, int64, error) {
	defer closeutil.Discard(response.Body)
	var zero R
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return zero, int64(len(body)), fmt.Errorf("%s returned %s: %s",
			exchange.remoteName(), response.Status, strings.TrimSpace(string(body)))
	}
	if response.StatusCode == http.StatusNoContent {
		if !memory.SupportsEmptySync(version) {
			return zero, 0, fmt.Errorf("%s returned an empty sync response without protocol version %d",
				exchange.remoteName(), memory.SyncCompressionProtocolVersion)
		}
		return zero, 0, nil
	}
	body, err := memory.DecodeSyncBody(response.Body, response.Header.Get("Content-Encoding"), version, exchange.MaxBytes)
	if err != nil {
		return zero, 0, err
	}
	page, err := opts.DecodePage(body)
	if err != nil {
		return page, int64(len(body)), err
	}
	return page, int64(len(body)), nil
}

func (exchange Exchange) remoteName() string {
	if exchange.RemoteName == "" {
		return "remote"
	}
	return exchange.RemoteName
}

func (exchange Exchange) kind() string {
	if exchange.Kind == "" {
		return "sync"
	}
	return exchange.Kind
}
