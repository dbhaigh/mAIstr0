// Package memorysync owns the wire transport for cluster memory exchange:
// cursor-paged snapshot pulls, multi-page pushes, and page/body decoding.
//
// The node-agent previously hand-rolled its own page loop against the same
// protocol shapes the task-sync transport already implements (watermark
// headers, optional gzip bodies, X-mAIstr0-Sync-Cursor pagination, 204 empty
// responses). This package keeps one implementation so a transport fix lands
// in every memory-exchange path at once.
//
// The memory.Snapshot record merge (MergeSnapshotFrom) is deliberately not
// duplicated here: callers keep their own store-merge semantics.
package memorysync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/memory"
)

// Client is the HTTP surface the sync transport needs. *http.Client satisfies
// it; tests substitute behavior without a network.
type Client interface {
	Do(*http.Request) (*http.Response, error)
}

// Transfer pulls and pushes memory snapshots over the cluster sync protocol.
type Transfer struct {
	// MaxBytes bounds the decoded body size charged per sync exchange.
	MaxBytes int64
	// RemoteName labels the peer in error messages ("peer", "orchestrator").
	RemoteName string
}

// Fetch pulls the peer's full snapshot page by page. It returns the merged
// snapshot, the total body bytes read across pages, the peer's HTTP status
// from the first page (or 204 when the peer skipped the sync entirely), and
// any transport error.
func (transfer Transfer) Fetch(
	ctx context.Context,
	client Client,
	endpoint string,
	watermarks map[string]uint64,
) (memory.Snapshot, int64, int, error) {
	result := emptySnapshot()
	var cursor, upper map[string]uint64
	var totalBytes int64
	var lastStatus int
	for {
		if err := ctx.Err(); err != nil {
			return memory.Snapshot{}, totalBytes, lastStatus, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return memory.Snapshot{}, totalBytes, lastStatus, err
		}
		if err := memory.SetSyncRequestHeaders(request, watermarks); err != nil {
			return memory.Snapshot{}, totalBytes, lastStatus, err
		}
		memory.SetSyncCompressionRequestHeader(request)
		if cursor != nil {
			if err := memory.SetSyncPageRequestHeaders(request, cursor, upper); err != nil {
				return memory.Snapshot{}, totalBytes, lastStatus, err
			}
		}
		response, err := client.Do(request)
		if err != nil {
			return memory.Snapshot{}, totalBytes, lastStatus, err
		}
		lastStatus = response.StatusCode
		version, responseWatermarks, err := memory.ReadSyncResponseHeaders(response)
		if err != nil {
			_ = response.Body.Close()
			return memory.Snapshot{}, totalBytes, lastStatus, err
		}
		nextCursor, more, err := memory.ReadSyncPageResponseHeader(response)
		if err != nil {
			_ = response.Body.Close()
			return memory.Snapshot{}, totalBytes, lastStatus, err
		}
		page, bodyBytes, err := decodeResponse(response, transfer.MaxBytes, version)
		totalBytes += bodyBytes
		if err != nil {
			return memory.Snapshot{}, totalBytes, lastStatus, err
		}
		if version == 0 {
			version = page.SyncVersion
		}
		if more && !memory.SupportsSyncPages(version) {
			return memory.Snapshot{}, totalBytes, lastStatus, fmt.Errorf("%s paginated a memory snapshot without protocol version 2", transfer.remoteName())
		}
		if more && len(nextCursor) == 0 {
			return memory.Snapshot{}, totalBytes, lastStatus, fmt.Errorf("%s returned an empty memory sync page cursor", transfer.remoteName())
		}
		result.Experiences = append(result.Experiences, page.Experiences...)
		result.Facts = append(result.Facts, page.Facts...)
		result.Performances = append(result.Performances, page.Performances...)
		result.Dialogues = append(result.Dialogues, page.Dialogues...)
		if !more {
			result.SyncVersion = version
			result.Watermarks = page.Watermarks
			if result.Watermarks == nil {
				result.Watermarks = responseWatermarks
			}
			return result, totalBytes, lastStatus, nil
		}
		if len(responseWatermarks) == 0 {
			return memory.Snapshot{}, totalBytes, lastStatus, fmt.Errorf("%s omitted memory sync watermarks during pagination", transfer.remoteName())
		}
		cursor = nextCursor
		upper = responseWatermarks
	}
}

// Dispatch pushes pre-encoded snapshot pages one request per body, charging
// every body against the peer protocol's compression rules. It returns the
// total body bytes sent and any transport error.
func (transfer Transfer) Dispatch(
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
		response, err := client.Do(request)
		if err != nil {
			return totalBytes, err
		}
		if response.StatusCode < 200 || response.StatusCode >= 300 {
			message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
			_ = response.Body.Close()
			return totalBytes, fmt.Errorf("%s returned %s: %s", transfer.remoteName(), response.Status, strings.TrimSpace(string(message)))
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

// MarshalPages splits a snapshot into wire bodies no larger than maxBytes,
// measuring the wrapper overhead with an empty base snapshot so the envelope
// is accounted for exactly. wrap encodes one page for the wire (for example,
// a bare snapshot or a node_id-tagged payload).
func MarshalPages(snapshot memory.Snapshot, maxBytes int64, wrap func(memory.Snapshot) ([]byte, error)) ([][]byte, error) {
	base := emptySnapshot()
	base.SyncVersion = snapshot.SyncVersion
	base.Watermarks = snapshot.Watermarks
	baseJSON, err := json.Marshal(base)
	if err != nil {
		return nil, err
	}
	wrappedBase, err := wrap(base)
	if err != nil {
		return nil, err
	}
	envelopeBytes := len(wrappedBase) - len(baseJSON)
	if envelopeBytes < 0 {
		return nil, fmt.Errorf("memory snapshot wrapper is smaller than its payload")
	}
	pages, err := memory.SplitSnapshot(snapshot, maxBytes, envelopeBytes)
	if err != nil {
		return nil, err
	}
	bodies := make([][]byte, 0, len(pages))
	for _, page := range pages {
		body, err := wrap(page)
		if err != nil {
			return nil, err
		}
		if int64(len(body)) > maxBytes {
			return nil, fmt.Errorf("memory snapshot page exceeds the %d-byte sync limit", maxBytes)
		}
		bodies = append(bodies, body)
	}
	return bodies, nil
}

// MarshalBody encodes one snapshot as a wire body, rejecting snapshots that
// exceed maxBytes.
func MarshalBody(snapshot memory.Snapshot, maxBytes int64) ([]byte, error) {
	body, err := json.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxBytes {
		return nil, fmt.Errorf("memory snapshot exceeds the %d-byte sync limit", maxBytes)
	}
	return body, nil
}

// RecordCount reports how many records a snapshot carries across all four
// record kinds; used for logging and empty-snapshot checks.
func RecordCount(snapshot memory.Snapshot) int {
	return len(snapshot.Experiences) + len(snapshot.Facts) + len(snapshot.Performances) + len(snapshot.Dialogues)
}

func decodeResponse(resp *http.Response, maxBytes int64, version int) (memory.Snapshot, int64, error) {
	defer closeutil.Discard(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return memory.Snapshot{}, int64(len(body)), fmt.Errorf("peer returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	if resp.StatusCode == http.StatusNoContent {
		if !memory.SupportsEmptySync(version) {
			return memory.Snapshot{}, 0, fmt.Errorf("peer returned an empty sync response without protocol version %d", memory.SyncCompressionProtocolVersion)
		}
		return emptySnapshot(), 0, nil
	}
	body, err := memory.DecodeSyncBody(resp.Body, resp.Header.Get("Content-Encoding"), version, maxBytes)
	if err != nil {
		return memory.Snapshot{}, 0, err
	}
	var snapshot memory.Snapshot
	if err := json.Unmarshal(body, &snapshot); err != nil {
		return memory.Snapshot{}, int64(len(body)), err
	}
	return snapshot, int64(len(body)), nil
}

func emptySnapshot() memory.Snapshot {
	return memory.Snapshot{
		Experiences:  make([]memory.Experience, 0),
		Facts:        make([]memory.Fact, 0),
		Performances: make([]memory.Performance, 0),
		Dialogues:    make([]memory.DialogueRecord, 0),
	}
}

func (transfer Transfer) remoteName() string {
	if transfer.RemoteName == "" {
		return "remote"
	}
	return transfer.RemoteName
}
