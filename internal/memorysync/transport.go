// Package memorysync owns the wire transport for cluster sync exchanges:
// cursor-paged snapshot pulls, multi-page pushes, and page/body decoding.
//
// The node-agent previously hand-rolled its own page loop against the same
// protocol shapes the task-sync transport already implements (watermark
// headers, optional gzip bodies, X-mAIstr0-Sync-Cursor pagination, 204 empty
// responses). This package keeps one implementation — Exchange below — so a
// transport fix lands in every sync path at once. Transfer adapts Exchange
// to the memory.Snapshot record shape; task-history transports reuse the
// same Exchange with their own record adapters.
//
// Store-merge semantics (memory.Snapshot merging, task merge/replace rules)
// are deliberately not duplicated here: callers keep them.
package memorysync

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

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

func (transfer Transfer) exchange() Exchange {
	return Exchange{MaxBytes: transfer.MaxBytes, RemoteName: transfer.RemoteName, Kind: "memory snapshot"}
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
	result, err := transfer.exchange().FetchPages(ctx, client, endpoint, watermarks, FetchOptions[memory.Snapshot]{
		DecodePage: func(body []byte) (memory.Snapshot, error) {
			var snapshot memory.Snapshot
			err := json.Unmarshal(body, &snapshot)
			return snapshot, err
		},
		Merge: func(acc, page memory.Snapshot) memory.Snapshot {
			acc.Experiences = append(acc.Experiences, page.Experiences...)
			acc.Facts = append(acc.Facts, page.Facts...)
			acc.Performances = append(acc.Performances, page.Performances...)
			acc.Dialogues = append(acc.Dialogues, page.Dialogues...)
			return acc
		},
		VersionOf: func(page memory.Snapshot) int { return page.SyncVersion },
		FinalWatermarks: func(page memory.Snapshot, responseWatermarks map[string]uint64) map[string]uint64 {
			if page.Watermarks != nil {
				return page.Watermarks
			}
			return responseWatermarks
		},
	})
	if err != nil {
		return memory.Snapshot{}, result.TotalBytes, result.LastStatus, err
	}
	merged := emptySnapshot()
	merged.Experiences = append(merged.Experiences, result.Records.Experiences...)
	merged.Facts = append(merged.Facts, result.Records.Facts...)
	merged.Performances = append(merged.Performances, result.Records.Performances...)
	merged.Dialogues = append(merged.Dialogues, result.Records.Dialogues...)
	merged.SyncVersion = result.Version
	merged.Watermarks = result.Watermarks
	return merged, result.TotalBytes, result.LastStatus, nil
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
	return transfer.exchange().DispatchBodies(ctx, client, endpoint, bodies, watermarks, peerVersion)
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

func emptySnapshot() memory.Snapshot {
	return memory.Snapshot{
		Experiences:  make([]memory.Experience, 0),
		Facts:        make([]memory.Fact, 0),
		Performances: make([]memory.Performance, 0),
		Dialogues:    make([]memory.DialogueRecord, 0),
	}
}
