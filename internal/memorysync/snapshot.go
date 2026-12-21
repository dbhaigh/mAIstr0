package memorysync

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/maistr0/maistr0/internal/memory"
)

// SnapshotRequest keeps a peer's acknowledged position separate from the
// continuation and pinned upper bound of one in-progress pull.
type SnapshotRequest struct {
	HadCursor  bool
	Version    int
	Watermarks map[string]uint64
	Cursor     map[string]uint64
	Upper      map[string]uint64
}

// ParseSnapshotRequest validates the shared task and memory GET headers.
// The second result identifies the failed stage for endpoint diagnostics.
func ParseSnapshotRequest(r *http.Request, kind string) (SnapshotRequest, string, error) {
	version, watermarks, err := memory.ReadSyncRequestHeaders(r)
	if err != nil {
		return SnapshotRequest{}, "headers", fmt.Errorf("invalid %s sync headers: %w", kind, err)
	}
	cursor, upper, err := memory.ReadSyncPageRequestHeaders(r)
	if err != nil {
		return SnapshotRequest{}, "page_headers", fmt.Errorf("invalid %s sync page headers: %w", kind, err)
	}
	if cursor != nil && !memory.SupportsSyncPages(version) {
		return SnapshotRequest{}, "page_version", fmt.Errorf("%s sync pagination requires protocol version 2", kind)
	}
	return SnapshotRequest{
		HadCursor: r.Header.Get(memory.SyncPageCursorHeader) != "",
		Version:   version, Watermarks: watermarks, Cursor: cursor, Upper: upper,
	}, "", nil
}

// SnapshotResult describes the response already written by ServeSnapshotRequest.
type SnapshotResult struct {
	Status, Records, Bytes int
	Stage                  string
}

// ServeSnapshotRequest serves one authorized memory pull. A nil store with
// a zero request preserves the coordinator's legacy empty response.
func (transfer Transfer) ServeSnapshotRequest(
	w http.ResponseWriter, r *http.Request, request SnapshotRequest, store memory.Store, onPage func(int, bool),
) (SnapshotResult, error) {
	fail := func(stage, prefix string, err error) (SnapshotResult, error) {
		status := http.StatusInternalServerError
		if stage == "page" && errors.Is(err, memory.ErrSyncRecordTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		http.Error(w, prefix+err.Error(), status)
		return SnapshotResult{Status: status, Stage: stage}, err
	}
	var snapshot memory.Snapshot
	var watermarks map[string]uint64
	paged := store != nil && memory.SupportsSyncPages(request.Version)
	var more bool
	if store != nil {
		peer := memory.FilterMemoryWatermarks(request.Watermarks)
		var err error
		if paged {
			var next map[string]uint64
			snapshot, next, watermarks, more, err = memory.LoadSnapshotPageForPeer(
				store, request.Version, peer, request.Cursor, request.Upper, transfer.MaxBytes, 0,
			)
			if err != nil {
				return fail("page", "could not page memory snapshot: ", err)
			}
			if more {
				if err := memory.SetSyncPageResponseHeader(w, next); err != nil {
					return fail("page_cursor", "could not encode memory sync page cursor: ", err)
				}
			}
		} else {
			snapshot, err = memory.LoadSnapshotForPeer(store, request.Version, peer)
			if err != nil {
				return fail("snapshot", "could not read memory snapshot: ", err)
			}
			watermarks = snapshot.Watermarks
		}
	}
	records := RecordCount(snapshot)
	if onPage != nil && paged {
		onPage(records, more)
	}
	if err := memory.SetSyncResponseHeadersForPeer(w, watermarks, request.Version); err != nil {
		return fail("watermarks", "could not encode memory sync watermarks: ", err)
	}
	if memory.SupportsEmptySync(request.Version) && !request.HadCursor && records == 0 {
		w.WriteHeader(http.StatusNoContent)
		return SnapshotResult{Status: http.StatusNoContent}, nil
	}
	n, err := memory.WriteSyncJSON(w, http.StatusOK, snapshot, request.Version, memory.AcceptsSyncCompression(r))
	return SnapshotResult{Status: http.StatusOK, Records: records, Bytes: n}, err
}
