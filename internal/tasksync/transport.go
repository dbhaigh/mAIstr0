package tasksync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/memorysync"
	"github.com/maistr0/maistr0/internal/taskmgr"
)

// Client is the HTTP surface the task transport needs; it is an alias of
// memorysync.Client so callers share one HTTP client abstraction.
type Client = memorysync.Client

type Snapshot struct {
	Version    int
	Watermarks map[string]uint64
}

type SnapshotSource interface {
	SnapshotAndWatermarksForPeer(int, map[string]uint64) ([]*taskmgr.Task, map[string]uint64)
}

type PageResult struct {
	Records  int
	More     bool
	Duration time.Duration
}

type SnapshotRequest struct {
	HadCursor  bool
	Version    int
	Watermarks map[string]uint64
	Cursor     map[string]uint64
	Upper      map[string]uint64
}

type Transfer struct {
	MaxBytes   int64
	RemoteName string
}

// exchange adapts the shared record-agnostic sync protocol to task history.
func (transfer Transfer) exchange() memorysync.Exchange {
	return memorysync.Exchange{
		MaxBytes:   transfer.MaxBytes,
		RemoteName: transfer.RemoteName,
		Kind:       "task history",
	}
}

func ParseSnapshotRequest(r *http.Request) (SnapshotRequest, error) {
	request := SnapshotRequest{HadCursor: r.Header.Get(memory.SyncPageCursorHeader) != ""}
	version, watermarks, err := memory.ReadSyncRequestHeaders(r)
	if err != nil {
		return SnapshotRequest{}, fmt.Errorf("invalid task sync headers: %w", err)
	}
	cursor, upper, err := memory.ReadSyncPageRequestHeaders(r)
	if err != nil {
		return SnapshotRequest{}, fmt.Errorf("invalid task sync page headers: %w", err)
	}
	if cursor != nil && !memory.SupportsSyncPages(version) {
		return SnapshotRequest{}, errors.New("task sync pagination requires protocol version 2")
	}
	request.Version = version
	request.Watermarks = watermarks
	request.Cursor = cursor
	request.Upper = upper
	return request, nil
}

// Fetch pulls the peer's task history page by page through the shared sync
// Exchange. It returns the accumulated tasks, the negotiated protocol
// version and watermarks, and any transport error.
func (transfer Transfer) Fetch(
	ctx context.Context,
	client Client,
	endpoint string,
	requestWatermarks map[string]uint64,
) ([]*taskmgr.Task, Snapshot, error) {
	result, err := transfer.exchange().FetchPages(ctx, client, endpoint, requestWatermarks, memorysync.FetchOptions[[]*taskmgr.Task]{
		DecodePage: func(body []byte) ([]*taskmgr.Task, error) {
			var tasks []*taskmgr.Task
			err := json.Unmarshal(body, &tasks)
			return tasks, err
		},
		Merge: func(acc, page []*taskmgr.Task) []*taskmgr.Task {
			return append(acc, page...)
		},
	})
	if err != nil {
		return nil, Snapshot{}, err
	}
	return result.Records, Snapshot{Version: result.Version, Watermarks: result.Watermarks}, nil
}

// Dispatch splits tasks into wire-sized pages and pushes them through the
// shared sync Exchange, one request per body.
func (transfer Transfer) Dispatch(
	ctx context.Context,
	client Client,
	endpoint string,
	tasks []*taskmgr.Task,
	watermarks map[string]uint64,
	peerVersion int,
) error {
	if len(tasks) == 0 {
		return nil
	}
	pages, err := taskmgr.SplitTasks(tasks, transfer.MaxBytes)
	if err != nil {
		return err
	}
	bodies := make([][]byte, 0, len(pages))
	for _, page := range pages {
		body, err := json.Marshal(page)
		if err != nil {
			return err
		}
		if int64(len(body)) > transfer.MaxBytes {
			return fmt.Errorf("task history page exceeds the %d-byte sync limit", transfer.MaxBytes)
		}
		bodies = append(bodies, body)
	}
	_, err = transfer.exchange().DispatchBodies(ctx, client, endpoint, bodies, watermarks, peerVersion)
	return err
}

func (transfer Transfer) ServeSnapshot(
	w http.ResponseWriter,
	r *http.Request,
	source SnapshotSource,
	onPage func(PageResult),
) error {
	request, err := ParseSnapshotRequest(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil
	}
	return transfer.ServeSnapshotRequest(w, r, request, source, onPage)
}

func (transfer Transfer) ServeSnapshotRequest(
	w http.ResponseWriter,
	r *http.Request,
	request SnapshotRequest,
	source SnapshotSource,
	onPage func(PageResult),
) error {
	version := request.Version
	cursor := request.Cursor
	upper := request.Upper
	if cursor != nil && !memory.SupportsSyncPages(version) {
		http.Error(w, "task sync pagination requires protocol version 2", http.StatusBadRequest)
		return nil
	}
	tasks, currentWatermarks := source.SnapshotAndWatermarksForPeer(
		version, taskmgr.FilterTaskWatermarks(request.Watermarks),
	)
	if memory.SupportsSyncPages(version) {
		pageStarted := time.Now()
		if cursor == nil {
			cursor = make(map[string]uint64)
			upper = currentWatermarks
		}
		page, nextCursor, more, err := taskmgr.PageTasks(tasks, cursor, upper, transfer.MaxBytes)
		if err != nil {
			http.Error(w, "could not page task history: "+err.Error(), http.StatusRequestEntityTooLarge)
			return nil
		}
		tasks = page
		currentWatermarks = upper
		if more {
			if err := memory.SetSyncPageResponseHeader(w, nextCursor); err != nil {
				http.Error(w, "could not encode task sync page cursor: "+err.Error(), http.StatusInternalServerError)
				return nil
			}
		}
		if onPage != nil {
			onPage(PageResult{Records: len(tasks), More: more, Duration: time.Since(pageStarted)})
		}
	}
	if err := memory.SetSyncResponseHeadersForPeer(w, currentWatermarks, version); err != nil {
		http.Error(w, "could not encode task sync watermarks: "+err.Error(), http.StatusInternalServerError)
		return nil
	}
	if memory.SupportsEmptySync(version) && !request.HadCursor && len(tasks) == 0 {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	_, err := memory.WriteSyncJSON(w, http.StatusOK, tasks, version, memory.AcceptsSyncCompression(r))
	return err
}
