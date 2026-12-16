package nodeagent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/memorysync"
	"github.com/maistr0/maistr0/internal/syncio"
)

const (
	maxMemorySyncBodyBytes int64 = config.DefaultSyncMaxBytes
)

func (a *Agent) handlePeerMemorySyncGet(w http.ResponseWriter, r *http.Request) {
	peerID := taskSyncPeerID(r)
	if peerID == "" || !a.isClusterMember(peerID) {
		http.Error(w, "memory sync requires a paired cluster member", http.StatusForbidden)
		return
	}
	if a.mem == nil {
		http.Error(w, "memory store unavailable", http.StatusServiceUnavailable)
		return
	}
	peerVersion, watermarks, err := memory.ReadSyncRequestHeaders(r)
	if err != nil {
		http.Error(w, "invalid memory sync headers: "+err.Error(), http.StatusBadRequest)
		return
	}
	cursor, upper, err := memory.ReadSyncPageRequestHeaders(r)
	if err != nil {
		http.Error(w, "invalid memory sync page headers: "+err.Error(), http.StatusBadRequest)
		return
	}
	if cursor != nil && !memory.SupportsSyncPages(peerVersion) {
		http.Error(w, "memory sync pagination requires protocol version 2", http.StatusBadRequest)
		return
	}
	started := time.Now()
	requestID := syncLogRequestID(r)
	logging.FileInfof("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_start %s peer_id=%s body_bytes=unknown",
		syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "none"), peerID)
	response := &syncio.CountingResponseWriter{ResponseWriter: w}
	filteredWatermarks := memory.FilterMemoryWatermarks(watermarks)
	var snapshot memory.Snapshot
	var responseWatermarks map[string]uint64
	if memory.SupportsSyncPages(peerVersion) {
		page, nextCursor, pageUpper, more, err := memory.LoadSnapshotPageForPeer(
			a.mem, peerVersion, filteredWatermarks, cursor, upper, a.cfg.SyncMaxBytes, 0,
		)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, memory.ErrSyncRecordTooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			logging.FileErrorf("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_failed %s peer_id=%s status=%d stage=page error=%v",
				syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "page"), peerID, status, err)
			http.Error(w, "could not page memory snapshot: "+err.Error(), status)
			return
		}
		snapshot = page
		responseWatermarks = pageUpper
		if more {
			if err := memory.SetSyncPageResponseHeader(w, nextCursor); err != nil {
				logging.FileErrorf("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_failed %s peer_id=%s status=%d stage=page_cursor error=%v",
					syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "page_cursor"), peerID, http.StatusInternalServerError, err)
				http.Error(w, "could not encode memory sync page cursor: "+err.Error(), http.StatusInternalServerError)
				return
			}
		}
	} else {
		snapshot, err = memory.LoadSnapshotForPeer(a.mem, peerVersion, filteredWatermarks)
		if err != nil {
			logging.FileErrorf("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_failed %s peer_id=%s status=%d stage=snapshot error=%v",
				syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "snapshot"), peerID, http.StatusInternalServerError, err)
			http.Error(w, "could not read memory snapshot: "+err.Error(), http.StatusInternalServerError)
			return
		}
		responseWatermarks = snapshot.Watermarks
	}
	if err := memory.SetSyncResponseHeadersForPeer(w, responseWatermarks, peerVersion); err != nil {
		http.Error(w, "could not encode memory sync watermarks: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if memory.SupportsEmptySync(peerVersion) && r.Header.Get(memory.SyncPageCursorHeader) == "" && memorySyncRecordCount(snapshot) == 0 {
		w.WriteHeader(http.StatusNoContent)
		logging.FileInfof("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_complete %s peer_id=%s status=%d body_bytes=0 records=0 elapsed=%s",
			syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "none"), peerID, http.StatusNoContent, time.Since(started))
		return
	}
	_, writeErr := memory.WriteSyncJSON(response, http.StatusOK, snapshot, peerVersion, memory.AcceptsSyncCompression(r))
	response.WriteErr = writeErr
	failureClass := "none"
	if response.WriteErr != nil {
		failureClass = "response_write"
	}
	logging.FileErrorf("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_complete %s peer_id=%s status=%d body_bytes=%d elapsed=%s error=%v",
		syncLogFields(requestID, a.cfg.NodeID, time.Since(started), failureClass), peerID, http.StatusOK, response.BytesWritten, time.Since(started), response.WriteErr)
}

func (a *Agent) handlePeerMemorySyncPost(w http.ResponseWriter, r *http.Request) {
	peerID := taskSyncPeerID(r)
	coordinatorID := a.currentElectedOrchestratorID()
	if peerID == "" || peerID != coordinatorID {
		http.Error(w, "memory replica update requires the current coordinator", http.StatusForbidden)
		return
	}
	if a.mem == nil {
		http.Error(w, "memory store unavailable", http.StatusServiceUnavailable)
		return
	}
	started := time.Now()
	requestID := syncLogRequestID(r)
	logging.FileInfof("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=peer->node event=receive_start %s peer_id=%s body_bytes_declared=%d",
		syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "none"), peerID, r.ContentLength)
	decodeStarted := time.Now()
	snapshot, bodyBytes, err := decodeMemorySyncRequest(w, r, a.cfg.SyncMaxBytes)
	if err != nil {
		logging.FileErrorf("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=peer->node event=receive_failed %s peer_id=%s body_bytes=%d status=%d elapsed=%s stage=decode error=%v",
			syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "decode"), peerID, bodyBytes, http.StatusBadRequest, time.Since(started), err)
		http.Error(w, "invalid memory sync payload: "+err.Error(), http.StatusBadRequest)
		return
	}
	decodeElapsed := time.Since(decodeStarted)
	mergeStarted := time.Now()
	if err := a.mem.MergeSnapshotFrom(snapshot, peerID); err != nil {
		logging.FileErrorf("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=peer->node event=receive_failed %s peer_id=%s body_bytes=%d status=%d decode_elapsed=%s merge_elapsed=%s elapsed=%s stage=merge error=%v",
			syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "merge"), peerID, bodyBytes, http.StatusInternalServerError, decodeElapsed, time.Since(mergeStarted), time.Since(started), err)
		http.Error(w, "could not merge cluster memory: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
	logging.FileInfof("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=peer->node event=receive_complete %s peer_id=%s body_bytes=%d status=%d records=%d decode_elapsed=%s merge_elapsed=%s elapsed=%s",
		syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "none"), peerID, bodyBytes, http.StatusNoContent, memorySyncRecordCount(snapshot), decodeElapsed, time.Since(mergeStarted), time.Since(started))
}

func decodeMemorySyncRequest(w http.ResponseWriter, r *http.Request, maxBytes int64) (memory.Snapshot, int64, error) {
	version, _, err := memory.ReadSyncRequestHeaders(r)
	if err != nil {
		return memory.Snapshot{}, 0, err
	}
	reader := &syncio.CountingReadCloser{ReadCloser: r.Body}
	body, err := memory.DecodeSyncBody(
		http.MaxBytesReader(w, reader, maxBytes),
		r.Header.Get("Content-Encoding"),
		version,
		maxBytes,
	)
	if err != nil {
		return memory.Snapshot{}, reader.BytesRead, err
	}
	var snapshot memory.Snapshot
	if err := json.Unmarshal(body, &snapshot); err != nil {
		return memory.Snapshot{}, reader.BytesRead, err
	}
	return snapshot, reader.BytesRead, nil
}

func marshalMemorySnapshotWithLimit(snapshot memory.Snapshot, maxBytes int64) ([]byte, error) {
	return memorysync.MarshalBody(snapshot, maxBytes)
}

func fetchMemorySyncSnapshot(client memorysync.Client, endpoint string, watermarks map[string]uint64, maxBytes int64) (memory.Snapshot, int64, int, error) {
	return fetchMemorySyncSnapshotWithContext(context.Background(), client, endpoint, watermarks, maxBytes)
}

func fetchMemorySyncSnapshotWithContext(ctx context.Context, client memorysync.Client, endpoint string, watermarks map[string]uint64, maxBytes int64) (memory.Snapshot, int64, int, error) {
	return (memorysync.Transfer{MaxBytes: maxBytes, RemoteName: "peer"}).Fetch(ctx, client, endpoint, watermarks)
}

func marshalMemorySnapshotPages(snapshot memory.Snapshot, maxBytes int64, wrap func(memory.Snapshot) ([]byte, error)) ([][]byte, error) {
	return memorysync.MarshalPages(snapshot, maxBytes, wrap)
}

func postMemorySnapshotPages(client memorysync.Client, endpoint string, bodies [][]byte, watermarks map[string]uint64, peerVersion int) (int64, error) {
	return postMemorySnapshotPagesWithContext(context.Background(), client, endpoint, bodies, watermarks, peerVersion)
}

func postMemorySnapshotPagesWithContext(ctx context.Context, client memorysync.Client, endpoint string, bodies [][]byte, watermarks map[string]uint64, peerVersion int) (int64, error) {
	return (memorysync.Transfer{MaxBytes: maxMemorySyncBodyBytes, RemoteName: "peer"}).Dispatch(ctx, client, endpoint, bodies, watermarks, peerVersion)
}

func memorySyncRecordCount(snapshot memory.Snapshot) int {
	return len(snapshot.Experiences) + len(snapshot.Facts) + len(snapshot.Performances) + len(snapshot.Dialogues)
}

func memorySyncChanges(store memory.Store) <-chan struct{} {
	if source, ok := store.(memory.ChangeSource); ok {
		return source.Changes()
	}
	return nil
}

func memorySyncWatermarks(store memory.Store) map[string]uint64 {
	if store == nil {
		return nil
	}
	return store.Watermarks()
}

// syncPeerMemory makes the elected node a relay for memory in standalone
// peer clusters. Joined nodes use the orchestrator as their memory relay.
func (a *Agent) syncPeerMemory() {
	a.orchestratorLink.syncer.syncPeerMemory()
}
