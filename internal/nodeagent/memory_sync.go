package nodeagent

import (
	"context"
	"encoding/json"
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
	request, _, err := memorysync.ParseSnapshotRequest(r, "memory")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	started := time.Now()
	requestID := syncLogRequestID(r)
	logging.FileInfof("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_start %s peer_id=%s body_bytes=unknown",
		syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "none"), peerID)
	transfer := memorysync.Transfer{MaxBytes: a.cfg.SyncMaxBytes}
	result, err := transfer.ServeSnapshotRequest(w, r, request, a.mem, nil)
	if result.Stage != "" {
		logging.FileErrorf("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_failed %s peer_id=%s status=%d stage=%s error=%v",
			syncLogFields(requestID, a.cfg.NodeID, time.Since(started), result.Stage), peerID, result.Status, result.Stage, err)
		return
	}
	if result.Status == http.StatusNoContent {
		logging.FileInfof("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_complete %s peer_id=%s status=%d body_bytes=0 records=0 elapsed=%s",
			syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "none"), peerID, http.StatusNoContent, time.Since(started))
		return
	}
	failureClass := "none"
	if err != nil {
		failureClass = "response_write"
	}
	logging.FileErrorf("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=node->peer event=send_complete %s peer_id=%s status=%d body_bytes=%d elapsed=%s error=%v",
		syncLogFields(requestID, a.cfg.NodeID, time.Since(started), failureClass), peerID, result.Status, result.Bytes, time.Since(started), err)
}

func (a *Agent) handlePeerMemorySyncPost(w http.ResponseWriter, r *http.Request) {
	peerID := taskSyncPeerID(r)
	view := a.orchestratorLink.selection()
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
	if !a.requireCurrentReplicaSource(w, r, peerID, view) {
		return
	}
	mergeStarted := time.Now()
	if err := a.mem.MergeSnapshotFrom(snapshot, peerID); err != nil {
		logging.FileErrorf("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=peer->node event=receive_failed %s peer_id=%s body_bytes=%d status=%d decode_elapsed=%s merge_elapsed=%s elapsed=%s stage=merge error=%v",
			syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "merge"), peerID, bodyBytes, http.StatusInternalServerError, decodeElapsed, time.Since(mergeStarted), time.Since(started), err)
		http.Error(w, "could not merge cluster memory: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
	logging.FileInfof("nodeagent", "FILE_ONLY: nodeagent: memory sync direction=peer->node event=receive_complete %s peer_id=%s body_bytes=%d status=%d records=%d decode_elapsed=%s merge_elapsed=%s elapsed=%s",
		syncLogFields(requestID, a.cfg.NodeID, time.Since(started), "none"), peerID, bodyBytes, http.StatusNoContent, memorysync.RecordCount(snapshot), decodeElapsed, time.Since(mergeStarted), time.Since(started))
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
