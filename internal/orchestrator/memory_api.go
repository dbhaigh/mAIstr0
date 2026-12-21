package orchestrator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/maistr0/maistr0/internal/logging"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/memorysync"
	"github.com/maistr0/maistr0/internal/syncio"
)

func (s *Server) handleMemoryExperiences(w http.ResponseWriter, r *http.Request) {
	pageRequest, err := parseHistoryPageRequest(r, "experiences", "q", "task_type", "node_id", "model", "tool", "success_only")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if s.mem == nil {
		if pageRequest.Active {
			writeHistoryPage(w, pageRequest, []memory.Experience{}, memory.HistoryCursor{}, false, s.maxSyncBytes())
			return
		}
		writeJSON(w, http.StatusOK, []memory.Experience{})
		return
	}
	if pageRequest.Active {
		successOnly := r.URL.Query().Get("success_only")
		if successOnly != "" && successOnly != "true" && successOnly != "false" {
			http.Error(w, "success_only must be true or false", http.StatusBadRequest)
			return
		}
		if r.URL.Query().Has("cursor") && pageRequest.Cursor.ID == 0 {
			http.Error(w, "cursor is missing its experience position", http.StatusBadRequest)
			return
		}
		pager, ok := s.mem.(memory.HistoryPager)
		if !ok {
			http.Error(w, "cursor paging is not supported by the memory store", http.StatusNotImplemented)
			return
		}
		page, err := pager.ExperiencesPage(memory.SearchFilter{
			Query:       r.URL.Query().Get("q"),
			TaskType:    r.URL.Query().Get("task_type"),
			NodeID:      r.URL.Query().Get("node_id"),
			Model:       r.URL.Query().Get("model"),
			Tool:        r.URL.Query().Get("tool"),
			SuccessOnly: successOnly == "true",
		}, memory.PageOptions{
			Cursor: pageRequest.memoryCursor(), Limit: pageRequest.Limit,
			MaxBytes: historyPagePayloadLimit(s.maxSyncBytes()),
		})
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, memory.ErrPageRecordTooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			http.Error(w, "could not read experience page: "+err.Error(), status)
			return
		}
		writeHistoryPage(w, pageRequest, page.Items, page.NextCursor, page.HasMore, s.maxSyncBytes())
		return
	}
	limit := intQuery(r, "limit", 50)
	if q := r.URL.Query().Get("q"); q != "" {
		writeJSON(w, http.StatusOK, s.mem.Recall(memory.SearchFilter{
			Query:       q,
			TaskType:    r.URL.Query().Get("task_type"),
			NodeID:      r.URL.Query().Get("node_id"),
			Model:       r.URL.Query().Get("model"),
			SuccessOnly: r.URL.Query().Get("success_only") == "true",
			Limit:       limit,
		}))
		return
	}
	writeJSON(w, http.StatusOK, s.mem.Experiences(limit))
}

func (s *Server) handleMemoryInsights(w http.ResponseWriter, r *http.Request) {
	if s.mem == nil {
		writeJSON(w, http.StatusOK, memory.Insights{})
		return
	}
	writeJSON(w, http.StatusOK, s.mem.Insights())
}

func (s *Server) handleMemoryRecommendations(w http.ResponseWriter, r *http.Request) {
	if s.mem == nil {
		writeJSON(w, http.StatusOK, []memory.Recommendation{})
		return
	}
	writeJSON(w, http.StatusOK, s.mem.Recommend(r.URL.Query().Get("task_type"), intQuery(r, "limit", 10)))
}

func (s *Server) handleMemoryFactsGet(w http.ResponseWriter, r *http.Request) {
	pageRequest, err := parseHistoryPageRequest(r, "facts", "scope")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if s.mem == nil {
		if pageRequest.Active {
			writeHistoryPage(w, pageRequest, []memory.Fact{}, memory.HistoryCursor{}, false, s.maxSyncBytes())
			return
		}
		writeJSON(w, http.StatusOK, []memory.Fact{})
		return
	}
	if pageRequest.Active {
		if r.URL.Query().Has("cursor") && pageRequest.Cursor.Key == "" {
			http.Error(w, "cursor is missing its fact position", http.StatusBadRequest)
			return
		}
		pager, ok := s.mem.(memory.HistoryPager)
		if !ok {
			http.Error(w, "cursor paging is not supported by the memory store", http.StatusNotImplemented)
			return
		}
		page, err := pager.FactsPage(r.URL.Query().Get("scope"), memory.PageOptions{
			Cursor: pageRequest.memoryCursor(), Limit: pageRequest.Limit,
			MaxBytes: historyPagePayloadLimit(s.maxSyncBytes()),
		})
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, memory.ErrPageRecordTooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			http.Error(w, "could not read fact page: "+err.Error(), status)
			return
		}
		writeHistoryPage(w, pageRequest, page.Items, page.NextCursor, page.HasMore, s.maxSyncBytes())
		return
	}
	writeJSON(w, http.StatusOK, s.mem.Facts(r.URL.Query().Get("scope")))
}

func (s *Server) handleMemoryFactsPost(w http.ResponseWriter, r *http.Request) {
	if s.mem == nil {
		writeError(w, apperr.UnavailableError(errors.New("memory store unavailable")))
		return
	}
	f, err := httpx.DecodeJSON[memory.Fact](
		w, r, httpx.SmallJSONBodyBytes,
	)
	if err != nil {
		writeError(w, apperr.Invalid(err))
		return
	}
	if f.Source == "" {
		f.Source = s.SelfID()
	}
	if !requireCurrentWrite(w, r) {
		return
	}
	saved, err := s.mem.PutFact(f)
	if err != nil {
		writeError(w, apperr.Invalid(err))
		return
	}
	s.publishSnapshot()
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleMemoryFactDelete(w http.ResponseWriter, r *http.Request) {
	if s.mem == nil {
		writeError(w, apperr.UnavailableError(errors.New("memory store unavailable")))
		return
	}
	scope := r.URL.Query().Get("scope")
	if !requireCurrentWrite(w, r) {
		return
	}
	if err := s.mem.DeleteFact(scope, r.PathValue("key")); err != nil {
		writeError(w, apperr.InternalError(err))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleMemoryDialogues(w http.ResponseWriter, r *http.Request) {
	pageRequest, err := parseHistoryPageRequest(r, "dialogues")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if s.mem == nil {
		if pageRequest.Active {
			writeHistoryPage(w, pageRequest, []memory.DialogueRecord{}, memory.HistoryCursor{}, false, s.maxSyncBytes())
			return
		}
		writeJSON(w, http.StatusOK, []memory.DialogueRecord{})
		return
	}
	if pageRequest.Active {
		if r.URL.Query().Has("cursor") && pageRequest.Cursor.Key == "" {
			http.Error(w, "cursor is missing its dialogue position", http.StatusBadRequest)
			return
		}
		pager, ok := s.mem.(memory.HistoryPager)
		if !ok {
			http.Error(w, "cursor paging is not supported by the memory store", http.StatusNotImplemented)
			return
		}
		page, err := pager.DialoguesPage(memory.PageOptions{
			Cursor: pageRequest.memoryCursor(), Limit: pageRequest.Limit,
			MaxBytes: historyPagePayloadLimit(s.maxSyncBytes()),
		})
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, memory.ErrPageRecordTooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			http.Error(w, "could not read dialogue page: "+err.Error(), status)
			return
		}
		writeHistoryPage(w, pageRequest, page.Items, page.NextCursor, page.HasMore, s.maxSyncBytes())
		return
	}
	writeJSON(w, http.StatusOK, s.mem.Dialogues(intQuery(r, "limit", 30)))
}

func (s *Server) handleMemoryDialogueGet(w http.ResponseWriter, r *http.Request) {
	if s.mem == nil {
		writeError(w, apperr.UnavailableError(errors.New("memory store unavailable")))
		return
	}
	d, err := s.mem.Dialogue(r.PathValue("id"))
	if err != nil {
		writeError(w, apperr.NotFoundError(errors.New("dialogue not found")))
		return
	}
	writeJSON(w, http.StatusOK, d)
}

type memorySyncRequest struct {
	NodeID       string               `json:"node_id"`
	Snapshot     memory.Snapshot      `json:"snapshot"`
	Performances []memory.Performance `json:"performances"` // legacy node payload
}

// handleMemorySync ingests a node's locally-learned performance aggregates
// so the orchestrator's routing improves from every node's experience, not
// just the work it dispatched itself.
func (s *Server) handleMemorySync(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	requestID := syncLogRequestID(r)
	nodeID := syncLogNodeID(r)
	reader := &syncio.CountingReadCloser{ReadCloser: r.Body}
	logging.FileInfof("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=node->orchestrator event=receive_start %s remote=%s body_bytes_declared=%d",
		syncLogFields(requestID, nodeID, time.Since(started), "none"), r.RemoteAddr, r.ContentLength)
	if s.mem == nil {
		w.WriteHeader(http.StatusNoContent)
		logging.FileInfof("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=node->orchestrator event=receive_complete %s remote=%s status=%d body_bytes=%d elapsed=%s",
			syncLogFields(requestID, nodeID, time.Since(started), "none"), r.RemoteAddr, http.StatusNoContent, reader.BytesRead, time.Since(started))
		return
	}
	peerVersion, _, err := memory.ReadSyncRequestHeaders(r)
	if err != nil {
		writeError(w, apperr.Invalid(err))
		return
	}
	var req memorySyncRequest
	decodeStarted := time.Now()
	body, err := memory.DecodeSyncBody(
		http.MaxBytesReader(w, reader, s.maxSyncBytes()),
		r.Header.Get("Content-Encoding"),
		peerVersion,
		s.maxSyncBytes(),
	)
	if err == nil {
		err = json.Unmarshal(body, &req)
	}
	if err != nil {
		status := http.StatusBadRequest
		var maxBytesError *http.MaxBytesError
		if errors.As(err, &maxBytesError) || errors.Is(err, memory.ErrSyncBodyTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		if strings.TrimSpace(req.NodeID) != "" {
			nodeID = req.NodeID
		}
		logging.FileErrorf("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=node->orchestrator event=receive_failed %s remote=%s status=%d body_bytes=%d elapsed=%s stage=decode error=%v",
			syncLogFields(requestID, nodeID, time.Since(started), "decode"), r.RemoteAddr, status, reader.BytesRead, time.Since(started), err)
		if status == http.StatusBadRequest {
			writeError(w, apperr.Invalid(err))
		} else {
			http.Error(w, err.Error(), status)
		}
		return
	}
	decodeElapsed := time.Since(decodeStarted)
	if strings.TrimSpace(req.NodeID) != "" {
		nodeID = req.NodeID
	}
	snapshot := req.Snapshot
	if len(req.Performances) > 0 {
		snapshot.Performances = append(snapshot.Performances, req.Performances...)
	}
	if !requireCurrentWrite(w, r) {
		return
	}
	mergeStarted := time.Now()
	if err := s.mem.MergeSnapshotFrom(snapshot, req.NodeID); err != nil {
		logging.FileErrorf("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=node->orchestrator event=receive_failed %s remote=%s status=%d body_bytes=%d decode_elapsed=%s merge_elapsed=%s elapsed=%s stage=merge error=%v",
			syncLogFields(requestID, nodeID, time.Since(started), "merge"), r.RemoteAddr, apperr.StatusCode(apperr.InternalError(err)), reader.BytesRead, decodeElapsed, time.Since(mergeStarted), time.Since(started), err)
		writeError(w, apperr.InternalError(err))
		return
	}
	mergeElapsed := time.Since(mergeStarted)
	response := &syncio.CountingResponseWriter{ResponseWriter: w}
	records := memorysync.RecordCount(snapshot)
	writeJSON(response, http.StatusOK, map[string]any{
		"merged":  records,
		"node_id": req.NodeID,
	})
	logging.FileInfof("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=node->orchestrator event=receive_complete %s remote=%s status=%d body_bytes=%d records=%d decode_elapsed=%s merge_elapsed=%s elapsed=%s response_body_bytes=%d",
		syncLogFields(requestID, nodeID, time.Since(started), "none"), r.RemoteAddr, http.StatusOK, reader.BytesRead,
		records,
		decodeElapsed, mergeElapsed, time.Since(started), response.BytesWritten)
	if response.WriteErr != nil {
		logging.FileErrorf("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=node->orchestrator event=receive_failed %s remote=%s stage=response error=%v",
			syncLogFields(requestID, nodeID, time.Since(started), "response"), r.RemoteAddr, response.WriteErr)
	}
}

func (s *Server) handleMemorySyncGet(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	requestID := syncLogRequestID(r)
	nodeID := syncLogNodeID(r)
	logging.FileInfof("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=orchestrator->node event=send_start %s remote=%s body_bytes=unknown",
		syncLogFields(requestID, nodeID, time.Since(started), "none"), r.RemoteAddr)
	var request memorysync.SnapshotRequest
	if s.mem != nil {
		parsed, stage, err := memorysync.ParseSnapshotRequest(r, "memory")
		if err != nil {
			class := "header_validation"
			if stage == "page_version" {
				class = "unsupported_page_version"
			}
			logging.FileErrorf("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=orchestrator->node event=send_failed %s remote=%s status=%d stage=%s error=%v",
				syncLogFields(requestID, nodeID, time.Since(started), class), r.RemoteAddr, http.StatusBadRequest, stage, err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		request = parsed
	}
	transfer := memorysync.Transfer{MaxBytes: s.maxSyncBytes()}
	result, err := transfer.ServeSnapshotRequest(w, r, request, s.mem, func(records int, more bool) {
		s.metrics.recordSyncPage()
		logging.FileInfof("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=orchestrator->node event=page_served %s remote=%s records=%d more=%t",
			syncLogFields(requestID, nodeID, time.Since(started), "none"), r.RemoteAddr, records, more)
	})
	if result.Stage != "" {
		class := result.Stage
		if class == "watermarks" {
			class = "response_headers"
		}
		logging.FileErrorf("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=orchestrator->node event=send_failed %s remote=%s status=%d stage=%s error=%v",
			syncLogFields(requestID, nodeID, time.Since(started), class), r.RemoteAddr, result.Status, result.Stage, err)
		return
	}
	if result.Status == http.StatusNoContent {
		logging.FileInfof("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=orchestrator->node event=send_complete %s remote=%s status=%d body_bytes=0 records=0 elapsed=%s",
			syncLogFields(requestID, nodeID, time.Since(started), "none"), r.RemoteAddr, http.StatusNoContent, time.Since(started))
		return
	}
	failureClass := "none"
	if err != nil {
		failureClass = "response_write"
	}
	logging.FileErrorf("orchestrator", "FILE_ONLY: orchestrator: memory sync direction=orchestrator->node event=send_complete %s remote=%s status=%d body_bytes=%d records=%d elapsed=%s error=%v",
		syncLogFields(requestID, nodeID, time.Since(started), failureClass), r.RemoteAddr, result.Status, result.Bytes,
		result.Records, time.Since(started), err)
}

func (s *Server) handleMemoryPrune(w http.ResponseWriter, r *http.Request) {
	if s.mem == nil {
		writeError(w, apperr.UnavailableError(errors.New("memory store unavailable")))
		return
	}
	days := intQuery(r, "older_than_days", 30)
	if !requireCurrentWrite(w, r) {
		return
	}
	removed, err := s.mem.Prune(time.Duration(days) * 24 * time.Hour)
	if err != nil {
		writeError(w, apperr.InternalError(err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"removed": removed})
}

// handleNodePeerConverse asks a node to open a direct LLM-to-LLM
// conversation with another node and relays the transcript back.
func (s *Server) handleNodePeerConverse(w http.ResponseWriter, r *http.Request) {
	n, ok := s.registry.Get(r.PathValue("id"))
	if !ok || !n.Healthy {
		writeError(w, apperr.NotFoundError(errors.New("node not found or offline")))
		return
	}
	body, err := httpx.ReadBody(w, r, httpx.InferenceJSONBodyBytes)
	if err != nil {
		writeError(w, apperr.Invalid(err))
		return
	}
	resp, err := s.nodeClientPort().PostDispatch(r.Context(), n.Address+"/peer/converse", "application/json", bytes.NewReader(body))
	if err != nil {
		writeError(w, apperr.UpstreamError(fmt.Errorf("node unreachable: %w", err)))
		return
	}
	defer closeutil.Discard(resp.Body)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	if err := httpx.NewStreamWriter(w).Copy(resp.Body, nil); err != nil {
		logging.Errorf("orchestrator", "orchestrator: stream node peer conversation: %v", err)
	}
}

func intQuery(r *http.Request, key string, def int) int {
	v := r.URL.Query().Get(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}
