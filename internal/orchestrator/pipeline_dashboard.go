package orchestrator

import (
	"errors"
	"net/http"

	"github.com/maistr0/maistr0/internal/pipeline"
)

func (s *Server) handlePipelineReshard(w http.ResponseWriter, r *http.Request) {
	model, exists := s.shardedModel(r.PathValue("model_id"))
	if !exists {
		http.NotFound(w, r)
		return
	}
	plan, err := s.pipeline.Reshard(r.Context(), model)
	if err != nil {
		status := pipeline.HTTPStatus(err)
		if errors.Is(err, pipeline.ErrPlanPersistence) {
			status = http.StatusInternalServerError
		}
		http.Error(w, err.Error(), status)
		return
	}
	s.publishSnapshot()
	writeJSON(w, http.StatusOK, map[string]any{"plan": plan})
}
