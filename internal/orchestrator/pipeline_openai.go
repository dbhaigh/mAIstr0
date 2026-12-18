package orchestrator

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/engine"
	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/pipeline"
)

func openAIChatCompletionResponse(model, output, prompt, identity string) map[string]any {
	return map[string]any{
		"id":                 "chatcmpl-" + identity,
		"object":             "chat.completion",
		"created":            time.Now().Unix(),
		"model":              model,
		"system_fingerprint": "maistr0-" + identity,
		"choices": []map[string]any{
			{
				"index": 0,
				"message": map[string]string{
					"role": "assistant", "content": output,
				},
				"finish_reason": "stop",
			},
		},
		"usage": map[string]int{
			"prompt_tokens": len(prompt) / 4, "completion_tokens": len(output) / 4,
			"total_tokens": (len(prompt) + len(output)) / 4,
		},
	}
}

func (s *Server) handleShardedOpenAIChatCompletion(
	w http.ResponseWriter,
	r *http.Request,
	model config.ShardedModelConfig,
	prompt string,
	options engine.GenerationOptions,
	streaming bool,
) {
	if !streaming {
		output, err := s.runShardedPipelineWithTimeout(r.Context(), model, prompt, options, nil)
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			writeOpenAIPipelineError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, openAIChatCompletionResponse(
			model.LogicalID, output, prompt, "pipeline",
		))
		return
	}

	stream := newOpenAIStreamWriter(w, model.LogicalID)
	_, err := s.runShardedPipelineWithTimeout(r.Context(), model, prompt, options, func(token string) error {
		payload, err := json.Marshal(map[string]string{"output": token})
		if err != nil {
			return err
		}
		frame := append(append([]byte("data: "), payload...), '\n', '\n')
		_, err = stream.Write(frame)
		return err
	})
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if stream.status == 0 {
			writeOpenAIPipelineError(w, err)
			return
		}
		payload, marshalErr := json.Marshal(map[string]string{"error": err.Error()})
		if marshalErr != nil {
			logging.Errorf("orchestrator", "orchestrator: encode pipeline stream error: %v", marshalErr)
			return
		}
		_, writeErr := stream.Write(append(append([]byte("data: "), payload...), '\n', '\n'))
		if writeErr != nil {
			logging.Errorf("orchestrator", "orchestrator: write pipeline stream error: %v", writeErr)
		}
		return
	}
	if stream.status == 0 {
		stream.WriteHeader(http.StatusOK)
	}
	stream.finish()
}

func writeOpenAIPipelineError(w http.ResponseWriter, err error) {
	writeJSON(w, pipeline.HTTPStatus(err), map[string]any{
		"error": map[string]string{"message": err.Error(), "type": "server_error"},
	})
}

func (s *Server) runShardedPipelineWithTimeout(
	requestCtx context.Context,
	model config.ShardedModelConfig,
	prompt string,
	options engine.GenerationOptions,
	onToken func(string) error,
) (string, error) {
	timeout := s.dispatcher.dispatchTimeout
	if timeout <= 0 {
		return s.pipeline.Run(requestCtx, model, prompt, options, onToken)
	}
	ctx, cancel := context.WithTimeout(requestCtx, timeout)
	defer cancel()
	return s.pipeline.Run(ctx, model, prompt, options, onToken)
}
