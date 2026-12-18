package orchestrator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/compat"
	"github.com/maistr0/maistr0/internal/inferroute"
)

func (s *Server) handleOllamaTags(w http.ResponseWriter, r *http.Request) {
	request, err := parseModelListRequest(r, "ollama-models", true)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	type modelInfo struct {
		Name       string         `json:"name"`
		Model      string         `json:"model"`
		ModifiedAt time.Time      `json:"modified_at"`
		Size       int64          `json:"size"`
		Digest     string         `json:"digest"`
		Details    map[string]any `json:"details"`
	}
	if request.Page.Active {
		page, err := s.modelListingsPage(request, "ollama-models", false)
		if err != nil {
			http.Error(w, "could not list model page: "+err.Error(), http.StatusInternalServerError)
			return
		}
		list := make([]modelInfo, len(page.models))
		now := time.Now().UTC()
		for index, model := range page.models {
			list[index] = modelInfo{
				Name: model.Name, Model: model.Name, ModifiedAt: now,
				Digest: model.Name, Details: map[string]any{"family": model.Engine},
			}
		}
		writeModelListResponse(w, request, list, page.next, page.hasMore, nil)
		return
	}
	_, backend := s.currentAgent()
	snapshot := s.modelInventorySnapshot(backend)
	models := filterModelInfos(snapshot.models, request.Filters)
	list := make([]modelInfo, 0, len(models))
	seen := make(map[string]bool)
	for _, model := range models {
		if seen[model.Name] {
			continue
		}
		seen[model.Name] = true
		list = append(list, modelInfo{
			Name: model.Name, Model: model.Name, ModifiedAt: time.Now().UTC(),
			Digest: model.Name, Details: map[string]any{"family": model.Engine},
		})
	}
	writeModelListResponse(w, request, list, cluster.ModelListingPosition{}, false, map[string]any{"models": list})
}

func (s *Server) handleOllamaChat(w http.ResponseWriter, r *http.Request) {
	request, err := compat.DecodeRequest[compat.OllamaChatRequest](w, r, 4<<20)
	if err != nil {
		compat.WriteError(w, apperr.Invalid(err), compat.OllamaChat)
		return
	}
	if len(request.Messages) == 0 {
		compat.WriteError(w, apperr.Invalid(errors.New("messages is required")), compat.OllamaChat)
		return
	}
	var prompt strings.Builder
	for _, message := range request.Messages {
		switch message.Role {
		case "system", "user", "assistant", "tool":
			fmt.Fprintf(&prompt, "<|im_start|>%s\n%s<|im_end|>\n", message.Role, message.Content)
		default:
			compat.WriteError(w, apperr.Invalid(fmt.Errorf("unsupported message role: %s", message.Role)), compat.OllamaChat)
			return
		}
	}
	prompt.WriteString("<|im_start|>assistant\n")
	temperature, maxTokens := compat.OllamaGenerationOptions(request.Options)
	stream := request.Stream == nil || *request.Stream
	s.generateCompat(w, r, generateAPIRequest{
		Model: request.Model, Prompt: prompt.String(), Temperature: temperature, MaxTokens: maxTokens,
	}, stream, compat.OllamaChat)
}

func (s *Server) handleOllamaGenerate(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if err != nil {
		compat.WriteError(w, apperr.Invalid(err), compat.OllamaGenerate)
		return
	}
	var shape map[string]json.RawMessage
	r.Body = io.NopCloser(bytes.NewReader(raw))
	if err := json.Unmarshal(raw, &shape); err != nil {
		s.handleGenerate(w, r)
		return
	}
	_, hasStream := shape["stream"]
	_, hasOptions := shape["options"]
	_, hasFormat := shape["format"]
	_, hasKeepAlive := shape["keep_alive"]
	_, hasSystem := shape["system"]
	ollamaClient := strings.Contains(strings.ToLower(r.UserAgent()), "ollama")
	if !hasStream && !hasOptions && !hasFormat && !hasKeepAlive && !hasSystem && !ollamaClient {
		if _, err := compat.DecodePayload[generateAPIRequest](raw); err != nil {
			writeJSONError(w, apperr.Invalid(err), generateAPIResponse{Error: err.Error()})
			return
		}
		s.handleGenerate(w, r)
		return
	}
	request, err := compat.DecodePayload[compat.OllamaGenerateRequest](raw)
	if err != nil {
		compat.WriteError(w, apperr.Invalid(err), compat.OllamaGenerate)
		return
	}
	if strings.TrimSpace(request.Prompt) == "" {
		compat.WriteError(w, apperr.Invalid(errors.New("prompt is required")), compat.OllamaGenerate)
		return
	}
	temperature, maxTokens := compat.OllamaGenerationOptions(request.Options)
	stream := request.Stream == nil || *request.Stream
	s.generateCompat(w, r, generateAPIRequest{
		Model: request.Model, Prompt: request.Prompt, System: request.System,
		Temperature: temperature, MaxTokens: maxTokens,
	}, stream, compat.OllamaGenerate)
}

func (s *Server) handleAnthropicMessages(w http.ResponseWriter, r *http.Request) {
	request, err := compat.DecodeRequest[compat.AnthropicRequest](w, r, 4<<20)
	if err != nil {
		compat.WriteError(w, apperr.Invalid(err), compat.Anthropic)
		return
	}
	if request.MaxTokens <= 0 {
		compat.WriteError(w, apperr.Invalid(errors.New("max_tokens must be greater than zero")), compat.Anthropic)
		return
	}
	system, err := compat.AnthropicText(request.System)
	if err != nil {
		compat.WriteError(w, apperr.Invalid(fmt.Errorf("system: %w", err)), compat.Anthropic)
		return
	}
	if len(request.Messages) == 0 {
		compat.WriteError(w, apperr.Invalid(errors.New("messages is required")), compat.Anthropic)
		return
	}
	var prompt strings.Builder
	if system != "" {
		fmt.Fprintf(&prompt, "<|im_start|>system\n%s<|im_end|>\n", system)
	}
	for _, message := range request.Messages {
		if message.Role != "user" && message.Role != "assistant" {
			compat.WriteError(w, apperr.Invalid(errors.New("message roles must be user or assistant")), compat.Anthropic)
			return
		}
		content, err := compat.AnthropicText(message.Content)
		if err != nil {
			compat.WriteError(w, apperr.Invalid(err), compat.Anthropic)
			return
		}
		fmt.Fprintf(&prompt, "<|im_start|>%s\n%s<|im_end|>\n", message.Role, content)
	}
	prompt.WriteString("<|im_start|>assistant\n")
	s.generateCompat(w, r, generateAPIRequest{
		Model: request.Model, Prompt: prompt.String(), MaxTokens: request.MaxTokens, Temperature: request.Temperature,
	}, request.Stream, compat.Anthropic)
}

func (s *Server) generateCompat(w http.ResponseWriter, r *http.Request, request generateAPIRequest, stream bool, mode compat.Mode) {
	idempotencyKey := r.Header.Get(inferroute.HeaderIdempotencyKey)
	if err := inferroute.ValidateIdempotencyKey(idempotencyKey); err != nil {
		compat.WriteError(w, apperr.Invalid(err), mode)
		return
	}
	if idempotencyKey != "" && stream {
		compat.WriteError(w, apperr.Invalid(errors.New("Idempotency-Key is supported only for non-streaming generate requests")), mode)
		return
	}
	if stream {
		if mode == compat.Anthropic {
			adapter := compat.NewAnthropicStreamWriter(w, request.Model)
			s.handleGenerateRequest(adapter, r, request, true, idempotencyKey)
			adapter.Finish()
			return
		}
		adapter := compat.NewOllamaStreamWriter(w, request.Model, mode == compat.OllamaChat)
		s.handleGenerateRequest(adapter, r, request, true, idempotencyKey)
		adapter.Finish()
		return
	}

	recorder := compat.NewResponseCapture()
	s.handleGenerateRequest(recorder, r, request, false, idempotencyKey)
	var result generateAPIResponse
	if err := json.Unmarshal(recorder.Body(), &result); err != nil {
		compat.WriteError(w, apperr.UpstreamError(errors.New("invalid response from generation backend")), mode)
		return
	}
	if recorder.Status() >= 400 || result.Error != "" {
		status := recorder.Status()
		if status == 0 {
			status = http.StatusInternalServerError
		}
		compat.WriteError(w, apperr.FromStatusCode(status, errors.New(result.Error)), mode)
		return
	}
	if mode == compat.Anthropic {
		writeJSON(w, http.StatusOK, map[string]any{
			"id": "msg-" + result.NodeID, "type": "message", "role": "assistant", "model": result.Model,
			"content":     []map[string]string{{"type": "text", "text": result.Output}},
			"stop_reason": "end_turn", "stop_sequence": nil,
			"usage": map[string]int{"input_tokens": len(request.Prompt) / 4, "output_tokens": len(result.Output) / 4},
		})
		return
	}
	if mode == compat.OllamaChat {
		writeJSON(w, http.StatusOK, map[string]any{
			"model": result.Model, "created_at": time.Now().UTC(), "message": compat.OllamaMessage{Role: "assistant", Content: result.Output},
			"done": true, "done_reason": "stop", "total_duration": result.DurationMs * int64(time.Millisecond),
			"eval_count": len(result.Output) / 4,
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"model": result.Model, "created_at": time.Now().UTC(), "response": result.Output, "done": true, "done_reason": "stop",
		"total_duration": result.DurationMs * int64(time.Millisecond), "eval_count": len(result.Output) / 4,
	})
}
