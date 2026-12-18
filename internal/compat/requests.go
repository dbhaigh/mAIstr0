// Package compat translates between mAIstr0's generate API and the Ollama,
// Anthropic Messages, and OpenAI wire protocols. It defines the request
// bodies those clients send, strict decoders for them, protocol-specific
// error bodies, a response capture for buffering non-streaming generate
// results, and stream writers that turn upstream "data:" event lines into
// each protocol's streaming format.
//
// Concurrency: a ResponseCapture or stream writer belongs to one HTTP request
// and must be used by one goroutine at a time, like the http.ResponseWriter it
// wraps. The package holds no shared state and starts no goroutines.
package compat

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/handler_utils"
)

// OllamaOptions holds the Ollama generation options mAIstr0 honours.
type OllamaOptions struct {
	Temperature *float64 `json:"temperature"`
	NumPredict  *int     `json:"num_predict"`
}

// OllamaMessage is one Ollama chat message.
type OllamaMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// OllamaChatRequest is the body of an Ollama /api/chat request.
type OllamaChatRequest struct {
	Model    string          `json:"model"`
	Messages []OllamaMessage `json:"messages"`
	Stream   *bool           `json:"stream"`
	Options  OllamaOptions   `json:"options"`
}

// OllamaGenerateRequest is the body of an Ollama /api/generate request.
type OllamaGenerateRequest struct {
	Model   string        `json:"model"`
	Prompt  string        `json:"prompt"`
	System  string        `json:"system"`
	Stream  *bool         `json:"stream"`
	Options OllamaOptions `json:"options"`
}

// AnthropicMessage is one Anthropic Messages API message. Content is either a
// string or an array of content blocks; see AnthropicText.
type AnthropicMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

// AnthropicRequest is the body of an Anthropic /v1/messages request.
type AnthropicRequest struct {
	Model       string             `json:"model"`
	System      json.RawMessage    `json:"system"`
	Messages    []AnthropicMessage `json:"messages"`
	MaxTokens   int                `json:"max_tokens"`
	Temperature float64            `json:"temperature"`
	Stream      bool               `json:"stream"`
}

// OllamaGenerationOptions returns the temperature and token limit from
// options, using zero for unset values.
func OllamaGenerationOptions(options OllamaOptions) (float64, int) {
	temperature := 0.0
	if options.Temperature != nil {
		temperature = *options.Temperature
	}
	maxTokens := 0
	if options.NumPredict != nil {
		maxTokens = *options.NumPredict
	}
	return temperature, maxTokens
}

// AnthropicText flattens Anthropic content, either a string or an array of
// text blocks, into plain text. Empty or null content yields "".
//
// Returns: the text, or an error if raw is neither form or contains a
// non-text block.
func AnthropicText(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return text, nil
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := decodeCompatibilityPayloadInto(raw, &blocks); err != nil {
		return "", fmt.Errorf("content must be text or an array of text blocks: %w", err)
	}
	var out strings.Builder
	for _, block := range blocks {
		if block.Type != "text" {
			return "", fmt.Errorf("unsupported content block type %q; only text is supported", block.Type)
		}
		out.WriteString(block.Text)
	}
	return out.String(), nil
}

// DecodeRequest reads at most maxBytes of r's body and decodes it strictly
// with DecodePayload.
func DecodeRequest[T any](w http.ResponseWriter, r *http.Request, maxBytes int64) (T, error) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBytes))
	if err != nil {
		var zero T
		return zero, err
	}
	return DecodePayload[T](raw)
}

// DecodePayload decodes raw into a T, rejecting unknown fields and any data
// after the first JSON value.
func DecodePayload[T any](raw []byte) (T, error) {
	var value T
	if err := decodeCompatibilityPayloadInto(raw, &value); err != nil {
		return value, err
	}
	return value, nil
}

func decodeCompatibilityPayloadInto(raw []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("request must contain one JSON value")
		}
		return err
	}
	return nil
}

// Mode selects the protocol a compatibility response uses.
type Mode int

const (
	// OllamaChat is the Ollama /api/chat protocol.
	OllamaChat Mode = iota
	// OllamaGenerate is the Ollama /api/generate protocol.
	OllamaGenerate
	// Anthropic is the Anthropic Messages protocol.
	Anthropic
)

func writeOllamaError(w http.ResponseWriter, status int, message string) {
	_ = handler_utils.WriteJSON(w, status, map[string]string{"error": message})
}

func writeAnthropicError(w http.ResponseWriter, status int, kind, message string) {
	_ = handler_utils.WriteJSON(w, status, map[string]any{"type": "error", "error": map[string]string{"type": kind, "message": message}})
}

// WriteError writes err in mode's error format, with the HTTP status that
// apperr maps it to. Anthropic invalid-input errors use the
// invalid_request_error type and all others api_error.
func WriteError(w http.ResponseWriter, err error, mode Mode) {
	status := apperr.StatusCode(err)
	message := err.Error()
	if message == "" {
		message = http.StatusText(status)
	}
	if mode == Anthropic {
		kind := "api_error"
		if errors.Is(err, apperr.InvalidInput) {
			kind = "invalid_request_error"
		}
		writeAnthropicError(w, status, kind, message)
		return
	}
	writeOllamaError(w, status, message)
}
