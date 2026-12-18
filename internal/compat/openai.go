package compat

import (
	"bytes"
	"encoding/json"
	"net/http"
	"time"
)

// OpenAIModel is one entry in an OpenAI /v1/models list.
type OpenAIModel struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Created int64  `json:"created"`
	OwnedBy string `json:"owned_by"`
}

// OpenAIChatMessage is one OpenAI chat message.
type OpenAIChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// OpenAIChatRequest is the body of an OpenAI /v1/chat/completions request.
type OpenAIChatRequest struct {
	Model       string              `json:"model"`
	Messages    []OpenAIChatMessage `json:"messages"`
	Stream      bool                `json:"stream"`
	Temperature float64             `json:"temperature"`
	MaxTokens   int                 `json:"max_tokens,omitempty"`
}

// OpenAICompletionRequest is the body of an OpenAI /v1/completions request.
type OpenAICompletionRequest struct {
	Model       string  `json:"model"`
	Prompt      string  `json:"prompt"`
	Temperature float64 `json:"temperature"`
	MaxTokens   int     `json:"max_tokens,omitempty"`
}

// OpenAIChatCompletion builds a non-streaming chat.completion response body.
// identity names the producer in the id and system_fingerprint fields, and
// token counts are estimated at four bytes per token.
func OpenAIChatCompletion(model, output, prompt, identity string) map[string]any {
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

// ResponseCapture is an http.ResponseWriter that buffers a response in memory
// so a compatibility handler can translate it before replying.
type ResponseCapture struct {
	header http.Header
	body   *bytes.Buffer
	status int
}

// NewResponseCapture returns an empty capture.
func NewResponseCapture() *ResponseCapture {
	return &ResponseCapture{header: make(http.Header), body: new(bytes.Buffer)}
}

// Status returns the captured status code, or 0 if nothing was written.
func (r *ResponseCapture) Status() int { return r.status }

// Body returns the captured response body.
func (r *ResponseCapture) Body() []byte { return r.body.Bytes() }

// Header returns the headers captured from a compatibility handler.
//
// Returns: the captured HTTP header map.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [stream_writers_test.go](stream_writers_test.go).
func (r *ResponseCapture) Header() http.Header { return r.header }

// Write appends response bytes to the capture buffer and defaults status to
// HTTP 200 if no status has been set.
//
// Parameters: b ([]byte) contains the bytes to capture.
// Returns: the number of bytes written and the buffer's write error.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [stream_writers_test.go](stream_writers_test.go).
func (r *ResponseCapture) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(b)
}

// WriteHeader records the status code produced by a compatibility handler.
//
// Parameters: status (int) is the HTTP status code to capture.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [stream_writers_test.go](stream_writers_test.go).
func (r *ResponseCapture) WriteHeader(status int) { r.status = status }

// OpenAIStreamWriter translates upstream generate events into OpenAI
// chat.completion.chunk server-sent events. It deliberately does not
// implement http.Flusher.
type OpenAIStreamWriter struct {
	compatStreamResponse
	model  string
	parser compatStreamParser
}

// NewOpenAIStreamWriter returns a writer that streams chunks for model to
// target. Headers set before the status is committed are buffered.
func NewOpenAIStreamWriter(target http.ResponseWriter, model string) *OpenAIStreamWriter {
	return &OpenAIStreamWriter{
		compatStreamResponse: newCompatStreamResponse(
			target, make(http.Header), "text/event-stream", "keep-alive",
		),
		model: model,
	}
}

// Write parses upstream stream bytes and emits OpenAI-compatible chat
// completion chunks.
//
// Parameters: data ([]byte) is the next upstream chunk.
// Returns: the number of input bytes consumed, or an error parsing the event
// or writing the compatibility response.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [stream_writers_test.go](stream_writers_test.go).
func (w *OpenAIStreamWriter) Write(data []byte) (int, error) {
	return w.compatStreamResponse.write(data, &w.parser, w.consume)
}

func (w *OpenAIStreamWriter) consume(payload []byte) error {
	event, err := decodeCompatStreamEvent(payload)
	if err != nil {
		return err
	}
	if event.Error != "" {
		if err := w.writeChunk(map[string]any{"error": map[string]string{"message": event.Error, "type": "server_error"}}); err != nil {
			return err
		}
	}
	if event.Output != "" {
		chunk := map[string]any{
			"id": "chatcmpl-maistr0", "object": "chat.completion.chunk",
			"created": time.Now().Unix(), "model": w.model,
			"choices": []map[string]any{{"index": 0, "delta": map[string]string{"content": event.Output}, "finish_reason": nil}},
		}
		return w.writeChunk(chunk)
	}
	return nil
}

func (w *OpenAIStreamWriter) writeChunk(chunk any) error {
	data, err := json.Marshal(chunk)
	if err != nil {
		return err
	}
	return w.stream.WriteSSEData(data)
}

// Finish writes the terminal stop chunk and [DONE] marker unless an error
// status was committed.
func (w *OpenAIStreamWriter) Finish() {
	if w.status >= 400 {
		return
	}
	_ = w.writeChunk(map[string]any{
		"id": "chatcmpl-maistr0", "object": "chat.completion.chunk",
		"created": time.Now().Unix(), "model": w.model,
		"choices": []map[string]any{{"index": 0, "delta": map[string]string{}, "finish_reason": "stop"}},
	})
	_ = w.stream.WriteSSEData([]byte("[DONE]"))
}
