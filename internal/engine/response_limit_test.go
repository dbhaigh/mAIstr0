package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/apperr"
)

// writePaddedJSON writes prefix, padding, and suffix so that the body is
// exactly size bytes long.
func writePaddedJSON(w io.Writer, prefix, suffix string, size int64) {
	_, _ = io.WriteString(w, prefix)
	_, _ = w.Write(bytes.Repeat([]byte("x"), int(size)-len(prefix)-len(suffix)))
	_, _ = io.WriteString(w, suffix)
}

type sizedResponse struct {
	prefix, suffix string
	size           int64
}

func sizedEngineServer(t *testing.T, responses map[string]sizedResponse) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		response, ok := responses[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		writePaddedJSON(w, response.prefix, response.suffix, response.size)
	}))
	t.Cleanup(server.Close)
	return server
}

func assertResponseTooLarge(t *testing.T, operation string, err error) {
	t.Helper()
	if !errors.Is(err, ErrResponseTooLarge) || !errors.Is(err, apperr.Upstream) || apperr.IsRetryable(err) {
		t.Fatalf("%s error = %v; want a non-retryable upstream ErrResponseTooLarge", operation, err)
	}
}

const (
	openAIModelsPrefix = `{"data":[{"id":"`
	openAIModelsSuffix = `"}]}`
	openAIChatPrefix   = `{"choices":[{"message":{"role":"assistant","content":"`
	openAIChatSuffix   = `"}}]}`
)

func TestOllamaRejectsResponsesOverTheLimit(t *testing.T) {
	server := sizedEngineServer(t, map[string]sizedResponse{
		"/api/tags":     {`{"models":[{"name":"`, `","size":1}]}`, maxInventoryResponseBytes + 1},
		"/api/generate": {`{"response":"`, `"}`, maxGenerationResponseBytes + 1},
		"/api/chat":     {`{"message":{"role":"assistant","content":"`, `"}}`, maxGenerationResponseBytes + 1},
	})
	ollama := NewOllama(server.URL)

	_, err := ollama.ListModels()
	assertResponseTooLarge(t, "list models", err)
	_, err = ollama.GenerateWithOptions(context.Background(), "model", "prompt", GenerationOptions{})
	assertResponseTooLarge(t, "generate", err)
	_, err = ollama.ChatWithContext(context.Background(), "model", []ChatMessage{{Role: "user", Content: "hello"}})
	assertResponseTooLarge(t, "chat", err)
}

func TestOpenAICompatibleEnginesRejectResponsesOverTheLimit(t *testing.T) {
	server := sizedEngineServer(t, map[string]sizedResponse{
		"/v1/models":           {openAIModelsPrefix, openAIModelsSuffix, maxInventoryResponseBytes + 1},
		"/v1/chat/completions": {openAIChatPrefix, openAIChatSuffix, maxGenerationResponseBytes + 1},
	})
	for _, name := range []string{"vllm", "llamacpp", "lmstudio", "fastflowlm", "openai"} {
		t.Run(name, func(t *testing.T) {
			configured := NewConfigured(name, server.URL)
			_, err := configured.ListModels()
			assertResponseTooLarge(t, "list models", err)
			if name != "vllm" && name != "llamacpp" {
				// The other adapters use the vLLM chat implementation unchanged.
				return
			}
			_, err = configured.(EngineWithChatContext).ChatWithContext(
				context.Background(), "model", []ChatMessage{{Role: "user", Content: "hello"}},
			)
			assertResponseTooLarge(t, "chat", err)
		})
	}
}

func TestLlamaCPPRejectsPropertiesOverTheLimit(t *testing.T) {
	server := sizedEngineServer(t, map[string]sizedResponse{
		"/v1/models": {openAIModelsPrefix + "local-gguf", openAIModelsSuffix, int64(len(openAIModelsPrefix + "local-gguf" + openAIModelsSuffix))},
		"/props":     {`{"device":"`, `"}`, maxInventoryResponseBytes + 1},
	})
	llama := NewLlamaCPP(server.URL)

	_, err := llama.ListModels()
	assertResponseTooLarge(t, "list models", err)
	_, err = llama.ProbeCapabilities(context.Background())
	assertResponseTooLarge(t, "probe capabilities", err)
}

func TestEngineResponsesAtTheLimitAreAccepted(t *testing.T) {
	server := sizedEngineServer(t, map[string]sizedResponse{
		"/api/generate":        {`{"response":"`, `"}`, maxGenerationResponseBytes},
		"/v1/models":           {openAIModelsPrefix, openAIModelsSuffix, maxInventoryResponseBytes},
		"/v1/chat/completions": {openAIChatPrefix, openAIChatSuffix, maxGenerationResponseBytes},
	})

	output, err := NewOllama(server.URL).GenerateWithOptions(context.Background(), "model", "prompt", GenerationOptions{})
	if want := int(maxGenerationResponseBytes) - len(`{"response":""}`); err != nil || len(output) != want {
		t.Fatalf("ollama generation at the limit = %d bytes, %v; want %d bytes", len(output), err, want)
	}
	vllm := NewVLLM(server.URL)
	models, err := vllm.ListModels()
	if want := int(maxInventoryResponseBytes) - len(openAIModelsPrefix+openAIModelsSuffix); err != nil ||
		len(models) != 1 || len(models[0].Name) != want {
		t.Fatalf("model list at the limit = %d models, %v", len(models), err)
	}
	output, err = vllm.GenerateWithOptions(context.Background(), "model", "prompt", GenerationOptions{})
	if want := int(maxGenerationResponseBytes) - len(openAIChatPrefix+openAIChatSuffix); err != nil || len(output) != want {
		t.Fatalf("chat at the limit = %d bytes, %v; want %d bytes", len(output), err, want)
	}
}

func TestStreamingGenerationIsNotSubjectToTheResponseLimit(t *testing.T) {
	const chunkBytes = 512 << 10
	chunks := int(maxGenerationResponseBytes/chunkBytes) + 2
	delta := strings.Repeat("x", chunkBytes)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for range chunks {
			if r.URL.Path == "/api/generate" {
				_, _ = fmt.Fprintf(w, "{\"response\":%q}\n", delta)
			} else {
				_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", delta)
			}
		}
		if r.URL.Path == "/api/generate" {
			_, _ = io.WriteString(w, "{\"done\":true}\n")
		} else {
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
		}
	}))
	defer server.Close()

	for name, streaming := range map[string]StreamingEngine{
		"ollama": NewOllama(server.URL),
		"vllm":   NewVLLM(server.URL),
	} {
		t.Run(name, func(t *testing.T) {
			received := 0
			err := streaming.GenerateStream(context.Background(), "model", "prompt", GenerationOptions{}, func(delta string) error {
				received += len(delta)
				return nil
			})
			if err != nil || received != chunks*chunkBytes || int64(received) <= maxGenerationResponseBytes {
				t.Fatalf("streamed %d bytes, %v; want all %d bytes", received, err, chunks*chunkBytes)
			}
		})
	}
}
