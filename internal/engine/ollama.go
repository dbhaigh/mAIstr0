package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/httpx"
)

// Ollama is an Engine implementation backed by a local Ollama server
// (https://ollama.com), the most common cross-platform local LLM runner.
type Ollama struct {
	baseURL    string
	client     *http.Client // short timeout, used for health/list checks
	genClient  *http.Client // long timeout, generation can take minutes on a cold model load
	pullClient *http.Client
}

func NewOllama(baseURL string) *Ollama {
	return &Ollama{
		baseURL:    strings.TrimRight(baseURL, "/"),
		client:     httpx.NewClient(httpx.ClientOptions{Timeout: 3 * time.Second}),
		genClient:  httpx.NewClient(httpx.ClientOptions{Timeout: httpx.InferenceTimeout}),
		pullClient: httpx.NewClient(httpx.ClientOptions{Timeout: httpx.DownloadTimeout}),
	}
}

func (o *Ollama) Name() string { return "ollama" }
func (o *Ollama) URL() string  { return o.baseURL }

func (o *Ollama) Capabilities() Capabilities {
	return Capabilities{}
}

func (o *Ollama) Available() bool {
	resp, err := o.client.Get(o.baseURL + "/api/tags")
	if err != nil {
		return false
	}
	defer closeutil.Discard(resp.Body)
	return resp.StatusCode == http.StatusOK
}

// Pull downloads a model from the Ollama registry and waits for completion.
func (o *Ollama) Pull(model string) error {
	return o.PullContext(context.Background(), model)
}

// PullContext downloads a model from the Ollama registry until completion or
// until the initiating request is cancelled.
func (o *Ollama) PullContext(ctx context.Context, model string) error {
	body, err := json.Marshal(map[string]any{"name": model, "stream": false})
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, o.baseURL+"/api/pull", bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	resp, err := o.pullClient.Do(request)
	if err != nil {
		return err
	}
	defer closeutil.Discard(resp.Body)
	if resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("ollama pull %q failed: %s: %s", model, resp.Status, strings.TrimSpace(string(data)))
	}
	return nil
}

type ollamaTagsResponse struct {
	Models []struct {
		Name string `json:"name"`
		Size int64  `json:"size"`
	} `json:"models"`
}

func (o *Ollama) ListModels() ([]Model, error) {
	resp, err := o.client.Get(o.baseURL + "/api/tags")
	if err != nil {
		return nil, err
	}
	defer closeutil.Discard(resp.Body)
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return nil, fmt.Errorf("ollama list models failed: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}

	var tags ollamaTagsResponse
	if err := decodeLimitedJSON(resp.Body, maxInventoryResponseBytes, o.Name(), "list models", &tags); err != nil {
		return nil, err
	}

	models := make([]Model, 0, len(tags.Models))
	for _, m := range tags.Models {
		models = append(models, Model{
			Name:   m.Name,
			Engine: o.Name(),
			Tags:   inferTags(m.Name),
			SizeGB: float64(m.Size) / (1024 * 1024 * 1024),
		})
	}
	return models, nil
}

type ollamaGenerateRequest struct {
	Model   string         `json:"model"`
	Prompt  string         `json:"prompt"`
	Stream  bool           `json:"stream"`
	Raw     bool           `json:"raw,omitempty"`
	Options map[string]any `json:"options,omitempty"`
}

type ollamaGenerateResponse struct {
	Response string `json:"response"`
}

func (o *Ollama) Generate(model, prompt string) (string, error) {
	return o.GenerateWithOptions(context.Background(), model, prompt, GenerationOptions{})
}

func (o *Ollama) GenerateWithOptions(ctx context.Context, model, prompt string, options GenerationOptions) (string, error) {
	var engineOptions map[string]any
	if options.Temperature != 0 || options.MaxTokens > 0 {
		engineOptions = make(map[string]any)
		if options.Temperature != 0 {
			engineOptions["temperature"] = options.Temperature
		}
		if options.MaxTokens > 0 {
			engineOptions["num_predict"] = options.MaxTokens
		}
	}
	// If the prompt contains explicit ChatML / template control tokens, pass raw=true
	// so Ollama feeds the exact tokens without re-wrapping in another template.
	raw := strings.Contains(prompt, "<|im_start|>") || strings.Contains(prompt, "<|start_header_id|>") || strings.Contains(prompt, "[INST]")
	body, err := json.Marshal(ollamaGenerateRequest{Model: model, Prompt: prompt, Stream: false, Raw: raw, Options: engineOptions})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.baseURL+"/api/generate", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.genClient.Do(req)
	if err != nil {
		return "", err
	}
	defer closeutil.Discard(resp.Body)
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("ollama generate failed: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	var out ollamaGenerateResponse
	if err := decodeLimitedJSON(resp.Body, maxGenerationResponseBytes, o.Name(), "generate", &out); err != nil {
		return "", err
	}
	return out.Response, nil
}

func (o *Ollama) GenerateStream(ctx context.Context, model, prompt string, options GenerationOptions, onDelta func(string) error) error {
	var engineOptions map[string]any
	if options.Temperature != 0 || options.MaxTokens > 0 {
		engineOptions = make(map[string]any)
		if options.Temperature != 0 {
			engineOptions["temperature"] = options.Temperature
		}
		if options.MaxTokens > 0 {
			engineOptions["num_predict"] = options.MaxTokens
		}
	}
	raw := strings.Contains(prompt, "<|im_start|>") || strings.Contains(prompt, "<|start_header_id|>") || strings.Contains(prompt, "[INST]")
	body, err := json.Marshal(ollamaGenerateRequest{Model: model, Prompt: prompt, Stream: true, Raw: raw, Options: engineOptions})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.baseURL+"/api/generate", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.genClient.Do(req)
	if err != nil {
		return err
	}
	defer closeutil.Discard(resp.Body)
	if resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("ollama generate failed: %s: %s", resp.Status, strings.TrimSpace(string(data)))
	}
	decoder := json.NewDecoder(resp.Body)
	for {
		var chunk struct {
			Response string `json:"response"`
			Done     bool   `json:"done"`
			Error    string `json:"error"`
		}
		if err := decoder.Decode(&chunk); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if chunk.Error != "" {
			return fmt.Errorf("ollama stream failed: %s", chunk.Error)
		}
		if chunk.Response != "" {
			if err := onDelta(chunk.Response); err != nil {
				return err
			}
		}
		if chunk.Done {
			return nil
		}
	}
}

type ollamaChatRequest struct {
	Model    string        `json:"model"`
	Messages []ChatMessage `json:"messages"`
	Stream   bool          `json:"stream"`
}

type ollamaChatResponse struct {
	Message struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"message"`
}

func (o *Ollama) Chat(model string, messages []ChatMessage) (string, error) {
	return o.ChatWithContext(context.Background(), model, messages)
}

func (o *Ollama) ChatWithContext(ctx context.Context, model string, messages []ChatMessage) (string, error) {
	body, err := json.Marshal(ollamaChatRequest{Model: model, Messages: messages, Stream: false})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.baseURL+"/api/chat", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.genClient.Do(req)
	if err != nil {
		return "", err
	}
	defer closeutil.Discard(resp.Body)
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("ollama chat failed: %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	var out ollamaChatResponse
	if err := decodeLimitedJSON(resp.Body, maxGenerationResponseBytes, o.Name(), "chat", &out); err != nil {
		return "", err
	}
	return out.Message.Content, nil
}

// inferTags does a best-effort classification of a model's strengths based
// on well-known naming conventions used by Ollama's model library.
func inferTags(name string) []string {
	n := strings.ToLower(name)
	tags := []string{"chat"}
	switch {
	case strings.Contains(n, "code") || strings.Contains(n, "coder"):
		tags = append(tags, "code")
	case strings.Contains(n, "vision") || strings.Contains(n, "llava"):
		tags = append(tags, "vision")
	case strings.Contains(n, "math"):
		tags = append(tags, "math")
	}
	if strings.Contains(n, "1b") || strings.Contains(n, "2b") || strings.Contains(n, "3b") || strings.Contains(n, "mini") {
		tags = append(tags, "fast", "small")
	} else if strings.Contains(n, "70b") || strings.Contains(n, "72b") || strings.Contains(n, "large") {
		tags = append(tags, "reasoning", "large")
	} else {
		tags = append(tags, "general")
	}
	return tags
}
