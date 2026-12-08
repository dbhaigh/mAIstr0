// Package engine abstracts local LLM server backends (e.g. Ollama) so the
// node agent can discover installed models and dispatch generation requests
// to whichever engine is actually available on the host.
package engine

import (
	"context"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/httpx"
)

// Model describes an LLM available on a node, tagged with the task
// categories it is well suited for so the scheduler can match work to it.
type Model struct {
	Name          string   `json:"name"`
	Engine        string   `json:"engine"`
	LocalOnly     bool     `json:"local_only,omitempty"`
	Tags          []string `json:"tags"`
	Protocols     []string `json:"protocols,omitempty"`
	SizeGB        float64  `json:"size_gb,omitempty"`
	ContextLength int      `json:"context_length,omitempty"`
	Device        string   `json:"device,omitempty"`
	Quantization  string   `json:"quantization,omitempty"`
	Members       []string `json:"members,omitempty"`
}

// IsLocalEndpoint reports whether an inference endpoint uses a loopback,
// private, or link-local address, or a reserved local hostname.
func IsLocalEndpoint(endpoint string) bool {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Hostname() == "" {
		return false
	}
	host := strings.TrimSuffix(strings.ToLower(parsed.Hostname()), ".")
	if address, err := netip.ParseAddr(host); err == nil {
		return address.IsLoopback() || address.IsPrivate() || address.IsLinkLocalUnicast()
	}
	return host == "localhost" ||
		strings.HasSuffix(host, ".localhost") ||
		strings.HasSuffix(host, ".local") ||
		strings.HasSuffix(host, ".home.arpa")
}

type Status struct {
	Name               string                     `json:"name"`
	Ready              bool                       `json:"ready"` // The engine responded to its model inventory request.
	LocalOnly          bool                       `json:"local_only,omitempty"`
	Protocols          []string                   `json:"protocols,omitempty"`
	Capabilities       Capabilities               `json:"capabilities,omitempty"`
	CapabilitiesError  string                     `json:"capabilities_error,omitempty"`
	InventoryState     string                     `json:"inventory_state,omitempty"`
	ModelCount         int                        `json:"model_count"`
	LastCheckedAt      time.Time                  `json:"last_checked_at,omitempty"`
	LastSuccessfulAt   time.Time                  `json:"last_successful_at,omitempty"`
	LastError          string                     `json:"last_error,omitempty"`
	PipelineStage      *PipelineStageCapabilities `json:"pipeline_stage,omitempty"`
	PipelineStageError string                     `json:"pipeline_stage_error,omitempty"`
}

const (
	ModelInventoryUnknown   = "unknown"
	ModelInventoryAvailable = "available"
	ModelInventoryEmpty     = "empty"
	ModelInventoryError     = "error"
)

func ProtocolsForEngine(name string) []string {
	switch name {
	case "ollama":
		return []string{"ollama", "openai"}
	case "lmstudio", "llamacpp", TemplateLlamaCPPOpenVINONPU, TemplateLlamaCPPHexagonNPU, TemplateLlamaCPPXDNA2NPU,
		"vllm", "fastflowlm", TemplateFastFlowLMXDNA2, "tgi", "localai", "mlx", "sglang", "openai":
		return []string{"openai"}
	default:
		return nil
	}
}

func SupportsProtocol(name, protocol string) bool {
	for _, supported := range ProtocolsForEngine(name) {
		if supported == protocol {
			return true
		}
	}
	return false
}

// ChatMessage represents a single message in a multi-turn conversation.
type ChatMessage struct {
	Role    string `json:"role"` // "system", "user", "assistant", "tool"
	Content string `json:"content"`
}

type GenerationOptions struct {
	Temperature float64
	MaxTokens   int
}

// Engine is a local LLM serving backend (Ollama, llama.cpp server, ...).
type Engine interface {
	Name() string
	// Available reports whether this engine is reachable on the host.
	Available() bool
	// ListModels returns the models currently served by this engine.
	ListModels() ([]Model, error)
	// Generate runs a prompt against the given model and returns the response text.
	Generate(model, prompt string) (string, error)
	// Chat runs a multi-turn conversation against the given model and returns the assistant response.
	Chat(model string, messages []ChatMessage) (string, error)
}

// EngineWithOptions is implemented by engines that support generation
// parameters without changing the base Engine contract.
type EngineWithOptions interface {
	GenerateWithOptions(ctx context.Context, model, prompt string, options GenerationOptions) (string, error)
}

// EngineWithChatContext is implemented by engines that can run multi-turn chat
// with request context cancellation.
type EngineWithChatContext interface {
	ChatWithContext(ctx context.Context, model string, messages []ChatMessage) (string, error)
}

// EngineWithChatOptions is implemented by engines that support generation
// parameters during multi-turn chat.
type EngineWithChatOptions interface {
	ChatWithOptions(ctx context.Context, model string, messages []ChatMessage, options GenerationOptions) (string, error)
}

// StreamingEngine is implemented by engines that can return generated text
// incrementally.
type StreamingEngine interface {
	GenerateStream(ctx context.Context, model, prompt string, options GenerationOptions, onDelta func(string) error) error
}

// ModelManager is implemented by engines that can download models.
type ModelManager interface {
	Engine
	Pull(model string) error
}

// ContextModelManager is a model manager whose downloads can be cancelled by
// the request that initiated them.
type ContextModelManager interface {
	ModelManager
	PullContext(context.Context, string) error
}

// DetectAll probes the host for every known engine implementation and returns
// only engines that respond. A real node must never advertise a simulated
// model as locally servable.
func DetectAll() []Engine {
	candidates := []Engine{
		NewOllama("http://127.0.0.1:11434"),
		detectLMStudio(),
		detectLlamaCPP(),
		NewFastFlowLM("http://127.0.0.1:8000"),
	}
	var found []Engine
	for _, e := range candidates {
		if e == nil {
			continue
		}
		if e.Available() {
			found = append(found, e)
		}
	}
	return found
}

func detectLMStudio() Engine {
	return firstAvailableLMStudio(
		NewLMStudio("http://127.0.0.1:1234"),
		NewLMStudio("http://127.0.0.1:1235"),
	)
}

func firstAvailableLMStudio(candidates ...*LMStudio) Engine {
	for _, candidate := range candidates {
		if candidate.Available() {
			return candidate
		}
	}
	return nil
}

func detectLlamaCPP() Engine {
	return firstAvailableLlamaCPP(
		NewLlamaCPP("http://127.0.0.1:8080"),
		NewLlamaCPP("http://127.0.0.1:8081"),
	)
}

func firstAvailableLlamaCPP(candidates ...*LlamaCPP) Engine {
	for _, candidate := range candidates {
		if candidate.Available() {
			return candidate
		}
	}
	return nil
}

func NewConfigured(name, baseURL string) Engine {
	return NewConfiguredWithAPIKey(name, baseURL, "")
}

func NewConfiguredWithAPIKey(name, baseURL, apiKey string) Engine {
	switch name {
	case "ollama":
		return NewOllama(baseURL)
	case "llamacpp":
		if apiKey != "" {
			return &LlamaCPP{VLLM: newOpenAICompatibleEngineWithAPIKey(baseURL, name, apiKey)}
		}
		return NewLlamaCPP(baseURL)
	case TemplateLlamaCPPOpenVINONPU, TemplateLlamaCPPHexagonNPU, TemplateLlamaCPPXDNA2NPU:
		return &LlamaCPP{VLLM: newOpenAICompatibleEngineWithAPIKey(baseURL, name, apiKey)}
	case "vllm":
		if apiKey != "" {
			return newOpenAICompatibleEngineWithAPIKey(baseURL, name, apiKey)
		}
		return NewVLLM(baseURL)
	case "lmstudio":
		if apiKey != "" {
			return &LMStudio{VLLM: newOpenAICompatibleEngineWithAPIKey(baseURL, name, apiKey)}
		}
		return NewLMStudio(baseURL)
	case "fastflowlm":
		if apiKey != "" {
			return &FastFlowLM{VLLM: newOpenAICompatibleEngineWithAPIKey(baseURL, name, apiKey)}
		}
		return NewFastFlowLM(baseURL)
	case TemplateFastFlowLMXDNA2:
		return &FastFlowLM{VLLM: newOpenAICompatibleEngineWithAPIKey(baseURL, name, apiKey)}
	case "tgi", "localai", "mlx", "sglang", "openai":
		return newOpenAICompatibleEngine(baseURL, name)
	default:
		return nil
	}
}

// httpClient is shared with a short timeout since these are local calls.
var httpClient = httpx.NewClient(httpx.ClientOptions{Timeout: httpx.ProbeTimeout})
