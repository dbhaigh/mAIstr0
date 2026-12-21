package inferroute

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode"
)

type Protocol string

const (
	ProtocolOpenAI          Protocol = "openai"
	ProtocolOllama          Protocol = "ollama"
	ProtocolAnthropic       Protocol = "anthropic"
	HeaderEngine                     = "X-Maistr0-Engine"
	HeaderRequestID                  = "X-Maistr0-Request-ID"
	HeaderAttemptID                  = "X-Maistr0-Attempt-ID"
	HeaderIdempotencyKey             = "Idempotency-Key"
	MaxIdempotencyKeyLength          = 200
)

func ValidateIdempotencyKey(key string) error {
	if key == "" {
		return nil
	}
	if len(key) > MaxIdempotencyKeyLength {
		return errors.New("idempotency key exceeds 200 bytes")
	}
	if strings.TrimSpace(key) == "" {
		return errors.New("idempotency key must not be blank")
	}
	for _, char := range key {
		if unicode.IsControl(char) {
			return errors.New("idempotency key must not contain control characters")
		}
	}
	return nil
}

// MissingModelResponse recognizes explicit pre-execution refusals. A generic
// 404 (even one mentioning a model) does not rule out completed inference.
func MissingModelResponse(body []byte) bool {
	message := strings.TrimSpace(string(body))
	if strings.HasPrefix(message, "{") {
		var response struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(body, &response) != nil {
			return false
		}
		message = response.Error
	}
	return message == "model not found" || strings.HasPrefix(message, "model not found on this node: ") ||
		message == "selected model or protocol is unavailable on this node"
}

// DecodeOutput distinguishes a valid (possibly empty) result from a missing
// or null output. A partial response is not evidence of completion.
func DecodeOutput(body io.Reader) (string, error) {
	var response struct {
		Output *string `json:"output"`
		Error  string  `json:"error"`
	}
	decoder := json.NewDecoder(body)
	if err := decoder.Decode(&response); err != nil {
		return "", fmt.Errorf("decode node response: %w", err)
	}
	if response.Error != "" {
		return "", errors.New(response.Error)
	}
	if response.Output == nil {
		return "", errors.New("node response omitted output")
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		if err != nil {
			return "", fmt.Errorf("read end of node response: %w", err)
		}
		return "", errors.New("multiple results in node response")
	}
	return *response.Output, nil
}

type Route struct {
	Path     string
	Protocol Protocol
}

func Lookup(method, path string) (Route, bool) {
	if method != http.MethodPost {
		return Route{}, false
	}
	switch path {
	case "/v1/chat/completions", "/v1/completions":
		return Route{Path: path, Protocol: ProtocolOpenAI}, true
	case "/v1/messages":
		return Route{Path: path, Protocol: ProtocolAnthropic}, true
	case "/api/chat", "/api/generate":
		return Route{Path: path, Protocol: ProtocolOllama}, true
	default:
		return Route{}, false
	}
}
