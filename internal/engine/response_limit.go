package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/maistr0/maistr0/internal/apperr"
	"github.com/maistr0/maistr0/internal/httpx"
)

// Successful responses from a configured engine are bounded so that a faulty
// or hostile engine cannot exhaust the node's memory. Streaming responses are
// not bounded here; their callers consume each delta as it arrives.
const (
	// maxInventoryResponseBytes bounds model lists and engine properties.
	maxInventoryResponseBytes = httpx.NodeStatusJSONBodyBytes
	// maxGenerationResponseBytes bounds a non-streaming generation or chat
	// result. It matches the limit applied to inference bodies elsewhere.
	maxGenerationResponseBytes = httpx.InferenceJSONBodyBytes
)

// ErrResponseTooLarge identifies a successful engine response that exceeded
// its size limit. Errors that wrap it also report apperr.Upstream and are not
// retryable: the same request would produce the same response.
var ErrResponseTooLarge = errors.New("engine response exceeds the size limit")

// decodeLimitedJSON decodes one JSON value from body, reading at most limit
// bytes of it.
func decodeLimitedJSON(body io.Reader, limit int64, engineName, operation string, value any) error {
	limited := &io.LimitedReader{R: body, N: limit + 1}
	err := json.NewDecoder(limited).Decode(value)
	if limited.N <= 0 {
		return apperr.WithRetryable(apperr.UpstreamError(fmt.Errorf(
			"%s %s: %w of %d bytes", engineName, operation, ErrResponseTooLarge, limit,
		)), false)
	}
	return err
}
