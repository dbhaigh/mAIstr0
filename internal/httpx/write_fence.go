package httpx

import (
	"context"
	"errors"
	"io"
	"net/http"
)

type writeFenceKey struct{}

var ErrAuthorityChanged = errors.New("coordinator authority changed during request")

// WithWriteFence adds a local admission check without dropping an earlier
// check when one operation starts another.
func WithWriteFence(ctx context.Context, current func() bool) context.Context {
	if previous, ok := ctx.Value(writeFenceKey{}).(func() bool); ok {
		return context.WithValue(ctx, writeFenceKey{}, func() bool { return previous() && current() })
	}
	return context.WithValue(ctx, writeFenceKey{}, current)
}

func CheckWriteFence(ctx context.Context) error {
	if current, ok := ctx.Value(writeFenceKey{}).(func() bool); ok && !current() {
		return ErrAuthorityChanged
	}
	return nil
}

// FenceRequest rechecks authority after potentially blocking body reads,
// before handing the bytes to a decoder or forwarding them.
func FenceRequest(r *http.Request, current func() bool) *http.Request {
	r = r.WithContext(WithWriteFence(r.Context(), current))
	if r.Body != nil && r.Body != http.NoBody {
		r.Body = &fencedBody{ReadCloser: r.Body, current: current}
	}
	return r
}

type fencedBody struct {
	io.ReadCloser
	current func() bool
}

func (b *fencedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if !b.current() {
		return 0, ErrAuthorityChanged
	}
	return n, err
}
