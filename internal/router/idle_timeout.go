package router

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"
)

// ErrIdleStreamTimeout is returned by a stream reader from
// [Component.IdleTimeoutReader] once the upstream has been idle too long.
var ErrIdleStreamTimeout = errors.New("router idle-stream timeout")

type idleTimeoutReader struct {
	body    io.ReadCloser
	cancel  context.CancelFunc
	timeout time.Duration
	timer   *time.Timer
	// mu protects expired, closed, and timer resets. It is a leaf lock: body
	// reads, cancel, and body close happen outside it.
	mu      sync.Mutex
	expired bool
	closed  bool
}

func newIdleTimeoutReader(
	body io.ReadCloser,
	timeout time.Duration,
	cancel context.CancelFunc,
) *idleTimeoutReader {
	reader := &idleTimeoutReader{body: body, cancel: cancel, timeout: timeout}
	reader.timer = time.AfterFunc(timeout, reader.expire)
	return reader
}

// Read reads from the response body and resets the idle timer after progress.
// Once the idle timeout expires, it returns ErrIdleStreamTimeout.
//
// Parameters: buffer ([]byte) receives the next response bytes.
// Returns: the bytes read and the underlying read error, or the idle-timeout
// error after expiry.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [router_resilience_test.go](../orchestrator/router_resilience_test.go).
func (r *idleTimeoutReader) Read(buffer []byte) (int, error) {
	n, err := r.body.Read(buffer)
	r.mu.Lock()
	expired := r.expired
	if !expired {
		if n > 0 {
			r.timer.Reset(r.timeout)
		}
		if err != nil {
			r.timer.Stop()
		}
	}
	r.mu.Unlock()
	if expired {
		return n, ErrIdleStreamTimeout
	}
	return n, err
}

// Close stops the idle timer and closes the underlying response body.
//
// Returns: the error from closing the response body.
//
// References: [request paths](../../docs/architecture.md#request-paths),
// [router_resilience_test.go](../orchestrator/router_resilience_test.go).
func (r *idleTimeoutReader) Close() error {
	r.mu.Lock()
	r.closed = true
	r.timer.Stop()
	r.mu.Unlock()
	return r.body.Close()
}

func (r *idleTimeoutReader) expire() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.expired = true
	r.mu.Unlock()
	r.cancel()
	_ = r.body.Close()
}
