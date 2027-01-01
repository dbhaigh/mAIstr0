package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
)

// errDispatchNeverLeft marks a dispatch error that the httptrace evidence
// proved never left the client process (no connection obtained, or nothing
// written). Only this sentinel authorizes replay on another candidate;
// anything else leaves the execution outcome in doubt.
var errDispatchNeverLeft = errors.New("dispatch request never left this process")

// dispatchRetryStateKey carries the *dispatchRetryState installed by
// attachDispatchTrace through the request context.
type dispatchRetryStateKey struct{}

// dispatchRetryState collects the httptrace milestones that decide whether a
// dispatch attempt can be replayed on another candidate.
type dispatchRetryState struct {
	gotConn              bool
	wroteRequest         bool
	gotFirstResponseByte bool
}

// neverDispatched reports whether the trace proved the request never left
// this process: no connection was obtained (connection refused, dial
// timeout) or the TLS handshake failed before any request bytes were
// written. Anything else — including a trace that never fired — is
// ambiguous and must never authorize a replay.
func (s *dispatchRetryState) neverDispatched() bool {
	return s != nil && !s.gotConn && !s.wroteRequest && !s.gotFirstResponseByte
}

// attachDispatchTrace returns a copy of request whose context carries an
// httptrace client trace recording dispatch milestones, plus the state the
// trace writes into. The caller keeps both: after a transport error,
// state.neverDispatched() decides whether failover is safe. httptrace hooks
// run synchronously inside RoundTrip, so reading state after the request
// completes is race-free.
func attachDispatchTrace(request *http.Request) (*http.Request, *dispatchRetryState) {
	state := &dispatchRetryState{}
	traced := request.WithContext(httptrace.WithClientTrace(request.Context(), &httptrace.ClientTrace{
		GotConn:              func(httptrace.GotConnInfo) { state.gotConn = true },
		WroteRequest:         func(httptrace.WroteRequestInfo) { state.wroteRequest = true },
		GotFirstResponseByte: func() { state.gotFirstResponseByte = true },
	}))
	traced = traced.WithContext(context.WithValue(traced.Context(), dispatchRetryStateKey{}, state))
	return traced, state
}

// requestNeverDispatched reports whether the context carries trace evidence
// that the request never left this process. A context without trace state
// is ambiguous and must never authorize a replay.
func requestNeverDispatched(ctx context.Context) bool {
	state, ok := ctx.Value(dispatchRetryStateKey{}).(*dispatchRetryState)
	return ok && state.neverDispatched()
}

// wrapNeverDispatched returns err wrapped with errDispatchNeverLeft so
// callers can authorize failover with errors.Is without inspecting trace
// state themselves.
func wrapNeverDispatched(err error) error {
	return fmt.Errorf("%w: %w", errDispatchNeverLeft, err)
}
