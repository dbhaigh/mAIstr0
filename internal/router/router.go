// Package router owns the inference router's self-contained machinery: the
// per node/model circuit breakers, the per-client rate and concurrency
// limits, the bounded request-event log, and the stream timeout settings.
// Request handling, dispatch, metrics, and logging stay with the
// orchestrator, which reaches this package through a narrow port.
//
// # Concurrency
//
// Each piece of state has its own leaf mutex. None is held across I/O or
// while calling another component, and none is acquired while another is
// held:
//
//   - circuitBreakers.mu protects the breaker entries.
//   - clientLimiter.mu protects the per-client windows and active counts.
//   - eventLog.mu protects the bounded event slice.
//   - idleTimeoutReader.mu protects the expiry and close flags and timer
//     resets; body reads, cancellation, and body close happen outside it.
//
// [Component.Configure] and [Component.ResetEvents] replace state without
// synchronization, so call them only while the router is not serving
// requests.
package router

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
)

// DefaultEventCapacity is the number of request events the orchestrator's
// router retains.
const DefaultEventCapacity = 200

// Settings holds the router's stream timeouts and per-client limits.
type Settings struct {
	// TimeToFirstByteTimeout bounds the wait for an upstream's first byte.
	TimeToFirstByteTimeout time.Duration
	// IdleStreamTimeout bounds the gap between upstream stream reads.
	IdleStreamTimeout time.Duration
	// RequestsPerMinute caps requests per client per minute; zero disables
	// the cap.
	RequestsPerMinute int
	// MaxConcurrentPerClient caps in-flight requests per client; zero
	// disables the cap.
	MaxConcurrentPerClient int
}

// SettingsFromConfig derives router settings from the router section of the
// orchestrator configuration.
func SettingsFromConfig(cfg config.OrchestratorConfig) Settings {
	return Settings{
		TimeToFirstByteTimeout: time.Duration(cfg.RouterTimeToFirstByteTimeoutSeconds) * time.Second,
		IdleStreamTimeout:      time.Duration(cfg.RouterIdleStreamTimeoutSeconds) * time.Second,
		RequestsPerMinute:      cfg.RouterRequestsPerMinute,
		MaxConcurrentPerClient: cfg.RouterMaxConcurrentPerClient,
	}
}

// Component groups the router machinery state and its timeouts.
type Component struct {
	events      *eventLog
	breakers    *circuitBreakers
	clients     *clientLimiter
	ttfbTimeout time.Duration
	idleTimeout time.Duration
}

// New returns a router with the default stream timeouts, no per-client
// limits, and an event log that retains up to eventCapacity events.
func New(eventCapacity int) *Component {
	return &Component{
		events:      newEventLog(eventCapacity),
		breakers:    newCircuitBreakers(),
		clients:     newClientLimiter(0, 0),
		ttfbTimeout: time.Duration(config.DefaultRouterTTFBTimeoutSeconds) * time.Second,
		idleTimeout: time.Duration(config.DefaultRouterIdleStreamTimeoutSeconds) * time.Second,
	}
}

// Configure applies settings and replaces the per-client limiter, discarding
// its per-client state. It is not synchronized with request handling.
func (c *Component) Configure(settings Settings) {
	c.ttfbTimeout = settings.TimeToFirstByteTimeout
	c.idleTimeout = settings.IdleStreamTimeout
	c.clients = newClientLimiter(settings.RequestsPerMinute, settings.MaxConcurrentPerClient)
}

// Settings returns the settings currently in effect.
func (c *Component) Settings() Settings {
	return Settings{
		TimeToFirstByteTimeout: c.ttfbTimeout,
		IdleStreamTimeout:      c.idleTimeout,
		RequestsPerMinute:      c.clients.requestsPerMinute,
		MaxConcurrentPerClient: c.clients.maxConcurrent,
	}
}

// ResetEvents discards the recorded request events and retains up to
// capacity events from then on. It is not synchronized with request
// handling.
func (c *Component) ResetEvents(capacity int) { c.events = newEventLog(capacity) }

// Events returns a copy of the bounded request-event log, oldest first.
func (c *Component) Events() []Event { return c.events.snapshot() }

// AppendEvent records one router lifecycle event in the bounded log. Breaker
// effects, metrics, and logging stay with the caller.
func (c *Component) AppendEvent(event Event) { c.events.append(event) }

// BreakerSnapshots returns the circuit-breaker state of every node/model pair
// advertised by nodes, sorted by node ID and then model name.
func (c *Component) BreakerSnapshots(nodes []cluster.NodeStatus) []BreakerSnapshot {
	return c.breakers.snapshot(nodes)
}

// AcquireClient admits one request under the per-client limits, or returns
// the reason it was rejected.
func (c *Component) AcquireClient(request *http.Request) ClientLimitResult {
	return c.clients.acquire(request)
}

// Eligible reports whether a node/model pair may be dispatched: its circuit
// is closed, or half-open with no probe in flight.
func (c *Component) Eligible(nodeID, model string) bool {
	return c.breakers.eligible(nodeID, model)
}

// AcquireBreaker claims a dispatch for a node/model pair, taking the single
// probe slot when the circuit is half-open.
func (c *Component) AcquireBreaker(nodeID, model string) bool {
	return c.breakers.acquire(nodeID, model)
}

// ReleaseProbe releases a half-open probe claimed by [Component.AcquireBreaker].
func (c *Component) ReleaseProbe(nodeID, model string) {
	c.breakers.releaseProbe(nodeID, model)
}

// RecordFailure records one transient failure for a node/model pair.
func (c *Component) RecordFailure(nodeID, model string) {
	c.breakers.recordFailure(nodeID, model)
}

// RecordHealthyResponse records a non-error response observed for a
// half-open probe, closing its circuit.
func (c *Component) RecordHealthyResponse(nodeID, model string) {
	c.breakers.recordHealthyResponse(nodeID, model)
}

// RecordSuccess records a completed attempt for a node/model pair, closing
// its circuit.
func (c *Component) RecordSuccess(nodeID, model string) {
	c.breakers.recordSuccess(nodeID, model)
}

// IdleTimeoutReader wraps a streamed response body so that a gap longer than
// the idle-stream timeout cancels the attempt and fails reads with
// [ErrIdleStreamTimeout].
func (c *Component) IdleTimeoutReader(body io.ReadCloser, cancel context.CancelFunc) io.ReadCloser {
	return newIdleTimeoutReader(body, c.idleTimeout, cancel)
}

// TTFBTimeout returns the time-to-first-byte timeout for one attempt.
func (c *Component) TTFBTimeout() time.Duration { return c.ttfbTimeout }
