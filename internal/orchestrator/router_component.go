package orchestrator

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
)

// routerComponent groups the self-contained inference-router machinery —
// per-pair circuit breakers, per-client rate/concurrency limits, the bounded
// request event log, and the stream timeout settings — behind one component
// owned by [Server]. Request handling stays in router_handlers.go; this
// component only owns the machinery state and its timeouts.
type routerComponent struct {
	events      *routerEventLog
	breakers    *routerCircuitBreakers
	clients     *routerClientLimiter
	ttfbTimeout time.Duration
	idleTimeout time.Duration
}

// routerAPI is the narrow port Server-facing call sites use to reach the
// router machinery. Keeping handlers on this interface lets component tests
// substitute fakes without touching request paths.
type routerAPI interface {
	// configure applies the router section of the orchestrator config.
	configure(config.OrchestratorConfig)
	// eventsSnapshot returns the bounded request-event log.
	eventsSnapshot() []routerRequestEvent
	// breakerSnapshots returns circuit-breaker states for the given nodes.
	breakerSnapshots(nodes []cluster.NodeStatus) []routerCircuitBreakerSnapshot
	// acquireClient admits one request under the per-client limits, or
	// returns the reason it was rejected.
	acquireClient(request *http.Request) routerClientLimitResult
	// eligible reports whether a node/model pair may be dispatched.
	eligible(nodeID, model string) bool
	// acquireBreaker claims a dispatch probe for a node/model pair.
	acquireBreaker(nodeID, model string) bool
	// releaseProbe releases a claimed breaker probe.
	releaseProbe(nodeID, model string) bool
	// recordFailure records one failed attempt for a node/model pair.
	recordFailure(nodeID, model string)
	// recordHealthyResponse records a non-error response observed for a
	// half-open probe.
	recordHealthyResponse(nodeID, model string)
	// recordSuccess records a completed attempt for a node/model pair.
	recordSuccess(nodeID, model string)
	// idleTimeoutReader wraps a response body with the idle-stream timeout.
	idleTimeoutReader(body io.ReadCloser, cancel context.CancelFunc) io.ReadCloser
	// ttfbDeadline returns the time-to-first-byte timer deadline duration.
	ttfbDeadline() time.Duration
	// appendEvent records one router lifecycle event.
	appendEvent(routerRequestEvent)
}

func newRouterComponent() *routerComponent {
	return &routerComponent{
		events:      newRouterEventLog(200),
		breakers:    newRouterCircuitBreakers(),
		clients:     newRouterClientLimiter(0, 0),
		ttfbTimeout: time.Duration(config.DefaultRouterTTFBTimeoutSeconds) * time.Second,
		idleTimeout: time.Duration(config.DefaultRouterIdleStreamTimeoutSeconds) * time.Second,
	}
}

// configure applies the router section of the orchestrator configuration.
func (c *routerComponent) configure(cfg config.OrchestratorConfig) {
	c.ttfbTimeout = time.Duration(cfg.RouterTimeToFirstByteTimeoutSeconds) * time.Second
	c.idleTimeout = time.Duration(cfg.RouterIdleStreamTimeoutSeconds) * time.Second
	c.clients = newRouterClientLimiter(cfg.RouterRequestsPerMinute, cfg.RouterMaxConcurrentPerClient)
}

func (c *routerComponent) eventsSnapshot() []routerRequestEvent { return c.events.snapshot() }

func (c *routerComponent) breakerSnapshots(nodes []cluster.NodeStatus) []routerCircuitBreakerSnapshot {
	return c.breakers.snapshot(nodes)
}

func (c *routerComponent) acquireClient(request *http.Request) routerClientLimitResult {
	return c.clients.acquire(request)
}

func (c *routerComponent) eligible(nodeID, model string) bool {
	return c.breakers.eligible(nodeID, model)
}

func (c *routerComponent) acquireBreaker(nodeID, model string) bool {
	return c.breakers.acquire(nodeID, model)
}

func (c *routerComponent) releaseProbe(nodeID, model string) bool {
	c.breakers.releaseProbe(nodeID, model)
	return true
}

func (c *routerComponent) recordFailure(nodeID, model string) {
	c.breakers.recordFailure(nodeID, model)
}

func (c *routerComponent) recordHealthyResponse(nodeID, model string) {
	c.breakers.recordHealthyResponse(nodeID, model)
}

func (c *routerComponent) recordSuccess(nodeID, model string) {
	c.breakers.recordSuccess(nodeID, model)
}

func (c *routerComponent) idleTimeoutReader(body io.ReadCloser, cancel context.CancelFunc) io.ReadCloser {
	return newRouterIdleTimeoutReader(body, c.idleTimeout, cancel)
}

func (c *routerComponent) ttfbDeadline() time.Duration { return c.ttfbTimeout }

// appendEvent records one router lifecycle event, applying breaker effects
// for transient attempt failures. The caller keeps metrics and logging.
func (c *routerComponent) appendEvent(event routerRequestEvent) {
	c.events.append(event)
}

// routerPairKey is unchanged; it lives with the handlers for retry tracking.
