package orchestrator

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/router"
)

// routerAPI is the narrow port Server-facing call sites use to reach the
// router machinery in [router.Component]. Request handling stays in
// router_handlers.go.
type routerAPI interface {
	Configure(router.Settings)
	Events() []router.Event
	AppendEvent(router.Event)
	BreakerSnapshots(nodes []cluster.NodeStatus) []router.BreakerSnapshot
	AcquireClient(request *http.Request) router.ClientLimitResult
	Eligible(nodeID, model string) bool
	AcquireBreaker(nodeID, model string) bool
	ReleaseProbe(nodeID, model string)
	RecordFailure(nodeID, model string)
	RecordHealthyResponse(nodeID, model string)
	RecordSuccess(nodeID, model string)
	IdleTimeoutReader(body io.ReadCloser, cancel context.CancelFunc) io.ReadCloser
	TTFBTimeout() time.Duration
}

func (s *Server) routerCircuitBreakerSnapshots() []router.BreakerSnapshot {
	var nodes []cluster.NodeStatus
	if s.registry != nil {
		nodes = s.registry.All()
	}
	return s.routerPort().BreakerSnapshots(nodes)
}
