package nodeagent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/httpx"
	"github.com/maistr0/maistr0/internal/logging"
)

const (
	heartbeatInterval       = 5 * time.Second
	heartbeatRequestTimeout = 2 * time.Second
	heartbeatFailureLimit   = 4
	heartbeatElectionRetry  = 5 * time.Second
)

// HeartbeatMonitor checks the current orchestrator independently of node task
// scheduling and starts an election after consecutive status-probe failures.
type HeartbeatMonitor struct {
	selection           func() coordinatorSelection
	address             func() string
	orchestrator        func() string
	ping                func(context.Context, string, string) error
	onRecovery          func(string)
	onElectionAbandoned func(string)
	interval            time.Duration
	timeout             time.Duration
	failureLimit        int
	retryInterval       time.Duration
	starterMu           sync.RWMutex
	startElection       func(context.Context, string) bool
	joinElection        bool
}

func newHeartbeatMonitor(
	address func() string,
	orchestrator func() string,
	ping func(context.Context, string, string) error,
	onRecovery func(string),
) *HeartbeatMonitor {
	return &HeartbeatMonitor{
		address:       address,
		orchestrator:  orchestrator,
		ping:          ping,
		onRecovery:    onRecovery,
		interval:      heartbeatInterval,
		timeout:       heartbeatRequestTimeout,
		failureLimit:  heartbeatFailureLimit,
		retryInterval: heartbeatElectionRetry,
	}
}

func (m *HeartbeatMonitor) setElectionStarter(start func(string)) {
	if start == nil {
		m.setCancellableElectionStarter(nil)
		return
	}
	m.setRetryableElectionStarter(func(id string) bool {
		start(id)
		return false
	})
}

func (m *HeartbeatMonitor) setRetryableElectionStarter(start func(string) bool) {
	if start == nil {
		m.setCancellableElectionStarter(nil)
		return
	}
	m.starterMu.Lock()
	m.startElection = func(_ context.Context, id string) bool { return start(id) }
	m.joinElection = false
	m.starterMu.Unlock()
}

func (m *HeartbeatMonitor) setCancellableElectionStarter(start func(context.Context, string) bool) {
	m.starterMu.Lock()
	m.startElection = start
	m.joinElection = start != nil
	m.starterMu.Unlock()
}

// Run polls until ctx is cancelled. Election startup is dispatched separately
// so a slow election cannot hold up subsequent health checks.
func (m *HeartbeatMonitor) Run(ctx context.Context) {
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()

	failures := 0
	var last coordinatorSelection
	triggered := false
	failedID := ""
	var electionResult <-chan bool
	var cancelElection context.CancelFunc
	var joinElection bool
	var retryPending bool
	var retryAt time.Time
	// Restore an excluded peer only after its old election can no longer
	// exclude it again.
	var abandonedID string
	defer func() {
		if cancelElection != nil {
			cancelElection()
		}
		if joinElection && electionResult != nil {
			<-electionResult
			if abandonedID != "" && m.onElectionAbandoned != nil {
				m.onElectionAbandoned(abandonedID)
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if electionResult != nil {
			select {
			case retry := <-electionResult:
				electionResult = nil
				if cancelElection != nil {
					cancelElection()
					cancelElection = nil
				}
				joinElection = false
				if abandonedID != "" {
					if m.onElectionAbandoned != nil {
						m.onElectionAbandoned(abandonedID)
					}
					abandonedID = ""
				} else if triggered && retry {
					retryPending = true
					retryAt = time.Now().Add(m.retryInterval)
				}
			default:
			}
		}

		var view coordinatorSelection
		if m.selection != nil {
			view = m.selection()
		} else {
			view.address, view.id = m.address(), m.orchestrator()
		}
		view.address = strings.TrimRight(strings.TrimSpace(view.address), "/")
		address := view.address
		id := view.id
		if view != last {
			if cancelElection != nil {
				cancelElection()
			}
			if triggered && failedID != "" {
				if electionResult != nil {
					abandonedID = failedID
				} else if m.onElectionAbandoned != nil {
					m.onElectionAbandoned(failedID)
				}
			}
			failures = 0
			triggered = false
			failedID = ""
			retryPending = false
			last = view
		}
		if address == "" {
			failures = 0
			continue
		}

		probeCtx, cancel := context.WithTimeout(ctx, m.timeout)
		err := m.ping(probeCtx, address, id)
		cancel()
		if ctx.Err() != nil || id != m.orchestrator() || (m.selection != nil && view.generation != m.selection().generation) {
			continue
		}
		if err == nil {
			failures = 0
			if triggered {
				if cancelElection != nil {
					cancelElection()
				}
				if electionResult != nil {
					abandonedID = failedID
				}
				if m.onRecovery != nil {
					m.onRecovery(failedID)
				}
				logging.Infof("nodeagent", "nodeagent: orchestrator %s at %s responded to health checks again", failedID, address)
				triggered = false
				failedID = ""
			}
			retryPending = false
			continue
		}

		failures++
		if failures < m.failureLimit {
			continue
		}
		if electionResult != nil {
			continue
		}
		if triggered && (!retryPending || time.Now().Before(retryAt)) {
			continue
		}
		if !triggered {
			triggered = true
			failedID = id
			logging.Errorf("nodeagent", "nodeagent: orchestrator %s at %s failed %d consecutive status probes: %v", id, address, failures, err)
		} else {
			retryPending = false
			failedID = id
			logging.Infof("nodeagent", "nodeagent: retrying failover after a discovery failure")
		}

		m.starterMu.RLock()
		start, join := m.startElection, m.joinElection
		m.starterMu.RUnlock()
		if start == nil {
			logging.Errorf("nodeagent", "nodeagent: no election starter is configured; orchestrator failover cannot proceed")
			continue
		}
		done := make(chan bool, 1)
		electionResult = done
		electionCtx, cancel := context.WithCancel(ctx)
		cancelElection, joinElection = cancel, join
		go func() { done <- start(electionCtx, id) }()
	}
}

func authenticatedStatusProbe(ctx context.Context, address, id string, transportForID func(string) (*http.Transport, error)) error {
	transport, err := transportForID(id)
	if err != nil {
		return fmt.Errorf("prepare coordinator health authentication: %w", err)
	}
	defer transport.CloseIdleConnections()
	client := httpx.NewClient(httpx.ClientOptions{
		Timeout: httpx.ProbeTimeout, Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("coordinator health redirects are not permitted")
		},
	})
	return statusProbe(client)(ctx, address)
}

func statusProbe(client *http.Client) func(context.Context, string) error {
	return func(ctx context.Context, address string) error {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, address+"/api/status", nil)
		if err != nil {
			return fmt.Errorf("create orchestrator status request: %w", err)
		}
		response, err := client.Do(request)
		if err != nil {
			return fmt.Errorf("request orchestrator status: %w", err)
		}
		defer closeutil.Discard(response.Body)
		if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
			return fmt.Errorf("orchestrator status endpoint returned %s", response.Status)
		}
		return nil
	}
}
