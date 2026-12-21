package nodeagent

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/peeridentity"
)

func TestHeartbeatIgnoresFailureAfterCoordinatorChanged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	selected := "old"
	var elections atomic.Int32
	monitor := newHeartbeatMonitor(func() string { return "https://cluster" }, func() string { return selected },
		func(_ context.Context, _, id string) error {
			if id == "old" {
				selected = "new"
				return errors.New("old endpoint disconnected")
			}
			cancel()
			return nil
		}, nil)
	monitor.interval, monitor.failureLimit = time.Millisecond, 1
	monitor.setCancellableElectionStarter(func(context.Context, string) bool {
		elections.Add(1)
		return false
	})
	monitor.Run(ctx)
	if ctx.Err() != context.Canceled || elections.Load() != 0 {
		t.Fatalf("stale heartbeat triggered %d elections; stop=%v", elections.Load(), ctx.Err())
	}
}

func TestHeartbeatMonitorRequiresConsecutiveFailuresAndRearmsAfterRecovery(t *testing.T) {
	t.Parallel()
	var attempts atomic.Int32
	elections := make(chan string, 2)
	recoveries := make(chan string, 1)
	monitor := newHeartbeatMonitor(
		func() string { return "https://orchestrator.example:7450" },
		func() string { return "orchestrator-a" },
		func(context.Context, string, string) error {
			if attempts.Add(1) == 5 {
				return nil
			}
			return errors.New("unreachable")
		},
		func(id string) { recoveries <- id },
	)
	monitor.interval = 5 * time.Millisecond
	monitor.timeout = 50 * time.Millisecond
	monitor.setElectionStarter(func(id string) { elections <- id })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go monitor.Run(ctx)

	if got := receiveString(t, elections); got != "orchestrator-a" {
		t.Fatalf("first election target = %q, want orchestrator-a", got)
	}
	if got := receiveString(t, recoveries); got != "orchestrator-a" {
		t.Fatalf("recovered orchestrator = %q, want orchestrator-a", got)
	}
	if got := receiveString(t, elections); got != "orchestrator-a" {
		t.Fatalf("second election target = %q, want orchestrator-a", got)
	}
	if got := attempts.Load(); got < 9 {
		t.Fatalf("status probes = %d, want at least 9", got)
	}
}

func TestHeartbeatMonitorElectionCallbackDoesNotBlockProbes(t *testing.T) {
	t.Parallel()
	var attempts atomic.Int32
	probes := make(chan struct{}, 32)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	monitor := newHeartbeatMonitor(
		func() string { return "https://orchestrator.example:7450" },
		func() string { return "orchestrator-a" },
		func(context.Context, string, string) error {
			attempts.Add(1)
			select {
			case probes <- struct{}{}:
			default:
			}
			return errors.New("unreachable")
		},
		nil,
	)
	monitor.interval = 5 * time.Millisecond
	monitor.timeout = 50 * time.Millisecond
	monitor.setElectionStarter(func(string) {
		started <- struct{}{}
		<-release
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go monitor.Run(ctx)
	receiveSignal(t, started)

	for {
		select {
		case <-probes:
		default:
			goto drained
		}
	}
drained:
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for range 7 {
		select {
		case <-probes:
		case <-deadline.C:
			t.Fatalf("monitor performed only %d probes while election callback was blocked", attempts.Load())
		}
	}
	select {
	case <-release:
	default:
		close(release)
	}
}

func TestHeartbeatMonitorRetriesOnlyRetryableElectionFailure(t *testing.T) {
	var attempts atomic.Int32
	elections := make(chan int32, 3)
	monitor := newHeartbeatMonitor(
		func() string { return "https://orchestrator.example:7450" },
		func() string { return "orchestrator-a" },
		func(context.Context, string, string) error { return errors.New("unreachable") },
		nil,
	)
	monitor.interval = 5 * time.Millisecond
	monitor.failureLimit = 1
	monitor.retryInterval = 10 * time.Millisecond
	monitor.setCancellableElectionStarter(func(context.Context, string) bool {
		attempt := attempts.Add(1)
		elections <- attempt
		return attempt == 1
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { monitor.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	for want := int32(1); want <= 2; want++ {
		select {
		case got := <-elections:
			if got != want {
				t.Fatalf("election attempt = %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for election attempt %d", want)
		}
	}
	select {
	case got := <-elections:
		t.Fatalf("non-retryable election was retried: %d", got)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestHeartbeatMonitorCancelsElectionOnRecoveryAndJoinsOnShutdown(t *testing.T) {
	var healthy atomic.Bool
	started := make(chan struct{})
	cancelled := make(chan struct{})
	release := make(chan struct{})
	monitor := newHeartbeatMonitor(
		func() string { return "https://orchestrator.example:7450" },
		func() string { return "orchestrator-a" },
		func(context.Context, string, string) error {
			if healthy.Load() {
				return nil
			}
			return errors.New("unreachable")
		},
		nil,
	)
	monitor.interval = 5 * time.Millisecond
	monitor.failureLimit = 1
	monitor.setCancellableElectionStarter(func(ctx context.Context, _ string) bool {
		close(started)
		<-ctx.Done()
		close(cancelled)
		<-release
		return false
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { monitor.Run(ctx); close(done) }()
	defer func() {
		cancel()
		select {
		case <-release:
		default:
			close(release)
		}
		<-done
	}()

	receiveSignal(t, started)
	healthy.Store(true)
	receiveSignal(t, cancelled)
	cancel()
	select {
	case <-done:
		t.Fatal("monitor stopped before its cancelled election finished")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	receiveSignal(t, done)
}

func TestHeartbeatMonitorCancelsPendingRetryAfterRecovery(t *testing.T) {
	var healthy atomic.Bool
	elections := make(chan struct{}, 2)
	recovered := make(chan string, 1)
	monitor := newHeartbeatMonitor(
		func() string { return "https://orchestrator.example:7450" },
		func() string { return "orchestrator-a" },
		func(context.Context, string, string) error {
			if healthy.Load() {
				return nil
			}
			return errors.New("unreachable")
		},
		func(id string) { recovered <- id },
	)
	monitor.interval = 5 * time.Millisecond
	monitor.failureLimit = 1
	monitor.retryInterval = 10 * time.Millisecond
	monitor.setRetryableElectionStarter(func(string) bool {
		healthy.Store(true)
		elections <- struct{}{}
		return true
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { monitor.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	receiveSignal(t, elections)
	if got := receiveString(t, recovered); got != "orchestrator-a" {
		t.Fatalf("recovered coordinator = %q", got)
	}
	select {
	case <-elections:
		t.Fatal("failover retried after the coordinator recovered")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestHeartbeatMonitorCancelsOldElectionWhenCoordinatorChanges(t *testing.T) {
	var replacement atomic.Bool
	started := make(chan string, 2)
	cancelled := make(chan struct{})
	release := make(chan struct{})
	recoveries := make(chan string, 1)
	monitor := newHeartbeatMonitor(
		func() string {
			if replacement.Load() {
				return "https://replacement:7450"
			}
			return "https://original:7450"
		},
		func() string {
			if replacement.Load() {
				return "replacement"
			}
			return "original"
		},
		func(context.Context, string, string) error { return errors.New("unreachable") },
		func(id string) { recoveries <- id },
	)
	monitor.interval = 5 * time.Millisecond
	monitor.failureLimit = 1
	monitor.setCancellableElectionStarter(func(ctx context.Context, id string) bool {
		started <- id
		if id == "original" {
			<-ctx.Done()
			close(cancelled)
			<-release
		}
		return true
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { monitor.Run(ctx); close(done) }()
	defer func() {
		cancel()
		select {
		case <-release:
		default:
			close(release)
		}
		<-done
	}()

	if got := receiveString(t, started); got != "original" {
		t.Fatalf("first election = %q", got)
	}
	replacement.Store(true)
	receiveSignal(t, cancelled)
	select {
	case got := <-started:
		t.Fatalf("new election %q overlapped the old election", got)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if got := receiveString(t, started); got != "replacement" {
		t.Fatalf("replacement election = %q", got)
	}
	select {
	case id := <-recoveries:
		t.Fatalf("coordinator change falsely reported recovery of %q", id)
	default:
	}
}

func TestHeartbeatMonitorRestoresDiscoveryAfterCoordinatorChange(t *testing.T) {
	for _, waitForCancellation := range []bool{false, true} {
		name := "completed election"
		if waitForCancellation {
			name = "election still cancelling"
		}
		t.Run(name, func(t *testing.T) {
			var replacement atomic.Bool
			started := make(chan struct{})
			finished := make(chan struct{})
			cancelled := make(chan struct{})
			release := make(chan struct{})
			restored := make(chan string, 1)
			recoveries := make(chan string, 1)
			monitor := newHeartbeatMonitor(
				func() string {
					if replacement.Load() {
						return "https://replacement:7450"
					}
					return "https://original:7450"
				},
				func() string {
					if replacement.Load() {
						return "replacement"
					}
					return "original"
				},
				func(_ context.Context, _ string, id string) error {
					if id == "replacement" {
						return nil
					}
					return errors.New("unreachable")
				},
				func(id string) { recoveries <- id },
			)
			monitor.interval = 5 * time.Millisecond
			monitor.failureLimit = 1
			monitor.onElectionAbandoned = func(id string) { restored <- id }
			monitor.setCancellableElectionStarter(func(ctx context.Context, _ string) bool {
				close(started)
				if waitForCancellation {
					<-ctx.Done()
					close(cancelled)
					<-release
				}
				close(finished)
				return false
			})
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { monitor.Run(ctx); close(done) }()
			defer func() {
				cancel()
				select {
				case <-release:
				default:
					close(release)
				}
				<-done
			}()
			receiveSignal(t, started)
			if !waitForCancellation {
				receiveSignal(t, finished)
				select {
				case id := <-restored:
					t.Fatalf("restored %q while the original coordinator remained selected", id)
				case <-time.After(30 * time.Millisecond):
				}
			}
			replacement.Store(true)
			if waitForCancellation {
				receiveSignal(t, cancelled)
				select {
				case id := <-restored:
					t.Fatalf("restored %q before the election finished", id)
				default:
				}
				close(release)
			}
			if id := receiveString(t, restored); id != "original" {
				t.Fatalf("restored peer = %q, want original", id)
			}
			select {
			case id := <-recoveries:
				t.Fatalf("coordinator switch falsely reported recovery of %q", id)
			default:
			}
		})
	}
}

func TestHeartbeatMonitorRestoresDiscoveryAfterRecoveryAndElectionExit(t *testing.T) {
	var healthy atomic.Bool
	started := make(chan struct{})
	cancelled := make(chan struct{})
	release := make(chan struct{})
	recovered := make(chan string, 1)
	restored := make(chan string, 1)
	monitor := newHeartbeatMonitor(
		func() string { return "https://original:7450" },
		func() string { return "original" },
		func(context.Context, string, string) error {
			if healthy.Load() {
				return nil
			}
			return errors.New("unreachable")
		},
		func(id string) { recovered <- id },
	)
	monitor.interval = 5 * time.Millisecond
	monitor.failureLimit = 1
	monitor.onElectionAbandoned = func(id string) { restored <- id }
	monitor.setCancellableElectionStarter(func(ctx context.Context, _ string) bool {
		close(started)
		<-ctx.Done()
		close(cancelled)
		<-release
		return false
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { monitor.Run(ctx); close(done) }()
	defer func() {
		cancel()
		select {
		case <-release:
		default:
			close(release)
		}
		<-done
	}()

	receiveSignal(t, started)
	healthy.Store(true)
	receiveSignal(t, cancelled)
	if id := receiveString(t, recovered); id != "original" {
		t.Fatalf("recovered peer = %q, want original", id)
	}
	select {
	case id := <-restored:
		t.Fatalf("restored %q before the election finished", id)
	default:
	}
	close(release)
	if id := receiveString(t, restored); id != "original" {
		t.Fatalf("restored peer = %q, want original", id)
	}
}

func TestStatusProbeRequestsAPIStatusAndRejectsUnhealthyResponses(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name       string
		statusCode int
		wantError  bool
	}{
		{name: "healthy", statusCode: http.StatusOK},
		{name: "unhealthy", statusCode: http.StatusServiceUnavailable, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/api/status" {
					t.Errorf("probe request = %s %s, want GET /api/status", r.Method, r.URL.Path)
				}
				w.WriteHeader(test.statusCode)
			}))
			defer server.Close()

			err := statusProbe(server.Client())(context.Background(), server.URL)
			if (err != nil) != test.wantError {
				t.Fatalf("statusProbe() error = %v, wantError %t", err, test.wantError)
			}
		})
	}
}

func TestAuthenticatedHeartbeatRequiresExpectedCoordinatorIdentity(t *testing.T) {
	open := func(id string) *peeridentity.Identity {
		t.Helper()
		identity, err := peeridentity.Open(filepath.Join(t.TempDir(), id+".json"), id)
		if err != nil {
			t.Fatal(err)
		}
		return identity
	}
	node, expected, other := open("node"), open("expected"), open("other")
	for _, peer := range []*peeridentity.Identity{expected, other} {
		if err := node.TrustPeer(peer.ID(), peer.CertificatePEM()); err != nil {
			t.Fatal(err)
		}
	}
	var requests atomic.Int32
	var redirect atomic.Bool
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if redirect.Load() {
			http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	server.TLS = other.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()

	if err := authenticatedStatusProbe(context.Background(), server.URL, other.ID(), node.ClientTransportForID); err != nil {
		t.Fatalf("matching coordinator rejected: %v", err)
	}
	if err := authenticatedStatusProbe(context.Background(), server.URL, expected.ID(), node.ClientTransportForID); err == nil {
		t.Fatal("a different pinned peer satisfied the coordinator health check")
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("wrong-identity heartbeat reached the HTTP handler: %d requests", got)
	}
	redirect.Store(true)
	if err := authenticatedStatusProbe(context.Background(), server.URL, other.ID(), node.ClientTransportForID); err == nil {
		t.Fatal("coordinator health redirect was accepted")
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("coordinator health redirect was followed: %d requests", got)
	}
}

func receiveString(t *testing.T, values <-chan string) string {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for monitor event")
		return ""
	}
}

func receiveSignal(t *testing.T, values <-chan struct{}) {
	t.Helper()
	select {
	case <-values:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for monitor event")
	}
}
