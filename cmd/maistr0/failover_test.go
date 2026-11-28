package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/memory"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/orchestrator"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

type blockingPromotionIdentity struct {
	*peeridentity.Identity
	trustEntered     chan struct{}
	trustRelease     <-chan struct{}
	transportEntered chan struct{}
	transportRelease <-chan struct{}
}

func (i *blockingPromotionIdentity) TrustPeerDetails(id, certificate, role, address string) error {
	if i.trustEntered != nil {
		close(i.trustEntered)
		<-i.trustRelease
	}
	return i.Identity.TrustPeerDetails(id, certificate, role, address)
}

func (i *blockingPromotionIdentity) ClientTransport() *http.Transport {
	if i.transportEntered != nil {
		close(i.transportEntered)
		<-i.transportRelease
	}
	return i.Identity.ClientTransport()
}

func promotionFixture(t *testing.T) (*failoverCoordinator, *nodeagent.Agent, *blockingPromotionIdentity) {
	t.Helper()
	t.Setenv("PATH", "")
	directory := t.TempDir()
	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.NodeID = "candidate"
	nodeCfg.AdvertiseAddr = "https://127.0.0.1:7451"
	nodeCfg.MemoryPath = filepath.Join(directory, "node.db")
	agent, err := nodeagent.New(nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.InitializeIdentity(); err != nil {
		_ = agent.Close()
		t.Fatal(err)
	}
	orchCfg := config.DefaultOrchestratorConfig()
	orchCfg.Mode = config.OrchestratorModeMinimal
	orchCfg.ListenAddr = "127.0.0.1:7450"
	orchCfg.MemoryPath = filepath.Join(directory, "orchestrator.db")
	// A zero-value listener does not bind the shared LAN discovery port.
	f := newFailoverCoordinator(agent, &discovery.Listener{}, orchCfg, nodeCfg.ListenAddr)
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Errorf("close failover: %v", err)
		}
		if err := agent.Close(); err != nil {
			t.Errorf("close node: %v", err)
		}
	})
	return f, agent, &blockingPromotionIdentity{Identity: agent.ClusterIdentity()}
}

func awaitFailoverSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for failover")
	}
}

func TestPromotionCancelledBeforeConstructionPreservesData(t *testing.T) {
	f, agent, identity := promotionFixture(t)
	f.orchestrator.Mode = config.OrchestratorModeFull
	shardRecord := []byte(`{"id":"preserved","state":"ready","members":[]}`)
	store, err := memory.Open(f.orchestrator.MemoryPath, "original")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveShardGroup("preserved", shardRecord); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := f.promote(ctx, "https://127.0.0.1:7450", identity, "original", "https://original:7450"); !errors.Is(err, context.Canceled) {
		t.Fatalf("promotion error = %v, want cancellation", err)
	}
	if _, err := os.Stat(f.orchestrator.MemoryPath + ".tasks"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cancelled promotion opened its task store: %v", err)
	}
	store, err = memory.Open(f.orchestrator.MemoryPath, "original")
	if err != nil {
		t.Fatal(err)
	}
	groups, readErr := store.ShardGroups()
	closeErr := store.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("read preserved shard state: %v; close store: %v", readErr, closeErr)
	}
	if len(groups) != 1 || !bytes.Equal(groups[0], shardRecord) {
		t.Fatalf("cancelled promotion changed persisted shard state: %q", groups)
	}
	if id, _ := agent.OrchestratorEndpoint(); id == agent.ID() {
		t.Fatal("cancelled promotion changed the local coordinator")
	}
}

func TestPromotionCancellationAfterConstructionDoesNotForceTeardown(t *testing.T) {
	for _, stage := range []string{"before server starts", "while server starts"} {
		t.Run(stage, func(t *testing.T) {
			f, agent, identity := promotionFixture(t)
			entered, release := make(chan struct{}), make(chan struct{})
			if stage == "before server starts" {
				identity.trustEntered, identity.trustRelease = entered, release
			} else {
				identity.transportEntered, identity.transportRelease = entered, release
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() {
				done <- f.promote(ctx, "https://127.0.0.1:7450", identity, "original", "https://original:7450")
			}()
			t.Cleanup(func() {
				cancel()
				select {
				case <-release:
				default:
					close(release)
				}
			})
			awaitFailoverSignal(t, entered)
			cancel()
			close(release)
			select {
			case err := <-done:
				if err == nil || errors.Is(err, context.Canceled) {
					t.Fatalf("promotion error = %v, want startup failure rather than cancellation", err)
				}
			case <-time.After(6 * time.Second):
				t.Fatal("promotion did not finish")
			}
			f.mu.Lock()
			promoted, retired := f.promoted, f.retired
			f.mu.Unlock()
			if promoted != nil || retired != nil {
				t.Fatal("failed startup retained a promoted orchestrator")
			}
			if id, _ := agent.OrchestratorEndpoint(); id == agent.ID() {
				t.Fatal("failed startup changed the local coordinator")
			}
			reopened, err := orchestrator.NewWithConfig(f.orchestrator)
			if err != nil {
				t.Fatalf("failed startup did not release its store: %v", err)
			}
			if err := reopened.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRetiredPromotionCanReinstate(t *testing.T) {
	f, agent, identity := promotionFixture(t)
	previous, err := peeridentity.Open(filepath.Join(t.TempDir(), "previous.json"), "original")
	if err != nil {
		t.Fatal(err)
	}
	const oldAddress = "https://192.0.2.10:7450"
	const promotedAddress = "https://127.0.0.1:7450"
	if err := agent.PairLocalOrchestrator(previous.ID(), previous.CertificatePEM(), oldAddress); err != nil {
		t.Fatal(err)
	}
	server, err := orchestrator.NewWithConfig(f.orchestrator)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.UseIdentity(agent.ClusterIdentity()); err != nil {
		_ = server.Close()
		t.Fatal(err)
	}
	server.Retire()
	f.mu.Lock()
	f.retired = server
	f.mu.Unlock()
	if err := f.promote(context.Background(), promotedAddress, identity, previous.ID(), oldAddress); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	promoted, retired := f.promoted, f.retired
	f.mu.Unlock()
	if promoted != server || retired != nil || !server.Elected() || server.SelfID() != agent.ID() {
		t.Fatal("previously retired server was not reinstated")
	}
	if id, address := agent.OrchestratorEndpoint(); id != agent.ID() || address != promotedAddress {
		t.Fatalf("reinstated coordinator = (%q, %q)", id, address)
	}
}

func TestRetiredPromotionCancellationLeavesServerRetired(t *testing.T) {
	f, agent, identity := promotionFixture(t)
	server, err := orchestrator.NewWithConfig(f.orchestrator)
	if err != nil {
		t.Fatal(err)
	}
	server.Retire()
	f.mu.Lock()
	f.retired = server
	f.mu.Unlock()
	entered, release := make(chan struct{}), make(chan struct{})
	identity.trustEntered, identity.trustRelease = entered, release
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- f.promote(ctx, "https://127.0.0.1:7450", identity, "original", "https://original:7450")
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-release:
		default:
			close(release)
		}
	})
	awaitFailoverSignal(t, entered)
	cancel()
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("reinstate error = %v, want cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled reinstatement did not finish")
	}
	f.mu.Lock()
	promoted, retired := f.promoted, f.retired
	f.mu.Unlock()
	if promoted != nil || retired != server || server.Elected() {
		t.Fatal("cancelled reinstatement activated the retired server")
	}
	if id, _ := agent.OrchestratorEndpoint(); id == agent.ID() {
		t.Fatal("cancelled reinstatement changed the local coordinator")
	}
}

func TestPromotionAbortAfterStepDownDoesNotWaitForRetiredServer(t *testing.T) {
	f, agent, _ := promotionFixture(t)
	server, err := orchestrator.NewWithConfig(f.orchestrator)
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.promoted = server
	f.mu.Unlock()
	target := discovery.Peer{Announcement: discovery.Announcement{
		ID: "replacement", PeerAddr: "https://192.0.2.20:7450",
	}}
	f.stepDown(server, target)

	cause := errors.New("promotion was superseded")
	done := make(chan error, 1)
	go func() { done <- f.abortPromotion(server, &promotionRun{done: make(chan struct{})}, cause) }()
	select {
	case err := <-done:
		if !errors.Is(err, cause) {
			t.Fatalf("promotion abort error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("promotion abort waited for the retained retired server")
	}
	f.mu.Lock()
	retired := f.retired
	f.mu.Unlock()
	if retired != server || server.Elected() {
		t.Fatal("step-down did not retain the retired server")
	}
	if id, address := agent.OrchestratorEndpoint(); id != target.ID || address != target.PeerAddr {
		t.Fatalf("step-down coordinator = (%q, %q)", id, address)
	}
}

func TestFailoverElectionWindowStopsOnRecoveryCancellation(t *testing.T) {
	coordinator := newFailoverCoordinator(nil, nil, config.OrchestratorConfig{}, "")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bool, 1)
	go func() { done <- coordinator.waitElectionWindowContext(ctx, time.Hour) }()
	cancel()
	select {
	case completed := <-done:
		if completed {
			t.Fatal("cancelled election window completed")
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled election window did not stop")
	}
	if coordinator.waitElectionWindowContext(ctx, 0) {
		t.Fatal("already-cancelled election window completed")
	}
}

func TestFailoverElectionIgnoresFailedAndUntrustedPeers(t *testing.T) {
	candidate := discovery.Announcement{Role: "candidate", ID: "node-local", PeerAddr: "https://local:7450", Score: 10}
	peers := []discovery.Peer{
		{Announcement: discovery.Announcement{Role: "orchestrator", ID: "failed-leader", PeerAddr: "https://failed:7450", Score: 100}},
		{Announcement: discovery.Announcement{Role: "candidate", ID: "untrusted-candidate", PeerAddr: "https://untrusted:7450", Score: 90}},
	}
	winner := failoverElectionWinner(candidate, peers, "failed-leader", func(id string) bool {
		return id != "untrusted-candidate"
	})
	if winner.ID != candidate.ID {
		t.Fatalf("winner = %q, want local candidate %q", winner.ID, candidate.ID)
	}
}

func TestFailoverElectionPrefersTrustedActiveCoordinator(t *testing.T) {
	candidate := discovery.Announcement{Role: "candidate", ID: "node-local", PeerAddr: "https://local:7450", Score: 100}
	active := discovery.Peer{Announcement: discovery.Announcement{
		Role: "orchestrator", ID: "trusted-leader", PeerAddr: "https://leader:7450", Score: 1,
	}}
	winner := failoverElectionWinner(candidate, []discovery.Peer{active}, "failed-leader", func(string) bool {
		return true
	})
	if winner.ID != "trusted-leader" {
		t.Fatalf("winner = %q, want existing trusted orchestrator", winner.ID)
	}
}

func TestStepDownCandidates(t *testing.T) {
	self := discovery.Announcement{Role: "orchestrator", ID: "promoted", Score: 148, Members: 1}
	orchestrator := func(id string, score float64, members int) discovery.Peer {
		return discovery.Peer{Announcement: discovery.Announcement{
			Role: "orchestrator", ID: id, PeerAddr: "https://" + id + ":7450", Score: score, Members: members,
		}}
	}
	tests := []struct {
		name       string
		replacedID string
		peers      []discovery.Peer
		untrusted  string
		want       []string
	}{
		{
			name:       "returned original with more members wins despite lower score",
			replacedID: "original",
			peers:      []discovery.Peer{orchestrator("original", 145.9, 3)},
			want:       []string{"original"},
		},
		{
			name:       "returned original with equal members wins",
			replacedID: "original",
			peers:      []discovery.Peer{orchestrator("original", 10, 1)},
			want:       []string{"original"},
		},
		{
			name:       "returned original with fewer members does not win",
			replacedID: "original",
			peers:      []discovery.Peer{orchestrator("original", 10, 0)},
		},
		{
			name:  "higher-ranked orchestrator wins",
			peers: []discovery.Peer{orchestrator("stronger", 200, 0)},
			want:  []string{"stronger"},
		},
		{
			name:  "equal score breaks ties by lower ID",
			peers: []discovery.Peer{orchestrator("aaa", 148, 0), orchestrator("zzz", 148, 0)},
			want:  []string{"aaa"},
		},
		{
			name:  "larger partition wins and candidates are ordered by members",
			peers: []discovery.Peer{orchestrator("bigger", 1, 2), orchestrator("biggest", 1, 5)},
			want:  []string{"biggest", "bigger"},
		},
		{
			name: "ignores nodes candidates self untrusted and addressless peers",
			peers: []discovery.Peer{
				{Announcement: discovery.Announcement{Role: "node", ID: "node", PeerAddr: "https://node:7451", Score: 500, Members: 9}},
				{Announcement: discovery.Announcement{Role: "candidate", ID: "candidate", PeerAddr: "https://c:7450", Score: 500, Members: 9}},
				{Announcement: discovery.Announcement{Role: "orchestrator", ID: "promoted", PeerAddr: "https://self:7450", Score: 500, Members: 9}},
				{Announcement: discovery.Announcement{Role: "orchestrator", ID: "noaddr", Score: 500, Members: 9}},
				orchestrator("untrusted", 500, 9),
			},
			untrusted: "untrusted",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := stepDownCandidates(self, tt.replacedID, tt.peers, func(id string) bool { return id != tt.untrusted })
			ids := []string{}
			for _, peer := range got {
				ids = append(ids, peer.ID)
			}
			want := tt.want
			if want == nil {
				want = []string{}
			}
			if !reflect.DeepEqual(ids, want) {
				t.Fatalf("stepDownCandidates() = %v, want %v", ids, want)
			}
		})
	}
}

func TestFirstHealthyChallengerSkipsYieldedOrUnreachable(t *testing.T) {
	peer := func(id string) discovery.Peer {
		return discovery.Peer{Announcement: discovery.Announcement{ID: id, PeerAddr: "https://" + id}}
	}
	tests := []struct {
		name    string
		healthy map[string]bool
		want    string
	}{
		{name: "first healthy candidate", healthy: map[string]bool{"https://a": true, "https://b": true}, want: "a"},
		{name: "yielded first candidate is skipped", healthy: map[string]bool{"https://b": true}, want: "b"},
		{name: "no healthy candidate", healthy: map[string]bool{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := firstHealthyChallenger(context.Background(), []discovery.Peer{peer("a"), peer("b")}, func(_ context.Context, address, _ string) error {
				if tt.healthy[address] {
					return nil
				}
				return errors.New("503 Service Unavailable")
			})
			if ok != (tt.want != "") || got.ID != tt.want {
				t.Fatalf("firstHealthyChallenger() = (%q, %v), want %q", got.ID, ok, tt.want)
			}
		})
	}
}

func TestFirstHealthyChallengerUsesVerifiedAlternateEndpoint(t *testing.T) {
	candidate := discovery.Peer{
		Announcement:  discovery.Announcement{ID: "leader", PeerAddr: "https://unreachable:7450"},
		PeerAddresses: []string{"https://unreachable:7450", "https://reachable:7450"},
	}
	var checked []string
	got, ok := firstHealthyChallenger(context.Background(), []discovery.Peer{candidate},
		func(_ context.Context, address, id string) error {
			if id != candidate.ID {
				t.Fatalf("probe identity = %q, want %q", id, candidate.ID)
			}
			checked = append(checked, address)
			if address == "https://reachable:7450" {
				return nil
			}
			return errors.New("unreachable")
		})
	if !ok || got.ID != candidate.ID || got.PeerAddr != "https://reachable:7450" ||
		!reflect.DeepEqual(checked, candidate.PeerAddresses) {
		t.Fatalf("challenger = %#v, ok=%t, checked=%v", got, ok, checked)
	}
}

func TestChallengerStatusRequiresTheAnnouncedTLSIdentity(t *testing.T) {
	open := func(id string) *peeridentity.Identity {
		t.Helper()
		identity, err := peeridentity.Open(filepath.Join(t.TempDir(), id+".json"), id)
		if err != nil {
			t.Fatal(err)
		}
		return identity
	}
	viewer, expected, other := open("viewer"), open("expected"), open("other")
	for _, peer := range []*peeridentity.Identity{expected, other} {
		if err := viewer.TrustPeer(peer.ID(), peer.CertificatePEM()); err != nil {
			t.Fatal(err)
		}
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	server.TLS = other.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()
	client := &http.Client{Transport: viewer.ClientTransport()}
	defer client.CloseIdleConnections()

	if err := probeStatusForIdentity(context.Background(), client, server.URL, other.ID()); err != nil {
		t.Fatalf("matching pinned identity rejected: %v", err)
	}
	if err := probeStatusForIdentity(context.Background(), client, server.URL, expected.ID()); err == nil {
		t.Fatal("a different pinned peer satisfied the announced challenger identity")
	}
}
