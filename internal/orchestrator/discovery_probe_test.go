package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

type roleSwitchDiscovery struct {
	peers []discovery.Peer
}

func (d *roleSwitchDiscovery) Snapshot() []discovery.Peer    { return d.peers }
func (d *roleSwitchDiscovery) WaitReady(time.Duration) error { return nil }

type roleSwitchTrust bool

func (t roleSwitchTrust) IsTrustedID(string) bool { return bool(t) }

type roleSwitchStatusProbe struct {
	status    cluster.NodeStatus
	addresses []string
	err       error
	errors    map[string]error
}

func (p *roleSwitchStatusProbe) discoveredNodeStatusForIDContext(_ context.Context, address, _ string) (cluster.NodeStatus, error) {
	p.addresses = append(p.addresses, address)
	if err := p.errors[address]; err != nil {
		return cluster.NodeStatus{}, err
	}
	return p.status, p.err
}

func TestRegisteredWorkerStaysHealthyAcrossDiscoveryRoleChanges(t *testing.T) {
	registry := cluster.NewRegistry()
	worker := cluster.NodeStatus{ID: "worker", Address: "https://worker:7451"}
	registry.Upsert(worker)
	probe := &roleSwitchStatusProbe{status: worker}
	election := newElectionComponent(registry, probe, "leader", 1, false)
	listener := &roleSwitchDiscovery{}
	election.discovery = listener
	election.setIdentity(roleSwitchTrust(true))
	for _, role := range []string{"node", "candidate", "node", "orchestrator", "candidate", "node"} {
		listener.peers = []discovery.Peer{{Announcement: discovery.Announcement{
			ID: worker.ID, Role: role, PeerAddr: "https://worker:7450", OrchestratorID: "leader",
		}}}
		if role == "node" {
			listener.peers[0].PeerAddr = worker.Address
		}
		election.syncDiscoveredPeers(func() {})
		current, _ := registry.Get(worker.ID)
		if !current.Healthy {
			t.Fatalf("worker marked offline for role %s", role)
		}
		if got := probe.addresses[len(probe.addresses)-1]; got != worker.Address {
			t.Fatalf("probed coordinator endpoint for role %s: %s", role, got)
		}
	}
	if len(probe.addresses) != 6 {
		t.Fatalf("status probes=%v", probe.addresses)
	}
	listener.peers = nil
	election.syncDiscoveredPeers(func() {})
	current, _ := registry.Get(worker.ID)
	if current.Healthy {
		t.Fatal("expired worker remained healthy")
	}
}

func TestCoordinatorRoleWorkerProbePreservesTrustAndFailureChecks(t *testing.T) {
	for _, test := range []struct {
		name                string
		trusted, registered bool
		role, orchestrator  string
		probeErr            error
		wantProbes          int
	}{
		{"unreachable worker", true, true, "candidate", "", errors.New("connection refused"), 1},
		{"unregistered candidate", true, false, "candidate", "", nil, 0},
		{"untrusted candidate", false, true, "candidate", "", nil, 0},
		{"worker changed coordinator", true, true, "node", "other-leader", nil, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			registry := cluster.NewRegistry()
			worker := cluster.NodeStatus{ID: "worker", Address: "https://worker:7451"}
			if test.registered {
				registry.Upsert(worker)
			}
			probe := &roleSwitchStatusProbe{status: worker, err: test.probeErr}
			election := newElectionComponent(registry, probe, "leader", 1, false)
			election.discovery = &roleSwitchDiscovery{peers: []discovery.Peer{{Announcement: discovery.Announcement{
				ID: worker.ID, Role: test.role, PeerAddr: "https://worker:7450", OrchestratorID: test.orchestrator,
			}}}}
			election.setIdentity(roleSwitchTrust(test.trusted))
			election.discoveredNodes[worker.ID] = true
			election.syncDiscoveredPeers(func() {})
			current, _ := registry.Get(worker.ID)
			if current.Healthy || len(probe.addresses) != test.wantProbes {
				t.Fatalf("healthy=%v probes=%v", current.Healthy, probe.addresses)
			}
		})
	}
}

func TestDiscoveredWorkerFallsBackToAnotherAuthenticatedEndpoint(t *testing.T) {
	const unavailable = "https://unreachable:7451"
	const reachable = "https://reachable:7451"
	worker := cluster.NodeStatus{ID: "worker", Address: "https://wrong-default-route:7451"}
	registry := cluster.NewRegistry()
	probe := &roleSwitchStatusProbe{status: worker, errors: map[string]error{
		unavailable: errors.New("connection refused"),
	}}
	election := newElectionComponent(registry, probe, "leader", 1, false)
	election.discovery = &roleSwitchDiscovery{peers: []discovery.Peer{{
		Announcement:  discovery.Announcement{ID: worker.ID, Role: "node", PeerAddr: unavailable},
		PeerAddresses: []string{unavailable, reachable},
	}}}
	election.setIdentity(roleSwitchTrust(true))
	election.syncDiscoveredPeers(func() {})
	got, ok := registry.Get(worker.ID)
	if !ok || !got.Healthy || got.Address != reachable {
		t.Fatalf("reachable endpoint was not recorded: %#v", got)
	}
	if len(probe.addresses) != 2 || probe.addresses[0] != unavailable || probe.addresses[1] != reachable {
		t.Fatalf("status probes = %v", probe.addresses)
	}
}

func TestRegistrationKeepsRecentlyVerifiedWorkerEndpoint(t *testing.T) {
	const unavailable = "https://unreachable:7451"
	const reachable = "https://reachable:7451"
	const advertised = "https://wrong-default-route:7451"
	srv := newTestServer(t)
	election := srv.election
	election.setDiscoveryEnabled(false)
	election.setIdentity(roleSwitchTrust(true))
	listener := &roleSwitchDiscovery{peers: []discovery.Peer{{
		Announcement:  discovery.Announcement{ID: "worker", Role: "node", PeerAddr: unavailable},
		PeerAddresses: []string{unavailable, reachable},
	}}}
	election.discovery = listener
	election.statusProbe = &roleSwitchStatusProbe{
		status: cluster.NodeStatus{ID: "worker", Address: advertised},
		errors: map[string]error{unavailable: errors.New("connection refused")},
	}
	election.syncDiscoveredPeers(func() {})

	register := func() cluster.NodeStatus {
		t.Helper()
		body, err := json.Marshal(cluster.NodeStatus{ID: "worker", Address: advertised})
		if err != nil {
			t.Fatal(err)
		}
		response := serveNodeHandlerRequest(srv, http.MethodPost, "/api/nodes/register", string(body))
		if response.Code != http.StatusNoContent {
			t.Fatalf("registration returned %d: %s", response.Code, response.Body.String())
		}
		status, ok := srv.registry.Get("worker")
		if !ok {
			t.Fatal("worker is not registered")
		}
		return status
	}
	if status := register(); status.Address != reachable {
		t.Fatalf("registration replaced verified endpoint: %q", status.Address)
	}

	election.verifiedMu.Lock()
	election.verifiedEndpoints["worker"] = verifiedNodeEndpoint{
		address: reachable, at: time.Now().Add(-verifiedNodeEndpointTTL - time.Second),
	}
	election.verifiedMu.Unlock()
	if status := register(); status.Address != advertised {
		t.Fatalf("expired probe retained endpoint: %q", status.Address)
	}

	election.syncDiscoveredPeers(func() {})
	listener.peers = nil
	election.syncDiscoveredPeers(func() {})
	if status := register(); status.Address != advertised {
		t.Fatalf("absent peer retained endpoint: %q", status.Address)
	}
}

func TestDiscoveredStatusRequiresMatchingPinnedTLSAndPayloadIdentities(t *testing.T) {
	open := func(id string) *peeridentity.Identity {
		t.Helper()
		identity, err := peeridentity.Open(filepath.Join(t.TempDir(), id+".json"), id)
		if err != nil {
			t.Fatal(err)
		}
		return identity
	}
	orchestrator := open("status-orchestrator")
	worker := open("expected-worker")
	other := open("other-paired-worker")
	for _, peer := range []*peeridentity.Identity{worker, other} {
		if err := orchestrator.TrustPeer(peer.ID(), peer.CertificatePEM()); err != nil {
			t.Fatal(err)
		}
	}
	client := newNodeClient(nil, nil, nil)
	client.setTransport(orchestrator.ClientTransport)
	t.Cleanup(orchestrator.ClientTransport().CloseIdleConnections)

	for _, tt := range []struct {
		name        string
		identity    *peeridentity.Identity
		payloadID   string
		wantSuccess bool
	}{
		{name: "matching identity", identity: worker, payloadID: worker.ID(), wantSuccess: true},
		{name: "different pinned TLS identity", identity: other, payloadID: worker.ID()},
		{name: "different payload identity", identity: worker, payloadID: other.ID()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if err := json.NewEncoder(w).Encode(cluster.NodeStatus{ID: tt.payloadID}); err != nil {
					t.Error(err)
				}
			}))
			server.TLS = tt.identity.ServerTLSConfig()
			server.StartTLS()
			defer server.Close()
			status, err := client.discoveredNodeStatusForIDContext(context.Background(), server.URL, worker.ID())
			if (err == nil) != tt.wantSuccess {
				t.Fatalf("status=%#v error=%v, want success=%t", status, err, tt.wantSuccess)
			}
			if tt.wantSuccess && status.ID != worker.ID() {
				t.Fatalf("status identity = %q", status.ID)
			}
		})
	}
}

func TestShouldProbeDiscoveredNode(t *testing.T) {
	tests := []struct {
		name string
		peer discovery.Peer
		want bool
	}{
		{
			name: "current coordinator",
			peer: discovery.Peer{Announcement: discovery.Announcement{
				Role: "node", OrchestratorID: "leader-a",
			}},
			want: true,
		},
		{
			name: "legacy announcement without coordinator",
			peer: discovery.Peer{Announcement: discovery.Announcement{
				Role: "node",
			}},
			want: true,
		},
		{
			name: "different coordinator",
			peer: discovery.Peer{Announcement: discovery.Announcement{
				Role: "node", OrchestratorID: "leader-b",
			}},
			want: false,
		},
		{
			name: "not a node",
			peer: discovery.Peer{Announcement: discovery.Announcement{
				Role: "orchestrator", OrchestratorID: "leader-a",
			}},
			want: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := shouldProbeDiscoveredNode(test.peer, "leader-a"); got != test.want {
				t.Fatalf("shouldProbeDiscoveredNode() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestDiscoveredNodeStatus403ExplainsMutualTrust(t *testing.T) {
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "forbidden", http.StatusForbidden)
	}))
	defer peer.Close()

	client := newNodeClient(nil, nil, &http.Client{})
	_, err := client.discoveredNodeStatus(peer.URL)
	if err == nil || !strings.Contains(err.Error(), "verify mutual pairing") {
		t.Fatalf("403 status error = %v, want mutual-pairing guidance", err)
	}
}
