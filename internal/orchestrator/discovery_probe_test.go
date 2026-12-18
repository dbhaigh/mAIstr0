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
	"github.com/maistr0/maistr0/internal/election"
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
	errors    map[string]error
}

func (p *roleSwitchStatusProbe) DiscoveredNodeStatusForID(_ context.Context, address, _ string) (cluster.NodeStatus, error) {
	p.addresses = append(p.addresses, address)
	if err := p.errors[address]; err != nil {
		return cluster.NodeStatus{}, err
	}
	return p.status, nil
}

func TestRegistrationKeepsRecentlyVerifiedWorkerEndpoint(t *testing.T) {
	const unavailable = "https://unreachable:7451"
	const reachable = "https://reachable:7451"
	const advertised = "https://wrong-default-route:7451"
	srv := newTestServer(t)
	// Replace the component so the status probe can be faked; discovery is
	// disabled so this instance stays elected. Expiry of a verified endpoint
	// is covered by election.TestVerifiedEndpointExpiresAfterTTL.
	elector := election.New(srv.registry, &roleSwitchStatusProbe{
		status: cluster.NodeStatus{ID: "worker", Address: advertised},
		errors: map[string]error{unavailable: errors.New("connection refused")},
	}, srv.SelfID(), 1, false)
	elector.SetIdentity(roleSwitchTrust(true))
	listener := &roleSwitchDiscovery{peers: []discovery.Peer{{
		Announcement:  discovery.Announcement{ID: "worker", Role: "node", PeerAddr: unavailable},
		PeerAddresses: []string{unavailable, reachable},
	}}}
	elector.SetDiscoveryView(listener)
	srv.election = elector
	elector.SyncDiscoveredPeers(func() {})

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

	elector.SyncDiscoveredPeers(func() {})
	listener.peers = nil
	elector.SyncDiscoveredPeers(func() {})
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
			status, err := client.DiscoveredNodeStatusForID(context.Background(), server.URL, worker.ID())
			if (err == nil) != tt.wantSuccess {
				t.Fatalf("status=%#v error=%v, want success=%t", status, err, tt.wantSuccess)
			}
			if tt.wantSuccess && status.ID != worker.ID() {
				t.Fatalf("status identity = %q", status.ID)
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
