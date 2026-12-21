package election

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/discovery"
)

type roleSwitchDiscovery struct {
	peers []discovery.Peer
}

func (d *roleSwitchDiscovery) Snapshot() []discovery.Peer    { return d.peers }
func (d *roleSwitchDiscovery) WaitReady(time.Duration) error { return nil }

type roleSwitchTrust bool

func (t roleSwitchTrust) IsTrustedID(string) bool { return bool(t) }

type roleSwitchStatusProbe struct {
	onProbe   func()
	status    cluster.NodeStatus
	addresses []string
	err       error
	errors    map[string]error
}

func (p *roleSwitchStatusProbe) DiscoveredNodeStatusForID(_ context.Context, address, _ string) (cluster.NodeStatus, error) {
	if p.onProbe != nil {
		p.onProbe()
	}
	p.addresses = append(p.addresses, address)
	if err := p.errors[address]; err != nil {
		return cluster.NodeStatus{}, err
	}
	return p.status, p.err
}

func TestFailedProbeCannotExpireSameTickRegistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		registry := cluster.NewRegistry()
		worker := cluster.NodeStatus{ID: "worker", Address: "https://old:7451"}
		registry.Upsert(worker)
		probe := &roleSwitchStatusProbe{err: errors.New("old endpoint unavailable"), onProbe: func() {
			registry.Upsert(cluster.NodeStatus{ID: worker.ID, Address: "https://new:7451"})
		}}
		e := New(registry, probe, "leader", 1, false)
		e.discoveredNodes[worker.ID] = true
		e.discovery = &roleSwitchDiscovery{peers: []discovery.Peer{{Announcement: discovery.Announcement{
			ID: worker.ID, Role: "node", PeerAddr: worker.Address,
		}}}}
		e.SetIdentity(roleSwitchTrust(true))
		e.SyncDiscoveredPeers(func() {})
		if got, ok := registry.Get(worker.ID); !ok || !got.Healthy || got.Address != "https://new:7451" {
			t.Fatal("expired a newer worker registration after a failed probe")
		}
	})
}

func TestDelayedDiscoveryProbeCannotRestoreMembership(t *testing.T) {
	for _, change := range []string{"retire and reinstate", "revoke", "new registration"} {
		t.Run(change, func(t *testing.T) {
			registry := cluster.NewRegistry()
			worker := cluster.NodeStatus{ID: "worker", Address: "https://old:7451"}
			probe := &roleSwitchStatusProbe{status: worker}
			e := New(registry, probe, "leader", 1, false)
			e.discovery = &roleSwitchDiscovery{peers: []discovery.Peer{{Announcement: discovery.Announcement{
				ID: worker.ID, Role: "node", PeerAddr: worker.Address,
			}}}}
			e.SetIdentity(roleSwitchTrust(true))
			probe.onProbe = func() {
				switch change {
				case "retire and reinstate":
					e.SetRetired(true)
					e.SetRetired(false)
				case "revoke":
					e.SetIdentity(roleSwitchTrust(false))
				case "new registration":
					registry.Upsert(cluster.NodeStatus{ID: worker.ID, Address: "https://new:7451"})
				}
			}
			e.SyncDiscoveredPeers(func() {})
			got, ok := registry.Get(worker.ID)
			if len(probe.addresses) != 1 || ok != (change == "new registration") ||
				(ok && (got.Address != "https://new:7451" || !got.Healthy)) || e.VerifiedEndpoint(worker.ID) != "" {
				t.Fatalf("delayed probe applied: registered=%t address=%s verified=%s", ok, got.Address, e.VerifiedEndpoint(worker.ID))
			}
		})
	}
}

func TestRegisteredWorkerStaysHealthyAcrossDiscoveryRoleChanges(t *testing.T) {
	registry := cluster.NewRegistry()
	worker := cluster.NodeStatus{ID: "worker", Address: "https://worker:7451"}
	registry.Upsert(worker)
	probe := &roleSwitchStatusProbe{status: worker}
	election := New(registry, probe, "leader", 1, false)
	listener := &roleSwitchDiscovery{}
	election.discovery = listener
	election.SetIdentity(roleSwitchTrust(true))
	for _, role := range []string{"node", "candidate", "node", "orchestrator", "candidate", "node"} {
		listener.peers = []discovery.Peer{{Announcement: discovery.Announcement{
			ID: worker.ID, Role: role, PeerAddr: "https://worker:7450", OrchestratorID: "leader",
		}}}
		if role == "node" {
			listener.peers[0].PeerAddr = worker.Address
		}
		election.SyncDiscoveredPeers(func() {})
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
	election.SyncDiscoveredPeers(func() {})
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
			election := New(registry, probe, "leader", 1, false)
			election.discovery = &roleSwitchDiscovery{peers: []discovery.Peer{{Announcement: discovery.Announcement{
				ID: worker.ID, Role: test.role, PeerAddr: "https://worker:7450", OrchestratorID: test.orchestrator,
			}}}}
			election.SetIdentity(roleSwitchTrust(test.trusted))
			election.discoveredNodes[worker.ID] = true
			election.SyncDiscoveredPeers(func() {})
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
	election := New(registry, probe, "leader", 1, false)
	election.discovery = &roleSwitchDiscovery{peers: []discovery.Peer{{
		Announcement:  discovery.Announcement{ID: worker.ID, Role: "node", PeerAddr: unavailable},
		PeerAddresses: []string{unavailable, reachable},
	}}}
	election.SetIdentity(roleSwitchTrust(true))
	election.SyncDiscoveredPeers(func() {})
	got, ok := registry.Get(worker.ID)
	if !ok || !got.Healthy || got.Address != reachable {
		t.Fatalf("reachable endpoint was not recorded: %#v", got)
	}
	if len(probe.addresses) != 2 || probe.addresses[0] != unavailable || probe.addresses[1] != reachable {
		t.Fatalf("status probes = %v", probe.addresses)
	}
}

// TestVerifiedEndpointExpiresAfterTTL covers the expiry that registration
// relies on; the orchestrator's registration test covers the fresh and
// forgotten cases end to end.
func TestVerifiedEndpointExpiresAfterTTL(t *testing.T) {
	const reachable = "https://reachable:7451"
	election := New(cluster.NewRegistry(), nil, "leader", 1, false)
	election.recordVerifiedEndpoint("worker", reachable)
	if got := election.VerifiedEndpoint("worker"); got != reachable {
		t.Fatalf("fresh verified endpoint = %q, want %q", got, reachable)
	}

	election.verifiedMu.Lock()
	election.verifiedEndpoints["worker"] = verifiedNodeEndpoint{
		address: reachable, at: time.Now().Add(-verifiedNodeEndpointTTL - time.Second),
	}
	election.verifiedMu.Unlock()
	if got := election.VerifiedEndpoint("worker"); got != "" {
		t.Fatalf("expired probe retained endpoint: %q", got)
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
