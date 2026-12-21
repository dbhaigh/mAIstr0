package nodeagent

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

func TestDelayedCoordinatorRepliesAfterHandoff(t *testing.T) {
	for _, operation := range []string{"registration", "legacy policy", "events"} {
		t.Run(operation, func(t *testing.T) {
			f := newAuthorityFixture(t, "handoff-worker")
			link := f.agent.orchestratorLink
			if err := f.previous.TrustPeer(f.agent.ID(), f.agent.identity.CertificatePEM()); err != nil {
				t.Fatal(err)
			}
			var applied, called atomic.Bool
			link.applyPairingPolicy = func(bool) error { applied.Store(true); return nil }
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called.Store(true)
				f.agent.setOrchestratorID(f.current.ID())
				switch operation {
				case "registration":
					w.WriteHeader(http.StatusNoContent)
				case "legacy policy":
					writeJSON(w, http.StatusOK, map[string]bool{"require_pairing_verification": false})
				case "events":
					f.agent.setOrchestratorID(f.previous.ID())
					_, _ = w.Write([]byte("data: {\"nodes\":[{\"id\":\"obsolete\"}]}\n\n"))
				}
			}))
			server.TLS = f.previous.ServerTLSConfig()
			server.StartTLS()
			defer server.Close()
			f.agent.setOrchestratorAddr(server.URL)
			f.agent.setOrchestratorID(f.previous.ID())
			switch operation {
			case "registration":
				link.registerCandidateList(context.Background(), []orchestratorCandidate{{id: f.previous.ID(), address: server.URL, role: "orchestrator"}})
				if link.getOrchestratorID() != f.current.ID() {
					t.Error("stale registration displaced new coordinator")
				}
			case "legacy policy":
				if err := link.refreshPairingPolicy(context.Background(), f.previous.ID(), server.URL); err == nil || applied.Load() {
					t.Errorf("late pairing policy: applied=%t err=%v", applied.Load(), err)
				}
			case "events":
				if err := link.subscribeOnceContext(context.Background(), server.URL); err == nil || len(f.agent.Peers()) != 0 {
					t.Errorf("old stream survived A-B-A handoff: peers=%d err=%v", len(f.agent.Peers()), err)
				}
			}
			if !called.Load() {
				t.Fatal("coordinator was never contacted")
			}
		})
	}
}

func TestPairingPolicyPropagatesEjectionAndReauthorization(t *testing.T) {
	leader := pairingSecurityIdentity(t, "blocklist-leader")
	ejected := pairingSecurityIdentity(t, "blocklist-ejected")
	agent := pairingSecurityAgent(t, "blocklist-failover")
	if err := leader.TrustPeerDetails(agent.ID(), agent.identity.CertificatePEM(), "node", ""); err != nil {
		t.Fatal(err)
	}
	if err := agent.identity.TrustPeer(ejected.ID(), ejected.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := leader.EjectNode(ejected.ID()); err != nil {
		t.Fatal(err)
	}
	var legacy atomic.Bool
	server := httptest.NewUnstartedServer(leader.RequireTrustedPeer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if legacy.Load() {
			writeJSON(w, http.StatusOK, map[string]any{"require_pairing_verification": false})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"require_pairing_verification": false,
			"blocked_node_ids":             leader.BlockedNodeIDs(),
		})
	})))
	server.TLS = leader.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()
	if err := agent.identity.TrustPeerDetails(leader.ID(), leader.CertificatePEM(), "orchestrator", server.URL); err != nil {
		t.Fatal(err)
	}
	agent.setOrchestratorAddr(server.URL)
	agent.setOrchestratorID(leader.ID())
	refresh := func() error {
		return agent.orchestratorLink.refreshPairingPolicy(context.Background(), leader.ID(), server.URL)
	}
	if err := refresh(); err != nil {
		t.Fatal(err)
	}
	if agent.identity.IsTrustedID(ejected.ID()) {
		t.Fatal("propagated ejection did not revoke the existing peer")
	}
	if err := agent.identity.TrustPeerForPairing(ejected.ID(), ejected.CertificatePEM(), "node", "", false); !errors.Is(err, peeridentity.ErrPeerBlocked) {
		t.Fatalf("PIN-less pairing on the prospective coordinator: %v", err)
	}
	legacy.Store(true)
	if err := refresh(); err != nil {
		t.Fatal(err)
	}
	if len(agent.identity.BlockedNodeIDs()) != 1 {
		t.Fatal("legacy policy response cleared the blocklist")
	}
	legacy.Store(false)
	if err := leader.TrustPeerForPairing(ejected.ID(), ejected.CertificatePEM(), "node", "", true); err != nil {
		t.Fatal(err)
	}
	if err := refresh(); err != nil {
		t.Fatal(err)
	}
	if len(agent.identity.BlockedNodeIDs()) != 0 {
		t.Fatal("reauthorization was not propagated")
	}
}

func TestPairingPolicyRejectsBlocklistFromAnotherTrustedPeer(t *testing.T) {
	leader := pairingSecurityIdentity(t, "expected-policy-leader")
	impostor := pairingSecurityIdentity(t, "other-policy-peer")
	agent := pairingSecurityAgent(t, "policy-failover")
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"require_pairing_verification": false,
			"blocked_node_ids":             []string{"victim"},
		})
	}))
	server.TLS = impostor.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()
	if err := agent.identity.TrustPeerDetails(leader.ID(), leader.CertificatePEM(), "orchestrator", server.URL); err != nil {
		t.Fatal(err)
	}
	if err := agent.identity.TrustPeer(impostor.ID(), impostor.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	agent.setOrchestratorAddr(server.URL)
	agent.setOrchestratorID(leader.ID())
	if err := agent.orchestratorLink.refreshPairingPolicy(context.Background(), leader.ID(), server.URL); err == nil {
		t.Fatal("accepted blocklist from the wrong trusted TLS peer")
	}
	if len(agent.identity.BlockedNodeIDs()) != 0 {
		t.Fatal("wrong peer changed the blocklist")
	}
}

func TestConfiguredSeedPairsAndRegistersItsActualIdentity(t *testing.T) {
	for _, tt := range []struct {
		name        string
		strict      bool
		fingerprint string
		status      int
		wantPaired  bool
		wantJoined  bool
	}{
		{name: "same subnet", status: http.StatusNoContent, wantPaired: true, wantJoined: true},
		{name: "strict verified", strict: true, fingerprint: "valid", status: http.StatusNoContent, wantPaired: true, wantJoined: true},
		{name: "strict without fingerprint", strict: true, status: http.StatusNoContent},
		{name: "strict wrong fingerprint", strict: true, fingerprint: "wrong", status: http.StatusNoContent},
		{name: "registration conflict", status: http.StatusConflict, wantPaired: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			leader := pairingSecurityIdentity(t, "promoted-leader-not-derived-from-host")
			var pairs, registrations atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/pairing/join":
					pairs.Add(1)
					var request nodePairingRequest
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
						http.Error(w, "invalid request", http.StatusBadRequest)
						return
					}
					if tt.strict && request.PIN != "123456" {
						http.Error(w, "pairing rejected", http.StatusUnauthorized)
						return
					}
					if err := leader.TrustPeer(request.ID, request.CertificatePEM); err != nil {
						t.Error(err)
						http.Error(w, "invalid certificate", http.StatusBadRequest)
						return
					}
					writeJSON(w, http.StatusOK, nodePairingResponse{
						ID: leader.ID(), Role: "orchestrator", CertificatePEM: leader.CertificatePEM(),
					})
				case "/api/nodes/register":
					leader.RequireTrustedPeer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						registrations.Add(1)
						w.WriteHeader(tt.status)
					})).ServeHTTP(w, r)
				default:
					http.NotFound(w, r)
				}
			}))
			server.TLS = leader.ServerTLSConfig()
			server.StartTLS()
			defer server.Close()

			cfg := config.NodeConfig{NodeID: "seed-worker", OrchestratorAddr: server.URL}
			if tt.strict {
				cfg.PairingPIN = "123456"
			}
			switch tt.fingerprint {
			case "valid":
				cfg.OrchestratorFingerprint = securityFingerprint(t, leader)
			case "wrong":
				cfg.OrchestratorFingerprint = strings.Repeat("0", 64)
			}
			agent := mustNewTestAgent(t, cfg)
			if err := agent.InitializeIdentity(); err != nil {
				t.Fatal(err)
			}
			if tt.strict {
				required := true
				agent.SetRuntimeSettings("", config.RuntimeSettings{RequirePairingVerification: &required})
			}
			candidates := agent.orchestratorCandidates()
			if len(candidates) != 1 || candidates[0].id != "" {
				t.Fatalf("unpaired seed was assigned a fabricated identity: %#v", candidates)
			}
			agent.orchestratorLink.registerCandidates(context.Background())
			if got := agent.identity.IsTrustedOrchestratorID(leader.ID()); got != tt.wantPaired {
				t.Fatalf("paired = %t, want %t", got, tt.wantPaired)
			}
			if got := agent.isJoined(); got != tt.wantJoined {
				t.Fatalf("joined = %t, want %t", got, tt.wantJoined)
			}
			if tt.wantPaired && (pairs.Load() != 1 || registrations.Load() != 1 || agent.getOrchestratorID() != leader.ID()) {
				t.Fatalf("seed did not use its authenticated identity: pairs=%d registrations=%d id=%q",
					pairs.Load(), registrations.Load(), agent.getOrchestratorID())
			}
			if !tt.wantPaired && (pairs.Load() != 0 || registrations.Load() != 0) {
				t.Fatalf("unverified strict pairing reached the server: pairs=%d registrations=%d", pairs.Load(), registrations.Load())
			}
		})
	}
}

func TestConfiguredSeedRejectsDifferentAlreadyPairedIdentity(t *testing.T) {
	expected := pairingSecurityIdentity(t, "expected-leader")
	other := pairingSecurityIdentity(t, "different-paired-peer")
	var requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	server.TLS = other.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()

	agent := mustNewTestAgent(t, config.NodeConfig{NodeID: "identity-check-worker", OrchestratorAddr: server.URL})
	if err := agent.InitializeIdentity(); err != nil {
		t.Fatal(err)
	}
	if err := agent.identity.TrustPeerDetails(expected.ID(), expected.CertificatePEM(), "orchestrator", server.URL); err != nil {
		t.Fatal(err)
	}
	if err := agent.identity.TrustPeer(other.ID(), other.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	agent.orchestratorLink.registerCandidates(context.Background())
	if agent.isJoined() || requests.Load() != 0 {
		t.Fatalf("registration was sent to the wrong paired identity: joined=%t requests=%d", agent.isJoined(), requests.Load())
	}
}

func TestConfiguredSeedDoesNotAutoPairUnknownIdentityOverExistingTrust(t *testing.T) {
	existing := pairingSecurityIdentity(t, "existing-leader")
	other := pairingSecurityIdentity(t, "unpaired-leader")
	var requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	server.TLS = other.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()

	agent := mustNewTestAgent(t, config.NodeConfig{NodeID: "existing-trust-worker", OrchestratorAddr: server.URL})
	if err := agent.InitializeIdentity(); err != nil {
		t.Fatal(err)
	}
	if err := agent.identity.TrustPeerDetails(existing.ID(), existing.CertificatePEM(), "orchestrator", "https://previous.invalid:7450"); err != nil {
		t.Fatal(err)
	}
	agent.orchestratorLink.registerCandidates(context.Background())
	if agent.isJoined() || agent.identity.IsTrustedID(other.ID()) || requests.Load() != 0 {
		t.Fatalf("unverified seed replaced existing trust: joined=%t trusted=%t requests=%d",
			agent.isJoined(), agent.identity.IsTrustedID(other.ID()), requests.Load())
	}
}

func TestDiscoveredCoordinatorDoesNotAutoPairOverExistingTrust(t *testing.T) {
	existing := pairingSecurityIdentity(t, "existing-discovered-leader")
	other := pairingSecurityIdentity(t, "unpaired-discovered-leader")
	var requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	server.TLS = other.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()

	agent := mustNewTestAgent(t, config.NodeConfig{NodeID: "existing-discovered-trust-worker"})
	if err := agent.InitializeIdentity(); err != nil {
		t.Fatal(err)
	}
	if err := agent.identity.TrustPeerDetails(existing.ID(), existing.CertificatePEM(), "orchestrator", "https://previous.invalid:7450"); err != nil {
		t.Fatal(err)
	}
	agent.orchestratorLink.registerCandidateList(context.Background(), []orchestratorCandidate{{
		id: other.ID(), address: server.URL, role: "orchestrator",
	}})
	if agent.isJoined() || agent.identity.IsTrustedID(other.ID()) || requests.Load() != 0 {
		t.Fatalf("unverified discovery replaced existing trust: joined=%t trusted=%t requests=%d",
			agent.isJoined(), agent.identity.IsTrustedID(other.ID()), requests.Load())
	}
}

func TestDiscoveredCoordinatorFallsBackToAnotherPinnedEndpoint(t *testing.T) {
	const unavailable = "https://127.0.0.1:0"
	const workerAddress = "https://192.0.2.10:7451"
	leader := pairingSecurityIdentity(t, "multi-endpoint-leader")
	var registrations atomic.Int32
	server := httptest.NewUnstartedServer(leader.RequireTrustedPeer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var status cluster.NodeStatus
		if r.URL.Path != "/api/nodes/register" || json.NewDecoder(r.Body).Decode(&status) != nil {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		if status.Address != workerAddress {
			t.Errorf("registered address = %q, want explicit override %q", status.Address, workerAddress)
		}
		registrations.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})))
	server.TLS = leader.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()

	agent := mustNewTestAgent(t, config.NodeConfig{
		NodeID: "multi-endpoint-worker", OrchestratorAddr: unavailable, AdvertiseAddr: workerAddress,
	})
	if err := agent.InitializeIdentity(); err != nil {
		t.Fatal(err)
	}
	if err := agent.identity.TrustPeerDetails(leader.ID(), leader.CertificatePEM(), "orchestrator", unavailable); err != nil {
		t.Fatal(err)
	}
	if err := leader.TrustPeer(agent.ID(), agent.identity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	agent.setOrchestratorID(leader.ID())

	byIdentityAndAddress := make(map[candidateKey]orchestratorCandidate)
	addDiscoveredOrchestrators(byIdentityAndAddress, []discovery.Peer{{
		Announcement:  discovery.Announcement{ID: leader.ID(), Role: "orchestrator", PeerAddr: unavailable, Score: 1},
		PeerAddresses: []string{unavailable, server.URL},
	}}, leader.ID(), unavailable)
	candidates := make([]orchestratorCandidate, 0, len(byIdentityAndAddress))
	for _, candidate := range byIdentityAndAddress {
		candidates = append(candidates, candidate)
	}
	sortOrchestratorCandidates(candidates)
	if len(candidates) != 2 || candidates[0].address != unavailable || candidates[1].address != server.URL {
		t.Fatalf("candidate endpoints not ordered for fallback: %#v", candidates)
	}
	agent.orchestratorLink.registerCandidateList(context.Background(), candidates)
	if !agent.isJoined() || agent.getOrchestratorID() != leader.ID() ||
		agent.getOrchestratorAddr() != server.URL || registrations.Load() != 1 {
		t.Fatalf("alternate endpoint did not register: joined=%t id=%q address=%q registrations=%d",
			agent.isJoined(), agent.getOrchestratorID(), agent.getOrchestratorAddr(), registrations.Load())
	}
}

func TestRegistrationAdvertisedAddressUsesCoordinatorRoute(t *testing.T) {
	for _, tt := range []struct {
		name, listen, address, local, want string
	}{
		{"wildcard selects coordinator interface", ":7451", "https://10.0.0.1:7451", "192.168.1.25", "https://192.168.1.25:7451"},
		{"fixed listener stays fixed", "10.0.0.1:7451", "https://10.0.0.1:7451", "192.168.1.25", "https://10.0.0.1:7451"},
		{"local coordinator retains LAN address", ":7451", "https://10.0.0.1:7451", "127.0.0.1", "https://10.0.0.1:7451"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := config.NodeConfig{ListenAddr: tt.listen, AdvertiseAddr: tt.address}
			if got := registrationAdvertisedAddress(cfg, net.ParseIP(tt.local)); got != tt.want {
				t.Fatalf("registration address = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestConfiguredSeedReconnectsToPinnedCoordinatorAtNewAddress(t *testing.T) {
	leader := pairingSecurityIdentity(t, "pinned-leader")
	var pairs, registrations atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			// A restarted node can still identify a pinned coordinator even if
			// its own rotated certificate has not been re-admitted yet.
			w.WriteHeader(http.StatusForbidden)
		case "/api/nodes/register":
			leader.RequireTrustedPeer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				registrations.Add(1)
				w.WriteHeader(http.StatusNoContent)
			})).ServeHTTP(w, r)
		case "/api/pairing/join":
			pairs.Add(1)
			http.Error(w, "unexpected pairing", http.StatusForbidden)
		default:
			http.NotFound(w, r)
		}
	}))
	server.TLS = leader.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()

	agent := mustNewTestAgent(t, config.NodeConfig{
		NodeID: "address-churn-worker", OrchestratorAddr: server.URL,
		OrchestratorFingerprint: strings.Repeat("0", 64),
	})
	if err := agent.InitializeIdentity(); err != nil {
		t.Fatal(err)
	}
	required := true
	agent.SetRuntimeSettings("", config.RuntimeSettings{RequirePairingVerification: &required})
	if err := agent.identity.TrustPeerDetails(leader.ID(), leader.CertificatePEM(), "orchestrator", "https://old-address.invalid:7450"); err != nil {
		t.Fatal(err)
	}
	if err := leader.TrustPeer(agent.ID(), agent.identity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	agent.orchestratorLink.registerCandidates(context.Background())
	if !agent.isJoined() || agent.getOrchestratorID() != leader.ID() || registrations.Load() != 1 || pairs.Load() != 0 {
		t.Fatalf("pinned seed did not reconnect: joined=%t id=%q registrations=%d pairings=%d",
			agent.isJoined(), agent.getOrchestratorID(), registrations.Load(), pairs.Load())
	}
	if id, err := agent.identity.TrustedOrchestratorAt(server.URL); err != nil || id != leader.ID() {
		t.Fatalf("reconnected address not persisted: id=%q err=%v", id, err)
	}
}

func TestConfiguredSeedRejectsAmbiguousSavedAddress(t *testing.T) {
	agent := pairingSecurityAgent(t, "ambiguous-seed-worker")
	const address = "https://127.0.0.1:7450"
	for _, id := range []string{"leader-a", "leader-b"} {
		leader := pairingSecurityIdentity(t, id)
		if err := agent.identity.TrustPeerDetails(id, leader.CertificatePEM(), "orchestrator", address); err != nil {
			t.Fatal(err)
		}
	}
	agent.setOrchestratorAddr(address)
	if candidates := agent.orchestratorCandidates(); len(candidates) != 0 {
		t.Fatalf("ambiguous address selected a coordinator: %#v", candidates)
	}
}

func TestChangingCoordinatorAddressClearsJoinedIdentity(t *testing.T) {
	link := &orchestratorLink{}
	link.setOrchestratorAddr("https://old.example:7450")
	link.setOrchestratorID("old-leader")
	link.markJoined()
	link.setOrchestratorAddr("https://new.example:7450")
	if link.isJoined() || link.getOrchestratorID() != "" {
		t.Fatal("changing the address retained the old coordinator identity or joined state")
	}
}

func TestOrchestratorEventStreamIgnoresHeartbeatAndParsesCRLFFrames(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: heartbeat\r\ndata: ping\r\n\r\ndata: {\"nodes\":[{\"id\":\"next-node\"}]}\r\n\r\n"))
	}))
	defer server.Close()

	state := &agentState{peers: []cluster.NodeStatus{{ID: "existing-node"}}}
	link := &orchestratorLink{
		streamClient: server.Client(),
		state:        state,
	}
	link.setOrchestratorAddr(server.URL)

	if err := link.subscribeOnceContext(context.Background(), server.URL); err != nil {
		t.Fatalf("subscribeOnceContext() error = %v", err)
	}
	if got := state.peersSnapshot(); len(got) != 1 || got[0].ID != "next-node" {
		t.Fatalf("peer snapshot after heartbeat = %#v, want next-node", got)
	}
}

func TestPeersSnapshotForSerializationSurvivesReplacement(t *testing.T) {
	state := &agentState{}
	state.replacePeers([]cluster.NodeStatus{{ID: "previous-node"}})
	snapshot := state.peersSnapshotForSerialization()

	state.replacePeers([]cluster.NodeStatus{{ID: "current-node"}})
	if len(snapshot) != 1 || snapshot[0].ID != "previous-node" {
		t.Fatalf("read-only peer snapshot changed after replacement: %#v", snapshot)
	}
}
