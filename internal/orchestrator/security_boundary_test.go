package orchestrator

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

// electionViewFake is a fixed discovery view for injecting peers.
type electionViewFake struct{ peers []discovery.Peer }

func (f electionViewFake) Snapshot() []discovery.Peer  { return f.peers }
func (electionViewFake) WaitReady(time.Duration) error { return nil }

func TestNodePINInvitationRequiresVerifiedNodeResponse(t *testing.T) {
	fixture := newTrustFixture(t)
	node := trustNode(t, "node-pin-invite")
	fingerprint, err := peeridentity.CertificateFingerprint(node.CertificatePEM())
	if err != nil {
		t.Fatal(err)
	}
	var verified atomic.Bool
	verified.Store(true)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/pairing/node-invitation" {
			t.Errorf("unexpected invitation path: %s", r.URL.Path)
		}
		var request struct {
			PIN     string `json:"pin"`
			NodePIN string `json:"node_pin"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		if request.NodePIN != "456789" || !fixture.identity.VerifyPairingPIN(request.PIN) {
			t.Error("invitation did not include both active PINs")
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]bool{"node_pin_verified": verified.Load()})
	}))
	server.TLS = node.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()
	fixture.srv.advertiseAddr = "https://127.0.0.1:7450"
	fixture.srv.election.SetDiscoveryView(electionViewFake{peers: []discovery.Peer{{
		Announcement: discovery.Announcement{ID: node.ID(), Role: "node", PeerAddr: server.URL},
	}}})
	if !fixture.identity.ConsumePairingPIN(fixture.pin) {
		t.Fatal("could not invalidate initial orchestrator PIN")
	}
	send := func() *httptest.ResponseRecorder {
		body, err := json.Marshal(map[string]string{"node_pin": "456789", "fingerprint": fingerprint})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/api/discovery/node-pin-invite/pairing/invite", bytes.NewReader(body))
		request.SetPathValue("id", node.ID())
		response := httptest.NewRecorder()
		fixture.srv.handlePairingInvite(response, request)
		return response
	}
	if response := send(); response.Code != http.StatusAccepted {
		t.Fatalf("node PIN invitation returned %d: %s", response.Code, response.Body.String())
	}
	verified.Store(false)
	if response := send(); response.Code != http.StatusBadGateway {
		t.Fatalf("unverified invitation returned %d: %s", response.Code, response.Body.String())
	}
}

func TestSameSubnetNodePINInvitationWithoutFingerprint(t *testing.T) {
	fixture := newTrustFixture(t)
	node := trustNode(t, "local-pin-invite")
	var received atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			NodePIN                string `json:"node_pin"`
			AllowLocalConfirmation bool   `json:"allow_local_confirmation"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		received.Add(1)
		if request.NodePIN != "456789" || !request.AllowLocalConfirmation {
			t.Error("invitation did not allow local node PIN confirmation")
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]bool{"node_pin_verified": true})
	}))
	server.TLS = node.ServerTLSConfig()
	server.StartTLS()
	defer server.Close()
	fixture.srv.advertiseAddr = "https://127.0.0.1:7450"
	fixture.srv.election.SetDiscoveryView(electionViewFake{peers: []discovery.Peer{{
		Announcement: discovery.Announcement{ID: node.ID(), Role: "node", PeerAddr: server.URL},
	}}})
	send := func(body string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/api/discovery/local-pin-invite/pairing/invite", strings.NewReader(body))
		request.SetPathValue("id", node.ID())
		response := httptest.NewRecorder()
		fixture.srv.handlePairingInvite(response, request)
		return response
	}
	if response := send(`{"node_pin":"456789"}`); response.Code != http.StatusAccepted {
		t.Fatalf("local PIN invitation returned %d: %s", response.Code, response.Body.String())
	}
	if response := send(`{"node_pin":"456789","fingerprint":"` + strings.Repeat("0", 64) + `"}`); response.Code != http.StatusBadGateway {
		t.Fatalf("incorrect node fingerprint returned %d", response.Code)
	}
	fixture.srv.SetPairingVerificationRequired(true)
	if response := send(`{"node_pin":"456789"}`); response.Code != http.StatusBadRequest {
		t.Fatalf("strict invitation without fingerprint returned %d", response.Code)
	}
	if received.Load() != 1 {
		t.Fatal("strict invitation reached the node without a fingerprint")
	}
}

func TestInvitationFingerprintSecurityContract(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "contracts", "fixtures", "security", "invitation-requires-fingerprint.json"))
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Request struct {
			Method string          `json:"method"`
			Path   string          `json:"path"`
			Body   json.RawMessage `json:"body"`
		} `json:"request"`
		Response struct {
			Status      int    `json:"status"`
			ContentType string `json:"content_type"`
			Body        string `json:"body"`
		} `json:"expected_response"`
	}
	if err := json.Unmarshal(data, &contract); err != nil {
		t.Fatal(err)
	}
	fixture := newTrustFixture(t)
	request := httptest.NewRequest(contract.Request.Method, contract.Request.Path, bytes.NewReader(contract.Request.Body))
	request.SetPathValue("id", "unpaired-node")
	response := httptest.NewRecorder()
	fixture.srv.handlePairingInvite(response, request)
	if response.Code != contract.Response.Status || response.Header().Get("Content-Type") != contract.Response.ContentType || response.Body.String() != contract.Response.Body {
		t.Fatalf("invitation security contract drift: %d %q %q", response.Code, response.Header().Get("Content-Type"), response.Body.String())
	}
	if !fixture.identity.VerifyPairingPIN(fixture.pin) || len(fixture.identity.TrustedIDs()) != 0 {
		t.Fatal("rejected invitation changed the PIN or trust")
	}
}

func TestEnrollmentRejectsCertificateSubstitutionWithoutConsumingPIN(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(map[bool]string{true: "no client certificate", false: "different key"}[missing], func(t *testing.T) {
			fixture := newTrustFixture(t)
			claimed, presenter := trustNode(t, "claim"), trustNode(t, "presenter")
			body, err := json.Marshal(pairingJoinRequest{ID: claimed.ID(), Role: "node", PIN: fixture.pin, CertificatePEM: claimed.CertificatePEM()})
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, "/api/pairing/join", bytes.NewReader(body))
			request.TLS = trustTLS(t, presenter)
			if missing {
				request.TLS = &tls.ConnectionState{}
			}
			rec := httptest.NewRecorder()
			fixture.srv.Mux().ServeHTTP(rec, request)
			if rec.Code != http.StatusForbidden || fixture.identity.IsTrustedID(claimed.ID()) || !fixture.identity.VerifyPairingPIN(fixture.pin) {
				t.Fatalf("invalid certificate enrollment changed trust/PIN: %d %s", rec.Code, rec.Body.String())
			}
			valid := trustJoin(t, fixture.srv.Mux(), pairingJoinRequest{ID: claimed.ID(), Role: "node", PIN: fixture.pin, CertificatePEM: claimed.CertificatePEM()})
			if valid.Code != http.StatusOK {
				t.Fatalf("authorized enrollment failed after rejection: %d %s", valid.Code, valid.Body.String())
			}
		})
	}
}

func TestRemotePairingStatusNeverExposesPIN(t *testing.T) {
	fixture := newTrustFixture(t)
	tests := []struct {
		name       string
		remoteAddr string
		secure     bool
		wantPIN    bool
	}{
		{name: "local HTTP dashboard", remoteAddr: "127.0.0.1:1234", wantPIN: true},
		{name: "local HTTPS dashboard", remoteAddr: "127.0.0.1:1234", secure: true, wantPIN: true},
		{name: "remote HTTP client", remoteAddr: "192.0.2.5:1234"},
		{name: "remote HTTPS client", remoteAddr: "192.0.2.5:1234", secure: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/api/pairing/status", nil)
			request.RemoteAddr = tt.remoteAddr
			if tt.secure {
				request.TLS = trustTLS(t, trustNode(t, "reader"))
			}
			rec := httptest.NewRecorder()
			fixture.srv.Mux().ServeHTTP(rec, request)
			hasPIN := strings.Contains(rec.Body.String(), fixture.pin)
			if rec.Code != http.StatusOK || hasPIN != tt.wantPIN {
				t.Fatalf("PIN visibility mismatch: %d %s", rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), `"fingerprint"`) {
				t.Fatal("operator cannot obtain the certificate fingerprint")
			}
		})
	}
}
