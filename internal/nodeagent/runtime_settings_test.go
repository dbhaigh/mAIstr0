package nodeagent

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/config"
)

func TestPairingVerificationDefaultAndSavedPolicy(t *testing.T) {
	for _, tt := range []struct {
		name string
		save bool
		want bool
	}{
		{name: "no saved policy"},
		{name: "explicitly disabled", save: true},
		{name: "explicitly enabled", save: true, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "runtime.json")
			if tt.save {
				if err := config.SaveRuntimeSettings(path, config.RuntimeSettings{RequirePairingVerification: &tt.want}); err != nil {
					t.Fatal(err)
				}
			}
			settings, err := config.LoadRuntimeSettings(path)
			if err != nil {
				t.Fatal(err)
			}
			agent := &Agent{orchestratorLink: &orchestratorLink{}}
			agent.SetRuntimeSettings(path, settings)
			if agent.PairingVerificationRequired() != tt.want || agent.orchestratorLink.pairingVerificationRequired() != tt.want {
				t.Fatalf("pairing verification differs from expected %v", tt.want)
			}
		})
	}
}

func TestClusterPairingPolicyPersistsAcrossRuntimeSettingsPatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runtime.json")
	allowPeerUpdates := true
	allowCentralUpdates := true
	agent := &Agent{orchestratorLink: &orchestratorLink{}}
	agent.SetRuntimeSettings(path, config.RuntimeSettings{
		AllowPeerUpdates: &allowPeerUpdates, AllowCentralUpdates: &allowCentralUpdates,
	})

	if err := agent.SetPairingVerificationRequired(true); err != nil {
		t.Fatal(err)
	}
	if !agent.PairingVerificationRequired() || !agent.orchestratorLink.pairingVerificationRequired() {
		t.Fatal("pairing policy was not applied to the node agent")
	}

	request := httptest.NewRequest(http.MethodPatch, "/api/runtime-settings",
		strings.NewReader(`{"role":"node","allow_peer_updates":true,"allow_central_updates":true}`))
	response := httptest.NewRecorder()
	agent.handleRuntimeSettings(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("runtime settings patch returned %d: %s", response.Code, response.Body.String())
	}
	saved, err := config.LoadRuntimeSettings(path)
	if err != nil {
		t.Fatal(err)
	}
	if saved.RequirePairingVerification == nil || !*saved.RequirePairingVerification ||
		saved.AllowPeerUpdates == nil || !*saved.AllowPeerUpdates ||
		saved.AllowCentralUpdates == nil || !*saved.AllowCentralUpdates {
		t.Fatalf("runtime settings patch lost persisted policy or unrelated setting: %+v", saved)
	}
}
