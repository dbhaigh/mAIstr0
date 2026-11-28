package nodeagent

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/maistr0/maistr0/internal/config"
)

func TestPromoteToOrchestratorKeepsNodeIdentity(t *testing.T) {
	agent := mustNewTestAgent(t, config.NodeConfig{
		NodeID:     "promoted-node",
		MemoryPath: filepath.Join(t.TempDir(), "node.db"),
	})
	if err := agent.InitializeIdentity(); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := agent.Close(); err != nil {
			t.Errorf("close agent: %v", err)
		}
	})

	const address = "https://192.0.2.15:7450"
	agent.BeginElection(address, ":7450")
	if err := agent.PromoteToOrchestrator(address); err != nil {
		t.Fatal(err)
	}
	if agent.getOrchestratorID() != agent.ID() || agent.getOrchestratorAddr() != address {
		t.Fatalf("promoted coordinator state = (%q, %q)", agent.getOrchestratorID(), agent.getOrchestratorAddr())
	}
	if agent.localOrchestratorIDValue() != agent.ID() {
		t.Fatalf("local coordinator ID = %q, want %q", agent.localOrchestratorIDValue(), agent.ID())
	}
	if !agent.identity.IsTrustedOrchestratorID(agent.ID()) {
		t.Fatal("promoted node identity was not trusted as the local orchestrator")
	}
	if got := agent.orchestratorLink.electionCandidateAddrValue(); got != "" {
		t.Fatalf("candidate announcement address = %q after promotion, want empty", got)
	}

	const winnerAddr = "https://192.0.2.20:7450"
	agent.DemoteFromOrchestrator("orchestrator-original", winnerAddr)
	if agent.localOrchestratorIDValue() != "" {
		t.Fatalf("local coordinator ID = %q after demotion, want empty", agent.localOrchestratorIDValue())
	}
	if agent.getOrchestratorID() != "orchestrator-original" || agent.getOrchestratorAddr() != winnerAddr {
		t.Fatalf("demoted coordinator state = (%q, %q)", agent.getOrchestratorID(), agent.getOrchestratorAddr())
	}
	if agent.isJoined() {
		t.Fatal("demoted node still reports a joined orchestrator before re-registering")
	}
}

func TestConditionalFailoverPromotionRejectsCancellationAndCoordinatorChanges(t *testing.T) {
	const oldID = "original"
	const oldAddress = "https://192.0.2.10:7450"
	const promotedAddress = "https://192.0.2.15:7450"
	for _, tt := range []struct {
		name        string
		currentID   string
		currentAddr string
		cancel      bool
		wantErr     error
	}{
		{name: "cancelled", currentID: oldID, currentAddr: oldAddress, cancel: true, wantErr: context.Canceled},
		{name: "different coordinator", currentID: "replacement", currentAddr: oldAddress, wantErr: errCoordinatorChanged},
		{name: "same coordinator new address", currentID: oldID, currentAddr: "https://192.0.2.11:7450", wantErr: errCoordinatorChanged},
	} {
		t.Run(tt.name, func(t *testing.T) {
			agent := mustNewTestAgent(t, config.NodeConfig{NodeID: "candidate"})
			if err := agent.InitializeIdentity(); err != nil {
				t.Fatal(err)
			}
			agent.setOrchestratorAddr(tt.currentAddr)
			agent.setOrchestratorID(tt.currentID)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			err := agent.PromoteToOrchestratorIfCurrent(ctx, promotedAddress, oldID, oldAddress)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("promotion error = %v, want %v", err, tt.wantErr)
			}
			id, address := agent.OrchestratorEndpoint()
			if id != tt.currentID || address != tt.currentAddr || agent.localOrchestratorIDValue() != "" {
				t.Fatalf("obsolete election changed coordinator to (%q, %q)", id, address)
			}
		})
	}
}

func TestCancelLocalPromotionPreservesNewCoordinatorSelection(t *testing.T) {
	const oldID = "original"
	const oldAddress = "https://192.0.2.10:7450"
	const promotedAddress = "https://192.0.2.15:7450"
	const newAddress = "https://192.0.2.20:7450"
	for _, replace := range []bool{false, true} {
		name := "restore original"
		if replace {
			name = "preserve replacement"
		}
		t.Run(name, func(t *testing.T) {
			agent := mustNewTestAgent(t, config.NodeConfig{NodeID: "candidate"})
			if err := agent.InitializeIdentity(); err != nil {
				t.Fatal(err)
			}
			agent.setOrchestratorAddr(oldAddress)
			agent.setOrchestratorID(oldID)
			if err := agent.PromoteToOrchestratorIfCurrent(context.Background(), promotedAddress, oldID, oldAddress); err != nil {
				t.Fatal(err)
			}
			agent.markJoined()
			wantID, wantAddress := oldID, oldAddress
			if replace {
				agent.setOrchestratorAddr(newAddress)
				agent.setOrchestratorID("replacement")
				wantID, wantAddress = "replacement", newAddress
			}
			agent.CancelLocalPromotion(promotedAddress, oldID, oldAddress)
			id, address := agent.OrchestratorEndpoint()
			if id != wantID || address != wantAddress || agent.localOrchestratorIDValue() != "" {
				t.Fatalf("cancelled promotion left coordinator (%q, %q)", id, address)
			}
			if agent.isJoined() {
				t.Fatal("cancelled promotion reports a joined coordinator")
			}
		})
	}
}
