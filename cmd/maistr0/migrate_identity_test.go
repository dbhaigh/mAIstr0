package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/orchestrator"
	"github.com/maistr0/maistr0/internal/peeridentity"
	"github.com/zalando/go-keyring"
)

func TestProtectedIdentityStartupAndMigration(t *testing.T) {
	const helper = "MAISTR0_TEST_PROTECTED_STARTUP"
	if os.Getenv(helper) != "1" {
		command := exec.Command(os.Args[0], "-test.run=^TestProtectedIdentityStartupAndMigration$")
		command.Env = append(os.Environ(), helper+"=1")
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("protected startup helper failed: %v\n%s", err, output)
		}
		return
	}
	keyring.MockInit()
	directory := t.TempDir()
	nodeCfg := config.DefaultNodeConfig()
	nodeCfg.NodeID = "stable-worker"
	nodeCfg.AdvertiseAddr = "https://127.0.0.1:7451"
	nodeCfg.MemoryPath = filepath.Join(directory, "node.db")
	nodeCfg.ProtectedIdentity = true
	path := nodeCfg.MemoryPath + ".identity"
	legacy, err := peeridentity.Open(path, nodeCfg.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := peeridentity.Open(filepath.Join(directory, "peer.identity"), "paired-peer")
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.TrustPeer(peer.ID(), peer.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"--identity-path", path, "--id", nodeCfg.NodeID}
	if err := runMigrateIdentity(args, &bytes.Buffer{}, &bytes.Buffer{}); err == nil {
		t.Fatal("migration succeeded without confirmation")
	}
	afterDenied, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, afterDenied) {
		t.Fatalf("unconfirmed migration changed identity: %v", err)
	}
	worker, err := nodeagent.New(nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.InitializeIdentity(); !errors.Is(err, peeridentity.ErrProtectedMigrationRequired) {
		t.Fatalf("protected startup without migration error = %v", err)
	}
	if err := worker.Close(); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := runMigrateIdentity(append(args, "--confirm-stopped"), &output, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), "PRIVATE KEY") {
		t.Fatal("migration output exposed private key material")
	}
	var firstCertificate string
	for restart := 0; restart < 2; restart++ {
		worker, err := nodeagent.New(nodeCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.InitializeIdentity(); err != nil {
			t.Fatal(err)
		}
		identity := worker.ClusterIdentity()
		if !identity.IsProtected() || !identity.IsTrustedID(peer.ID()) {
			t.Fatal("protected worker lost its migrated trust roster")
		}
		if restart == 0 {
			firstCertificate = identity.CertificatePEM()
			if firstCertificate == legacy.CertificatePEM() {
				t.Fatal("legacy ephemeral identity unexpectedly reused an unpersisted private key")
			}
		} else if identity.CertificatePEM() != firstCertificate {
			t.Fatal("protected worker changed certificate on restart")
		}
		if err := worker.Close(); err != nil {
			t.Fatal(err)
		}
	}

	orchCfg := config.DefaultOrchestratorConfig()
	orchCfg.Mode = config.OrchestratorModeMinimal
	orchCfg.OrchestratorID = "stable-leader"
	orchCfg.ProtectedIdentity = true
	orchCfg.MemoryPath = filepath.Join(directory, "orchestrator.db")
	firstCertificate = ""
	for restart := 0; restart < 2; restart++ {
		server, err := orchestrator.NewWithConfig(orchCfg)
		if err != nil {
			t.Fatal(err)
		}
		if server.SelfID() != orchCfg.OrchestratorID {
			t.Fatalf("orchestrator ID = %q, want %q", server.SelfID(), orchCfg.OrchestratorID)
		}
		if err := server.InitializeIdentity(); err != nil {
			t.Fatal(err)
		}
		certificate, err := server.IdentityCertificate()
		if err != nil {
			t.Fatal(err)
		}
		if restart == 0 {
			firstCertificate = certificate
		} else if certificate != firstCertificate {
			t.Fatal("protected orchestrator changed certificate on restart")
		}
		if err := server.Close(); err != nil {
			t.Fatal(err)
		}
	}
	server, err := orchestrator.NewWithConfig(orchCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.UseIdentity(legacy); err == nil {
		t.Fatal("protected orchestrator accepted an ephemeral promoted identity")
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}

	keyring.MockInitWithError(errors.New("credential store unavailable"))
	nodeCfg.MemoryPath = filepath.Join(directory, "unavailable.db")
	worker, err = nodeagent.New(nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.InitializeIdentity(); !errors.Is(err, peeridentity.ErrProtectedKeyUnavailable) {
		t.Fatalf("unavailable protected credential error = %v", err)
	}
	if err := worker.Close(); err != nil {
		t.Fatal(err)
	}
}
