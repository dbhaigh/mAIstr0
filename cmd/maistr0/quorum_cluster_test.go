package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/consensus"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

func writeQuorumNodeConfig(t *testing.T, directory string, quorum bool) (string, config.NodeConfig) {
	t.Helper()
	cfg := config.DefaultNodeConfig()
	cfg.NodeID = "quorum-node"
	cfg.MemoryPath = filepath.Join(directory, "node.db")
	cfg.ProtectedIdentity = true
	cfg.QuorumEnabled = quorum
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "node.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path, cfg
}

func TestCreateClusterCommandRequiresConfirmationAndQuorumConfig(t *testing.T) {
	directory := t.TempDir()
	runtimePath := filepath.Join(directory, "runtime.json")
	disabledPath, _ := writeQuorumNodeConfig(t, directory, false)
	var out, errOut bytes.Buffer
	err := runCreateCluster([]string{"--runtime-config", runtimePath, "--node-config", disabledPath}, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "confirm-new-cluster") {
		t.Fatalf("unconfirmed creation returned %v", err)
	}
	err = runCreateCluster([]string{"--runtime-config", runtimePath, "--node-config", disabledPath, "--confirm-new-cluster"}, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "quorum_enabled") {
		t.Fatalf("creation without quorum_enabled returned %v", err)
	}
	if _, err := os.Stat(nodeagent.ConsensusDataDir("quorum-node", filepath.Join(directory, "node.db"))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected creation wrote consensus state: %v", err)
	}
}

func TestCreateClusterCommandCreatesOnceAndStartupRequiresBootstrap(t *testing.T) {
	directory := t.TempDir()
	runtimePath := filepath.Join(directory, "runtime.json")
	path, cfg := writeQuorumNodeConfig(t, directory, true)

	if err := checkQuorumStartup(cfg); !errors.Is(err, consensus.ErrClusterNotInitialized) {
		t.Fatalf("startup before creation returned %v", err)
	}
	var out, errOut bytes.Buffer
	args := []string{"--runtime-config", runtimePath, "--node-config", path, "--confirm-new-cluster"}
	if err := runCreateCluster(args, &out, &errOut); err != nil {
		t.Fatal(err)
	}
	state, err := consensus.InspectCluster(nodeagent.ConsensusDataDir(cfg.NodeID, cfg.MemoryPath), cfg.NodeID)
	if err != nil || !state.Bootstrap || !strings.Contains(out.String(), state.Identity.ClusterID) {
		t.Fatalf("created state = %+v, %v; output %q", state, err, out.String())
	}
	if err := runCreateCluster(args, &out, &errOut); !errors.Is(err, consensus.ErrClusterAlreadyInitialized) {
		t.Fatalf("second creation returned %v", err)
	}
	if err := checkQuorumStartup(cfg); err != nil {
		t.Fatalf("startup after creation returned %v", err)
	}

	cfg.QuorumEnabled = false
	if err := checkQuorumStartup(cfg); err != nil {
		t.Fatalf("disabled quorum mode returned %v", err)
	}
}

func TestJoinClusterCommandRecordsVerifiedEnrollment(t *testing.T) {
	directory := t.TempDir()
	runtimePath := filepath.Join(directory, "runtime.json")
	path, cfg := writeQuorumNodeConfig(t, directory, true)
	leader, err := peeridentity.Open(filepath.Join(directory, "leader.identity"), "cluster-leader")
	if err != nil {
		t.Fatal(err)
	}
	certificatePath := filepath.Join(directory, "leader.pem")
	if err := os.WriteFile(certificatePath, []byte(leader.CertificatePEM()), 0o600); err != nil {
		t.Fatal(err)
	}
	fingerprint, err := peeridentity.CertificateFingerprint(leader.CertificatePEM())
	if err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	args := []string{
		"--runtime-config", runtimePath,
		"--node-config", path,
		"--cluster-id", "existing-cluster",
		"--leader-id", "cluster-leader",
		"--leader-peer-address", "https://leader.example:7451",
		"--leader-raft-address", "192.0.2.10:7454",
		"--leader-certificate", certificatePath,
		"--leader-fingerprint", fingerprint,
		"--confirm-join",
	}
	if err := runJoinCluster(args, &out, &errOut); err != nil {
		t.Fatal(err)
	}
	state, err := consensus.InspectCluster(
		nodeagent.ConsensusDataDir(cfg.NodeID, cfg.MemoryPath), cfg.NodeID,
	)
	if err != nil {
		t.Fatal(err)
	}
	if state.Bootstrap || state.JoinIntent == nil ||
		state.JoinIntent.ClusterID != "existing-cluster" {
		t.Fatalf("join state = %+v", state)
	}
	if err := checkQuorumStartup(cfg); err != nil {
		t.Fatalf("joined node startup returned %v", err)
	}
}

func TestQuorumStartupRejectsNodeWithoutAdmission(t *testing.T) {
	directory := t.TempDir()
	cfg := config.DefaultNodeConfig()
	cfg.NodeID = "joined-node"
	cfg.QuorumEnabled = true
	cfg.ProtectedIdentity = true
	cfg.MemoryPath = filepath.Join(directory, "node.db")
	if _, err := consensus.LoadOrCreateIdentity(
		filepath.Join(nodeagent.ConsensusDataDir(cfg.NodeID, cfg.MemoryPath), "cluster-identity.json"),
		cfg.NodeID, "existing-cluster", false,
	); err != nil {
		t.Fatal(err)
	}
	if err := checkQuorumStartup(cfg); !errors.Is(err, errQuorumAdmissionPending) {
		t.Fatalf("joined node startup returned %v, want voter-admission refusal", err)
	}
}

func TestQuorumStartupAcceptsExplicitNonBootstrapJoinIntent(t *testing.T) {
	directory := t.TempDir()
	cfg := config.DefaultNodeConfig()
	cfg.NodeID = "joined-node"
	cfg.QuorumEnabled = true
	cfg.ProtectedIdentity = true
	cfg.MemoryPath = filepath.Join(directory, "node.db")
	_, err := consensus.JoinCluster(
		nodeagent.ConsensusDataDir(cfg.NodeID, cfg.MemoryPath),
		cfg.NodeID, "existing-cluster", "cluster-leader",
		"https://leader.example:7451", "192.0.2.10:7454",
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkQuorumStartup(cfg); err != nil {
		t.Fatalf("explicitly enrolled node startup returned %v", err)
	}
}

func TestOpenQuorumConsensusStartsPinnedBootstrapNode(t *testing.T) {
	directory := t.TempDir()
	cfg := config.DefaultNodeConfig()
	cfg.NodeID = "quorum-runtime"
	cfg.MemoryPath = filepath.Join(directory, "node.db")
	cfg.QuorumEnabled = true
	cfg.ProtectedIdentity = true
	cfg.AdvertiseAddr = "https://192.0.2.10:7451"
	dataDir := nodeagent.ConsensusDataDir(cfg.NodeID, cfg.MemoryPath)
	if _, err := consensus.CreateCluster(dataDir, cfg.NodeID); err != nil {
		t.Fatal(err)
	}
	state, err := consensus.InspectCluster(dataDir, cfg.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	identity, err := peeridentity.Open(filepath.Join(directory, "node.identity"), cfg.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	advertisedAddress := listener.Addr().String()
	node, err := openQuorumConsensus(cfg, cfg.NodeID, dataDir, state, identity, listener, advertisedAddress)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := node.Close(); err != nil {
			t.Errorf("close quorum node: %v", err)
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for !node.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !node.IsLeader() {
		t.Fatal("single bootstrap voter did not elect itself")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	membership, err := node.Configuration(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(membership.Servers) != 1 || string(membership.Servers[0].ID) != cfg.NodeID ||
		string(membership.Servers[0].Address) != advertisedAddress {
		t.Fatalf("bootstrap voter configuration = %+v", membership)
	}
}

func TestOpenQuorumConsensusResolvesExplicitJoinSeed(t *testing.T) {
	directory := t.TempDir()
	cfg := config.DefaultNodeConfig()
	cfg.NodeID = "quorum-joiner"
	cfg.MemoryPath = filepath.Join(directory, "node.db")
	dataDir := nodeagent.ConsensusDataDir(cfg.NodeID, cfg.MemoryPath)
	state, err := consensus.JoinCluster(
		dataDir, cfg.NodeID, "existing-cluster", "quorum-leader",
		"https://leader.example:7451", "192.0.2.10:7454",
	)
	if err != nil {
		t.Fatal(err)
	}
	identity, err := peeridentity.Open(filepath.Join(directory, "node.identity"), cfg.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	leaderIdentity, err := peeridentity.Open(filepath.Join(directory, "leader.identity"), "quorum-leader")
	if err != nil {
		t.Fatal(err)
	}
	if err := identity.TrustPeer(leaderIdentity.ID(), leaderIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	advertisedAddress := listener.Addr().String()
	node, err := openQuorumConsensus(cfg, cfg.NodeID, dataDir, state, identity, listener, advertisedAddress)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := node.Close(); err != nil {
			t.Errorf("close quorum joiner: %v", err)
		}
	}()
	if peerID, ok := node.PeerIDForAddress("192.0.2.10:7454"); !ok || peerID != leaderIdentity.ID() {
		t.Fatalf("seed address resolved to %q, %t; want %q", peerID, ok, leaderIdentity.ID())
	}
	if node.IsLeader() {
		t.Fatal("non-bootstrap joiner became leader without committed membership")
	}
}

func TestAdvertisedRaftAddressUsesNodeHostAndConsensusPort(t *testing.T) {
	address, err := advertisedRaftAddress("https://192.0.2.10:7451", ":7451", ":7454")
	if err != nil {
		t.Fatal(err)
	}
	if address != "192.0.2.10:7454" {
		t.Fatalf("advertised Raft address = %q", address)
	}
	if _, err := advertisedRaftAddress("https://192.0.2.10:7451", ":7451", ":0"); err == nil {
		t.Fatal("accepted an ephemeral advertised Raft port")
	}
}

func TestSubcommandsAreDispatchedBeforeRuntimeStartup(t *testing.T) {
	// Each command is given no flags, so it stops at its own argument check
	// without touching any state. A command that is not dispatched here falls
	// through to flag parsing and starts the runtime.
	for _, command := range []string{"sign-release", "sign-update-catalog", "migrate-identity", "create-cluster", "join-cluster"} {
		t.Run(command, func(t *testing.T) {
			var out, errOut bytes.Buffer
			handled, exitCode := runSubcommand([]string{command}, &out, &errOut)
			if !handled {
				t.Fatalf("%s was not dispatched as a subcommand", command)
			}
			if exitCode != 2 || !strings.Contains(errOut.String(), command+" failed: ") {
				t.Fatalf("%s without arguments: exit code %d, stderr %q", command, exitCode, errOut.String())
			}
		})
	}
	for _, args := range [][]string{nil, {"--role=node"}, {"controller"}} {
		if handled, exitCode := runSubcommand(args, io.Discard, io.Discard); handled || exitCode != 0 {
			t.Fatalf("runSubcommand(%q) = handled %t, exit code %d; want it left to main", args, handled, exitCode)
		}
	}
}
