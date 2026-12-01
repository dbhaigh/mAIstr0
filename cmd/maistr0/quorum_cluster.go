package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/consensus"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

func runCreateCluster(args []string, out, errOut io.Writer) error {
	flags := flag.NewFlagSet("create-cluster", flag.ContinueOnError)
	flags.SetOutput(errOut)
	runtimeConfigPath := flags.String("runtime-config", config.DefaultRuntimeSettingsPath(), "path to persistent runtime settings")
	nodeConfigPath := flags.String("node-config", "", "path to node JSON config file")
	memoryPath := flags.String("memory-path", "", "override the node memory database file (empty = per-user data dir)")
	confirm := flags.Bool("confirm-new-cluster", false, "confirm this is the only node creating the cluster and it must not join an existing one")
	if err := flags.Parse(args); err != nil {
		return err
	}

	if flags.NArg() != 0 {
		return errors.New("create-cluster accepts no positional arguments")
	}
	if !*confirm {
		return errors.New("confirm-new-cluster is required; run create-cluster on exactly one node and join every other node to that cluster")
	}
	explicit := make(map[string]bool)
	flags.Visit(func(parsed *flag.Flag) { explicit[parsed.Name] = true })
	runtimeSettings, err := config.LoadRuntimeSettings(*runtimeConfigPath)
	if err != nil {
		return fmt.Errorf("load runtime settings: %w", err)
	}
	if runtimeSettings.NodeConfigPath != nil && !explicit["node-config"] {
		*nodeConfigPath = *runtimeSettings.NodeConfigPath
	}
	if runtimeSettings.MemoryPath != nil && !explicit["memory-path"] {
		*memoryPath = *runtimeSettings.MemoryPath
	}
	cfg, err := config.LoadNodeConfig(*nodeConfigPath)
	if err != nil {
		return fmt.Errorf("load node config: %w", err)
	}
	if *memoryPath != "" {
		cfg.MemoryPath = *memoryPath
	}
	if cfg.NodeID == "" {
		cfg.NodeID = nodeagent.DefaultNodeID()
	}
	cfg.Normalize()
	if !cfg.QuorumEnabled {
		return errors.New("set quorum_enabled and protected_identity in the node config before creating a cluster")
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("node config: %w", err)
	}
	identity, err := consensus.CreateCluster(nodeagent.ConsensusDataDir(cfg.NodeID, cfg.MemoryPath), cfg.NodeID)
	if err != nil {
		return fmt.Errorf("create cluster: %w", err)
	}
	_, err = fmt.Fprintf(out, "Created cluster %q with node %q as its first voter.\n", identity.ClusterID, identity.NodeID)
	return err
}

func runJoinCluster(args []string, out, errOut io.Writer) error {
	flags := flag.NewFlagSet("join-cluster", flag.ContinueOnError)
	flags.SetOutput(errOut)
	runtimeConfigPath := flags.String("runtime-config", config.DefaultRuntimeSettingsPath(), "path to persistent runtime settings")
	nodeConfigPath := flags.String("node-config", "", "path to node JSON config file")
	memoryPath := flags.String("memory-path", "", "override the node memory database file (empty = per-user data dir)")
	clusterID := flags.String("cluster-id", "", "verified cluster ID supplied out of band")
	leaderID := flags.String("leader-id", "", "verified bootstrap node ID")
	leaderPeerAddress := flags.String("leader-peer-address", "", "verified HTTPS peer address")
	leaderRaftAddress := flags.String("leader-raft-address", "", "verified Raft address")
	leaderCertificatePath := flags.String("leader-certificate", "", "path to the independently verified leader certificate PEM")
	leaderFingerprint := flags.String("leader-fingerprint", "", "SHA-256 certificate fingerprint verified out of band")
	confirm := flags.Bool("confirm-join", false, "confirm the supplied cluster and leader identities were verified out of band")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("join-cluster accepts no positional arguments")
	}
	if !*confirm {
		return errors.New("confirm-join is required; verify all cluster and leader values out of band")
	}
	explicit := make(map[string]bool)
	flags.Visit(func(parsed *flag.Flag) { explicit[parsed.Name] = true })
	runtimeSettings, err := config.LoadRuntimeSettings(*runtimeConfigPath)
	if err != nil {
		return fmt.Errorf("load runtime settings: %w", err)
	}
	if runtimeSettings.NodeConfigPath != nil && !explicit["node-config"] {
		*nodeConfigPath = *runtimeSettings.NodeConfigPath
	}
	if runtimeSettings.MemoryPath != nil && !explicit["memory-path"] {
		*memoryPath = *runtimeSettings.MemoryPath
	}
	cfg, err := config.LoadNodeConfig(*nodeConfigPath)
	if err != nil {
		return fmt.Errorf("load node config: %w", err)
	}
	if *memoryPath != "" {
		cfg.MemoryPath = *memoryPath
	}
	if cfg.NodeID == "" {
		cfg.NodeID = nodeagent.DefaultNodeID()
	}
	cfg.Normalize()
	if !cfg.QuorumEnabled {
		return errors.New("set quorum_enabled and protected_identity in the node config before joining a cluster")
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("node config: %w", err)
	}
	if *leaderCertificatePath == "" {
		return errors.New("leader-certificate is required for pre-pairing Raft authentication")
	}
	certificate, err := os.ReadFile(*leaderCertificatePath)
	if err != nil {
		return fmt.Errorf("read leader certificate: %w", err)
	}
	fingerprint, err := peeridentity.CertificateFingerprint(string(certificate))
	if err != nil {
		return fmt.Errorf("validate leader certificate: %w", err)
	}
	if err := peeridentity.ValidateFingerprint(*leaderFingerprint); err != nil {
		return fmt.Errorf("leader-fingerprint: %w", err)
	}
	if !strings.EqualFold(fingerprint, *leaderFingerprint) {
		return errors.New("leader certificate fingerprint does not match the verified value")
	}
	state, err := consensus.JoinClusterWithCertificate(
		nodeagent.ConsensusDataDir(cfg.NodeID, cfg.MemoryPath),
		cfg.NodeID, *clusterID, *leaderID, *leaderPeerAddress, *leaderRaftAddress, string(certificate),
	)
	if err != nil {
		return fmt.Errorf("join cluster: %w", err)
	}
	_, err = fmt.Fprintf(
		out, "Joined cluster %q on node %q; start with --role=node to complete voter admission through %q.\n",
		state.Identity.ClusterID, state.Identity.NodeID, *leaderID,
	)
	return err
}

// runSubcommand runs the one-shot command named by the first argument. These
// commands must be dispatched before flag parsing and before any runtime
// component starts.
//
// Returns: whether args named a subcommand, and the process exit code.
func runSubcommand(args []string, stdout, stderr io.Writer) (bool, int) {
	if len(args) == 0 {
		return false, 0
	}
	var run func([]string, io.Writer, io.Writer) error
	switch args[0] {
	case "sign-release":
		run = runSignRelease
	case "sign-update-catalog":
		run = runSignUpdateCatalog
	case "migrate-identity":
		run = runMigrateIdentity
	case "create-cluster":
		run = runCreateCluster
	case "join-cluster":
		run = runJoinCluster
	default:
		return false, 0
	}
	if err := run(args[1:], stdout, stderr); err != nil {
		_, _ = fmt.Fprintf(stderr, "%s failed: %v\n", args[0], err)
		return true, 2
	}
	return true, 0
}
