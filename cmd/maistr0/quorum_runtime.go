package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/hashicorp/raft"
	"github.com/maistr0/maistr0/internal/config"
	"github.com/maistr0/maistr0/internal/consensus"
	"github.com/maistr0/maistr0/internal/discovery"
	"github.com/maistr0/maistr0/internal/nodeagent"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

var errQuorumAdmissionPending = errors.New("quorum voter admission is not available yet; only the explicitly bootstrapped first voter can start")

func checkQuorumStartup(cfg config.NodeConfig) error {
	if !cfg.QuorumEnabled {
		return nil
	}
	nodeID := cfg.NodeID
	if nodeID == "" {
		nodeID = nodeagent.DefaultNodeID()
	}
	state, err := consensus.InspectCluster(nodeagent.ConsensusDataDir(nodeID, cfg.MemoryPath), nodeID)
	if errors.Is(err, consensus.ErrClusterNotInitialized) {
		return fmt.Errorf("quorum_enabled is set but node %q has not created or joined a cluster; run `maistr0 create-cluster --confirm-new-cluster` on exactly one node: %w", nodeID, err)
	}
	if err != nil {
		return fmt.Errorf("inspect cluster membership: %w", err)
	}
	if !state.Bootstrap && state.JoinIntent == nil {
		return fmt.Errorf("%w (node %q, cluster %q)", errQuorumAdmissionPending, nodeID, state.Identity.ClusterID)
	}
	return nil
}

func startQuorumConsensus(cfg config.NodeConfig, agent *nodeagent.Agent) (*consensus.Node, error) {
	if !cfg.QuorumEnabled {
		return nil, nil
	}
	if agent == nil {
		return nil, errors.New("quorum consensus requires a node agent")
	}
	identity := agent.ClusterIdentity()
	if identity == nil || !identity.IsProtected() {
		return nil, errors.New("quorum consensus requires the initialized protected node identity")
	}
	nodeID := agent.ID()
	dataDir := nodeagent.ConsensusDataDir(nodeID, cfg.MemoryPath)
	state, err := consensus.InspectCluster(dataDir, nodeID)
	if err != nil {
		return nil, fmt.Errorf("inspect cluster before starting Raft: %w", err)
	}
	if !state.Bootstrap && state.JoinIntent == nil {
		return nil, fmt.Errorf("%w (node %q, cluster %q)", errQuorumAdmissionPending, nodeID, state.Identity.ClusterID)
	}
	if state.JoinIntent != nil && !identity.IsTrustedID(state.JoinIntent.LeaderID) {
		if state.JoinIntent.LeaderCertificate == "" {
			return nil, fmt.Errorf("quorum join seed %q has no verified leader certificate", state.JoinIntent.LeaderID)
		}
		if err := identity.TrustPeerDetails(
			state.JoinIntent.LeaderID,
			state.JoinIntent.LeaderCertificate,
			"orchestrator",
			state.JoinIntent.LeaderPeerAddress,
		); err != nil {
			return nil, fmt.Errorf("pin quorum join seed %q: %w", state.JoinIntent.LeaderID, err)
		}
	}
	advertisedAddress, err := advertisedRaftAddress(cfg.AdvertiseAddr, cfg.ListenAddr, cfg.RaftListenAddr)
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", cfg.RaftListenAddr)
	if err != nil {
		return nil, fmt.Errorf("listen for Raft on %s: %w", cfg.RaftListenAddr, err)
	}
	return openQuorumConsensus(cfg, nodeID, dataDir, state, identity, listener, advertisedAddress)
}

func openQuorumConsensus(
	cfg config.NodeConfig,
	nodeID, dataDir string,
	state consensus.ClusterState,
	identity *peeridentity.Identity,
	listener net.Listener,
	advertisedAddress string,
) (*consensus.Node, error) {
	if identity == nil || listener == nil {
		return nil, errors.New("quorum consensus requires a peer identity and listener")
	}
	var node *consensus.Node
	peerIDForAddress := func(address raft.ServerAddress) (string, bool) {
		if node == nil {
			return "", false
		}
		return node.PeerIDForAddress(address)
	}
	stream, err := consensus.NewTLSStreamLayer(consensus.TLSStreamConfig{
		Listener:         listener,
		AdvertiseAddress: advertisedAddress,
		ClusterID:        state.Identity.ClusterID,
		LocalID:          nodeID,
		ServerTLS:        identity.ServerTLSConfig(),
		ClientTLS: func(address raft.ServerAddress) (*tls.Config, error) {
			peerID, ok := peerIDForAddress(address)
			if !ok {
				return nil, fmt.Errorf("no committed voter identity for Raft address %q", address)
			}
			return identity.PinnedClientTLSConfig(peerID), nil
		},
		ResolvePeerID: peerIDForAddress,
		ValidatePeer: func(peerID string, certificate *x509.Certificate) error {
			if certificate == nil || certificate.Subject.CommonName != peerID || !identity.IsTrustedCertificate(certificate) {
				return fmt.Errorf("certificate for Raft peer %q is not currently pinned", peerID)
			}
			return nil
		},
	})
	if err != nil {
		_ = listener.Close()
		return nil, fmt.Errorf("configure authenticated Raft transport: %w", err)
	}

	transport := raft.NewNetworkTransport(stream, 3, 5*time.Second, io.Discard)
	node, err = consensus.Open(consensus.Config{
		ID:        nodeID,
		Address:   advertisedAddress,
		ClusterID: state.Identity.ClusterID,
		DataDir:   dataDir,
		Bootstrap: state.Bootstrap,
		Transport: transport,
	})
	if err != nil {
		_ = transport.Close()
		return nil, fmt.Errorf("open quorum consensus: %w", err)
	}
	if state.JoinIntent != nil {
		if err := node.SetPendingPeer(state.JoinIntent.LeaderID, state.JoinIntent.LeaderRaftAddress); err != nil {
			return nil, errors.Join(fmt.Errorf("configure quorum join seed: %w", err), node.Close())
		}
	}
	return node, nil
}

func advertisedRaftAddress(advertiseAddress, nodeListenAddr, raftListenAddr string) (string, error) {
	if advertiseAddress == "" {
		var err error
		advertiseAddress, err = discovery.DefaultAdvertisedAddress(nodeListenAddr)
		if err != nil {
			return "", fmt.Errorf("determine advertised Raft host: %w", err)
		}
	}
	parsed, err := url.Parse(advertiseAddress)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil ||
		(parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("invalid HTTPS advertised address for Raft: %q", advertiseAddress)
	}
	_, port, err := net.SplitHostPort(raftListenAddr)
	if err != nil {
		return "", fmt.Errorf("invalid Raft listen address %q: %w", raftListenAddr, err)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return "", fmt.Errorf("Raft listen address must use a fixed port between 1 and 65535")
	}
	return net.JoinHostPort(parsed.Hostname(), port), nil
}
