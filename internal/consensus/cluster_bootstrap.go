package consensus

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	identityFileName        = "cluster-identity.json"
	raftStoreFileName       = "raft.db"
	bootstrapIntentFileName = "bootstrap-intent.json"
	joinIntentFileName      = "join-intent.json"
	bootstrapIntentVersion  = 1
)

var (
	// ErrClusterAlreadyInitialized reports that this node already belongs to,
	// or has already created, a cluster. Creation is deliberately one-time.
	ErrClusterAlreadyInitialized = errors.New("consensus: this node already has a cluster identity")
	// ErrClusterNotInitialized reports that this node has neither created nor
	// joined a cluster.
	ErrClusterNotInitialized = errors.New("consensus: this node has not created or joined a cluster")
)

type bootstrapIntent struct {
	FormatVersion int    `json:"format_version"`
	ClusterID     string `json:"cluster_id"`
	NodeID        string `json:"node_id"`
}

// ClusterState describes this node's durable consensus enrollment.
type ClusterState struct {
	Identity ClusterIdentity
	// Bootstrap is true only on the node where CreateCluster was run. Such a
	// node may initialize a single-voter configuration when no Raft state
	// exists; every other node must be added by the existing quorum.
	Bootstrap bool
	// JoinIntent is present only after an operator explicitly enrolls this
	// node as a non-bootstrap participant.
	JoinIntent *JoinIntent
	// RaftInitialized reports whether a Raft store has been created.
	RaftInitialized bool
}

// JoinIntent pins the seed peer used by an explicitly enrolled non-bootstrap
// node until voter admission is committed.
type JoinIntent struct {
	FormatVersion     int    `json:"format_version"`
	ClusterID         string `json:"cluster_id"`
	NodeID            string `json:"node_id"`
	LeaderID          string `json:"leader_id"`
	LeaderPeerAddress string `json:"leader_peer_address"`
	LeaderRaftAddress string `json:"leader_raft_address"`
	LeaderCertificate string `json:"leader_certificate,omitempty"`
}

// CreateCluster records an explicit, one-time decision to create a new cluster
// with this node as its first voter. The cluster ID is fixed by an exclusively
// created intent file before the identity is published, so an interrupted or
// concurrent creation on the same data directory converges on one cluster ID.
// It never modifies an existing cluster identity or Raft store.
func CreateCluster(dataDir, nodeID string) (ClusterIdentity, error) {
	if strings.TrimSpace(dataDir) == "" {
		return ClusterIdentity{}, errors.New("consensus: data directory is required")
	}
	if err := validateIdentifier("node ID", nodeID); err != nil {
		return ClusterIdentity{}, err
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return ClusterIdentity{}, fmt.Errorf("consensus: create data directory: %w", err)
	}
	identityPath := filepath.Join(dataDir, identityFileName)
	existing, err := readClusterIdentity(identityPath)
	if err == nil {
		return ClusterIdentity{}, fmt.Errorf("%w: cluster %q", ErrClusterAlreadyInitialized, existing.ClusterID)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return ClusterIdentity{}, err
	}
	if _, err := os.Stat(filepath.Join(dataDir, raftStoreFileName)); err == nil {
		return ClusterIdentity{}, fmt.Errorf("%w: Raft store exists without a cluster identity", ErrRaftRecoveryRequired)
	} else if !errors.Is(err, os.ErrNotExist) {
		return ClusterIdentity{}, fmt.Errorf("consensus: inspect Raft store: %w", err)
	}

	intent, err := readBootstrapIntent(dataDir)
	if errors.Is(err, os.ErrNotExist) {
		clusterID, idErr := newClusterID()
		if idErr != nil {
			return ClusterIdentity{}, idErr
		}
		raw, encodeErr := json.Marshal(bootstrapIntent{
			FormatVersion: bootstrapIntentVersion, ClusterID: clusterID, NodeID: nodeID,
		})
		if encodeErr != nil {
			return ClusterIdentity{}, fmt.Errorf("consensus: encode bootstrap intent: %w", encodeErr)
		}
		if _, err := writeNewClusterIdentity(filepath.Join(dataDir, bootstrapIntentFileName), raw); err != nil {
			return ClusterIdentity{}, fmt.Errorf("consensus: publish bootstrap intent: %w", err)
		}
		// Another creator may have published first; always use the durable intent.
		intent, err = readBootstrapIntent(dataDir)
	}
	if err != nil {
		return ClusterIdentity{}, err
	}
	if intent.NodeID != nodeID {
		return ClusterIdentity{}, fmt.Errorf("consensus: bootstrap intent belongs to node %q, not %q", intent.NodeID, nodeID)
	}
	return LoadOrCreateIdentity(identityPath, nodeID, intent.ClusterID, false)
}

// JoinCluster records an operator-approved, non-bootstrap enrollment and its
// seed peer. It does not add the node to the Raft voter configuration.
func JoinCluster(dataDir, nodeID, clusterID, leaderID, leaderPeerAddress, leaderRaftAddress string) (ClusterState, error) {
	return JoinClusterWithCertificate(
		dataDir, nodeID, clusterID, leaderID, leaderPeerAddress, leaderRaftAddress, "",
	)
}

// JoinClusterWithCertificate records a seed leader certificate so a new
// participant can authenticate Raft before receiving its pairing response.
func JoinClusterWithCertificate(
	dataDir, nodeID, clusterID, leaderID, leaderPeerAddress, leaderRaftAddress, leaderCertificate string,
) (ClusterState, error) {
	if strings.TrimSpace(dataDir) == "" {
		return ClusterState{}, errors.New("consensus: data directory is required")
	}
	for label, value := range map[string]string{
		"node ID": nodeID, "cluster ID": clusterID, "leader ID": leaderID,
	} {
		if err := validateIdentifier(label, value); err != nil {
			return ClusterState{}, err
		}
	}
	if nodeID == leaderID {
		return ClusterState{}, errors.New("consensus: joining node and seed leader must have different IDs")
	}
	peerURL, err := url.Parse(leaderPeerAddress)
	if err != nil || peerURL.Scheme != "https" || peerURL.Host == "" || peerURL.User != nil ||
		(peerURL.Path != "" && peerURL.Path != "/") || peerURL.RawQuery != "" || peerURL.Fragment != "" {
		return ClusterState{}, errors.New("consensus: seed peer address must be an HTTPS URL without user information")
	}
	host, port, err := net.SplitHostPort(leaderRaftAddress)
	if err != nil || host == "" {
		return ClusterState{}, errors.New("consensus: seed Raft address must contain a host and fixed port")
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return ClusterState{}, errors.New("consensus: seed Raft address must not use an unspecified host")
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return ClusterState{}, errors.New("consensus: seed Raft address must use a port between 1 and 65535")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return ClusterState{}, fmt.Errorf("consensus: create data directory: %w", err)
	}
	state, err := InspectCluster(dataDir, nodeID)
	if err == nil {
		if state.Bootstrap {
			return ClusterState{}, errors.New("consensus: a bootstrap node cannot be enrolled as a joining node")
		}
		if state.Identity.ClusterID != clusterID {
			return ClusterState{}, ErrClusterIdentityMismatch
		}
		if state.RaftInitialized && state.JoinIntent == nil {
			return ClusterState{}, fmt.Errorf("%w: existing Raft state has no join intent", ErrRaftRecoveryRequired)
		}
		if state.JoinIntent != nil {
			if *state.JoinIntent != (JoinIntent{
				FormatVersion: 1, ClusterID: clusterID, NodeID: nodeID, LeaderID: leaderID,
				LeaderPeerAddress: "https://" + peerURL.Host, LeaderRaftAddress: leaderRaftAddress,
				LeaderCertificate: leaderCertificate,
			}) {
				return ClusterState{}, errors.New("consensus: node already has a different join intent")
			}
			return state, nil
		}
	} else if !errors.Is(err, ErrClusterNotInitialized) {
		return ClusterState{}, err
	}

	identity, err := LoadOrCreateIdentity(filepath.Join(dataDir, identityFileName), nodeID, clusterID, false)
	if err != nil {
		return ClusterState{}, err
	}
	intent := JoinIntent{
		FormatVersion: 1, ClusterID: identity.ClusterID, NodeID: identity.NodeID, LeaderID: leaderID,
		LeaderPeerAddress: "https://" + peerURL.Host, LeaderRaftAddress: leaderRaftAddress,
		LeaderCertificate: leaderCertificate,
	}
	raw, err := json.Marshal(intent)
	if err != nil {
		return ClusterState{}, fmt.Errorf("consensus: encode join intent: %w", err)
	}
	path := filepath.Join(dataDir, joinIntentFileName)
	if _, err := writeNewClusterIdentity(path, raw); err != nil {
		return ClusterState{}, fmt.Errorf("consensus: publish join intent: %w", err)
	}
	state, err = InspectCluster(dataDir, nodeID)
	if err != nil {
		return ClusterState{}, err
	}
	if state.JoinIntent == nil || *state.JoinIntent != intent {
		return ClusterState{}, errors.New("consensus: a different join intent was published concurrently")
	}
	return state, nil
}

// InspectCluster returns this node's durable enrollment without modifying it.
// It returns ErrClusterNotInitialized when the node has neither created nor
// joined a cluster, and fails closed on inconsistent bootstrap metadata.
func InspectCluster(dataDir, nodeID string) (ClusterState, error) {
	if strings.TrimSpace(dataDir) == "" {
		return ClusterState{}, errors.New("consensus: data directory is required")
	}
	identity, err := readClusterIdentity(filepath.Join(dataDir, identityFileName))
	if errors.Is(err, os.ErrNotExist) {
		return ClusterState{}, ErrClusterNotInitialized
	}
	if err != nil {
		return ClusterState{}, err
	}
	if identity.NodeID != nodeID {
		return ClusterState{}, fmt.Errorf("consensus: identity file belongs to node %q, not %q", identity.NodeID, nodeID)
	}
	state := ClusterState{Identity: identity}
	intent, err := readBootstrapIntent(dataDir)
	switch {
	case err == nil:
		if intent.ClusterID != identity.ClusterID || intent.NodeID != identity.NodeID {
			return ClusterState{}, fmt.Errorf("%w: bootstrap intent does not match the cluster identity", ErrRaftRecoveryRequired)
		}
		state.Bootstrap = true
	case !errors.Is(err, os.ErrNotExist):
		return ClusterState{}, err
	}
	joinIntent, err := readJoinIntent(dataDir)
	switch {
	case err == nil:
		if joinIntent.ClusterID != identity.ClusterID || joinIntent.NodeID != identity.NodeID ||
			state.Bootstrap || joinIntent.LeaderID == identity.NodeID {
			return ClusterState{}, fmt.Errorf("%w: join intent does not match the cluster identity", ErrRaftRecoveryRequired)
		}
		state.JoinIntent = &joinIntent
	case !errors.Is(err, os.ErrNotExist):
		return ClusterState{}, err
	}
	if _, err := os.Stat(filepath.Join(dataDir, raftStoreFileName)); err == nil {
		state.RaftInitialized = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return ClusterState{}, fmt.Errorf("consensus: inspect Raft store: %w", err)
	}
	return state, nil
}

func readJoinIntent(dataDir string) (JoinIntent, error) {
	raw, err := os.ReadFile(filepath.Join(dataDir, joinIntentFileName))
	if err != nil {
		return JoinIntent{}, fmt.Errorf("consensus: read join intent: %w", err)
	}
	var intent JoinIntent
	if err := json.Unmarshal(raw, &intent); err != nil {
		return JoinIntent{}, fmt.Errorf("%w: decode join intent: %w", ErrRaftRecoveryRequired, err)
	}
	if intent.FormatVersion != 1 || validateIdentifier("cluster ID", intent.ClusterID) != nil ||
		validateIdentifier("node ID", intent.NodeID) != nil || validateIdentifier("leader ID", intent.LeaderID) != nil {
		return JoinIntent{}, fmt.Errorf("%w: invalid join intent", ErrRaftRecoveryRequired)
	}
	peerURL, err := url.Parse(intent.LeaderPeerAddress)
	if err != nil || peerURL.Scheme != "https" || peerURL.Host == "" || peerURL.User != nil ||
		(peerURL.Path != "" && peerURL.Path != "/") || peerURL.RawQuery != "" || peerURL.Fragment != "" {
		return JoinIntent{}, fmt.Errorf("%w: invalid join peer address", ErrRaftRecoveryRequired)
	}
	host, port, err := net.SplitHostPort(intent.LeaderRaftAddress)
	if err != nil || host == "" {
		return JoinIntent{}, fmt.Errorf("%w: invalid join Raft address", ErrRaftRecoveryRequired)
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return JoinIntent{}, fmt.Errorf("%w: invalid join Raft host", ErrRaftRecoveryRequired)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return JoinIntent{}, fmt.Errorf("%w: invalid join Raft port", ErrRaftRecoveryRequired)
	}
	return intent, nil
}

func readBootstrapIntent(dataDir string) (bootstrapIntent, error) {
	raw, err := os.ReadFile(filepath.Join(dataDir, bootstrapIntentFileName))
	if err != nil {
		return bootstrapIntent{}, fmt.Errorf("consensus: read bootstrap intent: %w", err)
	}
	var intent bootstrapIntent
	if err := json.Unmarshal(raw, &intent); err != nil {
		return bootstrapIntent{}, fmt.Errorf("%w: decode bootstrap intent: %w", ErrRaftRecoveryRequired, err)
	}
	if intent.FormatVersion != bootstrapIntentVersion {
		return bootstrapIntent{}, fmt.Errorf("%w: unsupported bootstrap intent version %d", ErrRaftRecoveryRequired, intent.FormatVersion)
	}
	if validateIdentifier("cluster ID", intent.ClusterID) != nil || validateIdentifier("node ID", intent.NodeID) != nil {
		return bootstrapIntent{}, fmt.Errorf("%w: invalid bootstrap intent", ErrRaftRecoveryRequired)
	}
	return intent, nil
}
