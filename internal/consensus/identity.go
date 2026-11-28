package consensus

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

var (
	ErrClusterIdentityRequired = errors.New("consensus: a cluster identity is required to join")
	ErrClusterIdentityMismatch = errors.New("consensus: persisted cluster identity does not match")
)

const clusterIdentityFormatVersion = 1

type ClusterIdentity struct {
	ClusterID string `json:"cluster_id"`
	NodeID    string `json:"node_id"`
}

type clusterIdentityFile struct {
	ClusterIdentity
	FormatVersion int    `json:"format_version,omitempty"`
	RaftStoreID   string `json:"raft_store_id,omitempty"`
}

// LoadOrCreateIdentity loads this node's persistent consensus identity. A new
// cluster identity is generated only when bootstrap is explicitly requested.
func LoadOrCreateIdentity(path, nodeID, clusterID string, bootstrap bool) (ClusterIdentity, error) {
	if strings.TrimSpace(path) == "" {
		return ClusterIdentity{}, errors.New("consensus: identity path is required")
	}
	if err := validateIdentifier("node ID", nodeID); err != nil {
		return ClusterIdentity{}, err
	}
	if clusterID != "" {
		if err := validateIdentifier("cluster ID", clusterID); err != nil {
			return ClusterIdentity{}, err
		}
	}

	identity, err := readClusterIdentity(path)
	if err == nil {
		if identity.NodeID != nodeID {
			return ClusterIdentity{}, fmt.Errorf("consensus: identity file belongs to node %q, not %q", identity.NodeID, nodeID)
		}
		if clusterID != "" && identity.ClusterID != clusterID {
			return ClusterIdentity{}, fmt.Errorf("%w: persisted %q, requested %q", ErrClusterIdentityMismatch, identity.ClusterID, clusterID)
		}
		return identity, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return ClusterIdentity{}, err
	}
	if clusterID == "" && !bootstrap {
		return ClusterIdentity{}, ErrClusterIdentityRequired
	}
	if clusterID == "" {
		clusterID, err = newClusterID()
		if err != nil {
			return ClusterIdentity{}, err
		}
	}

	identity = ClusterIdentity{ClusterID: clusterID, NodeID: nodeID}
	raw, err := json.Marshal(clusterIdentityFile{
		ClusterIdentity: identity,
		FormatVersion:   clusterIdentityFormatVersion,
	})
	if err != nil {
		return ClusterIdentity{}, fmt.Errorf("consensus: encode cluster identity: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return ClusterIdentity{}, fmt.Errorf("consensus: create identity directory: %w", err)
	}
	exists, err := writeNewClusterIdentity(path, raw)
	if err != nil {
		return ClusterIdentity{}, err
	}
	if exists {
		return LoadOrCreateIdentity(path, nodeID, clusterID, false)
	}
	return identity, nil
}

func writeNewClusterIdentity(path string, raw []byte) (exists bool, resultErr error) {
	file, err := os.CreateTemp(filepath.Dir(path), ".cluster-identity-*.tmp")
	if err != nil {
		return false, fmt.Errorf("consensus: create temporary identity file: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			if err := file.Close(); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("consensus: close temporary identity file: %w", err))
			}
		}
		if err := os.Remove(file.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			resultErr = errors.Join(resultErr, fmt.Errorf("consensus: remove temporary identity file: %w", err))
		}
	}()
	if _, err := file.Write(raw); err != nil {
		return false, fmt.Errorf("consensus: write identity file: %w", err)
	}
	if err := file.Sync(); err != nil {
		return false, fmt.Errorf("consensus: sync identity file: %w", err)
	}
	err = file.Close()
	closed = true
	if err != nil {
		return false, fmt.Errorf("consensus: close identity file: %w", err)
	}
	if err := os.Link(file.Name(), path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return true, nil
		}
		return false, fmt.Errorf("consensus: publish identity file: %w", err)
	}
	return false, nil
}

func readClusterIdentity(path string) (ClusterIdentity, error) {
	record, err := readClusterIdentityFile(path)
	return record.ClusterIdentity, err
}

func readClusterIdentityFile(path string) (clusterIdentityFile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return clusterIdentityFile{}, fmt.Errorf("consensus: read identity file: %w", err)
	}
	var record clusterIdentityFile
	if err := json.Unmarshal(raw, &record); err != nil {
		return clusterIdentityFile{}, fmt.Errorf("consensus: decode identity file: %w", err)
	}
	if err := validateIdentifier("cluster ID", record.ClusterID); err != nil {
		return clusterIdentityFile{}, err
	}
	if err := validateIdentifier("node ID", record.NodeID); err != nil {
		return clusterIdentityFile{}, err
	}
	if record.FormatVersion != 0 && record.FormatVersion != clusterIdentityFormatVersion {
		return clusterIdentityFile{}, fmt.Errorf("consensus: unsupported cluster identity format version %d", record.FormatVersion)
	}
	if record.RaftStoreID != "" {
		if err := validateIdentifier("Raft store ID", record.RaftStoreID); err != nil {
			return clusterIdentityFile{}, err
		}
	}
	return record, nil
}

func bindIdentityFileToRaftStore(path string, identity ClusterIdentity, storeID string) (resultErr error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("consensus: open identity file for Raft binding: %w", err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("consensus: close identity file after Raft binding: %w", err))
		}
	}()
	raw, err := io.ReadAll(file)
	if err != nil {
		return fmt.Errorf("consensus: read identity file for Raft binding: %w", err)
	}
	var record clusterIdentityFile
	if err := json.Unmarshal(raw, &record); err != nil {
		return fmt.Errorf("consensus: decode identity file for Raft binding: %w", err)
	}
	if record.ClusterIdentity != identity || record.FormatVersion != clusterIdentityFormatVersion || record.RaftStoreID != "" {
		return fmt.Errorf("%w: cluster identity changed during initialization", ErrRaftRecoveryRequired)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return fmt.Errorf("consensus: decode identity fields for Raft binding: %w", err)
	}
	fields["raft_store_id"], err = json.Marshal(storeID)
	if err != nil {
		return fmt.Errorf("consensus: encode Raft store ID: %w", err)
	}
	raw, err = json.Marshal(fields)
	if err != nil {
		return fmt.Errorf("consensus: encode identity file for Raft binding: %w", err)
	}
	if _, err := file.WriteAt(raw, 0); err != nil {
		return fmt.Errorf("consensus: write identity Raft binding: %w", err)
	}
	if err := file.Truncate(int64(len(raw))); err != nil {
		return fmt.Errorf("consensus: truncate identity Raft binding: %w", err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("consensus: sync identity Raft binding: %w", err)
	}
	return nil
}

func validateIdentifier(label, value string) error {
	if value == "" || strings.TrimSpace(value) != value || len(value) > 256 {
		return fmt.Errorf("consensus: %s must be non-empty, trimmed, and at most 256 bytes", label)
	}
	return nil
}

func newClusterID() (string, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", fmt.Errorf("consensus: generate cluster ID: %w", err)
	}
	return "mstr-" + hex.EncodeToString(random[:]), nil
}

func newRaftStoreID() (string, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", fmt.Errorf("consensus: generate Raft store ID: %w", err)
	}
	return hex.EncodeToString(random[:]), nil
}
