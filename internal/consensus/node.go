package consensus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-msgpack/v2/codec"
	"github.com/hashicorp/raft"
)

var (
	ErrNotLeader            = errors.New("consensus: this node is not the quorum-backed leader")
	ErrOutcomeUnknown       = errors.New("consensus: operation outcome is unknown")
	ErrLastVoter            = errors.New("consensus: cannot remove the last voter")
	ErrMemberNotFound       = errors.New("consensus: member is not in the voter configuration")
	ErrInvalidRaftConfig    = errors.New("consensus: invalid Raft configuration")
	ErrRaftRecoveryRequired = errors.New("consensus: durable Raft state requires explicit recovery")
)

const (
	defaultHeartbeatTimeout = time.Second
	defaultElectionTimeout  = time.Second
	defaultLeaderLease      = 500 * time.Millisecond
	defaultCommitTimeout    = 50 * time.Millisecond
	defaultEnqueueTimeout   = 5 * time.Second
	defaultMembershipWait   = 10 * time.Second
)

type Config struct {
	ID                 string
	Address            string
	ClusterID          string
	DataDir            string
	Bootstrap          bool
	Transport          raft.Transport
	HeartbeatTimeout   time.Duration
	ElectionTimeout    time.Duration
	LeaderLeaseTimeout time.Duration
	CommitTimeout      time.Duration
	EnqueueTimeout     time.Duration
	MembershipTimeout  time.Duration
	SnapshotInterval   time.Duration
	SnapshotThreshold  uint64
	TrailingLogs       uint64
}

type Node struct {
	id                raft.ServerID
	clusterID         string
	raft              *raft.Raft
	fsm               *stateMachine
	transport         raft.Transport
	store             *boltStore
	enqueueTimeout    time.Duration
	membershipTimeout time.Duration
	done              chan struct{}

	// peerMu protects pending voter IDs used for transport before a committed
	// configuration contains them.
	peerMu      sync.RWMutex
	pendingPeer map[raft.ServerAddress]raft.ServerID

	closeOnce sync.Once
	closeErr  error
}

// Open creates or restores a durable Raft participant. The caller owns
// bootstrap policy and must supply a transport secured for this cluster.
func Open(cfg Config) (*Node, error) {
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("consensus: create data directory: %w", err)
	}
	identityPath := filepath.Join(cfg.DataDir, identityFileName)
	storePath := filepath.Join(cfg.DataDir, raftStoreFileName)
	record, identityErr := readClusterIdentityFile(identityPath)
	if identityErr != nil && !errors.Is(identityErr, os.ErrNotExist) {
		return nil, identityErr
	}
	if identityErr == nil {
		if record.NodeID != cfg.ID {
			return nil, fmt.Errorf("consensus: identity file belongs to node %q, not %q", record.NodeID, cfg.ID)
		}
		if cfg.ClusterID != "" && record.ClusterID != cfg.ClusterID {
			return nil, fmt.Errorf("%w: persisted %q, requested %q", ErrClusterIdentityMismatch, record.ClusterID, cfg.ClusterID)
		}
		if record.FormatVersion != clusterIdentityFormatVersion {
			return nil, fmt.Errorf("%w: legacy consensus identity is not bound to a Raft store", ErrRaftRecoveryRequired)
		}
	} else if cfg.ClusterID == "" && !cfg.Bootstrap {
		return nil, ErrClusterIdentityRequired
	}
	storeInfo, statErr := os.Stat(storePath)
	storeExists := statErr == nil
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("consensus: inspect Raft store: %w", statErr)
	}
	if !storeExists && record.RaftStoreID != "" {
		return nil, fmt.Errorf("%w: Raft store is missing", ErrRaftRecoveryRequired)
	}
	if storeExists && (!storeInfo.Mode().IsRegular() || storeInfo.Size() == 0) {
		return nil, fmt.Errorf("%w: Raft store is empty or not a regular file", ErrRaftRecoveryRequired)
	}
	var store *boltStore
	var err error
	if storeExists {
		store, err = openExistingBoltStore(storePath, record.RaftStoreID)
	} else {
		store, err = createBoltStore(storePath)
	}
	if err != nil {
		return nil, fmt.Errorf("consensus: open Raft store: %w", err)
	}
	snapshots, err := raft.NewFileSnapshotStore(filepath.Join(cfg.DataDir, "snapshots"), 3, io.Discard)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("consensus: open snapshot store: %w", err), store.Close())
	}
	existing, err := raft.HasExistingState(store, store, snapshots)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("consensus: inspect persisted Raft state: %w", err), store.Close())
	}
	storeID, err := store.StoreIdentity()
	if err != nil {
		return nil, errors.Join(err, store.Close())
	}
	if identityErr != nil && (existing || storeID != "") {
		return nil, errors.Join(fmt.Errorf("%w: cluster identity is missing for existing Raft state", ErrRaftRecoveryRequired), store.Close())
	}
	identity, err := LoadOrCreateIdentity(identityPath, cfg.ID, cfg.ClusterID, cfg.Bootstrap)
	if err != nil {
		return nil, errors.Join(err, store.Close())
	}
	record, err = readClusterIdentityFile(identityPath)
	if err != nil {
		return nil, errors.Join(err, store.Close())
	}
	if record.ClusterIdentity != identity {
		return nil, errors.Join(fmt.Errorf("%w: cluster identity changed during initialization", ErrRaftRecoveryRequired), store.Close())
	}

	fsm := newStateMachine()
	fsm.persistAppliedIndex = store.RecordAppliedIndex
	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID(cfg.ID)
	raftConfig.HeartbeatTimeout = durationOr(cfg.HeartbeatTimeout, defaultHeartbeatTimeout)
	raftConfig.ElectionTimeout = durationOr(cfg.ElectionTimeout, defaultElectionTimeout)
	raftConfig.LeaderLeaseTimeout = durationOr(cfg.LeaderLeaseTimeout, defaultLeaderLease)
	raftConfig.CommitTimeout = durationOr(cfg.CommitTimeout, defaultCommitTimeout)
	raftConfig.SnapshotInterval = durationOr(cfg.SnapshotInterval, 30*time.Second)
	raftConfig.SnapshotThreshold = uintOr(cfg.SnapshotThreshold, 1024)
	raftConfig.TrailingLogs = uintOr(cfg.TrailingLogs, 256)
	raftConfig.ShutdownOnRemove = true
	raftConfig.NoSnapshotRestoreOnStart = true
	raftConfig.LogOutput = io.Discard
	raftConfig.LogLevel = "ERROR"
	if err := raft.ValidateConfig(raftConfig); err != nil {
		return nil, errors.Join(fmt.Errorf("consensus: validate Raft configuration: %w", err), store.Close())
	}
	if err := bindRaftState(identityPath, record, store, storeID, existing); err != nil {
		return nil, errors.Join(err, store.Close())
	}
	if err := restoreApplicationState(fsm, store, snapshots); err != nil {
		return nil, errors.Join(fmt.Errorf("consensus: restore committed application state: %w", err), closeTransport(cfg.Transport), store.Close())
	}
	raftNode, err := raft.NewRaft(raftConfig, fsm, store, store, snapshots, cfg.Transport)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("consensus: create Raft node: %w", err), closeTransport(cfg.Transport), store.Close())
	}
	node := &Node{
		id:                raft.ServerID(cfg.ID),
		clusterID:         identity.ClusterID,
		raft:              raftNode,
		fsm:               fsm,
		transport:         cfg.Transport,
		store:             store,
		enqueueTimeout:    durationOr(cfg.EnqueueTimeout, defaultEnqueueTimeout),
		membershipTimeout: durationOr(cfg.MembershipTimeout, defaultMembershipWait),
		done:              make(chan struct{}),
		pendingPeer:       make(map[raft.ServerAddress]raft.ServerID),
	}
	if cfg.Bootstrap && !existing {
		future := raftNode.BootstrapCluster(raft.Configuration{Servers: []raft.Server{{
			ID: raft.ServerID(cfg.ID), Address: raft.ServerAddress(cfg.Address), Suffrage: raft.Voter,
		}}})
		if err := future.Error(); err != nil {
			return nil, errors.Join(fmt.Errorf("consensus: bootstrap cluster: %w", err), node.Close())
		}
	}
	return node, nil
}

func bindRaftState(identityPath string, record clusterIdentityFile, store *boltStore, storeID string, existing bool) error {
	if record.FormatVersion != clusterIdentityFormatVersion {
		return fmt.Errorf("%w: legacy consensus identity is not bound to a Raft store", ErrRaftRecoveryRequired)
	}
	if record.RaftStoreID == "" {
		if storeID != "" || existing {
			return fmt.Errorf("%w: existing Raft state is not bound to the cluster identity", ErrRaftRecoveryRequired)
		}
		newID, err := newRaftStoreID()
		if err != nil {
			return err
		}
		if err := store.SetStoreIdentity(newID); err != nil {
			return err
		}
		return bindIdentityFileToRaftStore(identityPath, record.ClusterIdentity, newID)
	}
	if storeID == "" || storeID != record.RaftStoreID {
		return fmt.Errorf("%w: Raft store identity is missing or does not match", ErrRaftRecoveryRequired)
	}
	if !existing {
		return fmt.Errorf("%w: initialized Raft store has no durable Raft state", ErrRaftRecoveryRequired)
	}
	return nil
}

func restoreApplicationState(fsm *stateMachine, logs *boltStore, snapshots raft.SnapshotStore) error {
	metadata, err := snapshots.List()
	if err != nil {
		return fmt.Errorf("list snapshots: %w", err)
	}
	var snapshotIndex uint64
	if len(metadata) > 0 {
		// Raft uses the first listed snapshot with NoSnapshotRestoreOnStart.
		// Falling back here would give Raft and the FSM different histories.
		snapshot := metadata[0]
		opened, reader, err := snapshots.Open(snapshot.ID)
		if err != nil {
			return fmt.Errorf("%w: open snapshot %s: %w", ErrRaftRecoveryRequired, snapshot.ID, err)
		}
		if err := fsm.Restore(reader); err != nil {
			return fmt.Errorf("%w: restore snapshot %s: %w", ErrRaftRecoveryRequired, snapshot.ID, err)
		}
		snapshotIndex = opened.Index
		if err := fsm.setSnapshotMetadata(opened); err != nil {
			return err
		}
	}
	appliedIndex, err := logs.persistedAppliedIndex()
	if err != nil {
		return fmt.Errorf("read applied log index: %w", err)
	}
	lastIndex, err := logs.LastIndex()
	if err != nil {
		return fmt.Errorf("read last log index: %w", err)
	}
	if appliedIndex > lastIndex {
		if snapshotIndex < appliedIndex {
			return fmt.Errorf("committed log index %d is missing from both the log and restored snapshot", appliedIndex)
		}
		appliedIndex = lastIndex
	}
	for index := snapshotIndex + 1; index <= appliedIndex; index++ {
		var entry raft.Log
		if err := logs.GetLog(index, &entry); err != nil {
			return fmt.Errorf("read committed log %d: %w", index, err)
		}
		if entry.Type == raft.LogConfiguration {
			var configuration raft.Configuration
			decoder := codec.NewDecoderBytes(entry.Data, &codec.MsgpackHandle{})
			if err := decoder.Decode(&configuration); err != nil {
				return fmt.Errorf("%w: decode committed configuration %d: %w", ErrRaftRecoveryRequired, index, err)
			}
			fsm.StoreConfiguration(index, configuration)
			if err := fsm.StorageError(); err != nil {
				return fmt.Errorf("restore configuration %d: %w", index, err)
			}
			continue
		}
		response := fsm.Apply(&entry)
		if entry.Type == raft.LogCommand {
			applied, ok := response.(fsmResponse)
			if !ok {
				return fmt.Errorf("apply committed log %d: invalid FSM response", index)
			}
			if applied.Error != "" && applied.Error != ErrOperationIDReuse.Error() && applied.Error != ErrWorkerEffectNotAuthorized.Error() {
				return fmt.Errorf("apply committed log %d: %w", index, errors.New(applied.Error))
			}
		}
	}
	fsm.prepareForReplay(snapshotIndex)
	return nil
}

func validateConfig(cfg Config) error {
	if validateIdentifier("node ID", cfg.ID) != nil ||
		validateIdentifier("Raft address", cfg.Address) != nil ||
		strings.TrimSpace(cfg.DataDir) == "" ||
		cfg.Transport == nil ||
		string(cfg.Transport.LocalAddr()) != cfg.Address {
		return ErrInvalidRaftConfig
	}
	if cfg.ClusterID != "" && validateIdentifier("cluster ID", cfg.ClusterID) != nil {
		return ErrInvalidRaftConfig
	}
	if cfg.HeartbeatTimeout < 0 || cfg.ElectionTimeout < 0 || cfg.LeaderLeaseTimeout < 0 ||
		cfg.CommitTimeout < 0 || cfg.EnqueueTimeout < 0 || cfg.MembershipTimeout < 0 ||
		cfg.SnapshotInterval < 0 {
		return ErrInvalidRaftConfig
	}
	return nil
}

func durationOr(value, fallback time.Duration) time.Duration {
	if value == 0 {
		return fallback
	}
	return value
}

func uintOr(value, fallback uint64) uint64 {
	if value == 0 {
		return fallback
	}
	return value
}

func (n *Node) ID() string { return string(n.id) }

// ClusterID returns the durable cluster identity bound to this participant.
func (n *Node) ClusterID() string { return n.clusterID }

// IsLeader is a state hint only. Mutations must use Apply or a membership
// method, which require the Raft quorum to commit the operation.
func (n *Node) IsLeader() bool { return n.raft.State() == raft.Leader }

// Leader returns the latest leader hint, which can be empty or stale during a
// partition. It is suitable for routing retries, not for authorizing writes.
func (n *Node) Leader() (id, address string) {
	leaderAddress, leaderID := n.raft.LeaderWithID()
	return string(leaderID), string(leaderAddress)
}

// PeerIDForAddress resolves a Raft address using the locally applied
// committed membership. It is suitable for transport authentication and does
// not perform a quorum read, which would deadlock Raft's own replication.
func (n *Node) PeerIDForAddress(address raft.ServerAddress) (string, bool) {
	configuration, _, err := n.fsm.committedConfiguration()
	var peerID string
	if err == nil {
		for _, server := range configuration.Servers {
			if server.Address != address {
				continue
			}
			if peerID != "" {
				return "", false
			}
			peerID = string(server.ID)
		}
		if peerID != "" {
			return peerID, true
		}
	} else if n.fsm.StorageError() != nil {
		return "", false
	}
	n.peerMu.RLock()
	peerID = string(n.pendingPeer[address])
	n.peerMu.RUnlock()
	return peerID, peerID != ""
}

// SetPendingPeer authorizes a peer address for TLS identity resolution before
// the committed Raft configuration includes it. Certificate pinning remains
// an independent requirement in the transport.
func (n *Node) SetPendingPeer(id, address string) error {
	if err := validateIdentifier("node ID", id); err != nil {
		return err
	}
	if err := validateIdentifier("Raft address", address); err != nil {
		return err
	}
	configuration, _, err := n.fsm.committedConfiguration()
	if err != nil && n.fsm.StorageError() != nil {
		return err
	}
	if err == nil {
		for _, server := range configuration.Servers {
			if server.ID == raft.ServerID(id) {
				if server.Address != raft.ServerAddress(address) {
					return fmt.Errorf("consensus: committed peer %q already has address %q", id, server.Address)
				}
				return nil
			}
			if server.Address == raft.ServerAddress(address) {
				return fmt.Errorf("consensus: committed address %q already belongs to peer %q", address, server.ID)
			}
		}
	}
	n.peerMu.Lock()
	defer n.peerMu.Unlock()
	for existingAddress, existingID := range n.pendingPeer {
		if existingID == raft.ServerID(id) && existingAddress != raft.ServerAddress(address) {
			return fmt.Errorf("consensus: pending peer %q already has address %q", id, existingAddress)
		}
		if existingAddress == raft.ServerAddress(address) && existingID != raft.ServerID(id) {
			return fmt.Errorf("consensus: pending address %q already belongs to peer %q", address, existingID)
		}
	}
	n.pendingPeer[raft.ServerAddress(address)] = raft.ServerID(id)
	return nil
}

// RemovePendingPeer forgets a peer transport mapping after it is no longer
// needed; committed membership continues to resolve independently.
func (n *Node) RemovePendingPeer(id, address string) {
	n.peerMu.Lock()
	if n.pendingPeer[raft.ServerAddress(address)] == raft.ServerID(id) {
		delete(n.pendingPeer, raft.ServerAddress(address))
	}
	n.peerMu.Unlock()
}

// VerifyLeader confirms that this node still has quorum-backed leadership.
func (n *Node) VerifyLeader(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !n.IsLeader() {
		return ErrNotLeader
	}
	return waitFuture(ctx, n.raft.VerifyLeader(), false)
}

// Apply commits a mutation to a voter majority before it changes the FSM.
// If ctx expires after submission, the command may still commit; callers must
// retry with the same operation ID and payload.
func (n *Node) Apply(ctx context.Context, mutation Mutation) (MutationResult, error) {
	if mutation.Kind != MutationPut && mutation.Kind != MutationDelete {
		return MutationResult{}, fmt.Errorf("consensus: unsupported public mutation kind %q", mutation.Kind)
	}
	return n.applyMutation(ctx, mutation)
}

func (n *Node) applyMutation(ctx context.Context, mutation Mutation) (MutationResult, error) {
	if err := ctx.Err(); err != nil {
		return MutationResult{}, err
	}
	if err := n.fsm.StorageError(); err != nil {
		return MutationResult{}, err
	}
	if err := validateMutation(mutation); err != nil {
		return MutationResult{}, err
	}
	raw, err := json.Marshal(mutation)
	if err != nil {
		return MutationResult{}, fmt.Errorf("consensus: encode mutation: %w", err)
	}
	timeout := boundedTimeout(ctx, n.enqueueTimeout)
	future := n.raft.Apply(raw, timeout)
	if err := waitFuture(ctx, future, true); err != nil {
		return MutationResult{}, err
	}
	response, ok := future.Response().(fsmResponse)
	if !ok {
		return MutationResult{}, errors.New("consensus: Raft returned an invalid mutation response")
	}
	if response.Error != "" {
		if err := n.fsm.StorageError(); err != nil {
			return MutationResult{}, errors.Join(ErrOutcomeUnknown, err)
		}
		if response.Error == ErrOperationIDReuse.Error() {
			return MutationResult{}, ErrOperationIDReuse
		}
		if response.Error == ErrWorkerEffectNotAuthorized.Error() {
			return MutationResult{}, ErrWorkerEffectNotAuthorized
		}
		return MutationResult{}, errors.New(response.Error)
	}
	return response.Result, nil
}

// Read performs a quorum-verified read after all preceding committed entries
// have been applied to the local FSM and returns a copy of the value.
func (n *Node) Read(ctx context.Context, key string) ([]byte, bool, error) {
	if err := validateIdentifier("mutation key", key); err != nil {
		return nil, false, err
	}
	if err := n.waitForQuorumRead(ctx); err != nil {
		return nil, false, err
	}
	value, ok := n.fsm.Read(key)
	return value, ok, nil
}

// ListPrefix performs a quorum-verified prefix scan after preceding committed
// entries have been applied. Returned keys and values are independent copies.
func (n *Node) ListPrefix(ctx context.Context, prefix string) (map[string][]byte, error) {
	if err := validateIdentifier("mutation key prefix", prefix); err != nil {
		return nil, err
	}
	if err := n.waitForQuorumRead(ctx); err != nil {
		return nil, err
	}
	return n.fsm.ListPrefix(prefix), nil
}

func (n *Node) waitForQuorumRead(ctx context.Context) error {
	if err := n.VerifyLeader(ctx); err != nil {
		return err
	}
	if err := waitFuture(ctx, n.raft.Barrier(boundedTimeout(ctx, n.enqueueTimeout)), false); err != nil {
		return err
	}
	if err := n.fsm.StorageError(); err != nil {
		return err
	}
	return nil
}

func (n *Node) committedConfiguration(ctx context.Context) (raft.Configuration, uint64, error) {
	if err := n.waitForQuorumRead(ctx); err != nil {
		return raft.Configuration{}, 0, err
	}
	return n.fsm.committedConfiguration()
}

// AddVoter adds a voter using the committed configuration index. The caller
// must authenticate the paired node and its cluster before calling.
func (n *Node) AddVoter(ctx context.Context, id, address string) error {
	if err := validateIdentifier("node ID", id); err != nil {
		return err
	}
	if err := validateIdentifier("Raft address", address); err != nil {
		return err
	}
	configuration, index, err := n.committedConfiguration(ctx)
	if err != nil {
		return err
	}
	for _, server := range configuration.Servers {
		if server.ID == raft.ServerID(id) && server.Address == raft.ServerAddress(address) && server.Suffrage == raft.Voter {
			return nil
		}
	}
	future := n.raft.AddVoter(
		raft.ServerID(id),
		raft.ServerAddress(address),
		index,
		boundedTimeout(ctx, n.membershipTimeout),
	)
	if err := waitFuture(ctx, future, true); err != nil {
		return err
	}
	if err := n.fsm.StorageError(); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	return nil
}

// RemoveVoter removes a paired member from the voter configuration. The last
// remaining voter is protected so the cluster cannot become unrecoverable.
func (n *Node) RemoveVoter(ctx context.Context, id string) error {
	if err := validateIdentifier("node ID", id); err != nil {
		return err
	}
	configuration, index, err := n.committedConfiguration(ctx)
	if err != nil {
		return err
	}
	voters := 0
	found := false
	for _, server := range configuration.Servers {
		if server.Suffrage == raft.Voter {
			voters++
		}
		if server.ID == raft.ServerID(id) {
			found = true
		}
	}
	if !found {
		return ErrMemberNotFound
	}
	if voters <= 1 {
		return ErrLastVoter
	}
	future := n.raft.RemoveServer(
		raft.ServerID(id),
		index,
		boundedTimeout(ctx, n.membershipTimeout),
	)
	if err := waitFuture(ctx, future, true); err != nil {
		return err
	}
	if err := n.fsm.StorageError(); err != nil {
		return errors.Join(ErrOutcomeUnknown, err)
	}
	return nil
}

// Configuration returns the last applied quorum-committed configuration.
func (n *Node) Configuration(ctx context.Context) (raft.Configuration, error) {
	configuration, _, err := n.committedConfiguration(ctx)
	return configuration, err
}

func waitFuture(ctx context.Context, future raft.Future, outcomeUnknown bool) error {
	if err := ctx.Err(); err != nil {
		if outcomeUnknown {
			return fmt.Errorf("%w: %w", ErrOutcomeUnknown, err)
		}
		return err
	}
	done := make(chan error, 1)
	go func() { done <- future.Error() }()
	select {
	case err := <-done:
		if errors.Is(err, raft.ErrNotLeader) {
			return errors.Join(ErrNotLeader, err)
		}
		if outcomeUnknown && (errors.Is(err, raft.ErrLeadershipLost) || errors.Is(err, raft.ErrRaftShutdown)) {
			return errors.Join(ErrOutcomeUnknown, err)
		}
		return err
	case <-ctx.Done():
		if outcomeUnknown {
			return fmt.Errorf("%w: %w", ErrOutcomeUnknown, ctx.Err())
		}
		return ctx.Err()
	}
}

func boundedTimeout(ctx context.Context, fallback time.Duration) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining > 0 && remaining < fallback {
			return remaining
		}
	}
	return fallback
}

func closeTransport(transport raft.Transport) error {
	closer, ok := transport.(interface{ Close() error })
	if !ok {
		return nil
	}
	return closer.Close()
}

func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		if n.done != nil {
			close(n.done)
		}
		n.closeErr = errors.Join(n.raft.Shutdown().Error(), closeTransport(n.transport), n.store.Close())
	})
	return n.closeErr
}
