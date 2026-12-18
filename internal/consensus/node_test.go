package consensus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

type delayedApplyFSM struct {
	*stateMachine
	entered chan struct{}
	release chan struct{}
}

func (f *delayedApplyFSM) Apply(entry *raft.Log) interface{} {
	if entry.Type == raft.LogCommand {
		close(f.entered)
		<-f.release
	}
	return f.stateMachine.Apply(entry)
}

type resultFuture struct{ err error }

func (f resultFuture) Error() error { return f.err }

type blockedAppendTransport struct {
	*raft.InmemTransport
	block atomic.Bool
}

func (t *blockedAppendTransport) AppendEntriesPipeline(raft.ServerID, raft.ServerAddress) (raft.AppendPipeline, error) {
	return nil, raft.ErrPipelineReplicationNotSupported
}

func (t *blockedAppendTransport) AppendEntries(id raft.ServerID, address raft.ServerAddress, request *raft.AppendEntriesRequest, response *raft.AppendEntriesResponse) error {
	if t.block.Load() && len(request.Entries) > 0 {
		return errors.New("test: replication blocked")
	}
	return t.InmemTransport.AppendEntries(id, address, request, response)
}

func TestReadWaitsForCommittedFSMApplication(t *testing.T) {
	cfg := raft.DefaultConfig()
	cfg.LocalID = "read-test"
	cfg.LogOutput = io.Discard
	cfg.HeartbeatTimeout = 100 * time.Millisecond
	cfg.ElectionTimeout = 100 * time.Millisecond
	cfg.LeaderLeaseTimeout = 50 * time.Millisecond
	cfg.CommitTimeout = 10 * time.Millisecond
	store := raft.NewInmemStore()
	snapshots := raft.NewInmemSnapshotStore()
	_, transport := raft.NewInmemTransport("read-test")
	fsm := &delayedApplyFSM{
		stateMachine: newStateMachine(),
		entered:      make(chan struct{}),
		release:      make(chan struct{}),
	}
	raw, err := raft.NewRaft(cfg, fsm, store, store, snapshots, transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := raw.Shutdown().Error(); err != nil {
			t.Errorf("shut down Raft: %v", err)
		}
		if err := transport.Close(); err != nil {
			t.Errorf("close transport: %v", err)
		}
	})
	if err := raw.BootstrapCluster(raft.Configuration{Servers: []raft.Server{{
		ID: cfg.LocalID, Address: "read-test", Suffrage: raft.Voter,
	}}}).Error(); err != nil {
		t.Fatal(err)
	}
	node := &Node{id: cfg.LocalID, raft: raw, fsm: fsm.stateMachine, enqueueTimeout: time.Second}
	waitForNodeLeader(t, node)
	applyDone := make(chan error, 1)
	go func() {
		_, err := node.Apply(context.Background(), Mutation{
			OperationID: "write-before-read", Kind: MutationPut, Key: "task", Value: []byte("committed"),
		})
		applyDone <- err
	}()
	select {
	case <-fsm.entered:
	case <-time.After(5 * time.Second):
		close(fsm.release)
		t.Fatal("committed mutation did not reach the FSM")
	}
	readDone := make(chan error, 1)
	go func() {
		value, found, err := node.Read(context.Background(), "task")
		if err == nil && (!found || string(value) != "committed") {
			err = fmt.Errorf("read returned %q, present %t", value, found)
		}
		readDone <- err
	}()
	select {
	case err := <-readDone:
		close(fsm.release)
		t.Fatalf("read completed before the committed mutation was applied: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	close(fsm.release)
	select {
	case err := <-applyDone:
		if err != nil {
			t.Fatalf("apply: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("mutation did not finish")
	}
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("read: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("read did not finish after FSM application")
	}
}

func TestListPrefixReturnsCommittedCopiesOnly(t *testing.T) {
	address := raft.ServerAddress("127.0.0.1:7400")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("prefix-list", address, t.TempDir(), transport, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("close node: %v", err)
		}
	})
	waitForNodeLeader(t, node)
	for _, mutation := range []Mutation{
		{OperationID: "membership-a", Kind: MutationPut, Key: "membership/node/a", Value: []byte("a")},
		{OperationID: "membership-b", Kind: MutationPut, Key: "membership/node/b", Value: []byte("b")},
		{OperationID: "unrelated", Kind: MutationPut, Key: "tasks/one", Value: []byte("task")},
	} {
		if _, err := node.Apply(context.Background(), mutation); err != nil {
			t.Fatalf("apply %q: %v", mutation.Key, err)
		}
	}
	records, err := node.ListPrefix(context.Background(), "membership/node/")
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || string(records["membership/node/a"]) != "a" ||
		string(records["membership/node/b"]) != "b" {
		t.Fatalf("prefix records = %#v", records)
	}
	records["membership/node/a"][0] = 'x'
	if string(records["membership/node/a"]) != "x" {
		t.Fatal("returned record did not expose a caller-owned copy")
	}
	value, found, err := node.Read(context.Background(), "membership/node/a")
	if err != nil || !found || string(value) != "a" {
		t.Fatalf("stored record = %q, present %t, err %v; want unchanged value", value, found, err)
	}
}

func TestSubmittedLeadershipLossHasUnknownOutcome(t *testing.T) {
	for _, cause := range []error{raft.ErrLeadershipLost, raft.ErrRaftShutdown} {
		err := waitFuture(context.Background(), resultFuture{err: cause}, true)
		if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, cause) {
			t.Fatalf("submitted future error = %v, want unknown outcome wrapping %v", err, cause)
		}
		if err := waitFuture(context.Background(), resultFuture{err: cause}, false); errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("read-only future incorrectly reported unknown outcome: %v", err)
		}
	}
	err := waitFuture(context.Background(), resultFuture{err: raft.ErrNotLeader}, true)
	if !errors.Is(err, ErrNotLeader) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("rejected future error = %v", err)
	}
}

func TestCommittedChangesReportFSMPersistenceFailure(t *testing.T) {
	for _, membership := range []bool{false, true} {
		t.Run(fmt.Sprintf("membership=%t", membership), func(t *testing.T) {
			nodes, _, addresses := startTestCluster(t, 2)
			leader := waitForClusterLeader(t, nodes)
			if _, _, err := leader.committedConfiguration(context.Background()); err != nil {
				t.Fatal(err)
			}
			persistenceErr := errors.New("test: applied index persistence failed")
			leader.fsm.persistAppliedIndex = func(uint64) error { return persistenceErr }
			var err error
			if membership {
				err = leader.AddVoter(context.Background(), nodes[1].ID(), string(addresses[1]))
			} else {
				_, err = leader.Apply(context.Background(), Mutation{
					OperationID: "operation", Kind: MutationPut, Key: "key", Value: []byte("value"),
				})
			}
			if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, persistenceErr) {
				t.Fatalf("committed change error = %v, want unknown outcome and persistence failure", err)
			}
		})
	}
}

func TestSingleNodeMutationSurvivesRestart(t *testing.T) {
	directory := t.TempDir()
	transportAddress := raft.ServerAddress("single")
	_, transport := raft.NewInmemTransport(transportAddress)
	node, err := Open(testConfig("single", transportAddress, filepath.Join(directory, "raft"), transport, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("close original node: %v", err)
		}
	})
	waitForNodeLeader(t, node)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	result, err := node.Apply(ctx, Mutation{OperationID: "task-create-1", Kind: MutationPut, Key: "task/1", Value: []byte("pending")})
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if result.Index == 0 || result.Duplicate {
		t.Fatalf("mutation result = %+v", result)
	}
	retryCtx, retryCancel := context.WithTimeout(context.Background(), 3*time.Second)
	retry, err := node.Apply(retryCtx, Mutation{OperationID: "task-create-1", Kind: MutationPut, Key: "task/1", Value: []byte("pending")})
	retryCancel()
	if err != nil {
		t.Fatal(err)
	}
	if !retry.Duplicate || retry.Index != result.Index {
		t.Fatalf("retry result = %+v, want duplicate of %+v", retry, result)
	}
	_, err = node.Apply(context.Background(), Mutation{
		OperationID: "task-create-1", Kind: MutationPut, Key: "task/1", Value: []byte("different"),
	})
	if !errors.Is(err, ErrOperationIDReuse) {
		t.Fatalf("conflicting retry error = %v, want %v", err, ErrOperationIDReuse)
	}
	appliedIndex, err := node.store.GetAppliedIndex()
	if err != nil {
		t.Fatal(err)
	}
	lastIndex, err := node.store.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if appliedIndex < result.Index || appliedIndex > lastIndex {
		t.Fatalf("persisted applied index %d is outside mutation/log range %d..%d", appliedIndex, result.Index, lastIndex)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	recoveryStore, err := openBoltStore(filepath.Join(directory, "raft", "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	recoveredAppliedIndex, err := recoveryStore.GetAppliedIndex()
	if err != nil {
		t.Fatal(err)
	}
	recoveredLastIndex, err := recoveryStore.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if recoveredAppliedIndex < result.Index || recoveredAppliedIndex > recoveredLastIndex {
		t.Fatalf("reopened store applied index %d is outside mutation/log range %d..%d", recoveredAppliedIndex, result.Index, recoveredLastIndex)
	}
	if err := recoveryStore.Close(); err != nil {
		t.Fatal(err)
	}

	_, restartedTransport := raft.NewInmemTransport(transportAddress)
	restarted, err := Open(testConfig("single", transportAddress, filepath.Join(directory, "raft"), restartedTransport, true))
	if err != nil {
		t.Fatal(err)
	}
	restartedAppliedIndex, err := restarted.store.GetAppliedIndex()
	if err != nil {
		t.Fatal(err)
	}
	restartedLastIndex, err := restarted.store.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("restarted Raft log: applied=%d last=%d", restartedAppliedIndex, restartedLastIndex)
	t.Cleanup(func() {
		if err := restarted.Close(); err != nil {
			t.Errorf("close restarted node: %v", err)
		}
	})
	waitForNodeLeader(t, restarted)
	readCtx, readCancel := context.WithTimeout(context.Background(), 3*time.Second)
	value, ok, err := restarted.Read(readCtx, "task/1")
	readCancel()
	if err != nil {
		t.Fatal(err)
	}
	if !ok || string(value) != "pending" {
		t.Fatalf("restarted value = %q, present %t", value, ok)
	}
	if err := restarted.raft.Snapshot().Error(); err != nil {
		t.Fatalf("snapshot restored node state: %v", err)
	}
	if err := restarted.Close(); err != nil {
		t.Fatal(err)
	}

	_, snapshotTransport := raft.NewInmemTransport(transportAddress)
	snapshotRestored, err := Open(testConfig("single", transportAddress, filepath.Join(directory, "raft"), snapshotTransport, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := snapshotRestored.Close(); err != nil {
			t.Errorf("close snapshot-restored node: %v", err)
		}
	})
	waitForNodeLeader(t, snapshotRestored)
	snapshotReadCtx, snapshotReadCancel := context.WithTimeout(context.Background(), 3*time.Second)
	snapshotValue, snapshotOK, err := snapshotRestored.Read(snapshotReadCtx, "task/1")
	snapshotReadCancel()
	if err != nil {
		t.Fatal(err)
	}
	if !snapshotOK || string(snapshotValue) != "pending" {
		t.Fatalf("snapshot-restored value = %q, present %t", snapshotValue, snapshotOK)
	}
}

func TestOpenRefusesBootstrapAfterRaftStoreLoss(t *testing.T) {
	directory := t.TempDir()
	address := raft.ServerAddress("lost-store")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("lost-store", address, directory, transport, true))
	if err != nil {
		t.Fatal(err)
	}
	waitForNodeLeader(t, node)
	if _, err := node.Apply(context.Background(), Mutation{
		OperationID: "before-store-loss", Kind: MutationPut, Key: "task/1", Value: []byte("committed"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := node.raft.Snapshot().Error(); err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	storePath := filepath.Join(directory, "raft.db")
	if err := os.Rename(storePath, filepath.Join(directory, "saved-raft.db")); err != nil {
		t.Fatal(err)
	}

	_, replacementTransport := raft.NewInmemTransport(address)
	replacement, err := Open(testConfig("lost-store", address, directory, replacementTransport, true))
	if replacement != nil {
		_ = replacement.Close()
	} else {
		_ = replacementTransport.Close()
	}
	if !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("opening with a missing Raft store returned %v, want explicit recovery", err)
	}
	if _, err := os.Stat(storePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing Raft store was recreated: %v", err)
	}
}

func TestOpenRefusesMissingIdentityWithExistingRaftState(t *testing.T) {
	directory := t.TempDir()
	address := raft.ServerAddress("lost-identity")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("lost-identity", address, directory, transport, true))
	if err != nil {
		t.Fatal(err)
	}
	waitForNodeLeader(t, node)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	identityPath := filepath.Join(directory, "cluster-identity.json")
	if err := os.Rename(identityPath, filepath.Join(directory, "saved-identity.json")); err != nil {
		t.Fatal(err)
	}

	_, replacementTransport := raft.NewInmemTransport(address)
	replacement, err := Open(testConfig("lost-identity", address, directory, replacementTransport, true))
	if replacement != nil {
		_ = replacement.Close()
	} else {
		_ = replacementTransport.Close()
	}
	if !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("opening with a missing identity returned %v, want explicit recovery", err)
	}
	if _, err := os.Stat(identityPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing cluster identity was recreated: %v", err)
	}
}

func TestOpenDoesNotInitializeEmptyReplacementRaftStore(t *testing.T) {
	directory := t.TempDir()
	address := raft.ServerAddress("empty-store")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("empty-store", address, directory, transport, true))
	if err != nil {
		t.Fatal(err)
	}
	waitForNodeLeader(t, node)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	storePath := filepath.Join(directory, "raft.db")
	if err := os.Rename(storePath, filepath.Join(directory, "saved-raft.db")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(storePath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	_, replacementTransport := raft.NewInmemTransport(address)
	replacement, err := Open(testConfig("empty-store", address, directory, replacementTransport, true))
	if replacement != nil {
		_ = replacement.Close()
	} else {
		_ = replacementTransport.Close()
	}
	if !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("opening an empty replacement store returned %v, want explicit recovery", err)
	}
	info, err := os.Stat(storePath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 0 {
		t.Fatalf("empty replacement store was modified to %d bytes", info.Size())
	}
}

func TestOpenRefusesRaftStoreFromAnotherInitialization(t *testing.T) {
	address := raft.ServerAddress("same-node")
	directories := []string{t.TempDir(), t.TempDir()}
	for _, directory := range directories {
		_, transport := raft.NewInmemTransport(address)
		node, err := Open(testConfig("same-node", address, directory, transport, true))
		if err != nil {
			t.Fatal(err)
		}
		waitForNodeLeader(t, node)
		if err := node.Close(); err != nil {
			t.Fatal(err)
		}
	}
	storePath := filepath.Join(directories[0], "raft.db")
	if err := os.Rename(storePath, filepath.Join(directories[0], "saved-raft.db")); err != nil {
		t.Fatal(err)
	}
	otherStore, err := os.ReadFile(filepath.Join(directories[1], "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(storePath, otherStore, 0o600); err != nil {
		t.Fatal(err)
	}
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("same-node", address, directories[0], transport, true))
	if node != nil {
		_ = node.Close()
	} else {
		_ = transport.Close()
	}
	if !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("opening a different Raft store returned %v, want explicit recovery", err)
	}
}

func TestOpenRefusesInterruptedRaftInitialization(t *testing.T) {
	for _, bindFile := range []bool{false, true} {
		t.Run(fmt.Sprintf("identity-bound=%t", bindFile), func(t *testing.T) {
			directory := t.TempDir()
			identityPath := filepath.Join(directory, "cluster-identity.json")
			identity, err := LoadOrCreateIdentity(identityPath, "pending", "test-cluster", true)
			if err != nil {
				t.Fatal(err)
			}
			store, err := openBoltStore(filepath.Join(directory, "raft.db"))
			if err != nil {
				t.Fatal(err)
			}
			if err := store.SetStoreIdentity("pending-store"); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			if bindFile {
				if err := bindIdentityFileToRaftStore(identityPath, identity, "pending-store"); err != nil {
					t.Fatal(err)
				}
			}
			address := raft.ServerAddress("pending")
			_, transport := raft.NewInmemTransport(address)
			node, err := Open(testConfig("pending", address, directory, transport, true))
			if node != nil {
				_ = node.Close()
			} else {
				_ = transport.Close()
			}
			if !errors.Is(err, ErrRaftRecoveryRequired) {
				t.Fatalf("opening interrupted initialization returned %v, want explicit recovery", err)
			}
		})
	}
}

func TestOpenRefusesUnboundLegacyConsensusIdentity(t *testing.T) {
	directory := t.TempDir()
	identityPath := filepath.Join(directory, "cluster-identity.json")
	if err := os.WriteFile(identityPath, []byte(`{"cluster_id":"test-cluster","node_id":"legacy"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	address := raft.ServerAddress("legacy")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("legacy", address, directory, transport, true))
	if node != nil {
		_ = node.Close()
	} else {
		_ = transport.Close()
	}
	if !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("opening an unbound legacy identity returned %v, want explicit recovery", err)
	}
	if _, err := os.Stat(filepath.Join(directory, "raft.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("created a Raft store for an unbound identity: %v", err)
	}
}

func TestOpenRejectsCorruptAppliedRaftCommand(t *testing.T) {
	directory := t.TempDir()
	address := raft.ServerAddress("corrupt")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("corrupt", address, directory, transport, true))
	if err != nil {
		t.Fatal(err)
	}
	waitForNodeLeader(t, node)
	result, err := node.Apply(context.Background(), Mutation{
		OperationID: "committed", Kind: MutationPut, Key: "task/1", Value: []byte("pending"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := openBoltStore(filepath.Join(directory, "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	var entry raft.Log
	if err := store.GetLog(result.Index, &entry); err != nil {
		t.Fatal(err)
	}
	entry.Data = []byte("{")
	if err := store.StoreLog(&entry); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	_, restartedTransport := raft.NewInmemTransport(address)
	restarted, err := Open(testConfig("corrupt", address, directory, restartedTransport, true))
	if restarted != nil {
		_ = restarted.Close()
	} else {
		_ = restartedTransport.Close()
	}
	if err == nil {
		t.Fatal("started after silently skipping a corrupt applied Raft command")
	}
}

func TestOpenRejectsCorruptAppliedRaftConfiguration(t *testing.T) {
	directory := t.TempDir()
	address := raft.ServerAddress("corrupt-configuration")
	node := openSingleFenceNode(t, directory, string(address))
	t.Cleanup(func() { _ = node.Close() })
	_, configurationIndex, err := node.committedConfiguration(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := openBoltStore(filepath.Join(directory, "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	var entry raft.Log
	if err := store.GetLog(configurationIndex, &entry); err != nil {
		t.Fatal(err)
	}
	entry.Data = []byte{0xc1}
	if err := store.StoreLog(&entry); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	_, restartedTransport := raft.NewInmemTransport(address)
	restarted, err := Open(testConfig(string(address), address, directory, restartedTransport, true))
	if restarted != nil {
		_ = restarted.Close()
	} else {
		_ = restartedTransport.Close()
	}
	if !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("opening with corrupt committed configuration: %v, want explicit recovery", err)
	}
}

func TestOpenRejectsMissingAppliedRaftCommand(t *testing.T) {
	directory := t.TempDir()
	address := raft.ServerAddress("missing-command")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("missing-command", address, directory, transport, true))
	if err != nil {
		t.Fatal(err)
	}
	waitForNodeLeader(t, node)
	result, err := node.Apply(context.Background(), Mutation{
		OperationID: "committed", Kind: MutationPut, Key: "task/1", Value: []byte("pending"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := openBoltStore(filepath.Join(directory, "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteRange(result.Index, result.Index); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	_, restartedTransport := raft.NewInmemTransport(address)
	restarted, err := Open(testConfig("missing-command", address, directory, restartedTransport, true))
	if restarted != nil {
		_ = restarted.Close()
	} else {
		_ = restartedTransport.Close()
	}
	if err == nil {
		t.Fatal("started after silently skipping a missing applied Raft command")
	}
}

func TestOpenRestoresAppliedStateFromCompactedSnapshot(t *testing.T) {
	directory := t.TempDir()
	address := raft.ServerAddress("compacted")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("compacted", address, directory, transport, true))
	if err != nil {
		t.Fatal(err)
	}
	waitForNodeLeader(t, node)
	_, err = node.Apply(context.Background(), Mutation{
		OperationID: "committed", Kind: MutationPut, Key: "task/1", Value: []byte("pending"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.raft.Snapshot().Error(); err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := openBoltStore(filepath.Join(directory, "raft.db"))
	if err != nil {
		t.Fatal(err)
	}
	lastIndex, err := store.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteRange(1, lastIndex); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	_, restartedTransport := raft.NewInmemTransport(address)
	restarted, err := Open(testConfig("compacted", address, directory, restartedTransport, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := restarted.Close(); err != nil {
			t.Errorf("close restarted node: %v", err)
		}
	})
	waitForNodeLeader(t, restarted)
	value, found, err := restarted.Read(context.Background(), "task/1")
	if err != nil || !found || string(value) != "pending" {
		t.Fatalf("read restored value = %q, present %t, error %v", value, found, err)
	}
}

func TestOpenRejectsCorruptNewestSnapshotWithOlderSnapshotPresent(t *testing.T) {
	directory := t.TempDir()
	address := raft.ServerAddress("corrupt-newest-snapshot")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig(string(address), address, directory, transport, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	waitForNodeLeader(t, node)
	for index, value := range []string{"first", "second"} {
		if _, err := node.Apply(context.Background(), Mutation{
			OperationID: fmt.Sprintf("snapshot-%d", index), Kind: MutationPut, Key: "task/1", Value: []byte(value),
		}); err != nil {
			t.Fatal(err)
		}
		if err := node.raft.Snapshot().Error(); err != nil {
			t.Fatal(err)
		}
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}

	snapshots, err := raft.NewFileSnapshotStore(filepath.Join(directory, "snapshots"), 3, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := snapshots.List()
	if err != nil || len(metadata) < 2 {
		t.Fatalf("snapshot list = %v, error %v; want at least two snapshots", metadata, err)
	}
	path := filepath.Join(directory, "snapshots", "snapshots", metadata[0].ID, "state.bin")
	if err := os.WriteFile(path, []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, restartedTransport := raft.NewInmemTransport(address)
	restarted, err := Open(testConfig(string(address), address, directory, restartedTransport, true))
	if restarted != nil {
		_ = restarted.Close()
	} else {
		_ = restartedTransport.Close()
	}
	if !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("opening with corrupt newest snapshot: %v, want explicit recovery", err)
	}
}

func TestOpenRejectsSnapshotConfigurationMismatch(t *testing.T) {
	directory := t.TempDir()
	address := raft.ServerAddress("mismatched-snapshot")
	node := openSingleFenceNode(t, directory, string(address))
	t.Cleanup(func() { _ = node.Close() })
	if _, err := node.Apply(context.Background(), Mutation{
		OperationID: "snapshot-state", Kind: MutationPut, Key: "task/1", Value: []byte("pending"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := node.raft.Snapshot().Error(); err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	snapshots, err := raft.NewFileSnapshotStore(filepath.Join(directory, "snapshots"), 3, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := snapshots.List()
	if err != nil || len(listed) == 0 {
		t.Fatalf("snapshot list = %v, error %v", listed, err)
	}
	path := filepath.Join(directory, "snapshots", "snapshots", listed[0].ID, "meta.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var metadata struct {
		raft.SnapshotMeta
		CRC []byte
	}
	if err := json.Unmarshal(raw, &metadata); err != nil {
		t.Fatal(err)
	}
	metadata.Configuration.Servers[0].Address = "different-address"
	raw, err = json.Marshal(metadata)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	_, restartedTransport := raft.NewInmemTransport(address)
	restarted, err := Open(testConfig(string(address), address, directory, restartedTransport, true))
	if restarted != nil {
		_ = restarted.Close()
	} else {
		_ = restartedTransport.Close()
	}
	if !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("opening with mismatched snapshot configuration: %v, want explicit recovery", err)
	}
}

func TestDynamicVoterMembershipAndLastVoterProtection(t *testing.T) {
	nodes, _, addresses := startTestCluster(t, 3)
	addVotersTolerantOfLeaderChange(t, nodes, addresses)
	leader := waitForClusterLeader(t, nodes)
	waitForVoterCount(t, leader, 3)

	// Remove a follower; the leader is elected dynamically and may be any node.
	var removedID string
	for _, node := range nodes {
		if node != leader {
			removedID = node.ID()
			break
		}
	}
	leader = removeVoterTolerantOfLeaderChange(t, nodes, removedID)
	waitForVoterCount(t, leader, 2)
	configuration, err := leader.Configuration(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var secondID string
	for _, server := range configuration.Servers {
		if server.ID != raft.ServerID(leader.ID()) {
			secondID = string(server.ID)
		}
	}
	if secondID == "" {
		t.Fatal("two-voter configuration did not include a second member")
	}
	leader = removeVoterTolerantOfLeaderChange(t, nodes, secondID)
	waitForVoterCount(t, leader, 1)
	if err := leader.RemoveVoter(context.Background(), leader.ID()); !errors.Is(err, ErrLastVoter) {
		t.Fatalf("removing last voter error = %v, want %v", err, ErrLastVoter)
	}
}

func TestMembershipReadsAndRetriesDoNotTreatPendingConfigurationAsCommitted(t *testing.T) {
	leaderAddress, leaderInmem := raft.NewInmemTransport("leader")
	followerAddress, followerTransport := raft.NewInmemTransport("follower")
	leaderInmem.Connect(followerAddress, followerTransport)
	followerTransport.Connect(leaderAddress, leaderInmem)
	leaderTransport := &blockedAppendTransport{InmemTransport: leaderInmem}
	leaderConfig := testConfig("leader", leaderAddress, filepath.Join(t.TempDir(), "leader"), leaderTransport, true)
	leaderConfig.HeartbeatTimeout = 2 * time.Second
	leaderConfig.ElectionTimeout = 2 * time.Second
	leaderConfig.LeaderLeaseTimeout = time.Second
	leader, err := Open(leaderConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		leaderTransport.block.Store(false)
		_ = leader.Close()
	})
	followerConfig := testConfig("follower", followerAddress, filepath.Join(t.TempDir(), "follower"), followerTransport, false)
	followerConfig.HeartbeatTimeout = 2 * time.Second
	followerConfig.ElectionTimeout = 2 * time.Second
	followerConfig.LeaderLeaseTimeout = time.Second
	follower, err := Open(followerConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = follower.Close() })
	waitForNodeLeader(t, leader)
	if err := leader.AddVoter(context.Background(), follower.ID(), string(followerAddress)); err != nil {
		t.Fatal(err)
	}
	waitForVoterCount(t, leader, 2)

	leaderTransport.block.Store(true)
	pending := leader.raft.AddVoter("pending", "pending", 0, time.Second)
	deadline := time.Now().Add(3 * time.Second)
	for {
		latest := leader.raft.GetConfiguration()
		if err := latest.Error(); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, server := range latest.Configuration().Servers {
			found = found || server.ID == "pending"
		}
		if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("configuration change did not become pending")
		}
		time.Sleep(10 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	_, err = leader.Configuration(ctx)
	cancel()
	if err == nil {
		t.Fatal("uncommitted voter appeared in a successful membership read")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 250*time.Millisecond)
	err = leader.AddVoter(ctx, "pending", "pending")
	cancel()
	if err == nil {
		t.Fatal("retry reported an uncommitted voter as successfully added")
	}
	leaderTransport.block.Store(false)
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	err = waitFuture(ctx, pending, true)
	cancel()
	if err != nil {
		t.Fatalf("commit pending voter after restoring replication: %v", err)
	}
}

func TestPartitionedMinorityCannotCommitMutations(t *testing.T) {
	nodes, transports, addresses := startTestCluster(t, 3)
	addVotersTolerantOfLeaderChange(t, nodes, addresses)
	leader := waitForClusterLeader(t, nodes)
	waitForVoterCount(t, leader, 3)
	minority := leader
	minorityIndex := indexOfNode(nodes, minority)
	if minorityIndex < 0 {
		t.Fatal("leader is not in the test cluster")
	}

	for index := range nodes {
		if index == minorityIndex {
			continue
		}
		transports[minorityIndex].Disconnect(addresses[index])
		transports[index].Disconnect(addresses[minorityIndex])
	}
	majority := make([]*Node, 0, 2)
	for index, node := range nodes {
		if index != minorityIndex {
			majority = append(majority, node)
		}
	}
	newLeader := waitForClusterLeader(t, majority)
	if newLeader.ID() == minority.ID() {
		t.Fatal("isolated voter retained leadership")
	}

	verifyCtx, verifyCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	err := minority.VerifyLeader(verifyCtx)
	verifyCancel()
	if err == nil {
		t.Fatal("isolated minority still verified leadership")
	}
	applyCtx, applyCancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	_, err = minority.Apply(applyCtx, Mutation{
		OperationID: "minority-write",
		Kind:        MutationPut,
		Key:         "tasks/minority",
		Value:       []byte("must-not-commit"),
	})
	applyCancel()
	if err == nil {
		t.Fatal("isolated minority committed a mutation")
	}

	readCtx, readCancel := context.WithTimeout(context.Background(), 2*time.Second)
	value, found, err := newLeader.Read(readCtx, "tasks/minority")
	readCancel()
	if err != nil {
		t.Fatal(err)
	}
	if found {
		t.Fatalf("minority mutation appeared in majority state: %q", value)
	}
}

// addVotersTolerantOfLeaderChange adds every follower as a voter. Membership
// changes can briefly cost the leader its lease on a loaded host; AddVoter is
// idempotent, so the request is retried against the current leader.
func addVotersTolerantOfLeaderChange(t *testing.T, nodes []*Node, addresses []raft.ServerAddress) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for index := 1; index < len(nodes); index++ {
		for {
			leader := waitForClusterLeader(t, nodes)
			err := leader.AddVoter(context.Background(), nodes[index].ID(), string(addresses[index]))
			if err == nil {
				break
			}
			if !errors.Is(err, raft.ErrLeadershipLost) && !errors.Is(err, ErrNotLeader) &&
				!errors.Is(err, raft.ErrLeadershipTransferInProgress) {
				t.Fatalf("add voter %s: %v", nodes[index].ID(), err)
			}
			if time.Now().After(deadline) {
				t.Fatalf("add voter %s: leadership kept changing: %v", nodes[index].ID(), err)
			}
		}
	}
}

// removeVoterTolerantOfLeaderChange removes id through the current leader.
// Slow runners can lose leadership while the configuration change commits, so
// the outcome is unknown; retry through the new leader, and accept
// ErrMemberNotFound once an earlier ambiguous attempt may have committed.
func removeVoterTolerantOfLeaderChange(t *testing.T, nodes []*Node, id string) *Node {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	ambiguous := false
	for {
		leader := waitForClusterLeader(t, nodes)
		err := leader.RemoveVoter(context.Background(), id)
		switch {
		case err == nil:
			leader = waitForClusterLeader(t, nodes)
			if leader.ID() != id {
				return leader
			}
			ambiguous = true
		case ambiguous && errors.Is(err, ErrMemberNotFound):
			return leader
		case errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, ErrNotLeader),
			errors.Is(err, raft.ErrLeadershipTransferInProgress):
			ambiguous = true
		default:
			t.Fatalf("remove voter %s: %v", id, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("remove voter %s: leadership kept changing: %v", id, err)
		}
	}
}

// applyOnLeaderTolerantOfChange runs apply on the current leader, retrying
// through the next leader while the attempt fails only because leadership
// moved. apply must be safe to repeat after an unknown outcome and must not
// call t.Fatal itself; the final error is returned for the caller to assert.
func applyOnLeaderTolerantOfChange(t *testing.T, nodes []*Node, apply func(leader *Node) error) error {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		err := apply(waitForClusterLeader(t, nodes))
		if !errors.Is(err, raft.ErrLeadershipLost) && !errors.Is(err, ErrNotLeader) &&
			!errors.Is(err, raft.ErrLeadershipTransferInProgress) {
			return err
		}
		if time.Now().After(deadline) {
			t.Fatalf("leadership kept changing: %v", err)
		}
	}
}

func startTestCluster(t *testing.T, count int) ([]*Node, []*raft.InmemTransport, []raft.ServerAddress) {
	t.Helper()
	transports := make([]*raft.InmemTransport, count)
	addresses := make([]raft.ServerAddress, count)
	for index := range transports {
		address := raft.ServerAddress(fmt.Sprintf("node-%d", index))
		addresses[index], transports[index] = raft.NewInmemTransport(address)
	}
	for i := range transports {
		for j := range transports {
			if i != j {
				transports[i].Connect(addresses[j], transports[j])
			}
		}
	}

	nodes := make([]*Node, count)
	for index := range nodes {
		node, err := Open(testConfig(
			fmt.Sprintf("node-%d", index),
			addresses[index],
			filepath.Join(t.TempDir(), fmt.Sprintf("node-%d", index)),
			transports[index],
			index == 0,
		))
		if err != nil {
			t.Fatalf("open node %d: %v", index, err)
		}
		nodes[index] = node
	}
	t.Cleanup(func() {
		for index, node := range nodes {
			if node == nil {
				continue
			}
			if err := node.Close(); err != nil {
				t.Errorf("close node %d: %v", index, err)
			}
		}
	})
	return nodes, transports, addresses
}

func testConfig(id string, address raft.ServerAddress, dataDir string, transport raft.Transport, bootstrap bool) Config {
	return Config{
		ID:                 id,
		Address:            string(address),
		ClusterID:          "test-cluster",
		DataDir:            dataDir,
		Bootstrap:          bootstrap,
		Transport:          transport,
		HeartbeatTimeout:   500 * time.Millisecond,
		ElectionTimeout:    500 * time.Millisecond,
		LeaderLeaseTimeout: 250 * time.Millisecond,
		CommitTimeout:      20 * time.Millisecond,
		EnqueueTimeout:     time.Second,
		MembershipTimeout:  2 * time.Second,
		SnapshotInterval:   5 * time.Second,
		SnapshotThreshold:  16,
		TrailingLogs:       8,
	}
}

func TestPeerIDForAddressUsesAppliedCommittedConfiguration(t *testing.T) {
	address := raft.ServerAddress("127.0.0.1:7400")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("address-owner", address, t.TempDir(), transport, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("close node: %v", err)
		}
	})
	waitForNodeLeader(t, node)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if peerID, ok := node.PeerIDForAddress(address); ok && peerID == node.ID() {
			break
		}
		if time.Now().After(deadline) {
			peerID, ok := node.PeerIDForAddress(address)
			t.Fatalf("resolved self address to %q, %t; want %q", peerID, ok, node.ID())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if peerID, ok := node.PeerIDForAddress("127.0.0.1:7401"); ok || peerID != "" {
		t.Fatalf("resolved unknown address to %q, %t", peerID, ok)
	}
}

func TestPeerIDForAddressResolvesPendingPeersBeforeCommit(t *testing.T) {
	address := raft.ServerAddress("127.0.0.1:7400")
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig("pending-owner", address, t.TempDir(), transport, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("close node: %v", err)
		}
	})
	waitForNodeLeader(t, node)

	if err := node.SetPendingPeer("joining-node", "127.0.0.1:7401"); err != nil {
		t.Fatal(err)
	}
	if peerID, ok := node.PeerIDForAddress("127.0.0.1:7401"); !ok || peerID != "joining-node" {
		t.Fatalf("pending address resolved to %q, %t; want joining-node", peerID, ok)
	}
	if err := node.SetPendingPeer("other-node", "127.0.0.1:7401"); err == nil {
		t.Fatal("duplicate pending address was accepted")
	}
	node.RemovePendingPeer("joining-node", "127.0.0.1:7401")
	if peerID, ok := node.PeerIDForAddress("127.0.0.1:7401"); ok || peerID != "" {
		t.Fatalf("removed pending address resolved to %q, %t", peerID, ok)
	}
}

// Leader waits allow about 30 rounds at the 500 ms test election timeout;
// hosted Windows runners need several rounds after membership changes.
const testLeaderWait = 15 * time.Second

func waitForNodeLeader(t *testing.T, node *Node) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testLeaderWait)
	defer cancel()
	for {
		if node.IsLeader() {
			verifyCtx, verifyCancel := context.WithTimeout(ctx, 300*time.Millisecond)
			err := node.VerifyLeader(verifyCtx)
			verifyCancel()
			if err == nil {
				return
			}
		}
		select {
		case <-ctx.Done():
			leaderID, leaderAddress := node.Leader()
			t.Fatalf("node %s did not become a quorum-backed leader: %v (state %s, leader hint %s at %s)", node.ID(), ctx.Err(), node.raft.State(), leaderID, leaderAddress)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func waitForClusterLeader(t *testing.T, nodes []*Node) *Node {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testLeaderWait)
	defer cancel()
	for {
		for _, node := range nodes {
			if !node.IsLeader() {
				continue
			}
			verifyCtx, verifyCancel := context.WithTimeout(ctx, 300*time.Millisecond)
			err := node.VerifyLeader(verifyCtx)
			verifyCancel()
			if err == nil {
				return node
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no quorum-backed leader found: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func waitForVoterCount(t *testing.T, leader *Node, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	for {
		configuration, err := leader.Configuration(ctx)
		if err == nil {
			voters := 0
			for _, server := range configuration.Servers {
				if server.Suffrage == raft.Voter {
					voters++
				}
			}
			if voters == count {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("voter count did not reach %d: %v", count, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func indexOfNode(nodes []*Node, target *Node) int {
	for index, node := range nodes {
		if node == target {
			return index
		}
	}
	return -1
}

func TestMutationInputValidation(t *testing.T) {
	for _, mutation := range []Mutation{
		{OperationID: "", Kind: MutationPut, Key: "key"},
		{OperationID: "op", Kind: MutationPut, Key: ""},
		{OperationID: "op", Kind: "unknown", Key: "key"},
	} {
		if err := validateMutation(mutation); err == nil {
			t.Fatalf("invalid mutation passed validation: %+v", mutation)
		}
	}
	if !errors.Is(ErrLastVoter, ErrLastVoter) {
		t.Fatal("last-voter sentinel is not comparable")
	}
}
