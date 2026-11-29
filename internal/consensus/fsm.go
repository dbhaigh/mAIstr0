package consensus

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/hashicorp/raft"
	"github.com/maistr0/maistr0/internal/closeutil"
)

const (
	MutationPut    = "put"
	MutationDelete = "delete"
	maxSnapshot    = 256 << 20
)

var ErrOperationIDReuse = errors.New("consensus: operation ID was reused with a different mutation")

type Mutation struct {
	OperationID string `json:"operation_id"`
	Kind        string `json:"kind"`
	Key         string `json:"key"`
	Value       []byte `json:"value,omitempty"`
}

type MutationResult struct {
	OperationID string `json:"operation_id"`
	Index       uint64 `json:"index"`
	Duplicate   bool   `json:"duplicate,omitempty"`
}

type appliedOperation struct {
	Fingerprint [sha256.Size]byte
	Index       uint64
}

type fsmResponse struct {
	Result MutationResult
	Error  string
}

type stateMachine struct {
	// mu protects the state and notification channel. Raft serializes state
	// transitions; the mutex is not held while the applied index is persisted.
	mu                  sync.RWMutex
	values              map[string][]byte
	operations          map[string]appliedOperation
	voters              map[string]bool
	configuration       *raft.Configuration
	configurationIndex  uint64
	appliedIndex        uint64
	replayThrough       uint64
	changed             chan struct{}
	persistAppliedIndex func(uint64) error
	storageErr          error
}

func newStateMachine() *stateMachine {
	return &stateMachine{
		values:     make(map[string][]byte),
		operations: make(map[string]appliedOperation),
		changed:    make(chan struct{}),
	}
}

func (f *stateMachine) Apply(entry *raft.Log) interface{} {
	if entry.Type != raft.LogCommand {
		return nil
	}
	var mutation Mutation
	if err := json.Unmarshal(entry.Data, &mutation); err != nil {
		return fsmResponse{Error: fmt.Sprintf("consensus: decode mutation: %v", err)}
	}
	if err := validateMutation(mutation); err != nil {
		return fsmResponse{Error: err.Error()}
	}
	raw, err := json.Marshal(mutation)
	if err != nil {
		return fsmResponse{Error: fmt.Sprintf("consensus: encode mutation: %v", err)}
	}
	fingerprint := sha256.Sum256(raw)

	alreadyApplied, err := f.prepareEntry(entry.Index)
	if err != nil {
		return fsmResponse{Error: err.Error()}
	}
	if alreadyApplied {
		return fsmResponse{Error: fmt.Sprintf("consensus: log index %d was already applied", entry.Index)}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.appliedIndex = entry.Index
	if mutation.Kind != mutationWorkerChallenge {
		if previous, exists := f.operations[mutation.OperationID]; exists {
			if previous.Fingerprint != fingerprint {
				return fsmResponse{Error: ErrOperationIDReuse.Error()}
			}
			return fsmResponse{Result: MutationResult{
				OperationID: mutation.OperationID,
				Index:       previous.Index,
				Duplicate:   true,
			}}
		}
	}

	switch mutation.Kind {
	case MutationPut:
		f.values[mutation.Key] = bytes.Clone(mutation.Value)
	case MutationDelete:
		delete(f.values, mutation.Key)
	case mutationAuthorizeWorker:
		if err := applyWorkerAuthorization(f.voters, mutation.Value); err != nil {
			return fsmResponse{Error: err.Error()}
		}
		f.values[mutation.Key] = bytes.Clone(mutation.Value)
	case mutationWorkerChallenge:
		if err := applyWorkerChallenge(f.values, f.voters, mutation.Value); err != nil {
			return fsmResponse{Error: err.Error()}
		}
		f.values[mutation.Key] = bytes.Clone(mutation.Value)
	}
	if mutation.Kind != mutationWorkerChallenge {
		f.operations[mutation.OperationID] = appliedOperation{Fingerprint: fingerprint, Index: entry.Index}
	}
	f.notifyLocked()
	return fsmResponse{Result: MutationResult{OperationID: mutation.OperationID, Index: entry.Index}}
}

// Raft calls Apply and StoreConfiguration serially; readers use mu separately.
func (f *stateMachine) prepareEntry(index uint64) (bool, error) {
	f.mu.Lock()
	if f.storageErr != nil {
		err := f.storageErr
		f.mu.Unlock()
		return false, err
	}
	if index <= f.appliedIndex {
		if index == f.replayThrough {
			f.replayThrough = 0
		}
		f.mu.Unlock()
		return true, nil
	}
	if f.replayThrough != 0 {
		f.storageErr = fmt.Errorf("%w: Raft replay did not reach restored index %d", ErrRaftRecoveryRequired, f.replayThrough)
		f.notifyLocked()
		err := f.storageErr
		f.mu.Unlock()
		return false, err
	}
	f.mu.Unlock()

	if f.persistAppliedIndex != nil {
		if err := f.persistAppliedIndex(index); err != nil {
			f.mu.Lock()
			f.storageErr = fmt.Errorf("consensus: persist applied index %d: %w", index, err)
			f.notifyLocked()
			err := f.storageErr
			f.mu.Unlock()
			return false, err
		}
	}
	return false, nil
}

func (f *stateMachine) StoreConfiguration(index uint64, configuration raft.Configuration) {
	voters, err := configurationVoters(configuration)
	if err != nil {
		f.mu.Lock()
		f.storageErr = fmt.Errorf("%w: invalid committed configuration: %w", ErrRaftRecoveryRequired, err)
		f.notifyLocked()
		f.mu.Unlock()
		return
	}
	alreadyApplied, err := f.prepareEntry(index)
	if err != nil || alreadyApplied {
		return
	}
	f.mu.Lock()
	f.appliedIndex = index
	f.voters = voters
	cloned := configuration.Clone()
	f.configuration = &cloned
	f.configurationIndex = index
	f.notifyLocked()
	f.mu.Unlock()
}

func configurationVoters(configuration raft.Configuration) (map[string]bool, error) {
	voters := make(map[string]bool)
	seen := make(map[raft.ServerID]bool, len(configuration.Servers))
	for _, server := range configuration.Servers {
		id := string(server.ID)
		if err := validateIdentifier("voter ID", id); err != nil || !utf8.ValidString(id) || seen[server.ID] {
			return nil, errors.New("consensus: invalid or duplicate configuration member ID")
		}
		seen[server.ID] = true
		switch server.Suffrage {
		case raft.Voter:
			voters[id] = true
		case raft.Nonvoter, raft.Staging:
		default:
			return nil, errors.New("consensus: invalid configuration suffrage")
		}
	}
	if len(voters) == 0 {
		return nil, errors.New("consensus: configuration has no voters")
	}
	return voters, nil
}

func validateMutation(mutation Mutation) error {
	if err := validateIdentifier("operation ID", mutation.OperationID); err != nil {
		return err
	}
	if err := validateIdentifier("mutation key", mutation.Key); err != nil {
		return err
	}
	switch mutation.Kind {
	case MutationPut:
	case MutationDelete:
		if len(mutation.Value) != 0 {
			return errors.New("consensus: delete mutation cannot contain a value")
		}
	case mutationAuthorizeWorker, mutationWorkerChallenge:
		return validateWorkerMutation(mutation)
	default:
		return fmt.Errorf("consensus: unsupported mutation kind %q", mutation.Kind)
	}
	if strings.HasPrefix(mutation.Key, workerFencePrefix) || strings.HasPrefix(mutation.OperationID, workerFencePrefix) {
		return errors.New("consensus: worker fence keys are reserved")
	}
	return nil
}

func (f *stateMachine) Read(key string) ([]byte, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	value, ok := f.values[key]
	return bytes.Clone(value), ok
}

func (f *stateMachine) ListPrefix(prefix string) map[string][]byte {
	f.mu.RLock()
	defer f.mu.RUnlock()
	values := make(map[string][]byte)
	for key, value := range f.values {
		if strings.HasPrefix(key, prefix) {
			values[key] = bytes.Clone(value)
		}
	}
	return values
}

func (f *stateMachine) readAndWatch(key, workerID, coordinatorID string) ([]byte, bool, bool, <-chan struct{}, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	value, ok := f.values[key]
	return bytes.Clone(value), ok, f.voters[workerID] && f.voters[coordinatorID], f.changed, f.storageErr
}

func (f *stateMachine) notifyLocked() {
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *stateMachine) StorageError() error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.storageErr
}

func (f *stateMachine) committedConfiguration() (raft.Configuration, uint64, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.storageErr != nil {
		return raft.Configuration{}, 0, f.storageErr
	}
	if f.configuration == nil || f.configurationIndex == 0 {
		return raft.Configuration{}, 0, fmt.Errorf("%w: committed voter configuration is unavailable", ErrRaftRecoveryRequired)
	}
	return f.configuration.Clone(), f.configurationIndex, nil
}

func (f *stateMachine) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	if f.storageErr != nil {
		err := f.storageErr
		f.mu.RUnlock()
		return nil, fmt.Errorf("consensus: cannot snapshot failed state machine: %w", err)
	}
	if f.replayThrough != 0 {
		index := f.replayThrough
		f.mu.RUnlock()
		return nil, fmt.Errorf("consensus: cannot snapshot before Raft replays restored index %d", index)
	}
	snapshot := stateSnapshot{
		Values:             make(map[string][]byte, len(f.values)),
		Operations:         make(map[string]appliedOperation, len(f.operations)),
		Voters:             maps.Clone(f.voters),
		ConfigurationIndex: f.configurationIndex,
		AppliedIndex:       f.appliedIndex,
	}
	if f.configuration != nil {
		cloned := f.configuration.Clone()
		snapshot.Configuration = &cloned
	}
	for key, value := range f.values {
		snapshot.Values[key] = bytes.Clone(value)
	}
	for operationID, operation := range f.operations {
		snapshot.Operations[operationID] = operation
	}
	f.mu.RUnlock()
	return snapshot, nil
}

func (f *stateMachine) Restore(reader io.ReadCloser) error {
	defer closeutil.Discard(reader)
	raw, err := io.ReadAll(io.LimitReader(reader, maxSnapshot+1))
	if err != nil {
		return fmt.Errorf("consensus: read state snapshot: %w", err)
	}
	if len(raw) > maxSnapshot {
		return fmt.Errorf("consensus: state snapshot exceeds %d bytes", maxSnapshot)
	}
	var snapshot stateSnapshot
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := decoder.Decode(&snapshot); err != nil {
		return fmt.Errorf("consensus: decode state snapshot: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("consensus: state snapshot contains trailing data")
		}
		return fmt.Errorf("consensus: decode state snapshot trailing data: %w", err)
	}
	if snapshot.Values == nil {
		snapshot.Values = make(map[string][]byte)
	}
	if snapshot.Operations == nil {
		snapshot.Operations = make(map[string]appliedOperation)
	}
	for id, voter := range snapshot.Voters {
		if err := validateIdentifier("snapshot voter ID", id); err != nil || !utf8.ValidString(id) || !voter {
			return errors.New("consensus: invalid snapshot voter")
		}
	}
	if snapshot.Configuration != nil {
		voters, err := configurationVoters(*snapshot.Configuration)
		if err != nil || snapshot.ConfigurationIndex == 0 || snapshot.ConfigurationIndex > snapshot.AppliedIndex ||
			(snapshot.Voters != nil && !maps.Equal(snapshot.Voters, voters)) {
			return errors.New("consensus: invalid snapshot configuration")
		}
		snapshot.Voters = voters
	} else if snapshot.ConfigurationIndex != 0 {
		return errors.New("consensus: snapshot configuration is missing")
	}
	f.mu.Lock()
	f.values = snapshot.Values
	f.operations = snapshot.Operations
	f.voters = snapshot.Voters
	f.configuration = snapshot.Configuration
	f.configurationIndex = snapshot.ConfigurationIndex
	f.appliedIndex = snapshot.AppliedIndex
	f.replayThrough = 0
	f.notifyLocked()
	f.mu.Unlock()
	return nil
}

type stateSnapshot struct {
	Values             map[string][]byte           `json:"values"`
	Operations         map[string]appliedOperation `json:"operations"`
	Voters             map[string]bool             `json:"voters,omitempty"`
	Configuration      *raft.Configuration         `json:"configuration,omitempty"`
	ConfigurationIndex uint64                      `json:"configuration_index,omitempty"`
	AppliedIndex       uint64                      `json:"applied_index,omitempty"`
}

func (f *stateMachine) setSnapshotMetadata(snapshot *raft.SnapshotMeta) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.appliedIndex > snapshot.Index {
		return fmt.Errorf("%w: state snapshot applied index exceeds its Raft index", ErrRaftRecoveryRequired)
	}
	if snapshot.Version > 0 {
		if snapshot.ConfigurationIndex == 0 || snapshot.ConfigurationIndex > snapshot.Index {
			return fmt.Errorf("%w: invalid snapshot configuration index", ErrRaftRecoveryRequired)
		}
		voters, err := configurationVoters(snapshot.Configuration)
		if err != nil {
			return fmt.Errorf("%w: invalid snapshot configuration: %w", ErrRaftRecoveryRequired, err)
		}
		if f.voters != nil && !maps.Equal(f.voters, voters) {
			return fmt.Errorf("%w: snapshot voter configuration does not match Raft metadata", ErrRaftRecoveryRequired)
		}
		if f.configuration != nil && (f.configurationIndex != snapshot.ConfigurationIndex ||
			!equalConfigurations(*f.configuration, snapshot.Configuration)) {
			return fmt.Errorf("%w: snapshot configuration does not match Raft metadata", ErrRaftRecoveryRequired)
		}
		f.voters = voters
		cloned := snapshot.Configuration.Clone()
		f.configuration = &cloned
		f.configurationIndex = snapshot.ConfigurationIndex
	}
	f.appliedIndex = snapshot.Index
	return nil
}

func equalConfigurations(a, b raft.Configuration) bool {
	if len(a.Servers) != len(b.Servers) {
		return false
	}
	servers := make(map[raft.ServerID]raft.Server, len(a.Servers))
	for _, server := range a.Servers {
		servers[server.ID] = server
	}
	for _, server := range b.Servers {
		if previous, found := servers[server.ID]; !found || previous != server {
			return false
		}
	}
	return true
}

func (f *stateMachine) prepareForReplay(snapshotIndex uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.appliedIndex > snapshotIndex {
		f.replayThrough = f.appliedIndex
	}
}

func (s stateSnapshot) Persist(sink raft.SnapshotSink) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return errors.Join(fmt.Errorf("consensus: encode state snapshot: %w", err), sink.Cancel())
	}
	if _, err := sink.Write(raw); err != nil {
		return errors.Join(fmt.Errorf("consensus: write state snapshot: %w", err), sink.Cancel())
	}
	if err := sink.Close(); err != nil {
		return fmt.Errorf("consensus: close state snapshot: %w", err)
	}
	return nil
}

func (stateSnapshot) Release() {}
