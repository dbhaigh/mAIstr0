package quorum

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/maistr0/maistr0/internal/consensus"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

const testOrchestratorID = "orchestrator-test"

type testHost string

func (h testHost) SelfID() string { return string(h) }

type membershipFixture struct {
	members  *Membership
	identity *peeridentity.Identity
}

func newMembershipFixture(t *testing.T, voterIDs ...string) (membershipFixture, *peeridentity.Identity, *fakeConsensus) {
	t.Helper()
	identity := testIdentity(t, testOrchestratorID)
	localNode := testIdentity(t, "quorum-local-node")
	replicated := newFakeConsensus(localNode.ID(), voterIDs...)
	members := New(testHost(testOrchestratorID), identity, replicated, localNode, localNode.ID())
	return membershipFixture{members: members, identity: identity}, localNode, replicated
}

func testIdentity(t *testing.T, id string) *peeridentity.Identity {
	t.Helper()
	identity, err := peeridentity.Open(filepath.Join(t.TempDir(), id+".json"), id)
	if err != nil {
		t.Fatal(err)
	}
	return identity
}

type fakeConsensus struct {
	mu             sync.Mutex
	values         map[string][]byte
	operations     map[string][sha256.Size]byte
	configuration  raft.Configuration
	removeCalls    []string
	addCalls       []string
	applyErr       error
	addErr         error
	prefixErr      error
	prefixFailures int
	prefixCalls    int
	pendingPeers   map[string]string
}

func newFakeConsensus(localNodeID string, members ...string) *fakeConsensus {
	servers := make([]raft.Server, 0, len(members)+1)
	servers = append(servers, raft.Server{ID: raft.ServerID(localNodeID), Address: raft.ServerAddress(localNodeID), Suffrage: raft.Voter})
	for _, id := range members {
		servers = append(servers, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(id), Suffrage: raft.Voter})
	}
	return &fakeConsensus{
		values: make(map[string][]byte), operations: make(map[string][sha256.Size]byte),
		pendingPeers:  make(map[string]string),
		configuration: raft.Configuration{Servers: servers},
	}
}

func (f *fakeConsensus) Read(ctx context.Context, key string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	value, ok := f.values[key]
	return append([]byte(nil), value...), ok, nil
}

func (f *fakeConsensus) ClusterID() string { return "test-cluster" }

func (f *fakeConsensus) ListPrefix(ctx context.Context, prefix string) (map[string][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prefixCalls++
	if f.prefixFailures > 0 {
		f.prefixFailures--
		return nil, f.prefixErr
	}
	result := make(map[string][]byte)
	for key, value := range f.values {
		if strings.HasPrefix(key, prefix) {
			result[key] = append([]byte(nil), value...)
		}
	}
	return result, nil
}

func (f *fakeConsensus) Apply(ctx context.Context, mutation consensus.Mutation) (consensus.MutationResult, error) {
	if err := ctx.Err(); err != nil {
		return consensus.MutationResult{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.applyErr != nil {
		return consensus.MutationResult{}, f.applyErr
	}
	fingerprint := sha256.Sum256(append(append([]byte(mutation.Kind+"\x00"+mutation.Key+"\x00"), []byte(mutation.OperationID)...), mutation.Value...))
	if previous, ok := f.operations[mutation.OperationID]; ok {
		if previous != fingerprint {
			return consensus.MutationResult{}, consensus.ErrOperationIDReuse
		}
		return consensus.MutationResult{OperationID: mutation.OperationID, Duplicate: true}, nil
	}
	f.operations[mutation.OperationID] = fingerprint
	f.values[mutation.Key] = append([]byte(nil), mutation.Value...)
	return consensus.MutationResult{OperationID: mutation.OperationID}, nil
}

func (f *fakeConsensus) Configuration(ctx context.Context) (raft.Configuration, error) {
	if err := ctx.Err(); err != nil {
		return raft.Configuration{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.configuration.Clone(), nil
}

func (f *fakeConsensus) RemoveVoter(ctx context.Context, nodeID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for index, member := range f.configuration.Servers {
		if string(member.ID) == nodeID && member.Suffrage == raft.Voter {
			if len(f.configuration.Servers) <= 1 {
				return consensus.ErrLastVoter
			}
			f.configuration.Servers = append(f.configuration.Servers[:index], f.configuration.Servers[index+1:]...)
			f.removeCalls = append(f.removeCalls, nodeID)
			return nil
		}
	}
	return consensus.ErrMemberNotFound
}

func (f *fakeConsensus) AddVoter(ctx context.Context, nodeID, address string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.addErr != nil {
		return f.addErr
	}
	for _, member := range f.configuration.Servers {
		if string(member.ID) == nodeID {
			if string(member.Address) != address {
				return errors.New("fake consensus: voter address conflict")
			}
			return nil
		}
	}
	f.configuration.Servers = append(f.configuration.Servers, raft.Server{
		ID: raft.ServerID(nodeID), Address: raft.ServerAddress(address), Suffrage: raft.Voter,
	})
	f.addCalls = append(f.addCalls, nodeID)
	return nil
}

func (f *fakeConsensus) SetPendingPeer(nodeID, address string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for existingID, existingAddress := range f.pendingPeers {
		if existingID == nodeID && existingAddress != address {
			return errors.New("fake consensus: peer already has a different pending address")
		}
		if existingAddress == address && existingID != nodeID {
			return errors.New("fake consensus: pending address already belongs to another peer")
		}
	}
	f.pendingPeers[nodeID] = address
	return nil
}

func (f *fakeConsensus) RemovePendingPeer(nodeID, address string) {
	f.mu.Lock()
	if f.pendingPeers[nodeID] == address {
		delete(f.pendingPeers, nodeID)
	}
	f.mu.Unlock()
}

func (f *fakeConsensus) seedRecord(record Record) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	f.values[recordKey(record.NodeID)] = raw
	return nil
}

func TestQuorumVoterPromotionIsPendingThenCommittedAndIdempotent(t *testing.T) {
	node := testIdentity(t, "quorum-promoted-node")
	fixture, localNode, membership := newMembershipFixture(t)
	membership.addErr = errors.New("candidate is not online")
	err := fixture.members.PromoteVoter(
		context.Background(), node.ID(), node.CertificatePEM(),
		"https://node.example:7451", "192.0.2.20:7454", false,
	)
	if err == nil {
		t.Fatal("promotion succeeded while the candidate was unavailable")
	}
	pending, found, err := fixture.members.Read(context.Background(), node.ID())
	if err != nil || !found || pending.State != StatePending {
		t.Fatalf("pending membership = %#v, found %t, err %v", pending, found, err)
	}
	if !fixture.identity.IsTrustedID(node.ID()) || localNode.TrustedPeers()[node.ID()] == "" {
		t.Fatal("pending candidate was not pinned on both local trust rosters")
	}
	if membership.pendingPeers[node.ID()] != "192.0.2.20:7454" {
		t.Fatalf("pending Raft peers = %v", membership.pendingPeers)
	}

	membership.mu.Lock()
	membership.addErr = nil
	membership.mu.Unlock()
	if err := fixture.members.PromoteVoter(
		context.Background(), node.ID(), node.CertificatePEM(),
		"https://node.example:7451", "192.0.2.20:7454", false,
	); err != nil {
		t.Fatalf("retry promotion after candidate came online: %v", err)
	}
	active, found, err := fixture.members.Read(context.Background(), node.ID())
	if err != nil || !found || active.State != StateActive ||
		active.Generation != pending.Generation {
		t.Fatalf("active membership = %#v, found %t, err %v", active, found, err)
	}
	if !HasVoter(membership.configuration, node.ID()) {
		t.Fatal("candidate is not a committed voter")
	}
	if _, ok := membership.pendingPeers[node.ID()]; ok {
		t.Fatal("committed voter retained a pending transport mapping")
	}
	if err := fixture.members.PromoteVoter(
		context.Background(), node.ID(), node.CertificatePEM(),
		"https://node.example:7451", "192.0.2.20:7454", false,
	); err != nil {
		t.Fatalf("idempotent promotion retry: %v", err)
	}
	if len(membership.addCalls) != 1 {
		t.Fatalf("AddVoter calls = %v, want one", membership.addCalls)
	}
}

func TestQuorumStartupReconcilesPendingVoterEnrollment(t *testing.T) {
	node := testIdentity(t, "quorum-pending-reconcile")
	fixture, localNode, membership := newMembershipFixture(t)
	record := Record{
		Version: recordVersion, NodeID: node.ID(), Generation: 1,
		State: StatePending, CertificatePEM: node.CertificatePEM(),
		Role: "node", Address: "https://node.example:7451", RaftAddress: "192.0.2.21:7454",
	}
	if err := membership.seedRecord(record); err != nil {
		t.Fatal(err)
	}
	if err := fixture.members.Reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile pending enrollment: %v", err)
	}
	if !fixture.identity.IsTrustedID(node.ID()) || localNode.TrustedPeers()[node.ID()] == "" {
		t.Fatal("startup did not restore pending candidate trust")
	}
	if membership.pendingPeers[node.ID()] != record.RaftAddress {
		t.Fatalf("restored pending peers = %v", membership.pendingPeers)
	}
	if HasVoter(membership.configuration, node.ID()) {
		t.Fatal("startup promoted a pending voter without explicit operator approval")
	}
}

func TestQuorumStartupReconcilesCommittedTrustAndRejectsLegacyPins(t *testing.T) {
	node := testIdentity(t, "quorum-reconcile-node")
	fixture, localNode, _ := newMembershipFixture(t, node.ID())
	record := Record{
		Version: recordVersion, NodeID: node.ID(), Generation: 1,
		State: StateActive, CertificatePEM: node.CertificatePEM(), Role: "node",
	}
	if err := fixture.members.apply(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	if err := fixture.members.Reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile committed membership: %v", err)
	}
	if !fixture.identity.IsTrustedID(node.ID()) || localNode.TrustedPeers()[node.ID()] == "" {
		t.Fatal("startup did not restore committed peer trust")
	}

	legacy := testIdentity(t, "quorum-legacy-pin")
	if err := fixture.identity.TrustPeer(legacy.ID(), legacy.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := fixture.members.Reconcile(context.Background()); err == nil {
		t.Fatal("startup accepted an unmanaged legacy peer pin")
	}
}

func TestQuorumStartupRetriesUntilCommittedMembershipIsReadable(t *testing.T) {
	fixture, _, membership := newMembershipFixture(t)
	membership.prefixErr = consensus.ErrNotLeader
	membership.prefixFailures = 2
	if err := fixture.members.Reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile after transient leadership errors: %v", err)
	}
	if membership.prefixCalls < 3 {
		t.Fatalf("membership reads = %d, want at least 3 after retries", membership.prefixCalls)
	}
}

func TestDecodeQuorumMembershipRejectsKeyMismatch(t *testing.T) {
	raw, err := json.Marshal(Record{
		Version: recordVersion, NodeID: "node-a", Generation: 1,
		State: StateRevoked,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeRecord(recordKey("node-b"), raw); err == nil {
		t.Fatal("decoder accepted a record stored under another node's key")
	}
}

func TestNextMembershipGenerationDetectsOverflow(t *testing.T) {
	if _, err := nextGeneration(^uint64(0)); err == nil {
		t.Fatal("generation overflow was accepted")
	}
	if got, err := nextGeneration(2); err != nil || got != 3 {
		t.Fatalf("next generation = %d, err = %v", got, err)
	}
}
