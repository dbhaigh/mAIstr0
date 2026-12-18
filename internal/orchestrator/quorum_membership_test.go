package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/maistr0/maistr0/internal/cluster"
	"github.com/maistr0/maistr0/internal/consensus"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

type fakeQuorumMembership struct {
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

func newFakeQuorumMembership(localNodeID string, members ...string) *fakeQuorumMembership {
	servers := make([]raft.Server, 0, len(members)+1)
	servers = append(servers, raft.Server{ID: raft.ServerID(localNodeID), Address: raft.ServerAddress(localNodeID), Suffrage: raft.Voter})
	for _, id := range members {
		servers = append(servers, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(id), Suffrage: raft.Voter})
	}
	return &fakeQuorumMembership{
		values: make(map[string][]byte), operations: make(map[string][sha256.Size]byte),
		pendingPeers:  make(map[string]string),
		configuration: raft.Configuration{Servers: servers},
	}
}

func (f *fakeQuorumMembership) Read(ctx context.Context, key string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	value, ok := f.values[key]
	return append([]byte(nil), value...), ok, nil
}

func (f *fakeQuorumMembership) ClusterID() string { return "test-cluster" }

func (f *fakeQuorumMembership) ListPrefix(ctx context.Context, prefix string) (map[string][]byte, error) {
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

func (f *fakeQuorumMembership) Apply(ctx context.Context, mutation consensus.Mutation) (consensus.MutationResult, error) {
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

func (f *fakeQuorumMembership) Configuration(ctx context.Context) (raft.Configuration, error) {
	if err := ctx.Err(); err != nil {
		return raft.Configuration{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.configuration.Clone(), nil
}

func (f *fakeQuorumMembership) RemoveVoter(ctx context.Context, nodeID string) error {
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

func (f *fakeQuorumMembership) AddVoter(ctx context.Context, nodeID, address string) error {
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

func (f *fakeQuorumMembership) SetPendingPeer(nodeID, address string) error {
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

func (f *fakeQuorumMembership) RemovePendingPeer(nodeID, address string) {
	f.mu.Lock()
	if f.pendingPeers[nodeID] == address {
		delete(f.pendingPeers, nodeID)
	}
	f.mu.Unlock()
}

func newQuorumMembershipFixture(t *testing.T, voterIDs ...string) (trustFixture, *peeridentity.Identity, *fakeQuorumMembership) {
	t.Helper()
	fixture := newTrustFixture(t)
	localNode := trustNode(t, "quorum-local-node")
	membership := newFakeQuorumMembership(localNode.ID(), voterIDs...)
	fixture.srv.SetQuorumMode(true)
	fixture.srv.SetQuorumReadOnly(true)
	if err := fixture.srv.SetQuorumMembership(membership, localNode.ID(), localNode); err != nil {
		t.Fatal(err)
	}
	return fixture, localNode, membership
}

func TestQuorumPairingCommitsBeforeTrustAndRetriesWithoutReusingPIN(t *testing.T) {
	node := trustNode(t, "quorum-pairing-node")
	fixture, localNode, membership := newQuorumMembershipFixture(t)
	request := nodeJoin(node, fixture.pin)

	first := trustJoin(t, fixture.srv.Mux(), request)
	if first.Code != http.StatusOK {
		t.Fatalf("first pairing returned %d: %s", first.Code, first.Body.String())
	}
	record, found, err := fixture.srv.quorum.readMember(context.Background(), node.ID())
	if err != nil || !found || record.State != quorumMemberActive {
		t.Fatalf("committed membership = %#v, found %t, err %v", record, found, err)
	}
	if !fixture.identity.IsTrustedID(node.ID()) || localNode.TrustedPeers()[node.ID()] == "" {
		t.Fatal("committed peer was not applied to both trust rosters")
	}
	if len(membership.operations) != 2 {
		t.Fatalf("membership commits = %d, want pending and active commits", len(membership.operations))
	}

	retry := trustJoin(t, fixture.srv.Mux(), request)
	if retry.Code != http.StatusOK {
		t.Fatalf("retry with consumed PIN returned %d: %s", retry.Code, retry.Body.String())
	}
	if len(membership.operations) != 2 {
		t.Fatalf("retry created another membership command: %d operations", len(membership.operations))
	}
}

func TestQuorumPairingAdmitsNewVoterBeforeConsumingPIN(t *testing.T) {
	node := trustNode(t, "quorum-unadmitted-node")
	fixture, _, membership := newQuorumMembershipFixture(t)
	response := trustJoin(t, fixture.srv.Mux(), nodeJoin(node, fixture.pin))
	if response.Code != http.StatusOK {
		t.Fatalf("new voter pairing returned %d, want 200: %s", response.Code, response.Body.String())
	}
	if !fixture.identity.IsTrustedID(node.ID()) || !hasVoter(membership.configuration, node.ID()) {
		t.Fatal("new node was not trusted and admitted as a voter")
	}
	if fixture.identity.ConsumePairingPIN(fixture.pin) {
		t.Fatal("successful voter admission did not consume the one-time PIN")
	}
}

func TestQuorumPairingRejectsInvalidAddressBeforeConsumingPIN(t *testing.T) {
	node := trustNode(t, "quorum-invalid-address-node")
	fixture, _, membership := newQuorumMembershipFixture(t)
	request := nodeJoin(node, fixture.pin)
	request.PeerAddr = "http://node.example:7451"
	response := trustJoin(t, fixture.srv.Mux(), request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("pairing with invalid address returned %d, want 400: %s", response.Code, response.Body.String())
	}
	if !fixture.identity.ConsumePairingPIN(fixture.pin) {
		t.Fatal("invalid address consumed the one-time PIN")
	}
	if len(membership.values) != 0 || fixture.identity.IsTrustedID(node.ID()) {
		t.Fatal("invalid address changed replicated membership or trust")
	}
}

func TestQuorumPairingConsensusFailureLeavesTrustUnchanged(t *testing.T) {
	node := trustNode(t, "quorum-failed-node")
	fixture, localNode, membership := newQuorumMembershipFixture(t, node.ID())
	membership.applyErr = errors.New("quorum unavailable")
	response := trustJoin(t, fixture.srv.Mux(), nodeJoin(node, fixture.pin))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("pairing with failed commit returned %d, want 503: %s", response.Code, response.Body.String())
	}
	if fixture.identity.IsTrustedID(node.ID()) || localNode.TrustedPeers()[node.ID()] != "" {
		t.Fatal("peer trust changed before the consensus commit")
	}
}

func TestQuorumEjectRemovesVoterBeforeRevokingTrust(t *testing.T) {
	node := trustNode(t, "quorum-ejected-node")
	fixture, localNode, membership := newQuorumMembershipFixture(t, node.ID())
	record, err := fixture.srv.quorum.admitMember(context.Background(), node.ID(), node.CertificatePEM(), "https://node.example:7451")
	if err != nil {
		t.Fatal(err)
	}
	fixture.srv.registry.Upsert(cluster.NodeStatus{ID: node.ID(), Address: "https://node.example:7451"})

	response := serveNodeHandlerRequest(fixture.srv, http.MethodPost, "/api/nodes/"+node.ID()+"/eject", "")
	if response.Code != http.StatusNoContent {
		t.Fatalf("eject returned %d: %s", response.Code, response.Body.String())
	}
	revoked, found, err := fixture.srv.quorum.readMember(context.Background(), node.ID())
	if err != nil || !found || revoked.State != quorumMemberRevoked ||
		revoked.Generation != record.Generation+1 {
		t.Fatalf("revoked membership = %#v, found %t, err %v", revoked, found, err)
	}
	if fixture.identity.IsTrustedID(node.ID()) || localNode.TrustedPeers()[node.ID()] != "" {
		t.Fatal("ejected peer remains trusted")
	}
	if _, ok := fixture.srv.registry.Get(node.ID()); ok {
		t.Fatal("ejected node remains registered")
	}
	if !reflect.DeepEqual(membership.removeCalls, []string{node.ID()}) {
		t.Fatalf("removed voters = %v, want %q", membership.removeCalls, node.ID())
	}

	retry := serveNodeHandlerRequest(fixture.srv, http.MethodPost, "/api/nodes/"+node.ID()+"/eject", "")
	if retry.Code != http.StatusNoContent {
		t.Fatalf("idempotent eject retry returned %d: %s", retry.Code, retry.Body.String())
	}
	again, _, err := fixture.srv.quorum.readMember(context.Background(), node.ID())
	if err != nil || again.Generation != revoked.Generation {
		t.Fatalf("repeat eject changed generation: record=%#v err=%v", again, err)
	}
}

func TestQuorumEjectedNodeRequiresPINToReenter(t *testing.T) {
	node := trustNode(t, "quorum-reenter-node")
	fixture, localNode, membership := newQuorumMembershipFixture(t, node.ID())
	if _, err := fixture.srv.quorum.admitMember(context.Background(), node.ID(), node.CertificatePEM(), "https://node.example:7451"); err != nil {
		t.Fatal(err)
	}
	if err := fixture.srv.quorum.revokeMember(context.Background(), node.ID()); err != nil {
		t.Fatal(err)
	}
	if response := trustJoin(t, fixture.srv.Mux(), nodeJoin(node, "")); response.Code != http.StatusForbidden {
		t.Fatalf("PIN-less quorum rejoin: %d %s", response.Code, response.Body.String())
	}
	if hasVoter(membership.configuration, node.ID()) {
		t.Fatal("rejected node became a voter")
	}
	if response := trustJoin(t, fixture.srv.Mux(), nodeJoin(node, fixture.pin)); response.Code != http.StatusOK {
		t.Fatalf("authorized quorum rejoin: %d %s", response.Code, response.Body.String())
	}
	if !hasVoter(membership.configuration, node.ID()) || !fixture.identity.IsTrustedID(node.ID()) || !localNode.IsTrustedID(node.ID()) {
		t.Fatal("authorized node was not restored to the voter and trust rosters")
	}
	if len(fixture.identity.BlockedNodeIDs()) != 0 || len(localNode.BlockedNodeIDs()) != 0 {
		t.Fatal("committed reauthorization did not clear the blocklists")
	}
}

func TestQuorumVoterPromotionIsPendingThenCommittedAndIdempotent(t *testing.T) {
	node := trustNode(t, "quorum-promoted-node")
	fixture, localNode, membership := newQuorumMembershipFixture(t)
	membership.addErr = errors.New("candidate is not online")
	err := fixture.srv.quorum.promoteVoter(
		context.Background(), node.ID(), node.CertificatePEM(),
		"https://node.example:7451", "192.0.2.20:7454", false,
	)
	if err == nil {
		t.Fatal("promotion succeeded while the candidate was unavailable")
	}
	pending, found, err := fixture.srv.quorum.readMember(context.Background(), node.ID())
	if err != nil || !found || pending.State != quorumMemberPending {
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
	if err := fixture.srv.quorum.promoteVoter(
		context.Background(), node.ID(), node.CertificatePEM(),
		"https://node.example:7451", "192.0.2.20:7454", false,
	); err != nil {
		t.Fatalf("retry promotion after candidate came online: %v", err)
	}
	active, found, err := fixture.srv.quorum.readMember(context.Background(), node.ID())
	if err != nil || !found || active.State != quorumMemberActive ||
		active.Generation != pending.Generation {
		t.Fatalf("active membership = %#v, found %t, err %v", active, found, err)
	}
	if !hasVoter(membership.configuration, node.ID()) {
		t.Fatal("candidate is not a committed voter")
	}
	if _, ok := membership.pendingPeers[node.ID()]; ok {
		t.Fatal("committed voter retained a pending transport mapping")
	}
	if err := fixture.srv.quorum.promoteVoter(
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
	node := trustNode(t, "quorum-pending-reconcile")
	fixture, localNode, membership := newQuorumMembershipFixture(t)
	record := quorumPeerMembership{
		Version: quorumMembershipVersion, NodeID: node.ID(), Generation: 1,
		State: quorumMemberPending, CertificatePEM: node.CertificatePEM(),
		Role: "node", Address: "https://node.example:7451", RaftAddress: "192.0.2.21:7454",
	}
	if err := membership.seedRecord(record); err != nil {
		t.Fatal(err)
	}
	if err := fixture.srv.ReconcileQuorumMembership(context.Background()); err != nil {
		t.Fatalf("reconcile pending enrollment: %v", err)
	}
	if !fixture.identity.IsTrustedID(node.ID()) || localNode.TrustedPeers()[node.ID()] == "" {
		t.Fatal("startup did not restore pending candidate trust")
	}
	if membership.pendingPeers[node.ID()] != record.RaftAddress {
		t.Fatalf("restored pending peers = %v", membership.pendingPeers)
	}
	if hasVoter(membership.configuration, node.ID()) {
		t.Fatal("startup promoted a pending voter without explicit operator approval")
	}
}

func TestQuorumStartupReconcilesCommittedTrustAndRejectsLegacyPins(t *testing.T) {
	node := trustNode(t, "quorum-reconcile-node")
	fixture, localNode, _ := newQuorumMembershipFixture(t, node.ID())
	record := quorumPeerMembership{
		Version: quorumMembershipVersion, NodeID: node.ID(), Generation: 1,
		State: quorumMemberActive, CertificatePEM: node.CertificatePEM(), Role: "node",
	}
	if err := fixture.srv.quorum.applyMembership(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	if err := fixture.srv.ReconcileQuorumMembership(context.Background()); err != nil {
		t.Fatalf("reconcile committed membership: %v", err)
	}
	if !fixture.identity.IsTrustedID(node.ID()) || localNode.TrustedPeers()[node.ID()] == "" {
		t.Fatal("startup did not restore committed peer trust")
	}

	legacy := trustNode(t, "quorum-legacy-pin")
	if err := fixture.identity.TrustPeer(legacy.ID(), legacy.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := fixture.srv.ReconcileQuorumMembership(context.Background()); err == nil {
		t.Fatal("startup accepted an unmanaged legacy peer pin")
	}
}

func TestQuorumStartupRetriesUntilCommittedMembershipIsReadable(t *testing.T) {
	fixture, _, membership := newQuorumMembershipFixture(t)
	membership.prefixErr = consensus.ErrNotLeader
	membership.prefixFailures = 2
	if err := fixture.srv.ReconcileQuorumMembership(context.Background()); err != nil {
		t.Fatalf("reconcile after transient leadership errors: %v", err)
	}
	if membership.prefixCalls < 3 {
		t.Fatalf("membership reads = %d, want at least 3 after retries", membership.prefixCalls)
	}
}

func TestQuorumRegistrationRequiresCommittedMatchingMembership(t *testing.T) {
	node := trustNode(t, "quorum-registration-node")
	fixture, _, _ := newQuorumMembershipFixture(t, node.ID())
	otherCertificate := trustNode(t, node.ID())
	status, err := json.Marshal(cluster.NodeStatus{ID: node.ID(), Address: "https://node.example:7451"})
	if err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(http.MethodPost, "/api/nodes/register", strings.NewReader(string(status)))
	request.TLS = trustTLS(t, node)
	response := httptest.NewRecorder()
	fixture.srv.handleRegister(response, request)
	if response.Code != http.StatusForbidden {
		t.Fatalf("registration without committed membership returned %d, want 403: %s", response.Code, response.Body.String())
	}

	if _, err := fixture.srv.quorum.admitMember(
		context.Background(), node.ID(), node.CertificatePEM(), "https://node.example:7451",
	); err != nil {
		t.Fatal(err)
	}
	request = httptest.NewRequest(http.MethodPost, "/api/nodes/register", strings.NewReader(string(status)))
	request.TLS = trustTLS(t, otherCertificate)
	response = httptest.NewRecorder()
	fixture.srv.handleRegister(response, request)
	if response.Code != http.StatusForbidden {
		t.Fatalf("registration with mismatched certificate returned %d, want 403: %s", response.Code, response.Body.String())
	}

	request = httptest.NewRequest(http.MethodPost, "/api/nodes/register", strings.NewReader(string(status)))
	request.TLS = trustTLS(t, node)
	response = httptest.NewRecorder()
	fixture.srv.handleRegister(response, request)
	if response.Code != http.StatusNoContent {
		t.Fatalf("committed member registration returned %d, want 204: %s", response.Code, response.Body.String())
	}
}

func TestQuorumModeWithoutMembershipRejectsMembershipChanges(t *testing.T) {
	fixture := newTrustFixture(t)
	node := trustNode(t, "quorum-unconfigured-node")
	fixture.srv.SetQuorumMode(true)

	status, err := json.Marshal(cluster.NodeStatus{ID: node.ID(), Address: "https://node.example:7451"})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/nodes/register", strings.NewReader(string(status)))
	request.TLS = trustTLS(t, node)
	response := httptest.NewRecorder()
	fixture.srv.handleRegister(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("registration without quorum membership returned %d, want 503: %s", response.Code, response.Body.String())
	}

	eject := serveNodeHandlerRequest(fixture.srv, http.MethodPost, "/api/nodes/"+node.ID()+"/eject", "")
	if eject.Code != http.StatusServiceUnavailable {
		t.Fatalf("eject without quorum membership returned %d, want 503: %s", eject.Code, eject.Body.String())
	}
}

func (f *fakeQuorumMembership) seedRecord(record quorumPeerMembership) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	f.values[quorumMembershipKey(record.NodeID)] = raw
	return nil
}

func TestDecodeQuorumMembershipRejectsKeyMismatch(t *testing.T) {
	raw, err := json.Marshal(quorumPeerMembership{
		Version: quorumMembershipVersion, NodeID: "node-a", Generation: 1,
		State: quorumMemberRevoked,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeQuorumPeerMembership(quorumMembershipKey("node-b"), raw); err == nil {
		t.Fatal("decoder accepted a record stored under another node's key")
	}
}

func TestNextMembershipGenerationDetectsOverflow(t *testing.T) {
	if _, err := nextMembershipGeneration(^uint64(0)); err == nil {
		t.Fatal("generation overflow was accepted")
	}
	if got, err := nextMembershipGeneration(2); err != nil || got != 3 {
		t.Fatalf("next generation = %d, err = %v", got, err)
	}
}
