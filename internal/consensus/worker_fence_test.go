package consensus

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/maistr0/maistr0/internal/peeridentity"
	"go.etcd.io/bbolt"

	"github.com/maistr0/maistr0/internal/closeutil"
)

func fenceTestPeer(id string) *tls.ConnectionState {
	return &tls.ConnectionState{
		HandshakeComplete: true,
		PeerCertificates:  []*x509.Certificate{{Subject: pkix.Name{CommonName: id}}},
	}
}

func validateFenceTestPeer(id string, certificate *x509.Certificate) error {
	if certificate.Subject.CommonName != id {
		return errors.New("certificate identity mismatch")
	}
	return nil
}

func openSingleFenceNode(t *testing.T, directory, id string) *Node {
	t.Helper()
	address := raft.ServerAddress(id)
	_, transport := raft.NewInmemTransport(address)
	node, err := Open(testConfig(id, address, directory, transport, true))
	if err != nil {
		t.Fatal(err)
	}
	waitForNodeLeader(t, node)
	return node
}

func fenceSubmitter(node *Node, workerID string) func(context.Context, WorkerChallenge) error {
	return func(ctx context.Context, challenge WorkerChallenge) error {
		_, err := node.CommitWorkerChallenge(ctx, fenceTestPeer(workerID), validateFenceTestPeer, challenge)
		return err
	}
}

func TestWorkerFenceDoesNotReapplyRejectedChallenge(t *testing.T) {
	fsm := newStateMachine()
	fsm.StoreConfiguration(1, raft.Configuration{Servers: []raft.Server{
		{ID: "worker", Suffrage: raft.Voter},
		{ID: "coordinator", Suffrage: raft.Voter},
	}})
	effect := WorkerEffect{
		ClusterID: "cluster", WorkerID: "worker", OperationID: "operation", RequestDigest: sha256.Sum256([]byte("request")),
	}
	challenge := WorkerChallenge{Effect: effect, CoordinatorID: "coordinator", Nonce: [sha256.Size]byte{1}}
	rawChallenge, err := json.Marshal(challenge)
	if err != nil {
		t.Fatal(err)
	}
	challengeEntry := &raft.Log{
		Index: 2, Type: raft.LogCommand,
		Data: mustEncodeMutation(t, Mutation{
			OperationID: workerChallengeOperationID(challenge.Nonce),
			Kind:        mutationWorkerChallenge,
			Key:         workerChallengeKey(effect.OperationID),
			Value:       rawChallenge,
		}),
	}
	if response := fsm.Apply(challengeEntry).(fsmResponse); response.Error != ErrWorkerEffectNotAuthorized.Error() {
		t.Fatalf("premature challenge response = %+v", response)
	}
	rawEffect, err := json.Marshal(effect)
	if err != nil {
		t.Fatal(err)
	}
	key := workerEffectKey(effect.OperationID)
	response := fsm.Apply(&raft.Log{
		Index: 3, Type: raft.LogCommand,
		Data: mustEncodeMutation(t, Mutation{
			OperationID: key, Kind: mutationAuthorizeWorker, Key: key, Value: rawEffect,
		}),
	}).(fsmResponse)
	if response.Error != "" {
		t.Fatalf("effect authorization response = %+v", response)
	}
	fsm.Apply(challengeEntry)
	if _, found := fsm.Read(workerChallengeKey(effect.OperationID)); found {
		t.Fatal("replaying a previously rejected challenge authorized it")
	}
}

func TestWorkerFenceDoesNotAuthorizeRejectedChallengeAfterRestart(t *testing.T) {
	directory := t.TempDir()
	node := openSingleFenceNode(t, directory, "worker")
	t.Cleanup(func() { _ = node.Close() })
	effect := WorkerEffect{
		ClusterID: node.clusterID, WorkerID: node.ID(), OperationID: "operation", RequestDigest: sha256.Sum256([]byte("request")),
	}
	challenge := WorkerChallenge{Effect: effect, CoordinatorID: node.ID(), Nonce: [sha256.Size]byte{1}}
	if _, err := node.CommitWorkerChallenge(context.Background(), fenceTestPeer(node.ID()), validateFenceTestPeer, challenge); !errors.Is(err, ErrWorkerEffectNotAuthorized) {
		t.Fatalf("premature challenge error = %v", err)
	}
	if _, err := node.AuthorizeWorkerEffect(context.Background(), node.ID(), effect.OperationID, effect.RequestDigest); err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}

	restarted := openSingleFenceNode(t, directory, "worker")
	t.Cleanup(func() { _ = restarted.Close() })
	if _, found, err := restarted.Read(context.Background(), workerChallengeKey(effect.OperationID)); err != nil {
		t.Fatal(err)
	} else if found {
		t.Fatal("restart authorized a previously rejected challenge")
	}
}

func TestWorkerFenceRejectsChallengeAfterObservedRemoval(t *testing.T) {
	fsm := newStateMachine()
	initial := raft.Configuration{Servers: []raft.Server{
		{ID: "worker", Suffrage: raft.Voter},
		{ID: "coordinator", Suffrage: raft.Voter},
	}}
	fsm.StoreConfiguration(1, initial)
	effect := WorkerEffect{
		ClusterID: "cluster", WorkerID: "worker", OperationID: "operation", RequestDigest: sha256.Sum256([]byte("request")),
	}
	rawEffect, err := json.Marshal(effect)
	if err != nil {
		t.Fatal(err)
	}
	key := workerEffectKey(effect.OperationID)
	response := fsm.Apply(&raft.Log{
		Index: 2, Type: raft.LogCommand,
		Data: mustEncodeMutation(t, Mutation{
			OperationID: key, Kind: mutationAuthorizeWorker, Key: key, Value: rawEffect,
		}),
	}).(fsmResponse)
	if response.Error != "" {
		t.Fatal(response.Error)
	}
	challenge := WorkerChallenge{Effect: effect, CoordinatorID: "coordinator", Nonce: [sha256.Size]byte{1}}
	rawChallenge, err := json.Marshal(challenge)
	if err != nil {
		t.Fatal(err)
	}
	response = fsm.Apply(&raft.Log{
		Index: 3, Type: raft.LogCommand,
		Data: mustEncodeMutation(t, Mutation{
			OperationID: workerChallengeOperationID(challenge.Nonce),
			Kind:        mutationWorkerChallenge,
			Key:         workerChallengeKey(effect.OperationID),
			Value:       rawChallenge,
		}),
	}).(fsmResponse)
	if response.Error != "" {
		t.Fatal(response.Error)
	}
	fsm.StoreConfiguration(4, raft.Configuration{Servers: []raft.Server{{ID: "coordinator", Suffrage: raft.Voter}}})
	snapshot, err := fsm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sink := &testSnapshotSink{}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatal(err)
	}
	restored := newStateMachine()
	if err := restored.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatal(err)
	}
	restored.StoreConfiguration(1, initial)
	node := &Node{fsm: restored, done: make(chan struct{})}
	if err := node.waitForCommittedWorkerChallenge(context.Background(), challenge, rawChallenge); !errors.Is(err, ErrWorkerEffectNotAuthorized) {
		t.Fatalf("challenge after voter removal and snapshot restore: %v", err)
	}
}

func TestWorkerFenceMembershipSurvivesSnapshotAndRestart(t *testing.T) {
	directory := t.TempDir()
	node := openSingleFenceNode(t, directory, "worker")
	t.Cleanup(func() { _ = node.Close() })
	if _, err := node.Apply(context.Background(), Mutation{
		OperationID: "snapshot-state", Kind: MutationPut, Key: "state", Value: []byte("present"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := node.raft.Snapshot().Error(); err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := openSingleFenceNode(t, directory, "worker")
	t.Cleanup(func() { _ = restarted.Close() })
	fence, err := NewWorkerFence(restarted, validateFenceTestPeer)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("request after snapshot"))
	if _, err := restarted.AuthorizeWorkerEffect(context.Background(), restarted.ID(), "operation", digest); err != nil {
		t.Fatal(err)
	}
	var executions atomic.Int32
	if err := fence.Execute(context.Background(), fenceTestPeer(restarted.ID()), "operation", digest,
		fenceSubmitter(restarted, restarted.ID()), func(context.Context) error { executions.Add(1); return nil }); err != nil {
		t.Fatal(err)
	}
	if executions.Load() != 1 {
		t.Fatalf("executions = %d, want 1", executions.Load())
	}
}

func TestWorkerFenceRequiresCommittedChallengeAndDeduplicates(t *testing.T) {
	node := openSingleFenceNode(t, t.TempDir(), "worker")
	t.Cleanup(func() { _ = node.Close() })
	fence, err := NewWorkerFence(node, validateFenceTestPeer)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("POST /execute:payload"))
	if _, err := node.AuthorizeWorkerEffect(context.Background(), node.ID(), "operation-1", digest); err != nil {
		t.Fatal(err)
	}
	var executions atomic.Int32
	execute := func(context.Context) error { executions.Add(1); return nil }

	forgedCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	err = fence.Execute(forgedCtx, fenceTestPeer(node.ID()), "operation-1", digest,
		func(context.Context, WorkerChallenge) error { return nil }, execute)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || executions.Load() != 0 {
		t.Fatalf("uncommitted challenge: error=%v executions=%d", err, executions.Load())
	}
	otherDigest := sha256.Sum256([]byte("POST /execute:different"))
	err = fence.Execute(context.Background(), fenceTestPeer(node.ID()), "operation-1", otherDigest,
		fenceSubmitter(node, node.ID()), execute)
	if !errors.Is(err, ErrWorkerEffectNotAuthorized) || executions.Load() != 0 {
		t.Fatalf("uncommitted request body: error=%v executions=%d", err, executions.Load())
	}
	if err := fence.Execute(context.Background(), fenceTestPeer(node.ID()), "operation-1", digest,
		fenceSubmitter(node, node.ID()), execute); err != nil {
		t.Fatal(err)
	}
	if executions.Load() != 1 {
		t.Fatalf("executions = %d, want 1", executions.Load())
	}
	err = fence.Execute(context.Background(), fenceTestPeer(node.ID()), "operation-1", digest,
		fenceSubmitter(node, node.ID()), execute)
	if !errors.Is(err, ErrWorkerEffectAttempted) || executions.Load() != 1 {
		t.Fatalf("replayed effect: error=%v executions=%d", err, executions.Load())
	}
	err = fence.Execute(context.Background(), fenceTestPeer(node.ID()), "operation-1", otherDigest,
		fenceSubmitter(node, node.ID()), execute)
	if !errors.Is(err, ErrOperationIDReuse) {
		t.Fatalf("changed request error = %v, want %v", err, ErrOperationIDReuse)
	}
	if _, err := node.AuthorizeWorkerEffect(context.Background(), "another-worker", "operation-1", digest); !errors.Is(err, ErrOperationIDReuse) {
		t.Fatalf("changed worker authorization error = %v, want %v", err, ErrOperationIDReuse)
	}
	if _, err := node.Apply(context.Background(), Mutation{
		OperationID: "ordinary", Kind: MutationDelete, Key: workerEffectKey("operation-1"),
	}); err == nil {
		t.Fatal("ordinary mutation was allowed to delete a worker authorization")
	}
}

func TestWorkerFenceRejectsUnauthenticatedAndUncommittedEffects(t *testing.T) {
	directory := t.TempDir()
	node := openSingleFenceNode(t, directory, "worker")
	t.Cleanup(func() { _ = node.Close() })
	fence, err := NewWorkerFence(node, validateFenceTestPeer)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("request"))
	execute := func(context.Context) error {
		t.Error("unauthorized effect ran")
		return nil
	}
	if err := fence.Execute(context.Background(), nil, "missing", digest, fenceSubmitter(node, node.ID()), execute); !errors.Is(err, ErrWorkerPeerUnauthorized) {
		t.Fatalf("unauthenticated caller error = %v", err)
	}
	err = fence.Execute(context.Background(), fenceTestPeer(node.ID()), "missing", digest,
		fenceSubmitter(node, node.ID()), execute)
	if !errors.Is(err, ErrWorkerEffectNotAuthorized) {
		t.Fatalf("uncommitted effect error = %v", err)
	}
	challenge := WorkerChallenge{
		Effect:        WorkerEffect{ClusterID: node.clusterID, WorkerID: node.ID(), OperationID: "missing", RequestDigest: digest},
		CoordinatorID: node.ID(), Nonce: [sha256.Size]byte{1},
	}
	if _, err := node.CommitWorkerChallenge(context.Background(), fenceTestPeer("different-worker"), validateFenceTestPeer, challenge); !errors.Is(err, ErrWorkerPeerUnauthorized) {
		t.Fatalf("wrong worker certificate error = %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := openSingleFenceNode(t, directory, "worker")
	t.Cleanup(func() { _ = restarted.Close() })
}

func TestWorkerFenceRejectsOverwrittenChallenge(t *testing.T) {
	node := openSingleFenceNode(t, t.TempDir(), "worker")
	t.Cleanup(func() { _ = node.Close() })
	fence, err := NewWorkerFence(node, validateFenceTestPeer)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("request"))
	if _, err := node.AuthorizeWorkerEffect(context.Background(), node.ID(), "operation", digest); err != nil {
		t.Fatal(err)
	}
	var executions atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	err = fence.Execute(ctx, fenceTestPeer(node.ID()), "operation", digest,
		func(ctx context.Context, challenge WorkerChallenge) error {
			submit := fenceSubmitter(node, node.ID())
			if err := submit(ctx, challenge); err != nil {
				return err
			}
			challenge.Nonce[0] ^= 0xff
			return submit(ctx, challenge)
		}, func(context.Context) error { executions.Add(1); return nil })
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || executions.Load() != 0 {
		t.Fatalf("overwritten challenge: error=%v executions=%d", err, executions.Load())
	}
}

func TestWorkerFenceRejectsMinorityAndPinnedNonLeader(t *testing.T) {
	nodes, transports, addresses := startTestCluster(t, 3)
	addVotersTolerantOfLeaderChange(t, nodes, addresses)
	leader := waitForClusterLeader(t, nodes)
	waitForVoterCount(t, leader, 3)
	minorityIndex := indexOfNode(nodes, leader)
	workerIndex := (minorityIndex + 1) % len(nodes)
	worker := nodes[workerIndex]
	digest := sha256.Sum256([]byte("partitioned request"))
	if _, err := leader.AuthorizeWorkerEffect(context.Background(), worker.ID(), "partitioned-operation", digest); err != nil {
		t.Fatal(err)
	}
	for index := range nodes {
		if index == minorityIndex {
			continue
		}
		transports[minorityIndex].Disconnect(addresses[index])
		transports[index].Disconnect(addresses[minorityIndex])
	}
	var majority []*Node
	for index, node := range nodes {
		if index != minorityIndex {
			majority = append(majority, node)
		}
	}
	newLeader := waitForClusterLeader(t, majority)
	fence, err := NewWorkerFence(worker, validateFenceTestPeer)
	if err != nil {
		t.Fatal(err)
	}
	var executions atomic.Int32
	execute := func(context.Context) error { executions.Add(1); return nil }
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	err = fence.Execute(ctx, fenceTestPeer(leader.ID()), "partitioned-operation", digest,
		fenceSubmitter(leader, worker.ID()), execute)
	cancel()
	if err == nil || executions.Load() != 0 {
		t.Fatalf("minority leader request: error=%v executions=%d", err, executions.Load())
	}
	err = fence.Execute(context.Background(), fenceTestPeer(leader.ID()), "partitioned-operation", digest,
		fenceSubmitter(newLeader, worker.ID()), execute)
	if !errors.Is(err, ErrWorkerEffectNotAuthorized) || executions.Load() != 0 {
		t.Fatalf("non-leader relayed through current leader: error=%v executions=%d", err, executions.Load())
	}
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	err = fence.Execute(ctx, fenceTestPeer(newLeader.ID()), "partitioned-operation", digest,
		fenceSubmitter(newLeader, worker.ID()), execute)
	cancel()
	if err != nil || executions.Load() != 1 {
		t.Fatalf("majority leader request: error=%v executions=%d", err, executions.Load())
	}
}

func TestWorkerFenceUsesPinnedMutualTLS(t *testing.T) {
	nodes, _, addresses := startTestCluster(t, 2)
	leader := waitForClusterLeader(t, nodes)
	worker := nodes[1]
	if err := leader.AddVoter(context.Background(), worker.ID(), string(addresses[1])); err != nil {
		t.Fatal(err)
	}
	leaderIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "leader.json"), leader.ID())
	if err != nil {
		t.Fatal(err)
	}
	workerIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "worker.json"), worker.ID())
	if err != nil {
		t.Fatal(err)
	}
	impostorIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "impostor.json"), leader.ID())
	if err != nil {
		t.Fatal(err)
	}
	impostorWorker, err := peeridentity.Open(filepath.Join(t.TempDir(), "impostor-worker.json"), worker.ID())
	if err != nil {
		t.Fatal(err)
	}
	if err := leaderIdentity.TrustPeer(worker.ID(), workerIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := workerIdentity.TrustPeer(leader.ID(), leaderIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := impostorIdentity.TrustPeer(worker.ID(), workerIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := impostorWorker.TrustPeer(leader.ID(), leaderIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	validate := func(identity *peeridentity.Identity, expected string) PeerCertificateValidator {
		return func(id string, certificate *x509.Certificate) error {
			if id != expected || !identity.IsTrustedCertificate(certificate) {
				return errors.New("certificate is not pinned to the expected peer")
			}
			return nil
		}
	}

	leaderServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var challenge WorkerChallenge
		if err := json.NewDecoder(r.Body).Decode(&challenge); err != nil {
			http.Error(w, "invalid challenge", http.StatusBadRequest)
			return
		}
		if _, err := leader.CommitWorkerChallenge(r.Context(), r.TLS, validate(leaderIdentity, worker.ID()), challenge); err != nil {
			http.Error(w, "challenge rejected", http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	leaderServer.TLS = leaderIdentity.ServerTLSConfig()
	leaderServer.StartTLS()
	t.Cleanup(leaderServer.Close)
	workerTransport, err := workerIdentity.ClientTransportForID(leader.ID())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(workerTransport.CloseIdleConnections)
	workerClient := &http.Client{Transport: workerTransport, Timeout: 3 * time.Second}
	fence, err := NewWorkerFence(worker, validate(workerIdentity, leader.ID()))
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("mutual TLS request"))
	if _, err := leader.AuthorizeWorkerEffect(context.Background(), worker.ID(), "operation", digest); err != nil {
		t.Fatal(err)
	}
	impostorTransport, err := impostorWorker.ClientTransportForID(leader.ID())
	if err != nil {
		t.Fatal(err)
	}
	impostorClient := &http.Client{Transport: impostorTransport, Timeout: 3 * time.Second}
	rawChallenge, err := json.Marshal(WorkerChallenge{
		Effect:        WorkerEffect{ClusterID: leader.clusterID, WorkerID: worker.ID(), OperationID: "operation", RequestDigest: digest},
		CoordinatorID: leader.ID(),
		Nonce:         [sha256.Size]byte{1},
	})
	if err != nil {
		t.Fatal(err)
	}
	impostorResponse, err := impostorClient.Post(leaderServer.URL, "application/json", bytes.NewReader(rawChallenge))
	if err != nil {
		impostorTransport.CloseIdleConnections()
		t.Fatal(err)
	}
	_ = impostorResponse.Body.Close()
	impostorTransport.CloseIdleConnections()
	if impostorResponse.StatusCode != http.StatusForbidden {
		t.Fatalf("impostor worker challenge status = %d, want forbidden", impostorResponse.StatusCode)
	}
	var executions atomic.Int32
	workerServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := fence.Execute(r.Context(), r.TLS, "operation", digest, func(ctx context.Context, challenge WorkerChallenge) error {
			raw, err := json.Marshal(challenge)
			if err != nil {
				return err
			}
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, leaderServer.URL, bytes.NewReader(raw))
			if err != nil {
				return err
			}
			response, err := workerClient.Do(request)
			if err != nil {
				return err
			}
			defer closeutil.Discard(response.Body)
			if response.StatusCode != http.StatusNoContent {
				return fmt.Errorf("challenge returned status %d", response.StatusCode)
			}
			return nil
		}, func(context.Context) error { executions.Add(1); return nil })
		if err != nil {
			http.Error(w, "worker effect rejected", http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	workerServer.TLS = workerIdentity.ServerTLSConfig()
	workerServer.StartTLS()
	t.Cleanup(workerServer.Close)

	for _, test := range []struct {
		identity *peeridentity.Identity
		status   int
	}{
		{impostorIdentity, http.StatusForbidden},
		{leaderIdentity, http.StatusNoContent},
		{leaderIdentity, http.StatusForbidden},
	} {
		transport, err := test.identity.ClientTransportForID(worker.ID())
		if err != nil {
			t.Fatal(err)
		}
		client := &http.Client{Transport: transport, Timeout: 3 * time.Second}
		response, err := client.Post(workerServer.URL, "application/octet-stream", nil)
		if err != nil {
			transport.CloseIdleConnections()
			t.Fatal(err)
		}
		_ = response.Body.Close()
		transport.CloseIdleConnections()
		if response.StatusCode != test.status {
			t.Fatalf("worker response = %d, want %d", response.StatusCode, test.status)
		}
	}
	if executions.Load() != 1 {
		t.Fatalf("executions = %d, want 1", executions.Load())
	}
}

func TestWorkerFenceRejectsNonVoterAndRemovedVoter(t *testing.T) {
	nodes, _, addresses := startTestCluster(t, 3)
	leader := waitForClusterLeader(t, nodes)
	digest := sha256.Sum256([]byte("membership request"))
	if _, err := leader.AuthorizeWorkerEffect(context.Background(), nodes[1].ID(), "before-join", digest); !errors.Is(err, ErrWorkerEffectNotAuthorized) {
		t.Fatalf("non-voter authorization error = %v", err)
	}
	addVotersTolerantOfLeaderChange(t, nodes, addresses)
	leader = waitForClusterLeader(t, nodes)
	waitForVoterCount(t, leader, 3)
	var worker *Node
	for _, node := range nodes {
		if node != leader {
			worker = node
			break
		}
	}
	if worker == nil {
		t.Fatal("no follower available")
	}
	// Authorizations are deduplicated by operation ID and a challenge only
	// overwrites its effect's challenge key, so both can be retried after an
	// ambiguous leadership loss. Each challenge names the leader submitting it.
	authorize := func(operationID string) error {
		return applyOnLeaderTolerantOfChange(t, nodes, func(leader *Node) error {
			_, err := leader.AuthorizeWorkerEffect(context.Background(), worker.ID(), operationID, digest)
			return err
		})
	}
	commitChallenge := func(nonce byte) error {
		return applyOnLeaderTolerantOfChange(t, nodes, func(leader *Node) error {
			challenge := WorkerChallenge{
				Effect:        WorkerEffect{ClusterID: leader.clusterID, WorkerID: worker.ID(), OperationID: "before-removal", RequestDigest: digest},
				CoordinatorID: leader.ID(),
				Nonce:         [sha256.Size]byte{nonce},
			}
			_, err := leader.CommitWorkerChallenge(context.Background(), fenceTestPeer(worker.ID()), validateFenceTestPeer, challenge)
			return err
		})
	}
	if err := authorize("before-removal"); err != nil {
		t.Fatal(err)
	}
	if err := commitChallenge(1); err != nil {
		t.Fatalf("voter challenge: %v", err)
	}
	removeVoterTolerantOfLeaderChange(t, nodes, worker.ID())
	if err := commitChallenge(2); !errors.Is(err, ErrWorkerEffectNotAuthorized) {
		t.Fatalf("removed voter challenge error = %v", err)
	}
	if err := authorize("after-removal"); !errors.Is(err, ErrWorkerEffectNotAuthorized) {
		t.Fatalf("removed voter authorization error = %v", err)
	}
}

func TestWorkerFencePersistsAttemptAndUnknownOutcome(t *testing.T) {
	for _, interrupt := range []bool{false, true} {
		t.Run(fmt.Sprintf("interrupt=%t", interrupt), func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "raft")
			node := openSingleFenceNode(t, directory, "worker")
			t.Cleanup(func() { _ = node.Close() })
			fence, err := NewWorkerFence(node, validateFenceTestPeer)
			if err != nil {
				t.Fatal(err)
			}

			digest := sha256.Sum256([]byte("persistent request"))
			if _, err := node.AuthorizeWorkerEffect(context.Background(), node.ID(), "persistent-operation", digest); err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{})
			release := make(chan struct{})
			result := make(chan error, 1)
			done := make(chan struct{})
			ctx, cancel := context.WithCancel(context.Background())
			var releaseOnce sync.Once
			releaseWorker := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(func() {
				cancel()
				releaseWorker()
				_ = node.Close()
				<-done
			})
			go func() {
				defer close(done)
				result <- fence.Execute(ctx, fenceTestPeer(node.ID()), "persistent-operation", digest,
					fenceSubmitter(node, node.ID()), func(context.Context) error {
						close(started)
						<-release
						return nil
					})
			}()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("worker effect did not begin")
			}
			if err := fence.Execute(context.Background(), fenceTestPeer(node.ID()), "persistent-operation", digest,
				fenceSubmitter(node, node.ID()), func(context.Context) error { return nil }); !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("concurrent retry error = %v, want unknown outcome", err)
			}
			if interrupt {
				if err := node.Close(); err != nil {
					t.Fatal(err)
				}
			}

			releaseWorker()
			if err := <-result; interrupt && !errors.Is(err, ErrOutcomeUnknown) {
				t.Fatalf("interrupted worker error = %v, want unknown outcome", err)
			} else if !interrupt && err != nil {
				t.Fatal(err)
			}
			if !interrupt {
				if err := node.Close(); err != nil {
					t.Fatal(err)
				}
			}
			restarted := openSingleFenceNode(t, directory, "worker")
			t.Cleanup(func() { _ = restarted.Close() })
			reopenedFence, err := NewWorkerFence(restarted, validateFenceTestPeer)
			if err != nil {
				t.Fatal(err)
			}
			err = reopenedFence.Execute(context.Background(), fenceTestPeer(restarted.ID()), "persistent-operation", digest,
				func(context.Context, WorkerChallenge) error { t.Error("replay submitted a challenge"); return nil },
				func(context.Context) error { t.Error("replay executed an effect"); return nil })
			want := ErrWorkerEffectAttempted
			if interrupt {
				want = ErrOutcomeUnknown
			}
			if !errors.Is(err, want) {
				t.Fatalf("restarted worker error = %v, want %v", err, want)
			}
		})
	}
}

func TestWorkerFenceReportsUncertainExecutionErrors(t *testing.T) {
	node := openSingleFenceNode(t, t.TempDir(), "worker")
	t.Cleanup(func() { _ = node.Close() })
	fence, err := NewWorkerFence(node, validateFenceTestPeer)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("canceled request"))
	if _, err := node.AuthorizeWorkerEffect(context.Background(), node.ID(), "operation", digest); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err = fence.Execute(ctx, fenceTestPeer(node.ID()), "operation", digest, fenceSubmitter(node, node.ID()),
		func(ctx context.Context) error {
			cancel()
			return ctx.Err()
		})
	if !errors.Is(err, ErrOutcomeUnknown) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled execution error = %v, want unknown outcome and cancellation", err)
	}
	err = fence.Execute(context.Background(), fenceTestPeer(node.ID()), "operation", digest,
		fenceSubmitter(node, node.ID()), func(context.Context) error { t.Error("effect was retried"); return nil })
	if !errors.Is(err, ErrWorkerEffectAttempted) {
		t.Fatalf("retry after canceled execution error = %v", err)
	}
}

func TestWorkerFenceRejectsMissingJournal(t *testing.T) {
	node := openSingleFenceNode(t, t.TempDir(), "worker")
	t.Cleanup(func() { _ = node.Close() })
	fence, err := NewWorkerFence(node, validateFenceTestPeer)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.store.db.Update(func(tx *bbolt.Tx) error {
		return tx.DeleteBucket(workerFenceBucket)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := NewWorkerFence(node, validateFenceTestPeer); !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("missing worker journal error = %v, want explicit recovery", err)
	}
	err = fence.Execute(context.Background(), fenceTestPeer(node.ID()), "operation", sha256.Sum256([]byte("request")),
		fenceSubmitter(node, node.ID()), func(context.Context) error { t.Error("effect ran without journal"); return nil })
	if !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("execute with missing worker journal error = %v", err)
	}
}
