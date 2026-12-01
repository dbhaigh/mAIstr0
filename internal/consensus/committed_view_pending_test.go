//go:build quorum_replication_pending

// Step 1 of docs/quorum-membership-replication-plan.md. These tests describe
// behaviour that does not exist yet and fail until it does; the build tag
// keeps them out of ordinary runs. Run them with:
//
//	go test -tags quorum_replication_pending ./internal/consensus -run CommittedView

package consensus

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

const pendingMembershipPrefix = "orchestrator/membership/v1/"

// committedView is the seam for step 1: a read of locally applied committed
// values that needs no leadership, with a channel closed on the next local
// change. Replace its body with the Node method that provides it.
func committedView(_ *Node, _ string) (map[string][]byte, <-chan struct{}, error) {
	return nil, nil, errors.New("consensus.Node has no follower-safe committed view")
}

// commitThroughLeader applies mutation through whichever node currently
// leads. The operation ID makes a retry after an ambiguous outcome safe.
func commitThroughLeader(t *testing.T, nodes []*Node, mutation Mutation) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		leader := waitForClusterLeader(t, nodes)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := leader.Apply(ctx, mutation)
		cancel()
		if err == nil {
			return
		}
		if !errors.Is(err, ErrNotLeader) && !errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("commit %s: %v", mutation.OperationID, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("commit %s: leadership kept changing: %v", mutation.OperationID, err)
		}
	}
}

// waitForCommittedValue waits on the view's change channel, not on a poll, so
// it also proves that a follower is notified.
func waitForCommittedValue(t *testing.T, node *Node, key, want string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		values, changed, err := committedView(node, pendingMembershipPrefix)
		if err != nil {
			t.Fatalf("node %s committed view: %v", node.ID(), err)
		}
		if string(values[key]) == want {
			return
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatalf("node %s committed view of %s = %q, want %q", node.ID(), key, values[key], want)
		}
	}
}

func membershipPut(id, key, value string) Mutation {
	return Mutation{OperationID: id, Kind: MutationPut, Key: pendingMembershipPrefix + key, Value: []byte(value)}
}

func TestCommittedViewIsReadableAndNotifiedOnFollowers(t *testing.T) {
	nodes, _, addresses := startTestCluster(t, 3)
	addVotersTolerantOfLeaderChange(t, nodes, addresses)
	waitForVoterCount(t, waitForClusterLeader(t, nodes), 3)

	commitThroughLeader(t, nodes, membershipPut("admit-c", "c", "active"))

	// Followers hold no leadership, so the quorum-verified reads refuse them.
	// The committed view must not.
	for _, node := range nodes {
		waitForCommittedValue(t, node, pendingMembershipPrefix+"c", "active")
	}
}

func TestCommittedViewExcludesWritesAnIsolatedLeaderCouldNotCommit(t *testing.T) {
	nodes, transports, addresses := startTestCluster(t, 3)
	addVotersTolerantOfLeaderChange(t, nodes, addresses)
	isolated := waitForClusterLeader(t, nodes)
	waitForVoterCount(t, isolated, 3)
	isolatedIndex := indexOfNode(nodes, isolated)

	var majority []*Node
	for index, node := range nodes {
		if index == isolatedIndex {
			continue
		}
		majority = append(majority, node)
		transports[isolatedIndex].Disconnect(addresses[index])
		transports[index].Disconnect(addresses[isolatedIndex])
	}
	ctx, cancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	_, err := isolated.Apply(ctx, membershipPut("minority-admit", "minority", "active"))
	cancel()
	if err == nil {
		t.Fatal("isolated leader committed a mutation")
	}

	// The isolated node can still read what it has applied, and that does not
	// include the write it could not commit.
	values, _, err := committedView(isolated, pendingMembershipPrefix)
	if err != nil {
		t.Fatalf("isolated node committed view: %v", err)
	}
	if value, present := values[pendingMembershipPrefix+"minority"]; present {
		t.Fatalf("uncommitted minority write is visible in the committed view: %q", value)
	}

	commitThroughLeader(t, majority, membershipPut("majority-admit", "majority", "active"))
	for index := range nodes {
		if index != isolatedIndex {
			transports[isolatedIndex].Connect(addresses[index], transports[index])
			transports[index].Connect(addresses[isolatedIndex], transports[isolatedIndex])
		}
	}
	waitForCommittedValue(t, isolated, pendingMembershipPrefix+"majority", "active")
	values, _, err = committedView(isolated, pendingMembershipPrefix)
	if err != nil {
		t.Fatal(err)
	}
	if value, present := values[pendingMembershipPrefix+"minority"]; present {
		t.Fatalf("minority write survived healing: %q", value)
	}
}

func TestCommittedViewIsRestoredBeforeAnyLeaderContact(t *testing.T) {
	const count = 3
	directory := t.TempDir()
	transports := make([]*raft.InmemTransport, count)
	addresses := make([]raft.ServerAddress, count)
	for index := range transports {
		addresses[index], transports[index] = raft.NewInmemTransport(raft.ServerAddress(fmt.Sprintf("node-%d", index)))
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
			fmt.Sprintf("node-%d", index), addresses[index],
			filepath.Join(directory, fmt.Sprintf("node-%d", index)), transports[index], index == 0,
		))
		if err != nil {
			t.Fatalf("open node %d: %v", index, err)
		}
		nodes[index] = node
		t.Cleanup(func() {
			if err := node.Close(); err != nil {
				t.Errorf("close node %s: %v", node.ID(), err)
			}
		})
	}
	addVotersTolerantOfLeaderChange(t, nodes, addresses)
	waitForVoterCount(t, waitForClusterLeader(t, nodes), count)
	commitThroughLeader(t, nodes, membershipPut("admit-c", "c", "active"))

	const restarting = 2
	waitForCommittedValue(t, nodes[restarting], pendingMembershipPrefix+"c", "active")
	if err := nodes[restarting].Close(); err != nil {
		t.Fatal(err)
	}

	// The reopened voter is connected to nobody, so anything it returns comes
	// from its own durable state.
	_, isolatedTransport := raft.NewInmemTransport(addresses[restarting])
	restarted, err := Open(testConfig(
		fmt.Sprintf("node-%d", restarting), addresses[restarting],
		filepath.Join(directory, fmt.Sprintf("node-%d", restarting)), isolatedTransport, false,
	))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := restarted.Close(); err != nil {
			t.Errorf("close restarted node: %v", err)
		}
	})
	values, _, err := committedView(restarted, pendingMembershipPrefix)
	if err != nil {
		t.Fatalf("restarted node committed view: %v", err)
	}
	if got := string(values[pendingMembershipPrefix+"c"]); got != "active" {
		t.Fatalf("restarted node committed view = %q, want the value committed before the restart", got)
	}
}
