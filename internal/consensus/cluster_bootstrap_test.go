package consensus

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/hashicorp/raft"
)

func TestCreateClusterIsExplicitAndOneTime(t *testing.T) {
	directory := t.TempDir()
	if _, err := InspectCluster(directory, "creator"); !errors.Is(err, ErrClusterNotInitialized) {
		t.Fatalf("inspect before creation returned %v", err)
	}
	created, err := CreateCluster(directory, "creator")
	if err != nil {
		t.Fatal(err)
	}
	if created.NodeID != "creator" || created.ClusterID == "" {
		t.Fatalf("created identity = %+v", created)
	}
	state, err := InspectCluster(directory, "creator")
	if err != nil {
		t.Fatal(err)
	}
	if state.Identity != created || !state.Bootstrap || state.RaftInitialized {
		t.Fatalf("state after creation = %+v", state)
	}
	if _, err := CreateCluster(directory, "creator"); !errors.Is(err, ErrClusterAlreadyInitialized) {
		t.Fatalf("second creation returned %v", err)
	}
	if _, err := InspectCluster(directory, "other"); err == nil {
		t.Fatal("inspect accepted another node's identity")
	}

	address := raft.ServerAddress("creator")
	_, transport := raft.NewInmemTransport(address)
	cfg := testConfig("creator", address, directory, transport, state.Bootstrap)
	cfg.ClusterID = state.Identity.ClusterID
	node, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	waitForNodeLeader(t, node)
	if node.clusterID != created.ClusterID {
		t.Fatalf("opened cluster %q, want %q", node.clusterID, created.ClusterID)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	state, err = InspectCluster(directory, "creator")
	if err != nil || !state.RaftInitialized {
		t.Fatalf("state after open = %+v, %v", state, err)
	}
}

func TestJoinedClusterIsNeverBootstrapCandidate(t *testing.T) {
	directory := t.TempDir()
	if _, err := LoadOrCreateIdentity(filepath.Join(directory, identityFileName), "joiner", "mstr-existing", false); err != nil {
		t.Fatal(err)
	}
	state, err := InspectCluster(directory, "joiner")
	if err != nil {
		t.Fatal(err)
	}
	if state.Bootstrap || state.Identity.ClusterID != "mstr-existing" {
		t.Fatalf("joined state = %+v", state)
	}
	if _, err := CreateCluster(directory, "joiner"); !errors.Is(err, ErrClusterAlreadyInitialized) {
		t.Fatalf("create over a joined identity returned %v", err)
	}
	if _, err := os.Stat(filepath.Join(directory, bootstrapIntentFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("create over a joined identity wrote an intent: %v", err)
	}
}

func TestJoinClusterRecordsNonBootstrapSeedAndRejectsConflicts(t *testing.T) {
	directory := t.TempDir()
	state, err := JoinCluster(
		directory, "joiner", "mstr-existing", "leader",
		"https://leader.example:7451/", "192.0.2.10:7454",
	)
	if err != nil {
		t.Fatal(err)
	}
	if state.Bootstrap || state.JoinIntent == nil || state.RaftInitialized {
		t.Fatalf("joined cluster state = %+v", state)
	}
	want := JoinIntent{
		FormatVersion: 1, ClusterID: "mstr-existing", NodeID: "joiner", LeaderID: "leader",
		LeaderPeerAddress: "https://leader.example:7451", LeaderRaftAddress: "192.0.2.10:7454",
	}
	if *state.JoinIntent != want {
		t.Fatalf("join intent = %+v, want %+v", *state.JoinIntent, want)
	}
	if again, err := JoinCluster(
		directory, "joiner", "mstr-existing", "leader",
		"https://leader.example:7451", "192.0.2.10:7454",
	); err != nil || again.JoinIntent == nil || *again.JoinIntent != want {
		t.Fatalf("idempotent join = %+v, %v", again, err)
	}
	if _, err := JoinCluster(
		directory, "joiner", "mstr-existing", "other-leader",
		"https://leader.example:7451", "192.0.2.10:7454",
	); err == nil {
		t.Fatal("join accepted a conflicting seed")
	}
	if _, err := CreateCluster(directory, "joiner"); !errors.Is(err, ErrClusterAlreadyInitialized) {
		t.Fatalf("joining node became a bootstrap candidate: %v", err)
	}
}

func TestJoinClusterRejectsInvalidSeedAddresses(t *testing.T) {
	for _, address := range []string{
		"http://leader.example:7451",
		"https://user@leader.example:7451",
		"https://leader.example/path",
	} {
		t.Run(address, func(t *testing.T) {
			if _, err := JoinCluster(t.TempDir(), "joiner", "mstr-existing", "leader", address, "192.0.2.10:7454"); err == nil {
				t.Fatalf("accepted seed HTTPS address %q", address)
			}
		})
	}
	for _, address := range []string{"192.0.2.10", "0.0.0.0:7454", "192.0.2.10:0"} {
		t.Run(address, func(t *testing.T) {
			if _, err := JoinCluster(t.TempDir(), "joiner", "mstr-existing", "leader", "https://leader.example:7451", address); err == nil {
				t.Fatalf("accepted seed Raft address %q", address)
			}
		})
	}
}

func TestCreateClusterResumesInterruptedCreation(t *testing.T) {
	directory := t.TempDir()
	if _, err := CreateCluster(directory, "creator"); err != nil {
		t.Fatal(err)
	}
	intent, err := readBootstrapIntent(directory)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a stop after the intent was published but before the identity.
	if err := os.Remove(filepath.Join(directory, identityFileName)); err != nil {
		t.Fatal(err)
	}
	resumed, err := CreateCluster(directory, "creator")
	if err != nil {
		t.Fatal(err)
	}
	if resumed.ClusterID != intent.ClusterID {
		t.Fatalf("resumed cluster %q, want intent cluster %q", resumed.ClusterID, intent.ClusterID)
	}
	if err := os.Remove(filepath.Join(directory, identityFileName)); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateCluster(directory, "other"); err == nil {
		t.Fatal("another node resumed this node's bootstrap intent")
	}
}

func TestCreateClusterConcurrentCallsShareOneClusterID(t *testing.T) {
	directory := t.TempDir()
	const callers = 8
	results := make([]ClusterIdentity, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for index := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[index], errs[index] = CreateCluster(directory, "creator")
		}()
	}
	wg.Wait()
	intent, err := readBootstrapIntent(directory)
	if err != nil {
		t.Fatal(err)
	}
	successes := 0
	for index, err := range errs {
		switch {
		case err == nil:
			successes++
			if results[index].ClusterID != intent.ClusterID {
				t.Fatalf("caller %d created cluster %q, want %q", index, results[index].ClusterID, intent.ClusterID)
			}
		case errors.Is(err, ErrClusterAlreadyInitialized):
		default:
			t.Fatalf("caller %d returned %v", index, err)
		}
	}
	if successes == 0 {
		t.Fatal("no concurrent creation succeeded")
	}
	state, err := InspectCluster(directory, "creator")
	if err != nil || state.Identity.ClusterID != intent.ClusterID || !state.Bootstrap {
		t.Fatalf("state = %+v, %v", state, err)
	}
}

func TestInspectClusterRejectsMismatchedBootstrapIntent(t *testing.T) {
	directory := t.TempDir()
	if _, err := CreateCluster(directory, "creator"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, bootstrapIntentFileName),
		[]byte(`{"format_version":1,"cluster_id":"mstr-other","node_id":"creator"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectCluster(directory, "creator"); !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("mismatched intent returned %v", err)
	}
}

func TestCreateClusterRefusesOrphanedRaftStore(t *testing.T) {
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, raftStoreFileName), []byte("state"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateCluster(directory, "creator"); !errors.Is(err, ErrRaftRecoveryRequired) {
		t.Fatalf("orphaned store returned %v", err)
	}
	if _, err := os.Stat(filepath.Join(directory, bootstrapIntentFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphaned store creation wrote an intent: %v", err)
	}
}
