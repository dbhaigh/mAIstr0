package consensus

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
)

func TestLoadOrCreateIdentityPersistsClusterAndNodeIDs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster-identity.json")
	first, err := LoadOrCreateIdentity(path, "node-a", "", true)
	if err != nil {
		t.Fatal(err)
	}
	if first.ClusterID == "" || first.NodeID != "node-a" {
		t.Fatalf("created identity = %+v", first)
	}

	loaded, err := LoadOrCreateIdentity(path, "node-a", first.ClusterID, false)
	if err != nil {
		t.Fatal(err)
	}
	if loaded != first {
		t.Fatalf("reloaded identity = %+v, want %+v", loaded, first)
	}
	if _, err := LoadOrCreateIdentity(path, "node-b", first.ClusterID, false); err == nil {
		t.Fatal("identity opened with a different node ID")
	}
	if _, err := LoadOrCreateIdentity(path, "node-a", "different-cluster", false); !errors.Is(err, ErrClusterIdentityMismatch) {
		t.Fatalf("cluster mismatch error = %v, want %v", err, ErrClusterIdentityMismatch)
	}
}

func TestLoadOrCreateIdentityRequiresBootstrapOrClusterID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster-identity.json")
	if _, err := LoadOrCreateIdentity(path, "node-a", "", false); !errors.Is(err, ErrClusterIdentityRequired) {
		t.Fatalf("uninitialized join error = %v, want %v", err, ErrClusterIdentityRequired)
	}
	joined, err := LoadOrCreateIdentity(path, "node-a", "existing-cluster", false)
	if err != nil {
		t.Fatal(err)
	}
	if joined.ClusterID != "existing-cluster" {
		t.Fatalf("joined cluster ID = %q", joined.ClusterID)
	}
}

func TestLoadOrCreateIdentityPublishesCompleteFileConcurrently(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster-identity.json")
	const attempts = 32
	start := make(chan struct{})
	type result struct {
		identity ClusterIdentity
		err      error
	}
	results := make(chan result, attempts)
	var ready sync.WaitGroup
	ready.Add(attempts)
	for range attempts {
		go func() {
			ready.Done()
			<-start
			identity, err := LoadOrCreateIdentity(path, "node-a", "existing-cluster", false)
			results <- result{identity: identity, err: err}
		}()
	}
	ready.Wait()
	close(start)
	for range attempts {
		result := <-results
		if result.err != nil {
			t.Fatalf("concurrent identity creation: %v", result.err)
		}
		if result.identity != (ClusterIdentity{ClusterID: "existing-cluster", NodeID: "node-a"}) {
			t.Fatalf("concurrent identity = %+v", result.identity)
		}
	}
}

func TestLoadOrCreateIdentityRejectsConcurrentDifferentClusters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster-identity.json")
	start := make(chan struct{})
	type result struct {
		identity ClusterIdentity
		err      error
	}
	results := make(chan result, 2)
	for _, clusterID := range []string{"cluster-a", "cluster-b"} {
		go func() {
			<-start
			identity, err := LoadOrCreateIdentity(path, "node-a", clusterID, true)
			results <- result{identity: identity, err: err}
		}()
	}
	close(start)
	successes, mismatches := 0, 0
	for range 2 {
		result := <-results
		switch {
		case result.err == nil:
			successes++
		case errors.Is(result.err, ErrClusterIdentityMismatch):
			mismatches++
		default:
			t.Fatalf("concurrent cluster creation: %v", result.err)
		}
	}
	if successes != 1 || mismatches != 1 {
		t.Fatalf("concurrent creation: successes=%d mismatches=%d", successes, mismatches)
	}
}
