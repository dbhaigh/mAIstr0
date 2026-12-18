package shardgroup

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type healthCompletionStore struct {
	ShardGroupStore
	blockID string
	saving  chan struct{}
	release chan struct{}
	err     error
}

func (s *healthCompletionStore) SaveShardGroup(id string, payload []byte) error {
	var group ShardGroup
	if err := json.Unmarshal(payload, &group); err != nil {
		return err
	}
	if id != s.blockID || group.State != ShardGroupFailed {
		return s.ShardGroupStore.SaveShardGroup(id, payload)
	}
	close(s.saving)
	<-s.release
	if s.err != nil {
		return s.err
	}
	return s.ShardGroupStore.SaveShardGroup(id, payload)
}

func TestShardHealthFailureBecomesObservableWithOperationReleased(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "persisted"},
		{name: "persistence failure", err: errors.New("test disk failure")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocked := &healthCompletionStore{
				ShardGroupStore: &testShardStore{groups: make(map[string][]byte)},
				saving:          make(chan struct{}),
				release:         make(chan struct{}),
				err:             tc.err,
			}
			engines := newTestManagedEngines()
			manager, err := NewShardManager(blocked, newTestShardRegistry(), engines, &testShardCapacity{}, testShardPlanner)
			if err != nil {
				t.Fatal(err)
			}
			group, err := manager.Create(context.Background(), testShardRequest())
			if err != nil {
				t.Fatal(err)
			}
			engines.setState("https://node-2:7451", "rpc-2", "failed")
			if err := manager.CheckHealth(context.Background()); err != nil {
				t.Fatal(err)
			}
			blocked.blockID = group.ID
			release := sync.OnceFunc(func() { close(blocked.release) })
			defer release()
			done := make(chan error, 1)
			go func() { done <- manager.CheckHealth(context.Background()) }()
			select {
			case <-blocked.saving:
			case <-time.After(2 * time.Second):
				t.Fatal("health teardown did not reach persistence")
			}
			current, _ := manager.Get(group.ID)
			if current.State != ShardGroupDegraded {
				t.Fatalf("state before persistence completed = %s, want degraded", current.State)
			}
			release()
			select {
			case err := <-done:
				if !errors.Is(err, tc.err) {
					t.Fatalf("health error = %v, want %v", err, tc.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("health teardown did not finish")
			}
			current, _ = manager.Get(group.ID)
			manager.mu.RLock()
			busy := manager.operations[group.ID]
			manager.mu.RUnlock()
			if current.State != ShardGroupFailed || busy {
				t.Fatalf("terminal group state = %s, operation claimed = %t", current.State, busy)
			}
			replacement, err := manager.Create(context.Background(), testShardRequest())
			if err != nil {
				t.Fatalf("cannot immediately replace failed group: %v", err)
			}
			if replacement.ID == group.ID || replacement.State != ShardGroupReady {
				t.Fatalf("replacement = %+v", replacement)
			}
		})
	}
}

func TestShardHealthSweepDoesNotWaitForAnInFlightRequest(t *testing.T) {
	manager, _, engines, _, _ := newTestShardManager(t, "")
	group, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	release, err := manager.AcquireRequest(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	engines.setState("https://node-2:7451", "rpc-2", "failed")
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	engines.mu.Lock()
	eventsBefore := len(engines.events)
	engines.mu.Unlock()

	// The sweep runs on the orchestrator's health loop, which also detects
	// offline nodes and publishes snapshots, so it must return while a request
	// is still using the degraded group.
	done := make(chan error, 1)
	go func() { done <- manager.CheckHealth(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("health sweep blocked behind an in-flight request")
	}
	current, _ := manager.Get(group.ID)
	engines.mu.Lock()
	eventsAfter := len(engines.events)
	engines.mu.Unlock()
	if current.State != ShardGroupDegraded || eventsAfter != eventsBefore {
		t.Fatalf("state = %s, engine operations = %d; want degraded with engines left running for the request",
			current.State, eventsAfter-eventsBefore)
	}

	release()
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	if current, _ := manager.Get(group.ID); current.State != ShardGroupFailed {
		t.Fatalf("state after the request finished = %s, want failed", current.State)
	}
}

func TestDegradedShardGroupCancelsItsRequestAfterTheGracePeriod(t *testing.T) {
	synctest.Test(t, testDegradedShardRequestGrace)
}

func testDegradedShardRequestGrace(t *testing.T) {
	manager, _, engines, _, _ := newTestShardManager(t, "")
	group, err := manager.Create(context.Background(), testShardRequest())
	if err != nil {
		t.Fatal(err)
	}
	requestCtx, release, err := manager.AcquireRequestContext(context.Background(), group.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	engines.setState("https://node-2:7451", "rpc-2", "failed")
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	engines.mu.Lock()
	eventsBefore := len(engines.events)
	engines.mu.Unlock()

	// Within the grace period the request is left to finish.
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	if current, _ := manager.Get(group.ID); current.State != ShardGroupDegraded || requestCtx.Err() != nil {
		t.Fatalf("within the grace period: state = %s, request error = %v; want degraded with the request running",
			current.State, requestCtx.Err())
	}

	time.Sleep(shardDegradedRequestGrace)
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cause := context.Cause(requestCtx); !errors.Is(cause, errShardGroupDegraded) {
		t.Fatalf("request cancellation cause after the grace period = %v, want errShardGroupDegraded", cause)
	}
	// Cancelling does not tear the group down: engines stay up until the
	// request has released its slot.
	current, _ := manager.Get(group.ID)
	engines.mu.Lock()
	eventsAfter := len(engines.events)
	engines.mu.Unlock()
	if current.State != ShardGroupDegraded || eventsAfter != eventsBefore {
		t.Fatalf("state = %s, engine operations = %d; want degraded with engines running until the slot is released",
			current.State, eventsAfter-eventsBefore)
	}

	release()
	if err := manager.CheckHealth(context.Background()); err != nil {
		t.Fatal(err)
	}
	if current, _ := manager.Get(group.ID); current.State != ShardGroupFailed {
		t.Fatalf("state after the request returned = %s, want failed", current.State)
	}
}
