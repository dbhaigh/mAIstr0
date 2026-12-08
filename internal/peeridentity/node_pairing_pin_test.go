package peeridentity

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestNodePairingPINPersistsAndRotates(t *testing.T) {
	now := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	store := newFakeProtectedStore()
	path := filepath.Join(t.TempDir(), "identity.json")
	newManager := func() *NodePairingPIN {
		return &NodePairingPIN{path: path, ref: "node", store: store, now: func() time.Time { return now }}
	}
	first := newManager()
	pin, expiry, locked, err := first.Current()
	if err != nil || locked || pin == "" || !expiry.Equal(now.Add(30*time.Minute)) {
		t.Fatalf("initial PIN state: expiry=%v locked=%v err=%v", expiry, locked, err)
	}
	second := newManager()
	persisted, persistedExpiry, _, err := second.Current()
	if err != nil || persisted != pin || !persistedExpiry.Equal(expiry) {
		t.Fatalf("PIN did not survive reopening: %v", err)
	}
	ok, err := second.Consume("000000")
	if err != nil || ok {
		t.Fatalf("wrong PIN accepted: %v", err)
	}
	ok, err = second.Consume(pin)
	if err != nil || !ok {
		t.Fatalf("valid PIN rejected: %v", err)
	}
	rotated, rotatedExpiry, _, err := first.Current()
	if err != nil || rotated == pin || !rotatedExpiry.Equal(now.Add(30*time.Minute)) {
		t.Fatalf("PIN was not rotated after use: %v", err)
	}
	ok, err = first.Consume(pin)
	if err != nil || ok {
		t.Fatalf("used PIN accepted again: %v", err)
	}
	now = now.Add(30 * time.Minute)
	renewed, renewedExpiry, _, err := second.Current()
	if err != nil || renewed == rotated || !renewedExpiry.Equal(now.Add(30*time.Minute)) {
		t.Fatalf("expired PIN was not renewed: %v", err)
	}
}

func TestNodePairingPINConcurrentUseSucceedsOnce(t *testing.T) {
	p := &NodePairingPIN{
		path: filepath.Join(t.TempDir(), "identity.json"),
		ref:  "node", store: newFakeProtectedStore(), now: time.Now,
	}
	pin, _, _, err := p.Current()
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan bool, 5)
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := p.Consume(pin)
			if err != nil {
				t.Errorf("consume PIN: %v", err)
			}
			results <- ok
		}()
	}
	wg.Wait()
	close(results)
	successes := 0
	for ok := range results {
		if ok {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("PIN succeeded %d times, want one", successes)
	}
}

func TestNodePairingPINLocksAndFailsClosed(t *testing.T) {
	store := newFakeProtectedStore()
	p := &NodePairingPIN{path: filepath.Join(t.TempDir(), "identity.json"), ref: "node", store: store, now: time.Now}
	pin, _, _, err := p.Current()
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if ok, err := p.Consume("000000"); err != nil || ok {
			t.Fatalf("wrong PIN accepted: %v", err)
		}
	}
	current, _, locked, err := p.Current()
	if err != nil || !locked || current != pin {
		t.Fatalf("PIN lockout not preserved: locked=%v err=%v", locked, err)
	}
	if ok, err := p.Consume(pin); err != nil || ok {
		t.Fatalf("locked PIN accepted: %v", err)
	}
	store.failGetAt[store.getCount+1] = errors.New("unavailable")
	if _, _, _, err := p.Current(); err == nil {
		t.Fatal("credential-store failure was hidden")
	}
}
