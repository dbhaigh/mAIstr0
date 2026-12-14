package main

import (
	"testing"

	"github.com/maistr0/maistr0/internal/orchestrator"
)

// TestFailoverActiveOrchestratorReportsPromotedElectedServer covers the
// promoted-server accessor used by the update gate: a promoted server that is
// still elected is reported, a retired (yielded) one is not, and a fresh
// coordinator reports nothing.
func TestFailoverActiveOrchestratorReportsPromotedElectedServer(t *testing.T) {
	f, _, _ := promotionFixture(t)
	if got := f.ActiveOrchestrator(); got != nil {
		t.Fatalf("ActiveOrchestrator() on fresh coordinator = %v, want nil", got)
	}

	server, err := orchestrator.NewWithConfig(f.orchestrator)
	if err != nil {
		t.Fatal(err)
	}
	// A server without election configuration serves as elected. Ownership
	// transfers to the coordinator: its Close path closes the promoted server.
	if !server.Elected() {
		t.Fatal("fresh orchestrator fixture reports itself yielded")
	}
	f.mu.Lock()
	f.promoted = server
	f.mu.Unlock()
	if got := f.ActiveOrchestrator(); got != server {
		t.Fatalf("ActiveOrchestrator() = %v, want the promoted server %v", got, server)
	}

	server.Retire()
	if got := f.ActiveOrchestrator(); got != nil {
		t.Fatalf("ActiveOrchestrator() after Retire() = %v, want nil", got)
	}
	server.Reinstate()
	if got := f.ActiveOrchestrator(); got != server {
		t.Fatalf("ActiveOrchestrator() after Reinstate() = %v, want the promoted server %v", got, server)
	}
}

// TestFailoverUpdateIdleTracksElectionAndPromotion covers the update gate's
// idle predicate: a fresh coordinator is idle, an in-progress election is not,
// and a promoted server contributes its own update idle state.
func TestFailoverUpdateIdleTracksElectionAndPromotion(t *testing.T) {
	f, _, _ := promotionFixture(t)
	if !f.UpdateIdle() {
		t.Fatal("fresh coordinator reports an update as busy")
	}

	f.mu.Lock()
	f.running = true
	f.mu.Unlock()
	if f.UpdateIdle() {
		t.Fatal("UpdateIdle() = true while an election is running")
	}

	server, err := orchestrator.NewWithConfig(f.orchestrator)
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.running = false
	f.promoted = server
	f.mu.Unlock()
	if !f.UpdateIdle() {
		t.Fatal("UpdateIdle() = false with an idle promoted server and no election")
	}
}
