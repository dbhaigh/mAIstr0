package main

import (
	"context"
	"testing"

	"github.com/maistr0/maistr0/internal/selfupdate"
)

func TestResolveRoleForcesNodeWhenOrchestratorAddressGiven(t *testing.T) {
	opts := startupOptions{role: "auto"}
	if got := resolveRole(&opts); got != "auto" {
		t.Fatalf("auto role without orchestrator address = %q, want auto", got)
	}
	opts.orchestratorAddr = "https://10.0.0.5:7450"
	if got := resolveRole(&opts); got != "node" {
		t.Fatalf("auto role with orchestrator address = %q, want node", got)
	}
	opts.role = "both"
	if got := resolveRole(&opts); got != "both" {
		t.Fatalf("explicit role must never be rewritten, got %q", got)
	}
}

func TestUpdatePolicyFromFlags(t *testing.T) {
	policy := updatePolicy{}.fromFlags(true, false, false, false)
	if !policy.peerUpdates || policy.centralUpdates {
		t.Fatalf("allow-peer-updates policy = %+v, want peer only", policy)
	}
	policy = updatePolicy{}.fromFlags(true, true, true, false)
	if policy.peerUpdates || !policy.centralUpdates {
		t.Fatalf("conflicting peer flags must disable peer updates, got %+v", policy)
	}
	policy = updatePolicy{}.fromFlags(false, false, true, true)
	if policy.peerUpdates || policy.centralUpdates {
		t.Fatalf("no update flags = %+v, want both disabled", policy)
	}
}

func TestApplyDisplayOverrides(t *testing.T) {
	rs := roleStartup{effectiveTrayMode: "hidden", autoOpen: true}
	applyDisplayOverrides(&rs, "taskbar", true)
	if rs.effectiveTrayMode != "taskbar" {
		t.Fatalf("explicit tray override not applied: %q", rs.effectiveTrayMode)
	}
	if rs.autoOpen {
		t.Fatal("--no-browser must suppress the dashboard auto-open")
	}
	rs = roleStartup{effectiveTrayMode: "hidden", autoOpen: true}
	applyDisplayOverrides(&rs, "", false)
	if rs.effectiveTrayMode != "hidden" || !rs.autoOpen {
		t.Fatalf("empty overrides must preserve resolved state: %+v", rs)
	}
}

func TestQueueCentralSelfUpdateRejectsWhenQueueFull(t *testing.T) {
	opts := startupOptions{upgradeRequests: make(chan selfupdate.UpgradeRequest, 1)}
	queue := queueCentralSelfUpdate(&opts)

	// Fill the queue so the next request finds it busy.
	opts.upgradeRequests <- selfupdate.UpgradeRequest{Completion: make(chan error, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := queue(ctx, selfupdate.UpgradeRequest{})
	if err != context.Canceled {
		t.Fatalf("cancelled context on busy queue = %v, want context.Canceled", err)
	}
}

func TestQueueCentralSelfUpdateForwardsAndWaitsForCompletion(t *testing.T) {
	opts := startupOptions{upgradeRequests: make(chan selfupdate.UpgradeRequest, 1)}
	queue := queueCentralSelfUpdate(&opts)
	done := make(chan error, 1)
	go func() {
		request := <-opts.upgradeRequests
		request.Completion <- nil
		close(done)
	}()
	if err := queue(context.Background(), selfupdate.UpgradeRequest{}); err != nil {
		t.Fatalf("queued central self-update: %v", err)
	}
	<-done
}
