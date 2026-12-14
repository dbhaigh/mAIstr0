package main

import (
	"context"
	"sync"

	"github.com/maistr0/maistr0/internal/logging"
	"github.com/maistr0/maistr0/internal/selfupdate"
)

// updateLoops bundles the two background update runners so main() can wait
// for both to finish before tearing down.
type updateLoops struct {
	peerDone    chan struct{}
	centralDone chan struct{}
}

// startUpdateLoops launches the peer-update runner (when a node agent is
// present) and the central-update runner (when central updates are enabled and
// an orchestrator or failover coordinator exists). It returns immediately;
// callers wait on the done channels during shutdown.
func startUpdateLoops(rc *runtimeConfig, rs *roleStartup, policy updatePolicy, shutdown func()) updateLoops {
	opts := rc.opts
	loops := updateLoops{
		peerDone:    make(chan struct{}),
		centralDone: make(chan struct{}),
	}

	if rs.updateNode != nil {
		go func() {
			defer close(loops.peerDone)
			selfupdate.RunWithControllerHandoffAndRequestsAndCentralUpdates(
				rc.runCtx,
				peerUpdateSource(rc, rs),
				updateIdlePredicate(rs),
				shutdown,
				selfupdate.ControllerHandoff{
					ControllerPID:  opts.hostControllerPID,
					ServiceManaged: opts.hostControllerManaged,
					RestartArgs:    opts.controllerRestart,
				},
				opts.upgradeRequests,
				policy.peerUpdates,
				policy.centralUpdates,
			)
		}()
	} else {
		close(loops.peerDone)
	}

	centralEligible := policy.centralUpdates &&
		(rs.updateOrchestrator != nil || rs.updateFailover != nil)
	switch {
	case centralEligible && rs.orchConfig.UpdateManifestURL != "":
		go func() {
			defer close(loops.centralDone)
			selfupdate.RunCentralUpdates(rc.runCtx, selfupdate.CentralUpdateOptions{
				ManifestURL:        rs.orchConfig.UpdateManifestURL,
				PublisherPublicKey: rs.centralKey,
				Coordinator:        centralUpdateCoordinator(rs),
				QueueSelfUpdate:    queueCentralSelfUpdate(opts),
			})
		}()
	default:
		close(loops.centralDone)
		if centralEligible {
			logging.Errorf("update", "central updates are enabled but update_manifest_url is not configured")
		}
	}
	return loops
}

// peerUpdateSource builds the source-supplier closure for the peer-update
// runner. It merges the node's own update peers with those of the elected
// orchestrator (combined role) or the currently promoted failover server.
func peerUpdateSource(rc *runtimeConfig, rs *roleStartup) func() selfupdate.Source {
	return func() selfupdate.Source {
		source := rs.updateNode.UpdateSource()
		source.PublisherPublicKey = rs.updatePublisherKey
		source.CentralUpdatePublicKey = rs.centralKey
		if rs.updateOrchestrator != nil {
			source.Peers = append(source.Peers, rs.updateOrchestrator.UpdateSource().Peers...)
		} else if rs.updateFailover != nil {
			if promoted := rs.updateFailover.ActiveOrchestrator(); promoted != nil {
				source.Peers = append(source.Peers, promoted.UpdateSource().Peers...)
			}
		}
		return source
	}
}

// updateIdlePredicate builds the idle predicate for the peer-update runner:
// every running update participant must report idle before an upgrade applies.
func updateIdlePredicate(rs *roleStartup) func() bool {
	return func() bool {
		return rs.updateNode.UpdateIdle() &&
			(rs.updateOrchestrator == nil || rs.updateOrchestrator.UpdateIdle()) &&
			(rs.updateFailover == nil || rs.updateFailover.UpdateIdle())
	}
}

// centralUpdateCoordinator builds the coordinator-supplier closure for the
// central-update runner: the elected orchestrator when one is running,
// otherwise the promoted failover server.
func centralUpdateCoordinator(rs *roleStartup) func() selfupdate.CentralUpdateCoordinator {
	return func() selfupdate.CentralUpdateCoordinator {
		if rs.updateOrchestrator != nil && rs.updateOrchestrator.Elected() {
			return rs.updateOrchestrator
		}
		if rs.updateFailover != nil {
			return rs.updateFailover.ActiveOrchestrator()
		}
		return nil
	}
}

// queueCentralSelfUpdate builds the request-queueing closure for the
// central-update runner. It forwards the request through the shared upgrade
// channel and waits for its completion signal.
func queueCentralSelfUpdate(opts *startupOptions) func(context.Context, selfupdate.UpgradeRequest) error {
	return func(ctx context.Context, request selfupdate.UpgradeRequest) error {
		request.Completion = make(chan error, 1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case opts.upgradeRequests <- request:
		default:
			return selfupdate.ErrUpgradeInProgress
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-request.Completion:
			return err
		}
	}
}

// newRuntimeShutdown builds the once-guarded shutdown function used when the
// update loops must stop: it cancels the runtime context, closes the quorum,
// node, and orchestrator components in reverse startup order, then exits.
func newRuntimeShutdown(rc *runtimeConfig, rs *roleStartup) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			rc.stopRuntime()
			if rs.closeQuorum != nil {
				rs.closeQuorum()
			}
			if rs.closeNode != nil {
				rs.closeNode()
			}
			if rs.closeOrchestrator != nil {
				rs.closeOrchestrator()
			}
		})
		exitProcess(0)
	}
}
