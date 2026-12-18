package orchestrator

import (
	"context"
	"errors"
	"strings"

	"github.com/maistr0/maistr0/internal/quorum"
)

// SetQuorumMembership wires quorum consensus and the local node's trust roster
// into the orchestrator. Call it once, after SetQuorumMode(true) and identity
// initialization, and before Run.
func (s *Server) SetQuorumMembership(
	membership quorum.Consensus,
	localNodeID string,
	localNodeTrust quorum.PeerTrust,
) error {
	if !s.quorumMode {
		return errors.New("quorum membership requires the staged quorum runtime")
	}
	if membership == nil || localNodeTrust == nil || strings.TrimSpace(localNodeID) == "" {
		return errors.New("quorum membership requires consensus, local node trust, and a node ID")
	}
	if localNodeID == s.SelfID() {
		return errors.New("quorum node ID must differ from the orchestrator ID")
	}
	if s.identity == nil {
		return errors.New("orchestrator identity is not initialized")
	}
	if s.quorum != nil {
		return errors.New("quorum membership is already configured")
	}
	s.quorum = quorum.New(s, s.identity, membership, localNodeTrust, localNodeID)
	return nil
}

// ReconcileQuorumMembership applies committed membership to both trust rosters
// at startup, retrying transient leadership errors until the readiness timeout.
func (s *Server) ReconcileQuorumMembership(ctx context.Context) error {
	if s.quorum == nil {
		return errors.New("quorum membership is not configured")
	}
	return s.quorum.Reconcile(ctx)
}
