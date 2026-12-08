package orchestrator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hashicorp/raft"
	"github.com/maistr0/maistr0/internal/consensus"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

const (
	quorumMembershipPrefix       = "orchestrator/membership/v1/"
	quorumMembershipVersion      = 1
	quorumMemberActive           = "active"
	quorumMemberPending          = "pending"
	quorumMemberRevoked          = "revoked"
	quorumMembershipReadyTimeout = 10 * time.Second
)

var errQuorumPeerNotMember = errors.New("node is not an active replicated Raft voter")

type quorumMembershipConsensus interface {
	ClusterID() string
	Read(context.Context, string) ([]byte, bool, error)
	ListPrefix(context.Context, string) (map[string][]byte, error)
	Apply(context.Context, consensus.Mutation) (consensus.MutationResult, error)
	Configuration(context.Context) (raft.Configuration, error)
	RemoveVoter(context.Context, string) error
	AddVoter(context.Context, string, string) error
	SetPendingPeer(string, string) error
	RemovePendingPeer(string, string)
}

type quorumPeerTrust interface {
	TrustPeerDetails(string, string, string, string) error
	TrustPeerForPairing(string, string, string, string, bool) error
	TrustedPeers() map[string]string
	RemovePeer(string) error
	EjectNode(string) error
}

type quorumPeerMembership struct {
	Version        int    `json:"version"`
	NodeID         string `json:"node_id"`
	Generation     uint64 `json:"generation"`
	State          string `json:"state"`
	CertificatePEM string `json:"certificate_pem,omitempty"`
	Role           string `json:"role,omitempty"`
	Address        string `json:"address,omitempty"`
	RaftAddress    string `json:"raft_address,omitempty"`
}

func (s *Server) SetQuorumMembership(
	membership quorumMembershipConsensus,
	localNodeID string,
	localNodeTrust quorumPeerTrust,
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
	if s.quorumConsensus != nil {
		return errors.New("quorum membership is already configured")
	}
	s.quorumConsensus = membership
	s.quorumNodeTrust = localNodeTrust
	s.quorumLocalNodeID = localNodeID
	return nil
}

func (s *Server) ReconcileQuorumMembership(ctx context.Context) error {
	if s.quorumConsensus == nil || s.quorumNodeTrust == nil || s.identity == nil {
		return errors.New("quorum membership is not configured")
	}
	startupCtx, cancel := context.WithTimeout(ctx, quorumMembershipReadyTimeout)
	defer cancel()
	for {
		err := s.reconcileQuorumMembershipOnce(startupCtx)
		if err == nil {
			return nil
		}
		if !retryableQuorumMembershipError(err) {
			return err
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-startupCtx.Done():
			timer.Stop()
			return fmt.Errorf("wait for quorum membership readiness: %w", errors.Join(err, startupCtx.Err()))
		case <-timer.C:
		}
	}
}

func (s *Server) reconcileQuorumMembershipOnce(ctx context.Context) error {
	records, err := s.quorumConsensus.ListPrefix(ctx, quorumMembershipPrefix)
	if err != nil {
		return fmt.Errorf("read committed membership: %w", err)
	}
	keys := make([]string, 0, len(records))
	for key := range records {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		record, err := decodeQuorumPeerMembership(key, records[key])
		if err != nil {
			return err
		}
		if record.NodeID == s.quorumLocalNodeID || record.NodeID == s.SelfID() {
			return fmt.Errorf("quorum membership contains a reserved local identity %q", record.NodeID)
		}
		if _, err := s.reconcileQuorumMember(ctx, record.NodeID); err != nil {
			return fmt.Errorf("reconcile quorum member %q: %w", record.NodeID, err)
		}
	}

	latest, err := s.quorumConsensus.ListPrefix(ctx, quorumMembershipPrefix)
	if err != nil {
		return fmt.Errorf("verify committed membership: %w", err)
	}
	active := make(map[string]bool, len(latest))
	known := make(map[string]bool, len(latest))
	for key, raw := range latest {
		record, err := decodeQuorumPeerMembership(key, raw)
		if err != nil {
			return err
		}
		switch record.State {
		case quorumMemberActive:
			active[record.NodeID] = true
			known[record.NodeID] = true
		case quorumMemberPending:
			known[record.NodeID] = true
		}
	}
	configuration, err := s.quorumConsensus.Configuration(ctx)
	if err != nil {
		return fmt.Errorf("read committed voter configuration: %w", err)
	}
	for _, member := range configuration.Servers {
		if member.Suffrage != raft.Voter || string(member.ID) == s.quorumLocalNodeID {
			continue
		}
		if !active[string(member.ID)] {
			return fmt.Errorf("committed voter %q has no active replicated membership record", member.ID)
		}
	}
	for id := range active {
		if !hasVoter(configuration, id) {
			return fmt.Errorf("active replicated member %q is not a committed voter", id)
		}
	}
	for id := range s.identity.TrustedPeers() {
		if id != s.quorumLocalNodeID && !known[id] {
			return fmt.Errorf("trusted orchestrator peer %q is absent from replicated membership", id)
		}
	}
	for id := range s.quorumNodeTrust.TrustedPeers() {
		if id != s.SelfID() && id != s.quorumLocalNodeID && !known[id] {
			return fmt.Errorf("trusted local-node peer %q is absent from replicated membership", id)
		}
	}
	return nil
}

func retryableQuorumMembershipError(err error) bool {
	return errors.Is(err, consensus.ErrNotLeader) ||
		errors.Is(err, consensus.ErrOutcomeUnknown) ||
		errors.Is(err, raft.ErrLeadershipLost) ||
		errors.Is(err, raft.ErrNotLeader)
}

func (s *Server) readQuorumMember(ctx context.Context, nodeID string) (quorumPeerMembership, bool, error) {
	key := quorumMembershipKey(nodeID)
	raw, found, err := s.quorumConsensus.Read(ctx, key)
	if err != nil || !found {
		return quorumPeerMembership{}, found, err
	}
	record, err := decodeQuorumPeerMembership(key, raw)
	return record, err == nil, err
}

func (s *Server) admitQuorumMember(
	ctx context.Context,
	nodeID, certificatePEM, address string,
) (quorumPeerMembership, error) {
	if nodeID == s.quorumLocalNodeID || nodeID == s.SelfID() {
		return quorumPeerMembership{}, errors.New("cannot admit a local quorum identity as a peer")
	}
	if len(certificatePEM) > 64<<10 {
		return quorumPeerMembership{}, errors.New("peer certificate exceeds the quorum membership size limit")
	}
	if err := s.identity.ValidatePeer(nodeID, certificatePEM); err != nil {
		return quorumPeerMembership{}, err
	}
	address, err := normalizeQuorumPeerAddress(address)
	if err != nil {
		return quorumPeerMembership{}, err
	}
	current, found, err := s.readQuorumMember(ctx, nodeID)
	if err != nil {
		return quorumPeerMembership{}, fmt.Errorf("read current membership: %w", err)
	}
	if found && current.State == quorumMemberActive {
		currentFingerprint, err := peeridentity.CertificateFingerprint(current.CertificatePEM)
		if err != nil {
			return quorumPeerMembership{}, fmt.Errorf("validate committed peer certificate: %w", err)
		}
		requestFingerprint, err := peeridentity.CertificateFingerprint(certificatePEM)
		if err != nil {
			return quorumPeerMembership{}, err
		}
		if currentFingerprint == requestFingerprint {
			return s.reconcileQuorumMember(ctx, nodeID)
		}
	}
	voter, err := hasVoterConfig(ctx, s.quorumConsensus, nodeID)
	if err != nil {
		return quorumPeerMembership{}, fmt.Errorf("read committed voter configuration: %w", err)
	}
	if !voter {
		return quorumPeerMembership{}, errors.New("node must be admitted as a Raft voter before its paired trust can be committed")
	}
	generation := uint64(1)
	if found {
		generation, err = nextMembershipGeneration(current.Generation)
		if err != nil {
			return quorumPeerMembership{}, err
		}
	}
	record := quorumPeerMembership{
		Version: quorumMembershipVersion, NodeID: nodeID, Generation: generation,
		State: quorumMemberActive, CertificatePEM: certificatePEM, Role: "node", Address: address,
	}
	if err := s.applyQuorumMembership(ctx, record); err != nil {
		return quorumPeerMembership{}, fmt.Errorf("commit membership before changing trust: %w", err)
	}
	latest, err := s.reconcileQuorumMember(ctx, nodeID)
	if err != nil {
		return quorumPeerMembership{}, err
	}
	if latest.State != quorumMemberActive {
		return quorumPeerMembership{}, errors.New("membership was revoked while pairing; retry after refreshing cluster membership")
	}
	currentFingerprint, err := peeridentity.CertificateFingerprint(latest.CertificatePEM)
	if err != nil {
		return quorumPeerMembership{}, err
	}
	requestFingerprint, err := peeridentity.CertificateFingerprint(certificatePEM)
	if err != nil {
		return quorumPeerMembership{}, err
	}
	if currentFingerprint != requestFingerprint {
		return quorumPeerMembership{}, errors.New("membership certificate changed while pairing; retry after refreshing cluster membership")
	}
	return latest, nil
}

func (s *Server) promoteQuorumVoter(
	ctx context.Context,
	nodeID, certificatePEM, address, raftAddress string,
	allowRevoked bool,
) error {
	if nodeID == s.quorumLocalNodeID || nodeID == s.SelfID() {
		return errors.New("cannot admit a local quorum identity as a peer")
	}
	if len(certificatePEM) > 64<<10 {
		return errors.New("peer certificate exceeds the quorum membership size limit")
	}
	if err := s.identity.ValidatePeer(nodeID, certificatePEM); err != nil {
		return err
	}
	address, err := normalizeQuorumPeerAddress(address)
	if err != nil {
		return err
	}
	if err := validateQuorumRaftAddress(raftAddress); err != nil {
		return err
	}

	releaseAdmission, err := s.acquireQuorumAdmission(ctx, nodeID)
	if err != nil {
		return err
	}
	defer releaseAdmission()

	current, found, err := s.readQuorumMember(ctx, nodeID)
	if err != nil {
		return fmt.Errorf("read current membership: %w", err)
	}
	if found && current.State == quorumMemberRevoked && !allowRevoked {
		return peeridentity.ErrPeerBlocked
	}
	if found && current.State == quorumMemberActive {
		matches, err := sameQuorumPeerCertificate(current.CertificatePEM, certificatePEM)
		if err != nil {
			return fmt.Errorf("validate committed peer certificate: %w", err)
		}
		if matches && current.Address == address && current.RaftAddress == raftAddress {
			if err := s.requireQuorumVoter(ctx, nodeID); err != nil {
				return err
			}
			return nil
		}
		return errors.New("active membership differs from the requested voter; revoke it before re-admission")
	}

	pending := quorumPeerMembership{
		Version: quorumMembershipVersion, NodeID: nodeID, Generation: 1,
		State: quorumMemberPending, CertificatePEM: certificatePEM, Role: "node",
		Address: address, RaftAddress: raftAddress,
	}
	if found {
		if current.State == quorumMemberPending {
			matches, err := sameQuorumPeerCertificate(current.CertificatePEM, certificatePEM)
			if err != nil {
				return fmt.Errorf("validate pending peer certificate: %w", err)
			}
			if !matches || current.Address != address || current.RaftAddress != raftAddress {
				return errors.New("a different voter admission is already pending for this node ID")
			}
			pending = current
		} else {
			pending.Generation, err = nextMembershipGeneration(current.Generation)
			if err != nil {
				return err
			}
		}
	}
	if err := s.quorumConsensus.SetPendingPeer(nodeID, raftAddress); err != nil {
		return fmt.Errorf("authorize pending Raft peer address: %w", err)
	}
	if pending != current || !found || current.State != quorumMemberPending {
		if err := s.applyQuorumMembership(ctx, pending); err != nil {
			s.quorumConsensus.RemovePendingPeer(nodeID, raftAddress)
			return fmt.Errorf("commit pending voter admission: %w", err)
		}
	}
	if err := s.applyQuorumPeerTrust(pending); err != nil {
		return err
	}
	if err := s.quorumConsensus.AddVoter(ctx, nodeID, raftAddress); err != nil {
		return fmt.Errorf("add voter from committed pending admission: %w", err)
	}
	if err := s.applyQuorumMembership(ctx, quorumPeerMembership{
		Version: quorumMembershipVersion, NodeID: nodeID,
		Generation: pending.Generation, State: quorumMemberActive,
		CertificatePEM: pending.CertificatePEM, Role: pending.Role,
		Address: pending.Address, RaftAddress: pending.RaftAddress,
	}); err != nil {
		return fmt.Errorf("commit active voter membership: %w", err)
	}
	s.quorumConsensus.RemovePendingPeer(nodeID, raftAddress)
	latest, err := s.reconcileQuorumMember(ctx, nodeID)
	if err != nil {
		return err
	}
	if latest.State != quorumMemberActive {
		return errors.New("voter admission did not reach active membership")
	}
	return nil
}

func (s *Server) acquireQuorumAdmission(
	ctx context.Context,
	nodeID string,
) (func(), error) {
	for {
		s.quorumAdmissionMu.Lock()
		if s.quorumAdmissionInFlight == nil {
			s.quorumAdmissionInFlight = make(map[string]chan struct{})
		}
		if done := s.quorumAdmissionInFlight[nodeID]; done != nil {
			s.quorumAdmissionMu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-done:
				continue
			}
		}
		done := make(chan struct{})
		s.quorumAdmissionInFlight[nodeID] = done
		s.quorumAdmissionMu.Unlock()
		return func() {
			s.quorumAdmissionMu.Lock()
			if s.quorumAdmissionInFlight[nodeID] == done {
				delete(s.quorumAdmissionInFlight, nodeID)
				close(done)
			}
			s.quorumAdmissionMu.Unlock()
		}, nil
	}
}

func (s *Server) requireQuorumVoter(ctx context.Context, nodeID string) error {
	voter, err := hasVoterConfig(ctx, s.quorumConsensus, nodeID)
	if err != nil {
		return fmt.Errorf("read committed voter configuration: %w", err)
	}
	if !voter {
		return errors.New("voter admission is not available; the node is not a committed Raft voter")
	}
	return nil
}

func (s *Server) validateQuorumRegistration(
	ctx context.Context,
	nodeID string,
	certificate *x509.Certificate,
) error {
	if certificate == nil || certificate.Subject.CommonName != nodeID {
		return fmt.Errorf("%w: registration identity does not match the client certificate", errQuorumPeerNotMember)
	}
	record, found, err := s.readQuorumMember(ctx, nodeID)
	if err != nil {
		return fmt.Errorf("read quorum membership: %w", err)
	}
	if !found || record.State != quorumMemberActive {
		return errQuorumPeerNotMember
	}
	certificatePEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}))
	matches, err := sameQuorumPeerCertificate(record.CertificatePEM, certificatePEM)
	if err != nil {
		return fmt.Errorf("validate committed node certificate: %w", err)
	}
	if !matches {
		return fmt.Errorf("%w: client certificate differs from committed membership", errQuorumPeerNotMember)
	}
	voter, err := hasVoterConfig(ctx, s.quorumConsensus, nodeID)
	if err != nil {
		return fmt.Errorf("read committed voter configuration: %w", err)
	}
	if !voter {
		return errQuorumPeerNotMember
	}
	return nil
}

func (s *Server) revokeQuorumMember(ctx context.Context, nodeID string) error {
	if nodeID == s.quorumLocalNodeID || nodeID == s.SelfID() {
		return errors.New("cannot eject the local quorum identity")
	}
	releaseAdmission, err := s.acquireQuorumAdmission(ctx, nodeID)
	if err != nil {
		return err
	}
	defer releaseAdmission()
	if err := s.removeQuorumVoter(ctx, nodeID); err != nil {
		return fmt.Errorf("remove voter before revoking trust: %w", err)
	}
	current, found, err := s.readQuorumMember(ctx, nodeID)
	if err != nil {
		return fmt.Errorf("read current membership: %w", err)
	}
	if found && current.State == quorumMemberRevoked {
		_, err := s.reconcileQuorumMember(ctx, nodeID)
		return err
	}
	generation := uint64(1)
	if found {
		generation, err = nextMembershipGeneration(current.Generation)
		if err != nil {
			return err
		}
	}
	record := quorumPeerMembership{
		Version: quorumMembershipVersion, NodeID: nodeID, Generation: generation, State: quorumMemberRevoked,
	}
	if err := s.applyQuorumMembership(ctx, record); err != nil {
		return fmt.Errorf("commit membership revocation: %w", err)
	}
	latest, err := s.reconcileQuorumMember(ctx, nodeID)
	if err != nil {
		return err
	}
	if latest.State != quorumMemberRevoked {
		return errors.New("membership changed while ejecting; retry after refreshing cluster membership")
	}
	return nil
}

func (s *Server) reconcileQuorumMember(ctx context.Context, nodeID string) (quorumPeerMembership, error) {
	for {
		record, found, err := s.readQuorumMember(ctx, nodeID)
		if err != nil {
			return quorumPeerMembership{}, err
		}
		if !found {
			return quorumPeerMembership{}, fmt.Errorf("committed membership for %q is missing", nodeID)
		}
		configuration, err := s.quorumConsensus.Configuration(ctx)
		if err != nil {
			return quorumPeerMembership{}, err
		}
		voter := hasVoter(configuration, nodeID)
		switch record.State {
		case quorumMemberActive:
			if !voter {
				generation, err := nextMembershipGeneration(record.Generation)
				if err != nil {
					return quorumPeerMembership{}, err
				}
				record = quorumPeerMembership{
					Version: quorumMembershipVersion, NodeID: nodeID,
					Generation: generation, State: quorumMemberRevoked,
				}
				if err := s.applyQuorumMembership(ctx, record); err != nil {
					return quorumPeerMembership{}, fmt.Errorf("revoke non-voter membership: %w", err)
				}
				continue
			}
			s.quorumConsensus.RemovePendingPeer(nodeID, record.RaftAddress)
			if err := s.applyQuorumPeerTrust(record); err != nil {
				return quorumPeerMembership{}, err
			}
		case quorumMemberPending:
			if voter {
				generation, err := nextMembershipGeneration(record.Generation)
				if err != nil {
					return quorumPeerMembership{}, err
				}
				record.State = quorumMemberActive
				record.Generation = generation
				if err := s.applyQuorumMembership(ctx, record); err != nil {
					return quorumPeerMembership{}, fmt.Errorf("commit recovered active voter membership: %w", err)
				}
				continue
			}
			if err := s.applyQuorumPeerTrust(record); err != nil {
				return quorumPeerMembership{}, err
			}
			if err := s.quorumConsensus.SetPendingPeer(nodeID, record.RaftAddress); err != nil {
				return quorumPeerMembership{}, fmt.Errorf("restore pending Raft peer address: %w", err)
			}
		case quorumMemberRevoked:
			if voter {
				if err := s.removeQuorumVoter(ctx, nodeID); err != nil {
					return quorumPeerMembership{}, err
				}
				continue
			}
			s.quorumConsensus.RemovePendingPeer(nodeID, record.RaftAddress)
			if err := s.removeQuorumPeerTrust(nodeID); err != nil {
				return quorumPeerMembership{}, err
			}
		default:
			return quorumPeerMembership{}, fmt.Errorf("invalid committed membership state for %q", nodeID)
		}

		latest, exists, err := s.readQuorumMember(ctx, nodeID)
		if err != nil {
			return quorumPeerMembership{}, err
		}
		if !exists {
			continue
		}
		latestConfiguration, err := s.quorumConsensus.Configuration(ctx)
		if err != nil {
			return quorumPeerMembership{}, err
		}
		stateMatchesConfiguration := (record.State == quorumMemberActive) == hasVoter(latestConfiguration, nodeID)
		if latest == record && (stateMatchesConfiguration || record.State == quorumMemberPending && !hasVoter(latestConfiguration, nodeID)) {
			return record, nil
		}
	}
}

func (s *Server) applyQuorumPeerTrust(record quorumPeerMembership) error {
	if err := s.identity.TrustPeerForPairing(
		record.NodeID, record.CertificatePEM, record.Role, record.Address, true,
	); err != nil {
		return fmt.Errorf("apply committed membership to orchestrator trust: %w", err)
	}
	if err := s.quorumNodeTrust.TrustPeerForPairing(
		record.NodeID, record.CertificatePEM, record.Role, record.Address, true,
	); err != nil {
		return fmt.Errorf("apply committed membership to local node trust: %w", err)
	}
	return nil
}

func (s *Server) removeQuorumPeerTrust(nodeID string) error {
	if err := s.identity.EjectNode(nodeID); err != nil {
		return fmt.Errorf("apply committed revocation to orchestrator trust: %w", err)
	}
	if err := s.quorumNodeTrust.EjectNode(nodeID); err != nil {
		return fmt.Errorf("apply committed revocation to local node trust: %w", err)
	}
	return nil
}

func (s *Server) removeQuorumVoter(ctx context.Context, nodeID string) error {
	configuration, err := s.quorumConsensus.Configuration(ctx)
	if err != nil {
		return err
	}
	if !hasVoter(configuration, nodeID) {
		return nil
	}
	if nodeID == s.quorumLocalNodeID {
		return consensus.ErrLastVoter
	}
	return s.quorumConsensus.RemoveVoter(ctx, nodeID)
}

func (s *Server) applyQuorumMembership(ctx context.Context, record quorumPeerMembership) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode membership record: %w", err)
	}
	key := quorumMembershipKey(record.NodeID)
	digest := sha256.Sum256(append(append([]byte(key), 0), raw...))
	operationID := "membership:" + hex.EncodeToString(digest[:])
	_, err = s.quorumConsensus.Apply(ctx, consensus.Mutation{
		OperationID: operationID,
		Kind:        consensus.MutationPut,
		Key:         key,
		Value:       raw,
	})
	return err
}

func decodeQuorumPeerMembership(key string, raw []byte) (quorumPeerMembership, error) {
	if !strings.HasPrefix(key, quorumMembershipPrefix) {
		return quorumPeerMembership{}, fmt.Errorf("invalid quorum membership key %q", key)
	}
	if len(raw) > 128<<10 {
		return quorumPeerMembership{}, fmt.Errorf("quorum membership %q exceeds the record size limit", key)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var record quorumPeerMembership
	if err := decoder.Decode(&record); err != nil {
		return quorumPeerMembership{}, fmt.Errorf("decode quorum membership %q: %w", key, err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		if err == nil {
			return quorumPeerMembership{}, fmt.Errorf("quorum membership %q contains trailing data", key)
		}
		return quorumPeerMembership{}, fmt.Errorf("decode quorum membership %q trailing data: %w", key, err)
	}
	if record.Version != quorumMembershipVersion || strings.TrimSpace(record.NodeID) != record.NodeID ||
		record.NodeID == "" || len(record.NodeID) > 256 || record.Generation == 0 ||
		!utf8.ValidString(record.NodeID) || quorumMembershipKey(record.NodeID) != key {
		return quorumPeerMembership{}, fmt.Errorf("invalid quorum membership record %q", key)
	}
	switch record.State {
	case quorumMemberActive, quorumMemberPending:
		address, err := normalizeQuorumPeerAddress(record.Address)
		if record.Role != "node" || record.CertificatePEM == "" ||
			len(record.CertificatePEM) > 64<<10 || err != nil || address != record.Address {
			return quorumPeerMembership{}, fmt.Errorf("invalid active quorum membership %q", key)
		}
		if record.State == quorumMemberPending && validateQuorumRaftAddress(record.RaftAddress) != nil {
			return quorumPeerMembership{}, fmt.Errorf("invalid pending quorum membership %q", key)
		}
		if record.State == quorumMemberActive && record.RaftAddress != "" &&
			validateQuorumRaftAddress(record.RaftAddress) != nil {
			return quorumPeerMembership{}, fmt.Errorf("invalid active quorum membership %q", key)
		}
	case quorumMemberRevoked:
		if record.CertificatePEM != "" || record.Role != "" || record.Address != "" || record.RaftAddress != "" {
			return quorumPeerMembership{}, fmt.Errorf("invalid revoked quorum membership %q", key)
		}
	default:
		return quorumPeerMembership{}, fmt.Errorf("invalid quorum membership state %q", record.State)
	}
	return record, nil
}

func quorumMembershipKey(nodeID string) string {
	digest := sha256.Sum256([]byte(nodeID))
	return quorumMembershipPrefix + hex.EncodeToString(digest[:])
}

func hasVoter(configuration raft.Configuration, nodeID string) bool {
	for _, member := range configuration.Servers {
		if member.ID == raft.ServerID(nodeID) && member.Suffrage == raft.Voter {
			return true
		}
	}
	return false
}

func sameQuorumPeerCertificate(first, second string) (bool, error) {
	firstFingerprint, err := peeridentity.CertificateFingerprint(first)
	if err != nil {
		return false, err
	}
	secondFingerprint, err := peeridentity.CertificateFingerprint(second)
	if err != nil {
		return false, err
	}
	return firstFingerprint == secondFingerprint, nil
}

func normalizeQuorumPeerAddress(address string) (string, error) {
	if address == "" {
		return "", nil
	}
	if len(address) > 2048 {
		return "", errors.New("peer address exceeds the quorum membership size limit")
	}
	parsed, err := url.Parse(address)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil ||
		(parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("peer address must be an https URL without user information")
	}
	return "https://" + parsed.Host, nil
}

func validateQuorumRaftAddress(address string) error {
	if len(address) > 1024 {
		return errors.New("Raft address exceeds the quorum membership size limit")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return errors.New("Raft address must contain a host and fixed port")
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return errors.New("Raft address must not use an unspecified host")
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return errors.New("Raft address must use a port between 1 and 65535")
	}
	return nil
}

func hasVoterConfig(ctx context.Context, membership quorumMembershipConsensus, nodeID string) (bool, error) {
	configuration, err := membership.Configuration(ctx)
	if err != nil {
		return false, err
	}
	return hasVoter(configuration, nodeID), nil
}

func nextMembershipGeneration(current uint64) (uint64, error) {
	if current == ^uint64(0) {
		return 0, errors.New("quorum membership generation is exhausted")
	}
	return current + 1, nil
}
