// Package quorum replicates orchestrator node membership through Raft
// consensus and applies each committed record to the orchestrator and
// local-node peer trust rosters.
package quorum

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
	"sync"
	"time"
	"unicode/utf8"

	"github.com/hashicorp/raft"
	"github.com/maistr0/maistr0/internal/consensus"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

// Membership record states. A pending record pins a candidate's trust and
// Raft address before it becomes a voter; an active record matches a
// committed voter; a revoked record removes trust and voting rights.
const (
	StateActive  = "active"
	StatePending = "pending"
	StateRevoked = "revoked"
)

const (
	membershipPrefix = "orchestrator/membership/v1/"
	recordVersion    = 1
	readyTimeout     = 10 * time.Second
)

// ErrNotMember reports that a node has no active committed membership, its
// client certificate differs from the committed one, or it is not a voter.
var ErrNotMember = errors.New("node is not an active replicated Raft voter")

// Consensus is the replicated key-value store and Raft voter configuration
// that membership records are committed to.
type Consensus interface {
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

// PeerTrust is the local node's trust roster, kept in step with the
// orchestrator roster from committed membership.
type PeerTrust interface {
	TrustPeerDetails(string, string, string, string) error
	TrustPeerForPairing(string, string, string, string, bool) error
	TrustedPeers() map[string]string
	RemovePeer(string) error
	EjectNode(string) error
}

// Record is one node's committed membership. Its JSON form is stored under
// membershipPrefix plus the hex SHA-256 of the node ID; field names and the
// key format are a persistence contract.
type Record struct {
	Version        int    `json:"version"`
	NodeID         string `json:"node_id"`
	Generation     uint64 `json:"generation"`
	State          string `json:"state"`
	CertificatePEM string `json:"certificate_pem,omitempty"`
	Role           string `json:"role,omitempty"`
	Address        string `json:"address,omitempty"`
	RaftAddress    string `json:"raft_address,omitempty"`
}

// Host is the narrow view of the orchestrator server that [Membership]
// needs. SelfID is read on every call so a stale identity is never cached.
type Host interface {
	SelfID() string
}

// Identity is the orchestrator trust roster that committed membership is
// applied to.
type Identity interface {
	ValidatePeer(string, string) error
	TrustedPeers() map[string]string
	TrustPeerForPairing(string, string, string, string, bool) error
	EjectNode(string) error
}

// Membership replicates node membership through quorum consensus and applies
// each committed record to the orchestrator and local-node trust rosters.
// The orchestrator server constructs it once when quorum membership is
// configured; its HTTP handlers keep their routes and delegate here.
type Membership struct {
	host        Host
	identity    Identity
	consensus   Consensus
	nodeTrust   PeerTrust
	localNodeID string
	// admissionMu protects the per-node admission flight map only;
	// consensus, persistence, and network operations run without it held.
	admissionMu       sync.Mutex
	admissionInFlight map[string]chan struct{}
}

// New returns a Membership that commits through replicated and applies
// committed records to identity and nodeTrust. localNodeID is the local
// node's Raft voter ID; it and host.SelfID() are never admitted as peers.
func New(
	host Host,
	identity Identity,
	replicated Consensus,
	nodeTrust PeerTrust,
	localNodeID string,
) *Membership {
	return &Membership{
		host: host, identity: identity, consensus: replicated,
		nodeTrust: nodeTrust, localNodeID: localNodeID,
	}
}

// ClusterID returns the consensus cluster identity that enrollment requests
// must match.
func (m *Membership) ClusterID() string {
	return m.consensus.ClusterID()
}

// Reconcile applies committed membership to both trust rosters and verifies
// that records, voters, and trusted peers agree. It retries transient
// leadership errors until it succeeds, a non-retryable error occurs, or the
// startup readiness timeout expires.
func (m *Membership) Reconcile(ctx context.Context) error {
	startupCtx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()
	for {
		err := m.reconcileOnce(startupCtx)
		if err == nil {
			return nil
		}
		if !retryableError(err) {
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

func (m *Membership) reconcileOnce(ctx context.Context) error {
	records, err := m.consensus.ListPrefix(ctx, membershipPrefix)
	if err != nil {
		return fmt.Errorf("read committed membership: %w", err)
	}
	keys := make([]string, 0, len(records))
	for key := range records {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		record, err := decodeRecord(key, records[key])
		if err != nil {
			return err
		}
		if record.NodeID == m.localNodeID || record.NodeID == m.host.SelfID() {
			return fmt.Errorf("quorum membership contains a reserved local identity %q", record.NodeID)
		}
		if _, err := m.ReconcileMember(ctx, record.NodeID); err != nil {
			return fmt.Errorf("reconcile quorum member %q: %w", record.NodeID, err)
		}
	}

	latest, err := m.consensus.ListPrefix(ctx, membershipPrefix)
	if err != nil {
		return fmt.Errorf("verify committed membership: %w", err)
	}
	active := make(map[string]bool, len(latest))
	known := make(map[string]bool, len(latest))
	for key, raw := range latest {
		record, err := decodeRecord(key, raw)
		if err != nil {
			return err
		}
		switch record.State {
		case StateActive:
			active[record.NodeID] = true
			known[record.NodeID] = true
		case StatePending:
			known[record.NodeID] = true
		}
	}
	configuration, err := m.consensus.Configuration(ctx)
	if err != nil {
		return fmt.Errorf("read committed voter configuration: %w", err)
	}
	for _, member := range configuration.Servers {
		if member.Suffrage != raft.Voter || string(member.ID) == m.localNodeID {
			continue
		}
		if !active[string(member.ID)] {
			return fmt.Errorf("committed voter %q has no active replicated membership record", member.ID)
		}
	}
	for id := range active {
		if !HasVoter(configuration, id) {
			return fmt.Errorf("active replicated member %q is not a committed voter", id)
		}
	}
	for id := range m.identity.TrustedPeers() {
		if id != m.localNodeID && !known[id] {
			return fmt.Errorf("trusted orchestrator peer %q is absent from replicated membership", id)
		}
	}
	for id := range m.nodeTrust.TrustedPeers() {
		if id != m.host.SelfID() && id != m.localNodeID && !known[id] {
			return fmt.Errorf("trusted local-node peer %q is absent from replicated membership", id)
		}
	}
	return nil
}

func retryableError(err error) bool {
	return errors.Is(err, consensus.ErrNotLeader) ||
		errors.Is(err, consensus.ErrOutcomeUnknown) ||
		errors.Is(err, raft.ErrLeadershipLost) ||
		errors.Is(err, raft.ErrNotLeader)
}

// Read returns the committed membership record for nodeID and whether it
// exists.
func (m *Membership) Read(ctx context.Context, nodeID string) (Record, bool, error) {
	key := recordKey(nodeID)
	raw, found, err := m.consensus.Read(ctx, key)
	if err != nil || !found {
		return Record{}, found, err
	}
	record, err := decodeRecord(key, raw)
	return record, err == nil, err
}

// Admit commits an active record for a node that is already a Raft voter,
// then applies it to both trust rosters. Re-admitting the same certificate
// only reconciles the existing record.
func (m *Membership) Admit(
	ctx context.Context,
	nodeID, certificatePEM, address string,
) (Record, error) {
	if nodeID == m.localNodeID || nodeID == m.host.SelfID() {
		return Record{}, errors.New("cannot admit a local quorum identity as a peer")
	}
	if len(certificatePEM) > 64<<10 {
		return Record{}, errors.New("peer certificate exceeds the quorum membership size limit")
	}
	if err := m.identity.ValidatePeer(nodeID, certificatePEM); err != nil {
		return Record{}, err
	}
	address, err := NormalizePeerAddress(address)
	if err != nil {
		return Record{}, err
	}
	current, found, err := m.Read(ctx, nodeID)
	if err != nil {
		return Record{}, fmt.Errorf("read current membership: %w", err)
	}
	if found && current.State == StateActive {
		currentFingerprint, err := peeridentity.CertificateFingerprint(current.CertificatePEM)
		if err != nil {
			return Record{}, fmt.Errorf("validate committed peer certificate: %w", err)
		}
		requestFingerprint, err := peeridentity.CertificateFingerprint(certificatePEM)
		if err != nil {
			return Record{}, err
		}
		if currentFingerprint == requestFingerprint {
			return m.ReconcileMember(ctx, nodeID)
		}
	}
	voter, err := hasVoterConfig(ctx, m.consensus, nodeID)
	if err != nil {
		return Record{}, fmt.Errorf("read committed voter configuration: %w", err)
	}
	if !voter {
		return Record{}, errors.New("node must be admitted as a Raft voter before its paired trust can be committed")
	}
	generation := uint64(1)
	if found {
		generation, err = nextGeneration(current.Generation)
		if err != nil {
			return Record{}, err
		}
	}
	record := Record{
		Version: recordVersion, NodeID: nodeID, Generation: generation,
		State: StateActive, CertificatePEM: certificatePEM, Role: "node", Address: address,
	}
	if err := m.apply(ctx, record); err != nil {
		return Record{}, fmt.Errorf("commit membership before changing trust: %w", err)
	}
	latest, err := m.ReconcileMember(ctx, nodeID)
	if err != nil {
		return Record{}, err
	}
	if latest.State != StateActive {
		return Record{}, errors.New("membership was revoked while pairing; retry after refreshing cluster membership")
	}
	currentFingerprint, err := peeridentity.CertificateFingerprint(latest.CertificatePEM)
	if err != nil {
		return Record{}, err
	}
	requestFingerprint, err := peeridentity.CertificateFingerprint(certificatePEM)
	if err != nil {
		return Record{}, err
	}
	if currentFingerprint != requestFingerprint {
		return Record{}, errors.New("membership certificate changed while pairing; retry after refreshing cluster membership")
	}
	return latest, nil
}

// PromoteVoter admits a node as a Raft voter: it commits a pending record,
// pins the candidate's trust and Raft address, adds the voter, then commits
// the active record. A revoked node is re-admitted only when allowRevoked is
// set; retries with the same request are idempotent.
func (m *Membership) PromoteVoter(
	ctx context.Context,
	nodeID, certificatePEM, address, raftAddress string,
	allowRevoked bool,
) error {
	if nodeID == m.localNodeID || nodeID == m.host.SelfID() {
		return errors.New("cannot admit a local quorum identity as a peer")
	}
	if len(certificatePEM) > 64<<10 {
		return errors.New("peer certificate exceeds the quorum membership size limit")
	}
	if err := m.identity.ValidatePeer(nodeID, certificatePEM); err != nil {
		return err
	}
	address, err := NormalizePeerAddress(address)
	if err != nil {
		return err
	}
	if err := validateRaftAddress(raftAddress); err != nil {
		return err
	}

	releaseAdmission, err := m.acquireAdmission(ctx, nodeID)
	if err != nil {
		return err
	}
	defer releaseAdmission()

	current, found, err := m.Read(ctx, nodeID)
	if err != nil {
		return fmt.Errorf("read current membership: %w", err)
	}
	if found && current.State == StateRevoked && !allowRevoked {
		return peeridentity.ErrPeerBlocked
	}
	if found && current.State == StateActive {
		matches, err := SameCertificate(current.CertificatePEM, certificatePEM)
		if err != nil {
			return fmt.Errorf("validate committed peer certificate: %w", err)
		}
		if matches && current.Address == address && current.RaftAddress == raftAddress {
			if err := m.requireVoter(ctx, nodeID); err != nil {
				return err
			}
			return nil
		}
		return errors.New("active membership differs from the requested voter; revoke it before re-admission")
	}

	pending := Record{
		Version: recordVersion, NodeID: nodeID, Generation: 1,
		State: StatePending, CertificatePEM: certificatePEM, Role: "node",
		Address: address, RaftAddress: raftAddress,
	}
	if found {
		if current.State == StatePending {
			matches, err := SameCertificate(current.CertificatePEM, certificatePEM)
			if err != nil {
				return fmt.Errorf("validate pending peer certificate: %w", err)
			}
			if !matches || current.Address != address || current.RaftAddress != raftAddress {
				return errors.New("a different voter admission is already pending for this node ID")
			}
			pending = current
		} else {
			pending.Generation, err = nextGeneration(current.Generation)
			if err != nil {
				return err
			}
		}
	}
	if err := m.consensus.SetPendingPeer(nodeID, raftAddress); err != nil {
		return fmt.Errorf("authorize pending Raft peer address: %w", err)
	}
	if pending != current || !found || current.State != StatePending {
		if err := m.apply(ctx, pending); err != nil {
			m.consensus.RemovePendingPeer(nodeID, raftAddress)
			return fmt.Errorf("commit pending voter admission: %w", err)
		}
	}
	if err := m.applyPeerTrust(pending); err != nil {
		return err
	}
	if err := m.consensus.AddVoter(ctx, nodeID, raftAddress); err != nil {
		return fmt.Errorf("add voter from committed pending admission: %w", err)
	}
	if err := m.apply(ctx, Record{
		Version: recordVersion, NodeID: nodeID,
		Generation: pending.Generation, State: StateActive,
		CertificatePEM: pending.CertificatePEM, Role: pending.Role,
		Address: pending.Address, RaftAddress: pending.RaftAddress,
	}); err != nil {
		return fmt.Errorf("commit active voter membership: %w", err)
	}
	m.consensus.RemovePendingPeer(nodeID, raftAddress)
	latest, err := m.ReconcileMember(ctx, nodeID)
	if err != nil {
		return err
	}
	if latest.State != StateActive {
		return errors.New("voter admission did not reach active membership")
	}
	return nil
}

func (m *Membership) acquireAdmission(
	ctx context.Context,
	nodeID string,
) (func(), error) {
	for {
		m.admissionMu.Lock()
		if m.admissionInFlight == nil {
			m.admissionInFlight = make(map[string]chan struct{})
		}
		if done := m.admissionInFlight[nodeID]; done != nil {
			m.admissionMu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-done:
				continue
			}
		}
		done := make(chan struct{})
		m.admissionInFlight[nodeID] = done
		m.admissionMu.Unlock()
		return func() {
			m.admissionMu.Lock()
			if m.admissionInFlight[nodeID] == done {
				delete(m.admissionInFlight, nodeID)
				close(done)
			}
			m.admissionMu.Unlock()
		}, nil
	}
}

func (m *Membership) requireVoter(ctx context.Context, nodeID string) error {
	voter, err := hasVoterConfig(ctx, m.consensus, nodeID)
	if err != nil {
		return fmt.Errorf("read committed voter configuration: %w", err)
	}
	if !voter {
		return errors.New("voter admission is not available; the node is not a committed Raft voter")
	}
	return nil
}

// ValidateRegistration accepts a node registration only when certificate
// matches the node's active committed record and the node is a voter;
// otherwise the error wraps [ErrNotMember] or reports a read failure.
func (m *Membership) ValidateRegistration(
	ctx context.Context,
	nodeID string,
	certificate *x509.Certificate,
) error {
	if certificate == nil || certificate.Subject.CommonName != nodeID {
		return fmt.Errorf("%w: registration identity does not match the client certificate", ErrNotMember)
	}
	record, found, err := m.Read(ctx, nodeID)
	if err != nil {
		return fmt.Errorf("read quorum membership: %w", err)
	}
	if !found || record.State != StateActive {
		return ErrNotMember
	}
	certificatePEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}))
	matches, err := SameCertificate(record.CertificatePEM, certificatePEM)
	if err != nil {
		return fmt.Errorf("validate committed node certificate: %w", err)
	}
	if !matches {
		return fmt.Errorf("%w: client certificate differs from committed membership", ErrNotMember)
	}
	voter, err := hasVoterConfig(ctx, m.consensus, nodeID)
	if err != nil {
		return fmt.Errorf("read committed voter configuration: %w", err)
	}
	if !voter {
		return ErrNotMember
	}
	return nil
}

// Revoke removes nodeID as a voter, commits a revoked record, and removes it
// from both trust rosters. Revoking an already revoked node is idempotent.
func (m *Membership) Revoke(ctx context.Context, nodeID string) error {
	if nodeID == m.localNodeID || nodeID == m.host.SelfID() {
		return errors.New("cannot eject the local quorum identity")
	}
	releaseAdmission, err := m.acquireAdmission(ctx, nodeID)
	if err != nil {
		return err
	}
	defer releaseAdmission()
	if err := m.removeVoter(ctx, nodeID); err != nil {
		return fmt.Errorf("remove voter before revoking trust: %w", err)
	}
	current, found, err := m.Read(ctx, nodeID)
	if err != nil {
		return fmt.Errorf("read current membership: %w", err)
	}
	if found && current.State == StateRevoked {
		_, err := m.ReconcileMember(ctx, nodeID)
		return err
	}
	generation := uint64(1)
	if found {
		generation, err = nextGeneration(current.Generation)
		if err != nil {
			return err
		}
	}
	record := Record{
		Version: recordVersion, NodeID: nodeID, Generation: generation, State: StateRevoked,
	}
	if err := m.apply(ctx, record); err != nil {
		return fmt.Errorf("commit membership revocation: %w", err)
	}
	latest, err := m.ReconcileMember(ctx, nodeID)
	if err != nil {
		return err
	}
	if latest.State != StateRevoked {
		return errors.New("membership changed while ejecting; retry after refreshing cluster membership")
	}
	return nil
}

// ReconcileMember repairs an interrupted admission or revocation so the
// committed record, voter configuration, and trust rosters agree, and returns
// the settled record.
func (m *Membership) ReconcileMember(ctx context.Context, nodeID string) (Record, error) {
	for {
		record, found, err := m.Read(ctx, nodeID)
		if err != nil {
			return Record{}, err
		}
		if !found {
			return Record{}, fmt.Errorf("committed membership for %q is missing", nodeID)
		}
		configuration, err := m.consensus.Configuration(ctx)
		if err != nil {
			return Record{}, err
		}
		voter := HasVoter(configuration, nodeID)
		switch record.State {
		case StateActive:
			if !voter {
				generation, err := nextGeneration(record.Generation)
				if err != nil {
					return Record{}, err
				}
				record = Record{
					Version: recordVersion, NodeID: nodeID,
					Generation: generation, State: StateRevoked,
				}
				if err := m.apply(ctx, record); err != nil {
					return Record{}, fmt.Errorf("revoke non-voter membership: %w", err)
				}
				continue
			}
			m.consensus.RemovePendingPeer(nodeID, record.RaftAddress)
			if err := m.applyPeerTrust(record); err != nil {
				return Record{}, err
			}
		case StatePending:
			if voter {
				generation, err := nextGeneration(record.Generation)
				if err != nil {
					return Record{}, err
				}
				record.State = StateActive
				record.Generation = generation
				if err := m.apply(ctx, record); err != nil {
					return Record{}, fmt.Errorf("commit recovered active voter membership: %w", err)
				}
				continue
			}
			if err := m.applyPeerTrust(record); err != nil {
				return Record{}, err
			}
			if err := m.consensus.SetPendingPeer(nodeID, record.RaftAddress); err != nil {
				return Record{}, fmt.Errorf("restore pending Raft peer address: %w", err)
			}
		case StateRevoked:
			if voter {
				if err := m.removeVoter(ctx, nodeID); err != nil {
					return Record{}, err
				}
				continue
			}
			m.consensus.RemovePendingPeer(nodeID, record.RaftAddress)
			if err := m.removePeerTrust(nodeID); err != nil {
				return Record{}, err
			}
		default:
			return Record{}, fmt.Errorf("invalid committed membership state for %q", nodeID)
		}

		latest, exists, err := m.Read(ctx, nodeID)
		if err != nil {
			return Record{}, err
		}
		if !exists {
			continue
		}
		latestConfiguration, err := m.consensus.Configuration(ctx)
		if err != nil {
			return Record{}, err
		}
		stateMatchesConfiguration := (record.State == StateActive) == HasVoter(latestConfiguration, nodeID)
		if latest == record && (stateMatchesConfiguration || record.State == StatePending && !HasVoter(latestConfiguration, nodeID)) {
			return record, nil
		}
	}
}

func (m *Membership) applyPeerTrust(record Record) error {
	if err := m.identity.TrustPeerForPairing(
		record.NodeID, record.CertificatePEM, record.Role, record.Address, true,
	); err != nil {
		return fmt.Errorf("apply committed membership to orchestrator trust: %w", err)
	}
	if err := m.nodeTrust.TrustPeerForPairing(
		record.NodeID, record.CertificatePEM, record.Role, record.Address, true,
	); err != nil {
		return fmt.Errorf("apply committed membership to local node trust: %w", err)
	}
	return nil
}

func (m *Membership) removePeerTrust(nodeID string) error {
	if err := m.identity.EjectNode(nodeID); err != nil {
		return fmt.Errorf("apply committed revocation to orchestrator trust: %w", err)
	}
	if err := m.nodeTrust.EjectNode(nodeID); err != nil {
		return fmt.Errorf("apply committed revocation to local node trust: %w", err)
	}
	return nil
}

func (m *Membership) removeVoter(ctx context.Context, nodeID string) error {
	configuration, err := m.consensus.Configuration(ctx)
	if err != nil {
		return err
	}
	if !HasVoter(configuration, nodeID) {
		return nil
	}
	if nodeID == m.localNodeID {
		return consensus.ErrLastVoter
	}
	return m.consensus.RemoveVoter(ctx, nodeID)
}

func (m *Membership) apply(ctx context.Context, record Record) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode membership record: %w", err)
	}
	key := recordKey(record.NodeID)
	digest := sha256.Sum256(append(append([]byte(key), 0), raw...))
	operationID := "membership:" + hex.EncodeToString(digest[:])
	_, err = m.consensus.Apply(ctx, consensus.Mutation{
		OperationID: operationID,
		Kind:        consensus.MutationPut,
		Key:         key,
		Value:       raw,
	})
	return err
}

func decodeRecord(key string, raw []byte) (Record, error) {
	if !strings.HasPrefix(key, membershipPrefix) {
		return Record{}, fmt.Errorf("invalid quorum membership key %q", key)
	}
	if len(raw) > 128<<10 {
		return Record{}, fmt.Errorf("quorum membership %q exceeds the record size limit", key)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var record Record
	if err := decoder.Decode(&record); err != nil {
		return Record{}, fmt.Errorf("decode quorum membership %q: %w", key, err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		if err == nil {
			return Record{}, fmt.Errorf("quorum membership %q contains trailing data", key)
		}
		return Record{}, fmt.Errorf("decode quorum membership %q trailing data: %w", key, err)
	}
	if record.Version != recordVersion || strings.TrimSpace(record.NodeID) != record.NodeID ||
		record.NodeID == "" || len(record.NodeID) > 256 || record.Generation == 0 ||
		!utf8.ValidString(record.NodeID) || recordKey(record.NodeID) != key {
		return Record{}, fmt.Errorf("invalid quorum membership record %q", key)
	}
	switch record.State {
	case StateActive, StatePending:
		address, err := NormalizePeerAddress(record.Address)
		if record.Role != "node" || record.CertificatePEM == "" ||
			len(record.CertificatePEM) > 64<<10 || err != nil || address != record.Address {
			return Record{}, fmt.Errorf("invalid active quorum membership %q", key)
		}
		if record.State == StatePending && validateRaftAddress(record.RaftAddress) != nil {
			return Record{}, fmt.Errorf("invalid pending quorum membership %q", key)
		}
		if record.State == StateActive && record.RaftAddress != "" &&
			validateRaftAddress(record.RaftAddress) != nil {
			return Record{}, fmt.Errorf("invalid active quorum membership %q", key)
		}
	case StateRevoked:
		if record.CertificatePEM != "" || record.Role != "" || record.Address != "" || record.RaftAddress != "" {
			return Record{}, fmt.Errorf("invalid revoked quorum membership %q", key)
		}
	default:
		return Record{}, fmt.Errorf("invalid quorum membership state %q", record.State)
	}
	return record, nil
}

func recordKey(nodeID string) string {
	digest := sha256.Sum256([]byte(nodeID))
	return membershipPrefix + hex.EncodeToString(digest[:])
}

// HasVoter reports whether nodeID is a voter in configuration.
func HasVoter(configuration raft.Configuration, nodeID string) bool {
	for _, member := range configuration.Servers {
		if member.ID == raft.ServerID(nodeID) && member.Suffrage == raft.Voter {
			return true
		}
	}
	return false
}

// SameCertificate reports whether two PEM certificates have the same
// fingerprint.
func SameCertificate(first, second string) (bool, error) {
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

// NormalizePeerAddress validates a peer's advertised https URL and returns
// its scheme and host form; an empty address is allowed.
func NormalizePeerAddress(address string) (string, error) {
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

func validateRaftAddress(address string) error {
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

func hasVoterConfig(ctx context.Context, membership Consensus, nodeID string) (bool, error) {
	configuration, err := membership.Configuration(ctx)
	if err != nil {
		return false, err
	}
	return HasVoter(configuration, nodeID), nil
}

func nextGeneration(current uint64) (uint64, error) {
	if current == ^uint64(0) {
		return 0, errors.New("quorum membership generation is exhausted")
	}
	return current + 1, nil
}
