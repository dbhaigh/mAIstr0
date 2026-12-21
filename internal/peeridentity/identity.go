package peeridentity

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type trustedPeer struct {
	Fingerprint string `json:"fingerprint"`
	Certificate string `json:"certificate"`
	Role        string `json:"role,omitempty"`
	Address     string `json:"address,omitempty"`
}

// IsTrustedNodeID reports whether id is currently pinned with the node role.
func (i *Identity) IsTrustedNodeID(id string) bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	peer, ok := i.trusted[id]
	return ok && peer.Role == "node"
}

type identityFile struct {
	ID                string                       `json:"id"`
	Certificate       string                       `json:"certificate"`
	ProtectedKeyRef   string                       `json:"protected_key_ref,omitempty"`
	ProtectionPending bool                         `json:"protection_pending,omitempty"`
	PrivateKey        string                       `json:"private_key,omitempty"`
	Trusted           map[string]trustedPeer       `json:"trusted"`
	BlockedNodes      map[string]bool              `json:"blocked_nodes,omitempty"`
	RejoinTickets     map[string]rejoinTicketEntry `json:"rejoin_tickets,omitempty"`
}

// Identity owns a node's self-signed TLS identity and the pins for cluster
// members explicitly admitted through pairing.
type Identity struct {
	// mu protects identity, pairing, trust, and protectedDigest. Protected
	// persistence acquires the nonblocking file lock after mu; open acquires
	// the file lock before publishing an Identity.
	mu              sync.RWMutex
	id              string
	path            string
	certificate     tls.Certificate
	certificatePEM  string
	privateKeyPEM   string
	protectedKeyRef string
	protectedDigest [sha256.Size]byte
	trusted         map[string]trustedPeer
	blockedNodes    map[string]bool
	pairingPIN      string
	pairingExpires  time.Time
	pairingAttempts int
	// now overrides the clock for deterministic pairing-window tests; nil uses time.Now.
	now             func() time.Time
	clientTransport *http.Transport
	activeConns     map[*identityConn]struct{}
	// rejoinMu serializes reads and writes of the short-lived local ticket sidecar.
	rejoinMu            sync.Mutex
	issuedRejoinTickets map[string]rejoinTicketEntry
}

type identityConn struct {
	net.Conn
	identity *Identity
	once     sync.Once
}

func auditTrustBoundary(level slog.Level, event string, attributes ...any) {
	fields := make([]any, 0, len(attributes)+4)
	fields = append(fields, "component", "security", "event", event)
	fields = append(fields, attributes...)
	slog.Default().Log(context.Background(), level, "trust boundary operation", fields...)
}

func peerCertificateAuditFields(certificates []*x509.Certificate) (string, string) {
	if len(certificates) == 0 || certificates[0] == nil {
		return "", ""
	}
	certificate := certificates[0]
	return certificate.Subject.CommonName, certificateFingerprint(certificate)
}

func bootstrapVerificationMode(fingerprint string, allowUntrusted bool) string {
	if fingerprint != "" {
		return "out_of_band_fingerprint"
	}
	if allowUntrusted {
		return "local_subnet_identity"
	}
	return "existing_trust"
}

func (c *identityConn) Close() error {
	var err error
	c.once.Do(func() {
		c.identity.mu.Lock()
		delete(c.identity.activeConns, c)
		c.identity.mu.Unlock()
		err = c.Conn.Close()
	})
	return err
}

func readIdentityFile(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !info.Mode().IsRegular() {
		return nil, errors.Join(errors.New("peeridentity: identity path is not a regular file"), file.Close())
	}
	if err := file.Chmod(0o600); err != nil {
		return nil, errors.Join(fmt.Errorf("peeridentity: restrict identity permissions: %w", err), file.Close())
	}
	raw, readErr := io.ReadAll(file)
	if err := errors.Join(readErr, file.Close()); err != nil {
		return nil, err
	}
	return raw, nil
}

// Open loads the stable ID and peer roster and creates a fresh process-local
// certificate for id. The private key is never persisted, so peers must accept
// the new certificate fingerprint after each restart.
func Open(path, id string) (*Identity, error) {
	if strings.TrimSpace(path) == "" || strings.TrimSpace(id) == "" {
		return nil, errors.New("peeridentity: identity path and id are required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("peeridentity: create identity directory: %w", err)
	}
	identity := &Identity{id: id, path: path, trusted: make(map[string]trustedPeer)}
	created := false
	raw, err := readIdentityFile(path)
	if err == nil {
		var saved identityFile
		if err := json.Unmarshal(raw, &saved); err != nil {
			return nil, fmt.Errorf("peeridentity: decode identity file: %w", err)
		}
		if saved.ID != id {
			return nil, fmt.Errorf("peeridentity: identity file belongs to %q, not %q", saved.ID, id)
		}
		if saved.ProtectedKeyRef != "" || saved.ProtectionPending {
			return nil, ErrProtectedIdentityRequired
		}
		identity.trusted = saved.Trusted
		identity.blockedNodes = saved.BlockedNodes
		if identity.trusted == nil {
			identity.trusted = make(map[string]trustedPeer)
		}
		identity.issuedRejoinTickets = saved.RejoinTickets
		if identity.issuedRejoinTickets == nil {
			identity.issuedRejoinTickets = make(map[string]rejoinTicketEntry)
		}
		if err := identity.createCertificate(); err != nil {
			return nil, fmt.Errorf("peeridentity: create ephemeral TLS identity: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("peeridentity: read identity file: %w", err)
	} else {
		if err := identity.createCertificate(); err != nil {
			return nil, err
		}
		created = true
	}
	certificate, err := tls.X509KeyPair([]byte(identity.certificatePEM), []byte(identity.privateKeyPEM))
	if err != nil {
		return nil, fmt.Errorf("peeridentity: load TLS identity: %w", err)
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("peeridentity: parse TLS certificate: %w", err)
	}
	if leaf.Subject.CommonName != id {
		return nil, fmt.Errorf("peeridentity: certificate belongs to %q, not %q", leaf.Subject.CommonName, id)
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) {
		return nil, errors.New("peeridentity: identity certificate is not valid yet")
	}
	certificate.Leaf = leaf
	identity.certificate = certificate
	if err := identity.persistLocked(); err != nil {
		return nil, err
	}
	event := "identity.ephemeral_certificate_created"
	if created {
		event = "identity.created"
	}
	auditTrustBoundary(slog.LevelInfo, event,
		"identity_id", id,
		"certificate_fingerprint", certificateFingerprint(leaf),
		"outcome", "success",
	)
	return identity, nil
}

// DefaultPath returns the per-user location for an owner's private identity.
func DefaultPath(owner string) string {
	base, err := os.UserConfigDir()
	if err != nil || base == "" {
		base = "."
	}
	var safe strings.Builder
	for _, r := range owner {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			safe.WriteRune(r)
		default:
			safe.WriteByte('-')
		}
	}
	return filepath.Join(base, "maistr0", "identity-"+safe.String()+".json")
}

func (i *Identity) createCertificate() error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return fmt.Errorf("peeridentity: generate private key: %w", err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          new(big.Int).SetInt64(now.UnixNano()),
		Subject:               pkix.Name{CommonName: i.id},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.AddDate(10, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return fmt.Errorf("peeridentity: create self-signed certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return fmt.Errorf("peeridentity: encode private key: %w", err)
	}
	i.certificatePEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	i.privateKeyPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	certificate, err := tls.X509KeyPair([]byte(i.certificatePEM), []byte(i.privateKeyPEM))
	if err != nil {
		return fmt.Errorf("peeridentity: load generated TLS identity: %w", err)
	}
	i.certificate = certificate
	return nil
}

// ID returns the stable identity represented by this certificate.
func (i *Identity) ID() string { return i.id }

// Path returns the persistent file containing this identity and its trust roster.
func (i *Identity) Path() string { return i.path }

// CertificatePEM returns the public certificate for PIN-authenticated
// bootstrap pairing.
func (i *Identity) CertificatePEM() string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.certificatePEM
}

// ServerTLSConfig requests a client certificate; authorization is performed
// by the trusted-peer middleware after the TLS handshake.
func (i *Identity) ServerTLSConfig() *tls.Config {
	i.mu.RLock()
	config := &tls.Config{
		Certificates: []tls.Certificate{i.certificate},
		ClientAuth:   tls.RequestClientCert,
		MinVersion:   tls.VersionTLS13,
	}
	i.mu.RUnlock()
	config.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		certificate, err := i.currentIdentityCertificate()
		if err != nil {
			return nil, err
		}
		current := config.Clone()
		current.GetConfigForClient = nil
		current.Certificates = []tls.Certificate{*certificate}
		return current, nil
	}
	return config
}

// PinnedPeerServerTLSConfig requires a client certificate whose current
// fingerprint is pinned by this identity.
func (i *Identity) PinnedPeerServerTLSConfig() *tls.Config {
	i.mu.RLock()
	config := &tls.Config{
		Certificates: []tls.Certificate{i.certificate},
		ClientAuth:   tls.RequireAnyClientCert,
		MinVersion:   tls.VersionTLS13,
	}
	i.mu.RUnlock()
	config.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		certificate, err := i.currentIdentityCertificate()
		if err != nil {
			return nil, err
		}
		current := config.Clone()
		current.GetConfigForClient = nil
		current.Certificates = []tls.Certificate{*certificate}
		return current, nil
	}
	config.VerifyConnection = func(state tls.ConnectionState) error {
		peerID, fingerprint := peerCertificateAuditFields(state.PeerCertificates)
		outcome := "accepted"
		defer func() {
			level := slog.LevelInfo
			if outcome != "accepted" {
				level = slog.LevelWarn
			}
			auditTrustBoundary(level, "peer.server_tls_verification",
				"identity_id", i.id, "peer_id", peerID, "certificate_fingerprint", fingerprint, "outcome", outcome)
		}()
		if len(state.PeerCertificates) == 0 || !i.IsTrustedCertificate(state.PeerCertificates[0]) {
			outcome = "rejected"
			return errors.New("peeridentity: client certificate is not pinned to a paired cluster member")
		}
		return nil
	}
	return config
}

// PinnedClientTLSConfig authenticates this identity and accepts only a
// currently pinned server certificate with the requested stable peer ID.
func (i *Identity) PinnedClientTLSConfig(expectedID string) *tls.Config {
	i.mu.RLock()
	certificate := i.certificate
	i.mu.RUnlock()
	config := &tls.Config{
		Certificates:       []tls.Certificate{certificate},
		InsecureSkipVerify: true, // The self-signed certificate is verified by its pin below.
		MinVersion:         tls.VersionTLS13,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return i.currentIdentityCertificate()
		},
	}
	config.VerifyConnection = func(state tls.ConnectionState) (verifyErr error) {
		peerID, fingerprint := peerCertificateAuditFields(state.PeerCertificates)
		outcome := "accepted"
		defer func() {
			level := slog.LevelInfo
			if outcome != "accepted" {
				level = slog.LevelWarn
			}
			auditTrustBoundary(level, "peer.client_tls_verification",
				"identity_id", i.id, "expected_peer_id", expectedID, "peer_id", peerID,
				"certificate_fingerprint", fingerprint, "outcome", outcome)
		}()
		if len(state.PeerCertificates) == 0 {
			outcome = "rejected"
			return errors.New("peeridentity: relay server did not present a certificate")
		}
		certificate := state.PeerCertificates[0]
		if certificate.Subject.CommonName != expectedID {
			outcome = "rejected"
			return fmt.Errorf("peeridentity: relay server identity does not match expected peer %q", expectedID)
		}
		if !i.IsTrustedCertificate(certificate) {
			outcome = "rejected"
			return errors.New("peeridentity: relay server certificate is not pinned to a paired cluster member")
		}
		return nil
	}
	return config
}

// DialPinned establishes an mTLS connection to a currently paired peer.
func (i *Identity) DialPinned(ctx context.Context, network, address, expectedID string) (net.Conn, error) {
	if strings.TrimSpace(expectedID) == "" {
		return nil, errors.New("peeridentity: expected peer ID is required")
	}
	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second},
		Config:    i.PinnedClientTLSConfig(expectedID),
	}
	connection, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	tlsConnection, ok := connection.(*tls.Conn)
	if !ok {
		_ = connection.Close()
		return nil, errors.New("peeridentity: pinned dial did not return a TLS connection")
	}
	state := tlsConnection.ConnectionState()
	if len(state.PeerCertificates) == 0 {
		_ = connection.Close()
		return nil, errors.New("peeridentity: relay server did not present a certificate")
	}
	peerCertificate := state.PeerCertificates[0]
	i.mu.Lock()
	peer, exists := i.trusted[expectedID]
	if !exists || !strings.EqualFold(peer.Fingerprint, certificateFingerprint(peerCertificate)) ||
		!certificateCurrentlyValid(peerCertificate, time.Now()) {
		i.mu.Unlock()
		_ = connection.Close()
		auditTrustBoundary(slog.LevelWarn, "peer.dial_rejected",
			"identity_id", i.id, "peer_id", expectedID,
			"certificate_fingerprint", certificateFingerprint(peerCertificate), "outcome", "rejected")
		return nil, errors.New("peeridentity: relay server certificate is no longer pinned")
	}
	if i.activeConns == nil {
		i.activeConns = make(map[*identityConn]struct{})
	}
	tracked := &identityConn{Conn: connection, identity: i}
	i.activeConns[tracked] = struct{}{}
	i.mu.Unlock()
	auditTrustBoundary(slog.LevelInfo, "peer.dial_authenticated",
		"identity_id", i.id, "peer_id", expectedID,
		"certificate_fingerprint", certificateFingerprint(peerCertificate), "outcome", "accepted")
	return tracked, nil
}

// TrackPinnedPeerConnection registers an authenticated inbound or outbound
// connection so pin changes can terminate traffic using a stale identity.
func (i *Identity) TrackPinnedPeerConnection(certificate *x509.Certificate, connection net.Conn) (result net.Conn, resultErr error) {
	peerID, fingerprint := "", ""
	if certificate != nil {
		peerID = certificate.Subject.CommonName
		fingerprint = certificateFingerprint(certificate)
	}
	outcome := "rejected"
	defer func() {
		level := slog.LevelInfo
		if resultErr != nil {
			level = slog.LevelWarn
		} else {
			outcome = "accepted"
		}
		auditTrustBoundary(level, "peer.connection_track",
			"identity_id", i.id, "peer_id", peerID, "certificate_fingerprint", fingerprint, "outcome", outcome)
	}()
	if certificate == nil || connection == nil {
		return nil, errors.New("peeridentity: a pinned certificate and connection are required")
	}
	if !certificateCurrentlyValid(certificate, time.Now()) {
		return nil, errors.New("peeridentity: peer certificate is outside its validity period")
	}
	id := certificate.Subject.CommonName
	if id == "" {
		return nil, errors.New("peeridentity: peer certificate has no identity")
	}
	i.mu.Lock()
	peer, exists := i.trusted[id]
	if !exists || !strings.EqualFold(peer.Fingerprint, fingerprint) {
		i.mu.Unlock()
		return nil, errors.New("peeridentity: peer connection certificate is not currently pinned")
	}
	if i.activeConns == nil {
		i.activeConns = make(map[*identityConn]struct{})
	}
	tracked := &identityConn{Conn: connection, identity: i}
	i.activeConns[tracked] = struct{}{}
	i.mu.Unlock()
	return tracked, nil
}

// ClientTransport returns a transport that presents this identity and accepts
// only server certificates pinned by a completed pairing.
func (i *Identity) ClientTransport() *http.Transport {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.clientTransport != nil {
		return i.clientTransport
	}
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			tracked := &identityConn{Conn: conn, identity: i}
			i.mu.Lock()
			if i.activeConns == nil {
				i.activeConns = make(map[*identityConn]struct{})
			}
			i.activeConns[tracked] = struct{}{}
			i.mu.Unlock()
			return tracked, nil
		},
		TLSClientConfig: &tls.Config{
			Certificates:       []tls.Certificate{i.certificate},
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS13,
			GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				return i.currentIdentityCertificate()
			},
			VerifyConnection: func(state tls.ConnectionState) error {
				if len(state.PeerCertificates) == 0 {
					return errors.New("peeridentity: server certificate is not pinned to a paired cluster member")
				}
				if !certificateCurrentlyValid(state.PeerCertificates[0], time.Now()) {
					return errors.New("peeridentity: server certificate is outside its validity period")
				}
				if !i.IsTrustedCertificate(state.PeerCertificates[0]) {
					return errors.New("peeridentity: server certificate is not pinned to a paired cluster member")
				}
				return nil
			},
		},
	}
	i.clientTransport = transport
	return transport
}

// ClientTransportForID also binds the server certificate to the expected
// paired identity, before any HTTP request is sent.
func (i *Identity) ClientTransportForID(expectedID string) (*http.Transport, error) {
	if strings.TrimSpace(expectedID) == "" {
		return nil, errors.New("peeridentity: expected server identity is required")
	}
	transport := i.ClientTransport().Clone()
	verifyPinned := transport.TLSClientConfig.VerifyConnection
	transport.TLSClientConfig.VerifyConnection = func(state tls.ConnectionState) error {
		if err := verifyPinned(state); err != nil {
			return err
		}
		if state.PeerCertificates[0].Subject.CommonName != expectedID {
			return fmt.Errorf("peeridentity: server identity does not match expected peer %q", expectedID)
		}
		return nil
	}
	return transport, nil
}

func (i *Identity) currentIdentityCertificate() (*tls.Certificate, error) {
	i.mu.Lock()
	leaf := i.certificate.Leaf
	if leaf == nil {
		if len(i.certificate.Certificate) == 0 {
			i.mu.Unlock()
			return nil, errors.New("peeridentity: identity certificate is unavailable")
		}
		var err error
		leaf, err = x509.ParseCertificate(i.certificate.Certificate[0])
		if err != nil {
			i.mu.Unlock()
			return nil, fmt.Errorf("peeridentity: parse identity certificate: %w", err)
		}
	}
	now := time.Now()
	if now.Before(leaf.NotBefore) {
		i.mu.Unlock()
		return nil, errors.New("peeridentity: identity certificate is not valid yet")
	}
	rotated := false
	if !now.Before(leaf.NotAfter) {
		if i.protectedKeyRef != "" {
			i.mu.Unlock()
			return nil, errors.New("peeridentity: protected identity certificate has expired; explicit recovery is required")
		}
		previousCertificate := i.certificate
		previousPEM := i.certificatePEM
		previousKey := i.privateKeyPEM
		if err := i.createCertificate(); err != nil {
			i.mu.Unlock()
			return nil, fmt.Errorf("peeridentity: rotate expired identity certificate: %w", err)
		}
		leaf, err := x509.ParseCertificate(i.certificate.Certificate[0])
		if err != nil {
			i.certificate = previousCertificate
			i.certificatePEM = previousPEM
			i.privateKeyPEM = previousKey
			i.mu.Unlock()
			return nil, fmt.Errorf("peeridentity: parse rotated identity certificate: %w", err)
		}
		i.certificate.Leaf = leaf
		if err := i.persistLocked(); err != nil {
			i.certificate = previousCertificate
			i.certificatePEM = previousPEM
			i.privateKeyPEM = previousKey
			i.mu.Unlock()
			return nil, fmt.Errorf("peeridentity: persist rotated identity certificate: %w", err)
		}
		rotated = true
	}
	certificate := i.certificate
	transport := i.clientTransport
	i.mu.Unlock()
	if rotated && transport != nil {
		transport.CloseIdleConnections()
	}
	return &certificate, nil
}

func (i *Identity) invalidateConnections() {
	i.mu.Lock()
	transport := i.clientTransport
	connections := make([]*identityConn, 0, len(i.activeConns))
	for connection := range i.activeConns {
		connections = append(connections, connection)
	}
	i.mu.Unlock()

	if transport != nil {
		transport.CloseIdleConnections()
	}
	for _, connection := range connections {
		_ = connection.Close()
	}
}

// BootstrapTransport is used only for PIN-authenticated first contact. It
// must not be used for ordinary cluster requests.
func (i *Identity) BootstrapTransport() *http.Transport {
	return i.bootstrapTransport("", "", false)
}

// BootstrapTransportForID verifies a previously pinned identity. A discovered
// name alone does not authenticate a first-contact certificate.
func (i *Identity) BootstrapTransportForID(expectedID string) *http.Transport {
	return i.bootstrapTransport(expectedID, "", false)
}

// BootstrapTransportForLANID accepts a first-contact certificate under the
// same-subnet pairing policy. When expectedID is nonempty it must match the
// certificate; an explicitly configured first-contact seed can leave it empty.
// Callers must first confirm the address is on a local subnet, and the server
// independently enforces its same-subnet pairing policy.
func (i *Identity) BootstrapTransportForLANID(expectedID string) *http.Transport {
	return i.bootstrapTransport(expectedID, "", true)
}

// BootstrapTransportForFingerprint uses an operator-verified out-of-band pin
// for enrollment or certificate rotation. It does not trust discovery metadata.
func (i *Identity) BootstrapTransportForFingerprint(expectedID, fingerprint string) *http.Transport {
	return i.bootstrapTransport(expectedID, fingerprint, false)
}

func (i *Identity) bootstrapTransport(expectedID, fingerprint string, allowUntrusted bool) *http.Transport {
	i.mu.RLock()
	defer i.mu.RUnlock()
	config := &tls.Config{
		Certificates:       []tls.Certificate{i.certificate},
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS13,
	}
	config.VerifyConnection = func(state tls.ConnectionState) error {
		peerID, peerFingerprint := peerCertificateAuditFields(state.PeerCertificates)
		outcome := "accepted"
		defer func() {
			level := slog.LevelInfo
			if outcome != "accepted" {
				level = slog.LevelWarn
			}
			auditTrustBoundary(level, "peer.bootstrap_tls_verification",
				"identity_id", i.id, "expected_peer_id", expectedID, "peer_id", peerID,
				"certificate_fingerprint", peerFingerprint, "verification_mode", bootstrapVerificationMode(fingerprint, allowUntrusted),
				"outcome", outcome)
		}()
		if len(state.PeerCertificates) == 0 {
			outcome = "rejected"
			return errors.New("peeridentity: bootstrap server did not present a certificate")
		}
		certificate := state.PeerCertificates[0]
		if !certificateCurrentlyValid(certificate, time.Now()) {
			outcome = "rejected"
			return errors.New("peeridentity: bootstrap server certificate is outside its validity period")
		}
		if expectedID != "" && certificate.Subject.CommonName != expectedID {
			outcome = "rejected"
			return fmt.Errorf("peeridentity: bootstrap server identity does not match expected peer %q", expectedID)
		}
		if fingerprint != "" {
			if err := ValidateFingerprint(fingerprint); err != nil {
				outcome = "rejected"
				return err
			}
			if !strings.EqualFold(certificateFingerprint(certificate), fingerprint) {
				outcome = "rejected"
				return errors.New("peeridentity: bootstrap server certificate fingerprint does not match the verified fingerprint")
			}
		} else if !allowUntrusted && !i.IsTrustedCertificate(certificate) {
			outcome = "rejected"
			return errors.New("peeridentity: first-contact pairing requires an out-of-band verified certificate fingerprint")
		}
		return nil
	}
	return &http.Transport{TLSClientConfig: config}
}

// NewPairingPIN creates a short-lived code accepted during first-contact
// pairing. The code is not persisted and must be communicated out of band.
func (i *Identity) NewPairingPIN() (string, error) {
	pin, err := generatePairingPIN()
	if err != nil {
		auditTrustBoundary(slog.LevelError, "pairing.pin_generation",
			"identity_id", i.id, "outcome", "failed")
		return "", err
	}
	expiresAt := i.pairingNow().Add(30 * time.Minute)
	i.mu.Lock()
	i.pairingPIN = pin
	i.pairingExpires = expiresAt
	i.pairingAttempts = 0
	i.mu.Unlock()
	auditTrustBoundary(slog.LevelInfo, "pairing.pin_generation",
		"identity_id", i.id, "expires_at", expiresAt, "outcome", "generated")
	return pin, nil
}

func generatePairingPIN() (string, error) {
	var random [4]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", fmt.Errorf("peeridentity: generate pairing PIN: %w", err)
	}
	value := uint32(random[0])<<24 | uint32(random[1])<<16 | uint32(random[2])<<8 | uint32(random[3])
	return fmt.Sprintf("%06d", value%900000+100000), nil
}

// EnsurePairingPIN returns the active code or creates one if it is inactive.
func (i *Identity) EnsurePairingPIN() (string, time.Time, error) {
	i.mu.Lock()
	now := i.pairingNow()
	if i.pairingPINActiveLocked(now) {
		pin, expiresAt := i.pairingPIN, i.pairingExpires
		i.mu.Unlock()
		return pin, expiresAt, nil
	}
	if i.pairingAttempts >= 20 && now.Before(i.pairingExpires) {
		i.mu.Unlock()
		return "", time.Time{}, errors.New("peeridentity: pairing PIN is locked after too many failed attempts")
	}
	pin, err := generatePairingPIN()
	if err != nil {
		i.mu.Unlock()
		return "", time.Time{}, err
	}
	i.pairingPIN = pin
	i.pairingExpires = now.Add(30 * time.Minute)
	i.pairingAttempts = 0
	expiresAt := i.pairingExpires
	i.mu.Unlock()
	auditTrustBoundary(slog.LevelInfo, "pairing.pin_generation",
		"identity_id", i.id, "expires_at", expiresAt, "outcome", "generated")
	return pin, expiresAt, nil
}

// VerifyPairingPIN checks the active short-lived pairing code.
func (i *Identity) VerifyPairingPIN(pin string) bool {
	i.mu.RLock()
	valid := i.pairingPINActiveLocked(i.pairingNow()) &&
		len(pin) == len(i.pairingPIN) &&
		subtle.ConstantTimeCompare([]byte(pin), []byte(i.pairingPIN)) == 1
	i.mu.RUnlock()
	outcome := "rejected"
	level := slog.LevelWarn
	if valid {
		outcome = "accepted"
		level = slog.LevelInfo
	}
	auditTrustBoundary(level, "pairing.pin_verification",
		"identity_id", i.id, "outcome", outcome)
	return valid
}

// ActivePairingPIN returns the current pairing code only while it can still
// be consumed.
func (i *Identity) ActivePairingPIN() (string, time.Time, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if !i.pairingPINActiveLocked(i.pairingNow()) {
		return "", time.Time{}, false
	}
	return i.pairingPIN, i.pairingExpires, true
}

func (i *Identity) pairingPINActiveLocked(now time.Time) bool {
	return i.pairingPIN != "" && i.pairingAttempts < 20 && now.Before(i.pairingExpires)
}

func (i *Identity) pairingNow() time.Time {
	if i.now != nil {
		return i.now()
	}
	return time.Now()
}

// ConsumePairingPIN atomically accepts a valid code once.
func (i *Identity) ConsumePairingPIN(pin string) bool {
	i.mu.Lock()
	if !i.pairingPINActiveLocked(i.pairingNow()) {
		i.mu.Unlock()
		auditTrustBoundary(slog.LevelWarn, "pairing.pin_consumption",
			"identity_id", i.id, "outcome", "inactive")
		return false
	}
	if len(pin) != len(i.pairingPIN) || subtle.ConstantTimeCompare([]byte(pin), []byte(i.pairingPIN)) != 1 {
		i.pairingAttempts++
		if i.pairingAttempts >= 20 {
			i.pairingPIN = ""
		}
		i.mu.Unlock()
		auditTrustBoundary(slog.LevelWarn, "pairing.pin_consumption",
			"identity_id", i.id, "outcome", "rejected")
		return false
	}
	i.pairingPIN = ""
	i.pairingExpires = time.Time{}
	i.mu.Unlock()
	auditTrustBoundary(slog.LevelInfo, "pairing.pin_consumption",
		"identity_id", i.id, "outcome", "accepted")
	return true
}

// TrustPeer adds or refreshes a peer certificate pin after pairing or a
// trusted roster update.
func (i *Identity) TrustPeer(id, certificatePEM string) error {
	return i.TrustPeerDetails(id, certificatePEM, "", "")
}

// TrustPeerDetails pins a peer certificate and stores its role and optional
// HTTPS address for reconnecting to paired orchestrators after restart.
func (i *Identity) TrustPeerDetails(id, certificatePEM, role, address string) (resultErr error) {
	return i.trustPeerDetails(id, certificatePEM, role, address, false)
}

// TrustPeerForPairing allows a valid one-use PIN to reauthorize an ejected ID.
func (i *Identity) TrustPeerForPairing(id, certificatePEM, role, address string, pinValid bool) error {
	return i.trustPeerDetails(id, certificatePEM, role, address, pinValid)
}

var ErrPeerBlocked = errors.New("peeridentity: node was ejected and requires a pairing PIN")

// HTTPSPeerAddress returns the HTTPS origin used for peer identity and
// control. Callers decide whether to trim input or allow an absent address.
// A valid address does not establish trust in the endpoint.
func HTTPSPeerAddress(address string) (string, bool) {
	parsed, err := url.Parse(address)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil ||
		(parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", false
	}
	return "https://" + parsed.Host, true
}

func (i *Identity) trustPeerDetails(id, certificatePEM, role, address string, allowBlocked bool) (resultErr error) {
	fingerprint := ""
	outcome := "rejected"
	defer func() {
		level := slog.LevelInfo
		if outcome == "rejected" || outcome == "persistence_failed" {
			level = slog.LevelWarn
		}
		auditTrustBoundary(level, "peer.trust_update",
			"identity_id", i.id, "peer_id", id, "certificate_fingerprint", fingerprint, "outcome", outcome)
	}()
	if role != "" && role != "node" && role != "orchestrator" {
		return fmt.Errorf("peeridentity: invalid peer role %q", role)
	}
	if address != "" {
		normalized, ok := HTTPSPeerAddress(address)
		if !ok {
			return errors.New("peeridentity: peer address must be an https URL without user information")
		}
		address = normalized
	}
	cert, err := validatePeerCertificate(id, certificatePEM)
	if err != nil {
		return err
	}
	i.mu.Lock()
	if i.blockedNodes[id] && !allowBlocked {
		i.mu.Unlock()
		return ErrPeerBlocked
	}
	previous, existed := i.trusted[id]
	wasBlocked := i.blockedNodes[id]
	delete(i.blockedNodes, id)
	peer := previous
	fingerprint = certificateFingerprint(cert)
	changed := !strings.EqualFold(peer.Fingerprint, fingerprint)
	peer.Fingerprint = fingerprint
	peer.Certificate = certificatePEM
	if role != "" {
		peer.Role = role
	}
	if address != "" {
		peer.Address = address
	}
	i.trusted[id] = peer
	err = i.persistLocked()
	if err != nil {
		i.restoreTrustLocked(id, previous, existed)
		if wasBlocked {
			i.blockedNodes[id] = true
		}
		changed = false
		outcome = "persistence_failed"
	}
	i.mu.Unlock()
	if changed {
		i.invalidateConnections()
	}
	if err == nil {
		switch {
		case !existed:
			outcome = "added"
		case changed:
			outcome = "updated"
		default:
			outcome = "refreshed"
		}
	}
	return err
}

// restoreTrustLocked undoes an unpersisted pin change so a peer is never
// trusted in memory without also being trusted after a restart. Callers hold mu.
func (i *Identity) restoreTrustLocked(id string, previous trustedPeer, existed bool) {
	if existed {
		i.trusted[id] = previous
		return
	}
	delete(i.trusted, id)
}

// RemovePairedOrchestrators removes federation-era orchestrator pins so
// upgraded instances only retain ordinary node identities in their roster.
func (i *Identity) RemovePairedOrchestrators() error {
	i.mu.Lock()
	changed := false
	removedCount := 0
	removed := make(map[string]trustedPeer)
	for id, peer := range i.trusted {
		if peer.Role == "orchestrator" {
			removed[id] = peer
			delete(i.trusted, id)
			changed = true
			removedCount++
		}
	}
	var err error
	if changed {
		err = i.persistLocked()
		if err != nil {
			for id, peer := range removed {
				i.trusted[id] = peer
			}
			changed = false
		}
	}
	i.mu.Unlock()
	if changed {
		i.invalidateConnections()
	}
	outcome := "unchanged"
	if changed {
		outcome = "removed"
	}
	if err != nil {
		outcome = "persistence_failed"
	}
	auditTrustBoundary(slog.LevelInfo, "peer.trust_remove_orchestrators",
		"identity_id", i.id, "removed_count", removedCount, "outcome", outcome)
	return err
}

func (i *Identity) ValidatePeer(id, certificatePEM string) (resultErr error) {
	fingerprint := ""
	certificate, err := validatePeerCertificate(id, certificatePEM)
	if err == nil {
		fingerprint = certificateFingerprint(certificate)
	}
	outcome := "accepted"
	level := slog.LevelInfo
	if err != nil {
		outcome = "rejected"
		level = slog.LevelWarn
	}
	auditTrustBoundary(level, "peer.certificate_validation",
		"identity_id", i.id, "peer_id", id, "certificate_fingerprint", fingerprint, "outcome", outcome)
	return err
}

func validatePeerCertificate(id, certificatePEM string) (*x509.Certificate, error) {
	cert, err := parseCertificate(certificatePEM)
	if err != nil {
		return nil, err
	}
	if cert.Subject.CommonName != id {
		return nil, fmt.Errorf("peeridentity: certificate identity %q does not match %q", cert.Subject.CommonName, id)
	}
	if !certificateCurrentlyValid(cert, time.Now()) {
		return nil, errors.New("peeridentity: peer certificate is outside its validity period")
	}
	return cert, nil
}

func certificateCurrentlyValid(cert *x509.Certificate, now time.Time) bool {
	return cert != nil && !now.Before(cert.NotBefore) && now.Before(cert.NotAfter)
}

// IsTrustedID reports whether the identity was explicitly paired.
func (i *Identity) IsTrustedID(id string) bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	_, ok := i.trusted[id]
	return ok
}

// IsProtected reports whether the identity uses a native credential store.
func (i *Identity) IsProtected() bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.protectedKeyRef != ""
}

// ReloadTrustedPeers refreshes the paired roster from the shared identity file.
// Private keys are never shared through this file.
func (i *Identity) ReloadTrustedPeers() (resultErr error) {
	defer func() {
		outcome := "success"
		level := slog.LevelInfo
		if resultErr != nil {
			outcome = "failed"
			level = slog.LevelWarn
		}
		auditTrustBoundary(level, "peer.trust_reload",
			"identity_id", i.id, "outcome", outcome)
	}()
	i.mu.RLock()
	protectedDigest := i.protectedDigest
	protected := i.protectedKeyRef != ""
	i.mu.RUnlock()
	raw, err := os.ReadFile(i.path)
	if err != nil {
		return fmt.Errorf("peeridentity: reload trust roster: %w", err)
	}
	var saved identityFile
	if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("peeridentity: decode shared identity: %w", err)
	}
	if saved.ID != i.id {
		return fmt.Errorf("peeridentity: shared identity belongs to %q, not %q", saved.ID, i.id)
	}
	if saved.Trusted == nil {
		saved.Trusted = make(map[string]trustedPeer)
	}
	if saved.RejoinTickets == nil {
		saved.RejoinTickets = make(map[string]rejoinTicketEntry)
	}
	i.mu.Lock()
	if protected && i.protectedDigest != protectedDigest {
		i.mu.Unlock()
		return ErrProtectedIdentityConflict
	}
	if saved.ProtectionPending || saved.ProtectedKeyRef != i.protectedKeyRef ||
		(i.protectedKeyRef != "" && saved.Certificate != i.certificatePEM) {
		i.mu.Unlock()
		return errors.New("peeridentity: shared identity protection or certificate changed")
	}
	i.trusted = saved.Trusted
	i.blockedNodes = saved.BlockedNodes
	i.issuedRejoinTickets = saved.RejoinTickets
	if protected {
		i.protectedDigest = sha256.Sum256(raw)
	}
	i.mu.Unlock()
	return nil
}

// IsTrustedOrchestratorID reports whether id is pinned with the orchestrator role.
func (i *Identity) IsTrustedOrchestratorID(id string) bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	peer, ok := i.trusted[id]
	return ok && peer.Role == "orchestrator"
}

// TrustedOrchestratorAt returns a previously paired orchestrator at address.
// An address associated with more than one identity is not a safe selector.
func (i *Identity) TrustedOrchestratorAt(address string) (string, error) {
	address, ok := HTTPSPeerAddress(strings.TrimSpace(address))
	if !ok {
		return "", errors.New("peeridentity: orchestrator address must be an https URL without user information")
	}
	i.mu.RLock()
	defer i.mu.RUnlock()
	var found string
	for id, peer := range i.trusted {
		if peer.Role != "orchestrator" || !strings.EqualFold(peer.Address, address) {
			continue
		}
		if found != "" && found != id {
			return "", errors.New("peeridentity: multiple paired orchestrators use the same address")
		}
		found = id
	}
	return found, nil
}

func (i *Identity) HasTrustedOrchestrator() bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	for _, peer := range i.trusted {
		if peer.Role == "orchestrator" {
			return true
		}
	}
	return false
}

// TrustedIDs returns the IDs of all paired cluster members.
func (i *Identity) TrustedIDs() []string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	ids := make([]string, 0, len(i.trusted))
	for id := range i.trusted {
		ids = append(ids, id)
	}
	return ids
}

// RemovePeer revokes a paired member's certificate pin.
func (i *Identity) RemovePeer(id string) error {
	i.mu.Lock()
	previous, exists := i.trusted[id]
	delete(i.trusted, id)
	err := i.persistLocked()
	if err != nil {
		i.restoreTrustLocked(id, previous, exists)
		exists = false
	}
	i.mu.Unlock()
	if exists {
		i.invalidateConnections()
	}
	outcome := "not_found"
	level := slog.LevelInfo
	if exists {
		outcome = "revoked"
	}
	if err != nil {
		outcome = "persistence_failed"
		level = slog.LevelError
	}
	auditTrustBoundary(level, "peer.trust_revoke",
		"identity_id", i.id, "peer_id", id, "outcome", outcome)
	return err
}

// EjectNode atomically revokes the peer and durably blocks PIN-less admission.
func (i *Identity) EjectNode(id string) (resultErr error) {
	defer func() {
		outcome, level := "blocked", slog.LevelInfo
		if resultErr != nil {
			outcome, level = "failed", slog.LevelWarn
		}
		auditTrustBoundary(level, "peer.ejection",
			"identity_id", i.id, "peer_id", id, "outcome", outcome)
	}()
	if strings.TrimSpace(id) != id || id == "" || id == i.id {
		return errors.New("peeridentity: invalid ejected node ID")
	}
	i.mu.Lock()
	previous, existed := i.trusted[id]
	previousBlocked := i.blockedNodes[id]
	previousTickets := i.issuedRejoinTickets
	nextTickets := ticketsWithoutBlockedNodes(previousTickets, map[string]bool{id: true})
	if previousBlocked && !existed && len(nextTickets) == len(previousTickets) {
		i.mu.Unlock()
		return nil
	}
	if i.blockedNodes == nil {
		i.blockedNodes = make(map[string]bool)
	}
	i.blockedNodes[id] = true
	delete(i.trusted, id)
	i.issuedRejoinTickets = nextTickets
	err := i.persistLocked()
	if err != nil {
		i.restoreTrustLocked(id, previous, existed)
		i.issuedRejoinTickets = previousTickets
		if !previousBlocked {
			delete(i.blockedNodes, id)
		}
	}
	i.mu.Unlock()
	if err != nil {
		return fmt.Errorf("peeridentity: persist node ejection: %w", err)
	}
	if existed {
		i.invalidateConnections()
	}
	return nil
}

// BlockedNodeIDs returns a stable snapshot of the local ejection blocklist.
func (i *Identity) BlockedNodeIDs() []string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	ids := make([]string, 0, len(i.blockedNodes))
	for id, blocked := range i.blockedNodes {
		if blocked {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

// ReplaceBlockedNodeIDs applies an authenticated coordinator snapshot.
func (i *Identity) ReplaceBlockedNodeIDs(ids []string) (resultErr error) {
	changed := false
	defer func() {
		if !changed && resultErr == nil {
			return
		}
		outcome, level := "applied", slog.LevelInfo
		if resultErr != nil {
			outcome, level = "failed", slog.LevelWarn
		}
		auditTrustBoundary(level, "peer.ejection_snapshot",
			"identity_id", i.id, "blocked_count", len(ids), "outcome", outcome)
	}()
	next := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id == "" || strings.TrimSpace(id) != id || id == i.id {
			return errors.New("peeridentity: invalid node ID in ejection blocklist")
		}
		next[id] = true
	}
	i.mu.Lock()
	previous := i.blockedNodes
	if maps.Equal(previous, next) {
		i.mu.Unlock()
		return nil
	}
	changed = true
	removed := make(map[string]trustedPeer)
	previousTickets := i.issuedRejoinTickets
	for id := range next {
		if peer, ok := i.trusted[id]; ok {
			removed[id] = peer
			delete(i.trusted, id)
		}
	}
	i.blockedNodes = next
	i.issuedRejoinTickets = ticketsWithoutBlockedNodes(previousTickets, next)
	if err := i.persistLocked(); err != nil {
		i.blockedNodes = previous
		i.issuedRejoinTickets = previousTickets
		for id, peer := range removed {
			i.trusted[id] = peer
		}
		i.mu.Unlock()
		return fmt.Errorf("peeridentity: persist ejection blocklist: %w", err)
	}
	i.mu.Unlock()
	if len(removed) != 0 {
		i.invalidateConnections()
	}
	return nil
}

func ticketsWithoutBlockedNodes(tickets map[string]rejoinTicketEntry, blocked map[string]bool) map[string]rejoinTicketEntry {
	for _, ticket := range tickets {
		if blocked[ticket.NodeID] {
			next := cloneRejoinTickets(tickets)
			for digest, entry := range next {
				if blocked[entry.NodeID] {
					delete(next, digest)
				}
			}
			return next
		}
	}
	return tickets
}

// IsTrustedCertificate validates a peer against the persisted certificate pin.
func (i *Identity) IsTrustedCertificate(cert *x509.Certificate) bool {
	if !certificateCurrentlyValid(cert, time.Now()) {
		return false
	}
	i.mu.RLock()
	defer i.mu.RUnlock()
	peer, ok := i.trusted[cert.Subject.CommonName]
	return ok && strings.EqualFold(peer.Fingerprint, certificateFingerprint(cert))
}

// RequireTrustedPeer rejects requests that did not present a currently pinned
// client certificate.
func (i *Identity) RequireTrustedPeer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 ||
			!i.IsTrustedCertificate(r.TLS.PeerCertificates[0]) {
			peerID, fingerprint := "", ""
			if r.TLS != nil {
				peerID, fingerprint = peerCertificateAuditFields(r.TLS.PeerCertificates)
			}
			auditTrustBoundary(slog.LevelWarn, "peer.request_authentication",
				"identity_id", i.id, "peer_id", peerID,
				"certificate_fingerprint", fingerprint, "outcome", "rejected")
			http.Error(w, "request requires a paired cluster identity", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// LoopbackOnly rejects plaintext HTTP requests from non-loopback clients.
func LoopbackOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			host = r.RemoteAddr
		}
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			http.Error(w, "plaintext HTTP is available only on loopback; pair the node and use mutual TLS", http.StatusForbidden)
			return
		}
		if !isLoopbackHost(r.Host) {
			http.Error(w, "loopback dashboard requires a localhost or loopback Host", http.StatusForbidden)
			return
		}
		if !sameLocalOrigin(r) {
			http.Error(w, "cross-origin dashboard requests are not allowed", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isLoopbackHost(hostHeader string) bool {
	if hostHeader == "" || strings.HasSuffix(hostHeader, ":") {
		return false
	}
	parsed, err := url.Parse("//" + hostHeader)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return false
	}
	hostname := parsed.Hostname()
	if strings.EqualFold(hostname, "localhost") {
		return true
	}
	ip := net.ParseIP(hostname)
	return ip != nil && ip.IsLoopback()
}

func sameLocalOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin != "" && !sameOriginHost(origin, r.Host, true) {
		return false
	}
	fetchSite := strings.ToLower(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")))
	if fetchSite != "" && fetchSite != "same-origin" {
		if fetchSite != "none" || (r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodOptions) {
			return false
		}
	}
	if origin == "" && fetchSite == "" {
		referer := r.Header.Get("Referer")
		if referer != "" && !sameOriginHost(referer, r.Host, false) {
			return false
		}
	}
	return true
}

func sameOriginHost(value, requestHost string, originOnly bool) bool {
	parsed, err := url.Parse(value)
	if err != nil || parsed.Host == "" || parsed.User != nil ||
		parsed.Scheme != "http" {
		return false
	}
	if originOnly && (parsed.Path != "" || parsed.RawQuery != "" || parsed.Fragment != "") {
		return false
	}
	requestURL, err := url.Parse("//" + requestHost)
	if err != nil || requestURL.Hostname() == "" || requestURL.User != nil {
		return false
	}
	originIP, requestIP := net.ParseIP(parsed.Hostname()), net.ParseIP(requestURL.Hostname())
	hostMatches := strings.EqualFold(parsed.Hostname(), requestURL.Hostname())
	if originIP != nil || requestIP != nil {
		hostMatches = originIP != nil && requestIP != nil && originIP.Equal(requestIP)
	}
	if !hostMatches {
		return false
	}
	originPort, requestPort := parsed.Port(), requestURL.Port()
	if originPort == "" {
		originPort = "80"
	}
	if requestPort == "" {
		requestPort = "80"
	}
	return originPort == requestPort
}

// TrustedPeers returns a copy of the public paired-member certificate roster.
func (i *Identity) TrustedPeers() map[string]string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	out := make(map[string]string, len(i.trusted))
	for id, peer := range i.trusted {
		out[id] = peer.Certificate
	}
	return out
}

func (i *Identity) encodeIdentityLocked() ([]byte, error) {
	saved := identityFile{
		ID: i.id, Certificate: i.certificatePEM, Trusted: i.trusted,
		BlockedNodes: i.blockedNodes, RejoinTickets: i.issuedRejoinTickets, ProtectedKeyRef: i.protectedKeyRef,
	}
	raw, err := json.Marshal(saved)
	if err != nil {
		return nil, fmt.Errorf("peeridentity: encode identity file: %w", err)
	}
	return raw, nil
}

func (i *Identity) persistLocked() (resultErr error) {
	raw, err := i.encodeIdentityLocked()
	if err != nil {
		return err
	}
	if i.protectedKeyRef != "" {
		unlock, err := acquireProtectedIdentityLock(i.path)
		if err != nil {
			return err
		}
		defer func() {
			if err := unlock(); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("peeridentity: release protected identity lock: %w", err))
			}
		}()
		return i.persistProtectedLocked(raw)
	}
	if err := writePrivateFile(i.path, raw); err != nil {
		return fmt.Errorf("peeridentity: persist identity file atomically: %w", err)
	}
	return nil
}

// persistProtectedLocked requires the file lock and either mu or exclusive ownership.
func (i *Identity) persistProtectedLocked(raw []byte) error {
	current, err := readIdentityFile(i.path)
	if err != nil {
		return fmt.Errorf("peeridentity: read protected identity before update: %w", err)
	}
	if sha256.Sum256(current) != i.protectedDigest {
		return ErrProtectedIdentityConflict
	}
	if err := writePrivateFile(i.path, raw); err != nil {
		return fmt.Errorf("peeridentity: persist protected identity file: %w", err)
	}
	i.protectedDigest = sha256.Sum256(raw)
	return nil
}

func parseCertificate(certificatePEM string) (*x509.Certificate, error) {
	block, _ := pem.Decode([]byte(certificatePEM))
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, errors.New("peeridentity: invalid PEM certificate")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("peeridentity: parse certificate: %w", err)
	}
	return cert, nil
}

func certificateFingerprint(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(sum[:])
}
