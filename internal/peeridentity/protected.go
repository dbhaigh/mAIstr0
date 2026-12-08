package peeridentity

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/fileguard"
	"github.com/zalando/go-keyring"
)

var (
	// ErrProtectedIdentityRequired prevents an existing protected identity from
	// being reopened through the ephemeral identity path.
	ErrProtectedIdentityRequired = errors.New("peeridentity: protected identity must be opened with its credential store")
	// ErrProtectedMigrationRequired requires an explicit migration decision for
	// existing identity files.
	ErrProtectedMigrationRequired = errors.New("peeridentity: explicit protected identity migration is required")
	// ErrProtectedKeyUnavailable identifies a missing or unavailable credential.
	ErrProtectedKeyUnavailable = errors.New("peeridentity: protected identity credential is unavailable")
	// ErrProtectedIdentityConflict prevents stale processes overwriting a newer roster.
	ErrProtectedIdentityConflict = errors.New("peeridentity: protected identity changed; reload its trust roster before retrying")
)

const protectedIdentityService = "maistr0.peeridentity.v1"

type protectedCredentialStore interface {
	Get(service, account string) (string, error)
	Set(service, account, secret string) error
}

type nativeCredentialStore struct{}

func (nativeCredentialStore) Get(service, account string) (string, error) {
	return keyring.Get(service, account)
}

func (nativeCredentialStore) Set(service, account, secret string) error {
	return keyring.Set(service, account, secret)
}

type protectedCredential struct {
	ID           string `json:"id"`
	Certificate  string `json:"certificate"`
	PrivateKey   string `json:"private_key"`
	SourceDigest string `json:"source_digest"`
	Committed    bool   `json:"committed"`
}

// OpenProtected opens a stable identity using the current user's native
// credential store. Existing legacy files require migrateLegacy to be true.
// Callers must stop legacy processes and back up existing state before
// migration.
func OpenProtected(path, id string, migrateLegacy bool) (*Identity, error) {
	return openProtected(path, id, migrateLegacy, nativeCredentialStore{})
}

// OpenConfigured selects the configured identity mode without implicitly
// migrating an existing legacy identity.
func OpenConfigured(path, id string, protected bool) (*Identity, error) {
	if protected {
		return OpenProtected(path, id, false)
	}
	return Open(path, id)
}

func openProtected(path, id string, migrateLegacy bool, store protectedCredentialStore) (identity *Identity, resultErr error) {
	if strings.TrimSpace(path) == "" || strings.TrimSpace(id) == "" {
		return nil, errors.New("peeridentity: identity path and id are required")
	}
	path, err := protectedIdentityPath(path)
	if err != nil {
		return nil, err
	}
	unlock, err := acquireProtectedIdentityLock(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := unlock(); err != nil {
			identity = nil
			resultErr = errors.Join(resultErr, fmt.Errorf("peeridentity: release protected identity lock: %w", err))
		}
	}()

	raw, readErr := readIdentityFile(path)
	exists := readErr == nil
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return nil, fmt.Errorf("peeridentity: read identity file: %w", readErr)
	}
	var saved identityFile
	if exists {
		if err := json.Unmarshal(raw, &saved); err != nil {
			return nil, fmt.Errorf("peeridentity: decode identity file: %w", err)
		}
		if saved.ID != id {
			return nil, fmt.Errorf("peeridentity: identity file belongs to %q, not %q", saved.ID, id)
		}
	}
	ref := protectedKeyReference(path, id)
	if saved.ProtectionPending && saved.ProtectedKeyRef == "" {
		return nil, errors.New("peeridentity: incomplete protected identity metadata")
	}
	if saved.ProtectedKeyRef != "" && saved.ProtectedKeyRef != ref {
		return nil, errors.New("peeridentity: protected identity path or credential reference changed")
	}
	if saved.ProtectedKeyRef != "" && saved.PrivateKey != "" {
		return nil, errors.New("peeridentity: protected identity file unexpectedly contains a private key")
	}
	legacy := exists && saved.ProtectedKeyRef == ""
	if legacy && !migrateLegacy {
		return nil, ErrProtectedMigrationRequired
	}
	if exists && !legacy {
		if err := fileguard.RestrictToCurrentUser(path); err != nil {
			return nil, fmt.Errorf("peeridentity: restrict protected identity file: %w", err)
		}
	}

	encoded, err := store.Get(protectedIdentityService, ref)
	if err != nil && !errors.Is(err, keyring.ErrNotFound) {
		return nil, fmt.Errorf("%w: read credential: %w", ErrProtectedKeyUnavailable, err)
	}
	var credential protectedCredential
	if err == nil {
		if !exists {
			return nil, errors.New("peeridentity: protected identity metadata is missing; explicit recovery is required")
		}
		if err := json.Unmarshal([]byte(encoded), &credential); err != nil {
			return nil, fmt.Errorf("peeridentity: decode protected credential: %w", err)
		}
		if credential.ID != id {
			return nil, errors.New("peeridentity: protected credential belongs to a different identity")
		}
		if legacy {
			if credential.Committed || credential.SourceDigest != identitySourceDigest(raw) {
				return nil, errors.New("peeridentity: protected credential conflicts with legacy identity; explicit recovery is required")
			}
		} else {
			if credential.Certificate != saved.Certificate {
				return nil, errors.New("peeridentity: protected credential and identity certificate differ")
			}
			if saved.ProtectionPending && credential.SourceDigest != identitySourceDigest(raw) {
				return nil, errors.New("peeridentity: pending identity changed during migration")
			}
		}
	} else {
		if exists && !legacy && !saved.ProtectionPending {
			return nil, fmt.Errorf("%w: %w", ErrProtectedKeyUnavailable, err)
		}
		candidate := &Identity{id: id}
		if legacy && saved.PrivateKey != "" {
			candidate.certificatePEM, candidate.privateKeyPEM = saved.Certificate, saved.PrivateKey
		} else if err := candidate.createCertificate(); err != nil {
			return nil, fmt.Errorf("peeridentity: generate protected identity: %w", err)
		}
		if _, err := validateProtectedCertificate(id, candidate.certificatePEM, candidate.privateKeyPEM); err != nil {
			return nil, err
		}
		if !legacy {
			saved.ID = id
			saved.Certificate = candidate.certificatePEM
			saved.ProtectedKeyRef = ref
			saved.ProtectionPending = true
			raw, err = json.MarshalIndent(saved, "", "  ")
			if err != nil {
				return nil, fmt.Errorf("peeridentity: encode pending protected identity: %w", err)
			}
			if err := writePrivateFile(path, raw); err != nil {
				return nil, fmt.Errorf("peeridentity: persist pending protected identity: %w", err)
			}
		}
		credential = protectedCredential{
			ID: id, Certificate: candidate.certificatePEM, PrivateKey: candidate.privateKeyPEM,
			SourceDigest: identitySourceDigest(raw),
		}
		if err := saveProtectedCredential(store, ref, credential); err != nil {
			return nil, err
		}
	}

	certificate, err := validateProtectedCertificate(id, credential.Certificate, credential.PrivateKey)
	if err != nil {
		return nil, err
	}
	if legacy && saved.PrivateKey != "" && saved.Certificate != credential.Certificate {
		return nil, errors.New("peeridentity: legacy certificate conflicts with protected credential")
	}
	if saved.ProtectionPending && credential.Committed {
		return nil, errors.New("peeridentity: protected identity metadata was rolled back")
	}
	identity = &Identity{
		id: id, path: path, certificate: certificate, certificatePEM: credential.Certificate,
		privateKeyPEM: credential.PrivateKey, protectedKeyRef: ref,
		protectedDigest: sha256.Sum256(raw), trusted: saved.Trusted, blockedNodes: saved.BlockedNodes,
		issuedRejoinTickets: saved.RejoinTickets,
	}
	if identity.trusted == nil {
		identity.trusted = make(map[string]trustedPeer)
	}
	if identity.issuedRejoinTickets == nil {
		identity.issuedRejoinTickets = make(map[string]rejoinTicketEntry)
	}
	if legacy || saved.ProtectionPending {
		updated, err := identity.encodeIdentityLocked()
		if err != nil {
			return nil, err
		}
		if err := identity.persistProtectedLocked(updated); err != nil {
			return nil, err
		}
	}
	if !credential.Committed {
		credential.Committed = true
		if err := saveProtectedCredential(store, ref, credential); err != nil {
			return nil, fmt.Errorf("peeridentity: finalize protected identity: %w", err)
		}
	}
	auditTrustBoundary(slog.LevelInfo, "identity.protected_opened",
		"identity_id", id, "certificate_fingerprint", certificateFingerprint(certificate.Leaf), "outcome", "success")
	return identity, nil
}

func protectedIdentityPath(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("peeridentity: resolve identity path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absolute), 0o700); err != nil {
		return "", fmt.Errorf("peeridentity: create identity directory: %w", err)
	}
	dir, err := filepath.EvalSymlinks(filepath.Dir(absolute))
	if err != nil {
		return "", fmt.Errorf("peeridentity: resolve identity directory: %w", err)
	}
	absolute = filepath.Join(dir, filepath.Base(absolute))
	info, err := os.Lstat(absolute)
	if err == nil && info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("peeridentity: protected identity file cannot be a symbolic link")
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("peeridentity: inspect protected identity file: %w", err)
	}
	return absolute, nil
}

func protectedKeyReference(path, id string) string {
	if runtime.GOOS == "windows" {
		path = strings.ToLower(path)
	}
	sum := sha256.Sum256([]byte("maistr0/peeridentity/v1\x00" + path + "\x00" + id))
	return hex.EncodeToString(sum[:])
}

func identitySourceDigest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func saveProtectedCredential(store protectedCredentialStore, ref string, credential protectedCredential) error {
	raw, err := json.Marshal(credential)
	if err != nil {
		return fmt.Errorf("peeridentity: encode protected credential: %w", err)
	}
	if len(raw) > 2560 {
		return errors.New("peeridentity: protected credential exceeds the native store size limit")
	}
	if err := store.Set(protectedIdentityService, ref, string(raw)); err != nil {
		return fmt.Errorf("%w: write credential: %w", ErrProtectedKeyUnavailable, err)
	}
	readback, err := store.Get(protectedIdentityService, ref)
	if err != nil {
		return fmt.Errorf("%w: verify credential: %w", ErrProtectedKeyUnavailable, err)
	}
	if subtle.ConstantTimeCompare(raw, []byte(readback)) != 1 {
		return errors.New("peeridentity: protected credential verification failed")
	}
	return nil
}

func validateProtectedCertificate(id, certificatePEM, privateKeyPEM string) (tls.Certificate, error) {
	certificate, err := tls.X509KeyPair([]byte(certificatePEM), []byte(privateKeyPEM))
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("peeridentity: invalid protected certificate or key: %w", err)
	}
	if len(certificate.Certificate) != 1 {
		return tls.Certificate{}, errors.New("peeridentity: protected identity must contain exactly one certificate")
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("peeridentity: parse protected certificate: %w", err)
	}
	if leaf.Subject.CommonName != id || !certificateCurrentlyValid(leaf, time.Now()) {
		return tls.Certificate{}, errors.New("peeridentity: protected certificate has the wrong identity or is not currently valid")
	}
	if err := leaf.CheckSignatureFrom(leaf); err != nil {
		return tls.Certificate{}, fmt.Errorf("peeridentity: protected certificate is not self-signed: %w", err)
	}
	certificate.Leaf = leaf
	return certificate, nil
}
