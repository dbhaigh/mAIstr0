package peeridentity

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/zalando/go-keyring"
)

type fakeProtectedStore struct {
	mu        sync.Mutex
	values    map[string]string
	getCount  int
	setCount  int
	failGetAt map[int]error
	failSetAt map[int]error
}

func newFakeProtectedStore() *fakeProtectedStore {
	return &fakeProtectedStore{
		values: make(map[string]string), failGetAt: make(map[int]error), failSetAt: make(map[int]error),
	}
}

func (s *fakeProtectedStore) Get(service, account string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCount++
	if err := s.failGetAt[s.getCount]; err != nil {
		return "", err
	}
	value, ok := s.values[service+":"+account]
	if !ok {
		return "", keyring.ErrNotFound
	}
	return value, nil
}

func (s *fakeProtectedStore) Set(service, account, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setCount++
	if err := s.failSetAt[s.setCount]; err != nil {
		return err
	}
	s.values[service+":"+account] = value
	return nil
}

func TestOpenProtectedPreservesCertificateAndTrust(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.json")
	store := newFakeProtectedStore()
	first, err := openProtected(path, "stable-node", false, store)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := Open(filepath.Join(t.TempDir(), "peer.json"), "peer")
	if err != nil {
		t.Fatal(err)
	}
	if err := first.TrustPeer(peer.ID(), peer.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	second, err := openProtected(path, first.ID(), false, store)
	if err != nil {
		t.Fatal(err)
	}
	if second.CertificatePEM() != first.CertificatePEM() || !second.IsTrustedID(peer.ID()) {
		t.Fatal("restart changed the protected certificate or discarded trust")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(first.privateKeyPEM)) || bytes.Contains(raw, []byte(`"private_key"`)) {
		t.Fatal("protected identity file contains the private key")
	}
	if _, err := Open(path, first.ID()); !errors.Is(err, ErrProtectedIdentityRequired) {
		t.Fatalf("ephemeral reopen error = %v, want protected identity error", err)
	}
}

func TestProtectedIdentityPersistsEjectionBlocklist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.json")
	store := newFakeProtectedStore()
	identity, err := openProtected(path, "leader", false, store)
	if err != nil {
		t.Fatal(err)
	}
	if err := identity.EjectNode("worker"); err != nil {
		t.Fatal(err)
	}
	restarted, err := openProtected(path, "leader", false, store)
	if err != nil {
		t.Fatal(err)
	}
	if ids := restarted.BlockedNodeIDs(); len(ids) != 1 || ids[0] != "worker" {
		t.Fatalf("restarted blocklist = %v", ids)
	}
}

func TestOpenProtectedExplicitLegacyMigrationPreservesKeyAndRoster(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.json")
	original, err := Open(path, "legacy-node")
	if err != nil {
		t.Fatal(err)
	}
	peer, err := Open(filepath.Join(t.TempDir(), "peer.json"), "peer")
	if err != nil {
		t.Fatal(err)
	}
	if err := original.TrustPeer(peer.ID(), peer.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	legacy := identityFile{
		ID: original.ID(), Certificate: original.CertificatePEM(),
		PrivateKey: original.privateKeyPEM, Trusted: original.trusted,
	}
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	store := newFakeProtectedStore()
	if _, err := openProtected(path, original.ID(), false, store); !errors.Is(err, ErrProtectedMigrationRequired) {
		t.Fatalf("migration without approval error = %v", err)
	}
	afterDenied, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, afterDenied) {
		t.Fatal("unapproved migration changed the legacy file")
	}
	migrated, err := openProtected(path, original.ID(), true, store)
	if err != nil {
		t.Fatal(err)
	}
	if migrated.CertificatePEM() != original.CertificatePEM() || !migrated.IsTrustedID(peer.ID()) {
		t.Fatal("migration changed the reusable key or discarded the trust roster")
	}
	persisted, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(persisted, []byte(`"private_key"`)) {
		t.Fatal("legacy private key remains in the migrated file")
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openProtected(path, original.ID(), true, store); err == nil {
		t.Fatal("restored legacy metadata silently replaced committed protected identity")
	}
}

func TestOpenProtectedResumesInterruptedCreation(t *testing.T) {
	t.Run("credential write", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "identity.json")
		store := newFakeProtectedStore()
		store.failSetAt[1] = errors.New("credential store unavailable")
		if _, err := openProtected(path, "node", false, store); !errors.Is(err, ErrProtectedKeyUnavailable) {
			t.Fatalf("initial open error = %v", err)
		}
		if _, err := Open(path, "node"); !errors.Is(err, ErrProtectedIdentityRequired) {
			t.Fatalf("pending identity allowed ephemeral fallback: %v", err)
		}
		created, err := openProtected(path, "node", false, store)
		if err != nil {
			t.Fatal(err)
		}
		reopened, err := openProtected(path, "node", false, store)
		if err != nil {
			t.Fatal(err)
		}
		if created.CertificatePEM() != reopened.CertificatePEM() {
			t.Fatal("resumed identity was not stable")
		}
	})
	t.Run("finalization", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "identity.json")
		store := newFakeProtectedStore()
		store.failSetAt[2] = errors.New("finalization unavailable")
		if _, err := openProtected(path, "node", false, store); !errors.Is(err, ErrProtectedKeyUnavailable) {
			t.Fatalf("initial open error = %v", err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var saved identityFile
		if err := json.Unmarshal(raw, &saved); err != nil {
			t.Fatal(err)
		}
		reopened, err := openProtected(path, "node", false, store)
		if err != nil {
			t.Fatal(err)
		}
		if reopened.CertificatePEM() != saved.Certificate {
			t.Fatal("finalization retry rotated the already-committed certificate")
		}
	})
}

func TestOpenProtectedResumesInterruptedLegacyMigration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.json")
	original, err := Open(path, "legacy-node")
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	store := newFakeProtectedStore()
	store.failGetAt[2] = errors.New("readback unavailable")
	if _, err := openProtected(path, original.ID(), true, store); !errors.Is(err, ErrProtectedKeyUnavailable) {
		t.Fatalf("interrupted migration error = %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("interrupted migration changed the legacy metadata")
	}
	migrated, err := openProtected(path, original.ID(), true, store)
	if err != nil {
		t.Fatal(err)
	}
	if migrated.CertificatePEM() == original.CertificatePEM() {
		t.Fatal("legacy file without a private key reused an unavailable certificate")
	}
	reopened, err := openProtected(path, original.ID(), false, store)
	if err != nil {
		t.Fatal(err)
	}
	if migrated.CertificatePEM() != reopened.CertificatePEM() {
		t.Fatal("resumed migration did not retain the stored certificate")
	}
}

func TestOpenProtectedFailsClosedOnMissingOrCorruptCredential(t *testing.T) {
	for _, mode := range []string{"missing", "corrupt", "missing-metadata"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "identity.json")
			store := newFakeProtectedStore()
			identity, err := openProtected(path, "node", false, store)
			if err != nil {
				t.Fatal(err)
			}
			account := protectedIdentityService + ":" + identity.protectedKeyRef
			switch mode {
			case "missing":
				delete(store.values, account)
			case "corrupt":
				store.values[account] = `{"id":"node","private_key":"invalid"}`
			case "missing-metadata":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := openProtected(path, "node", false, store); err == nil {
				t.Fatal("missing or corrupt protected identity was silently recreated")
			}
		})
	}
}

func TestOpenProtectedDoesNotRotateExpiredCertificate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.json")
	store := newFakeProtectedStore()
	identity, err := openProtected(path, "node", false, store)
	if err != nil {
		t.Fatal(err)
	}
	certificate := identity.CertificatePEM()
	identity.certificate.Leaf.NotAfter = time.Now().Add(-time.Second)
	if _, err := identity.currentIdentityCertificate(); err == nil {
		t.Fatal("expired protected certificate was accepted")
	}
	if identity.CertificatePEM() != certificate {
		t.Fatal("expired protected certificate was silently rotated")
	}
}

func TestOpenProtectedSerializesCreation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.json")
	store := newFakeProtectedStore()
	resolved, err := protectedIdentityPath(path)
	if err != nil {
		t.Fatal(err)
	}
	unlock, err := acquireProtectedIdentityLock(resolved)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := openProtected(path, "node", false, store); err == nil {
		t.Fatal("identity creation proceeded while another process held the lock")
	}
	if err := unlock(); err != nil {
		t.Fatal(err)
	}
	if _, err := openProtected(path, "node", false, store); err != nil {
		t.Fatal(fmt.Errorf("retry after lock release: %w", err))
	}
}

func TestProtectedIdentityLockAcrossProcesses(t *testing.T) {
	if os.Getenv("MAISTR0_TEST_IDENTITY_LOCK_HELPER") == "1" {
		unlock, err := acquireProtectedIdentityLock(os.Getenv("MAISTR0_TEST_IDENTITY_LOCK_PATH"))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = fmt.Fprintln(os.Stdout, "locked")
		if _, err := io.ReadFull(os.Stdin, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		if err := unlock(); err != nil {
			t.Fatal(err)
		}
		return
	}

	path, err := protectedIdentityPath(filepath.Join(t.TempDir(), "identity.json"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProtectedIdentityLockAcrossProcesses$")
	cmd.Env = append(os.Environ(), "MAISTR0_TEST_IDENTITY_LOCK_HELPER=1", "MAISTR0_TEST_IDENTITY_LOCK_PATH="+path)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		if !waited {
			cancel()
			_ = cmd.Wait()
		}
	}()
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() || scanner.Text() != "locked" {
		cancel()
		waitErr := cmd.Wait()
		waited = true
		t.Fatalf("helper did not acquire the lock: %v: %s", waitErr, stderr.String())
	}
	store := newFakeProtectedStore()
	if _, err := openProtected(path, "node", false, store); err == nil {
		t.Fatal("creation proceeded while another process held the file lock")
	}
	if _, err := stdin.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := stdin.Close(); err != nil {
		t.Fatal(err)
	}
	err = cmd.Wait()
	waited = true
	if err != nil {
		t.Fatalf("lock helper failed: %v: %s", err, stderr.String())
	}
	if _, err := openProtected(path, "node", false, store); err != nil {
		t.Fatal(err)
	}
}

func TestProtectedIdentityRejectsStaleRosterWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "identity.json")
	store := newFakeProtectedStore()
	first, err := openProtected(path, "node", false, store)
	if err != nil {
		t.Fatal(err)
	}
	second, err := openProtected(path, "node", false, store)
	if err != nil {
		t.Fatal(err)
	}
	peerA, err := Open(filepath.Join(t.TempDir(), "peer-a.json"), "peer-a")
	if err != nil {
		t.Fatal(err)
	}
	peerB, err := Open(filepath.Join(t.TempDir(), "peer-b.json"), "peer-b")
	if err != nil {
		t.Fatal(err)
	}
	if err := first.TrustPeerDetails(peerA.ID(), peerA.CertificatePEM(), "orchestrator", ""); err != nil {
		t.Fatal(err)
	}
	if err := second.TrustPeer(peerB.ID(), peerB.CertificatePEM()); !errors.Is(err, ErrProtectedIdentityConflict) {
		t.Fatalf("stale trust update error = %v", err)
	}
	if second.IsTrustedID(peerB.ID()) {
		t.Fatal("failed stale update remained trusted in memory")
	}
	if err := second.ReloadTrustedPeers(); err != nil {
		t.Fatal(err)
	}
	if err := second.TrustPeer(peerB.ID(), peerB.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := first.RemovePeer(peerA.ID()); !errors.Is(err, ErrProtectedIdentityConflict) {
		t.Fatalf("stale peer removal error = %v", err)
	}
	if !first.IsTrustedID(peerA.ID()) {
		t.Fatal("failed stale removal changed in-memory trust")
	}
	if err := first.RemovePairedOrchestrators(); !errors.Is(err, ErrProtectedIdentityConflict) {
		t.Fatalf("stale orchestrator removal error = %v", err)
	}
	if !first.IsTrustedID(peerA.ID()) {
		t.Fatal("failed stale orchestrator removal changed in-memory trust")
	}
	third, err := openProtected(path, "node", false, store)
	if err != nil {
		t.Fatal(err)
	}
	if !third.IsTrustedID(peerA.ID()) || !third.IsTrustedID(peerB.ID()) {
		t.Fatal("stale writer discarded another process's trust update")
	}
}

func TestOpenProtectedNativeCredentialStore(t *testing.T) {
	if os.Getenv("MAISTR0_TEST_NATIVE_KEYRING") != "1" {
		t.Skip("set MAISTR0_TEST_NATIVE_KEYRING=1 to test the current user's credential store")
	}
	if path := os.Getenv("MAISTR0_TEST_NATIVE_IDENTITY_PATH"); path != "" {
		identity, err := OpenProtected(path, "native-test-node", false)
		if err != nil {
			t.Fatal(err)
		}
		fingerprint, err := CertificateFingerprint(identity.CertificatePEM())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = fmt.Fprintf(os.Stdout, "native-fingerprint=%s\n", fingerprint)
		return
	}
	path := filepath.Join(t.TempDir(), "identity.json")
	resolved, err := protectedIdentityPath(path)
	if err != nil {
		t.Fatal(err)
	}
	ref := protectedKeyReference(resolved, "native-test-node")
	if _, err := keyring.Get(protectedIdentityService, ref); !errors.Is(err, keyring.ErrNotFound) {
		t.Fatalf("test credential must not already exist: %v", err)
	}
	t.Cleanup(func() {
		if err := keyring.Delete(protectedIdentityService, ref); err != nil && !errors.Is(err, keyring.ErrNotFound) {
			t.Errorf("remove test credential: %v", err)
		}
	})
	first, err := OpenProtected(path, "native-test-node", false)
	if err != nil {
		t.Fatal(err)
	}
	second, err := OpenProtected(path, "native-test-node", false)
	if err != nil {
		t.Fatal(err)
	}
	if first.CertificatePEM() != second.CertificatePEM() {
		t.Fatal("native credential store did not preserve the certificate")
	}
	fingerprint, err := CertificateFingerprint(first.CertificatePEM())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOpenProtectedNativeCredentialStore$")
	cmd.Env = append(os.Environ(), "MAISTR0_TEST_NATIVE_IDENTITY_PATH="+path)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("native credential helper failed: %v\n%s", err, output)
	}
	if !bytes.Contains(output, []byte("native-fingerprint="+fingerprint)) {
		t.Fatal("another process did not reopen the same protected certificate")
	}
}
