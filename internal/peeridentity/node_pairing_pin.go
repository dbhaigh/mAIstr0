package peeridentity

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/zalando/go-keyring"
)

const nodePairingPINService = "maistr0.node-pairing-pin.v1"

type nodePINCredential struct {
	PIN       string    `json:"pin"`
	ExpiresAt time.Time `json:"expires_at"`
	Attempts  int       `json:"attempts"`
}

// NodePairingPIN stores a one-use enrollment PIN in the native credential store.
// mu serializes credential-store transactions within this process; a separate
// file lock serializes them across cooperating processes.
// Both locks necessarily span credential-store calls to prevent PIN reuse.
type NodePairingPIN struct {
	mu    sync.Mutex
	path  string
	ref   string
	store protectedCredentialStore
	now   func() time.Time
}

func NewNodePairingPIN(identity *Identity) (*NodePairingPIN, error) {
	path, err := protectedIdentityPath(identity.Path())
	if err != nil {
		return nil, err
	}
	return &NodePairingPIN{
		path: path + ".node-pin", ref: protectedKeyReference(path, identity.ID()),
		store: nativeCredentialStore{}, now: time.Now,
	}, nil
}

func (p *NodePairingPIN) load() (nodePINCredential, error) {
	raw, err := p.store.Get(nodePairingPINService, p.ref)
	if errors.Is(err, keyring.ErrNotFound) {
		return nodePINCredential{}, nil
	}
	if err != nil {
		return nodePINCredential{}, fmt.Errorf("read node pairing credential: %w", err)
	}
	var credential nodePINCredential
	if err := json.Unmarshal([]byte(raw), &credential); err != nil {
		return nodePINCredential{}, fmt.Errorf("decode node pairing credential: %w", err)
	}
	if len(credential.PIN) != 6 || credential.ExpiresAt.IsZero() || credential.Attempts < 0 || credential.Attempts > 20 {
		return nodePINCredential{}, errors.New("invalid node pairing credential")
	}
	for _, digit := range credential.PIN {
		if digit < '0' || digit > '9' {
			return nodePINCredential{}, errors.New("invalid node pairing credential")
		}
	}
	return credential, nil
}

func (p *NodePairingPIN) save(credential nodePINCredential) error {
	raw, err := json.Marshal(credential)
	if err != nil {
		return fmt.Errorf("encode node pairing credential: %w", err)
	}
	if err := p.store.Set(nodePairingPINService, p.ref, string(raw)); err != nil {
		return fmt.Errorf("write node pairing credential: %w", err)
	}
	readback, err := p.store.Get(nodePairingPINService, p.ref)
	if err != nil {
		return fmt.Errorf("verify node pairing credential: %w", err)
	}
	if subtle.ConstantTimeCompare(raw, []byte(readback)) != 1 {
		return errors.New("node pairing credential verification failed")
	}
	return nil
}

func (p *NodePairingPIN) newPIN(previous string) (nodePINCredential, error) {
	for {
		value, err := rand.Int(rand.Reader, big.NewInt(900000))
		if err != nil {
			return nodePINCredential{}, fmt.Errorf("generate node pairing PIN: %w", err)
		}
		pin := fmt.Sprintf("%06d", value.Int64()+100000)
		if pin != previous {
			return nodePINCredential{PIN: pin, ExpiresAt: p.now().Add(30 * time.Minute)}, nil
		}
	}
}

func (p *NodePairingPIN) transaction(fn func(nodePINCredential) (nodePINCredential, bool, error)) (result nodePINCredential, resultErr error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	unlock, err := acquireProtectedIdentityLock(p.path)
	if err != nil {
		return nodePINCredential{}, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, unlock())
	}()
	current, err := p.load()
	if err != nil {
		return nodePINCredential{}, err
	}
	if current.PIN == "" || !p.now().Before(current.ExpiresAt) {
		current, err = p.newPIN(current.PIN)
		if err != nil {
			return nodePINCredential{}, err
		}
		if err := p.save(current); err != nil {
			return nodePINCredential{}, err
		}
	}
	next, changed, err := fn(current)
	if err != nil {
		return nodePINCredential{}, err
	}
	if changed {
		if err := p.save(next); err != nil {
			return nodePINCredential{}, err
		}
	}
	return next, nil
}

func (p *NodePairingPIN) Current() (pin string, expiresAt time.Time, locked bool, err error) {
	current, err := p.transaction(func(value nodePINCredential) (nodePINCredential, bool, error) {
		return value, false, nil
	})
	return current.PIN, current.ExpiresAt, current.Attempts >= 20, err
}

func (p *NodePairingPIN) Consume(pin string) (bool, error) {
	accepted := false
	_, err := p.transaction(func(current nodePINCredential) (nodePINCredential, bool, error) {
		if current.Attempts >= 20 {
			return current, false, nil
		}
		if len(pin) != len(current.PIN) || subtle.ConstantTimeCompare([]byte(pin), []byte(current.PIN)) != 1 {
			current.Attempts++
			return current, true, nil
		}
		next, err := p.newPIN(current.PIN)
		if err != nil {
			return nodePINCredential{}, false, err
		}
		accepted = true
		return next, true, nil
	})
	return accepted && err == nil, err
}
