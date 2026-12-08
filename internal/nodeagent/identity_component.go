package nodeagent

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/maistr0/maistr0/internal/peeridentity"
)

func (c *identityComponent) initialize(nodeID, memoryPath, advertiseAddr string, protected bool) error {
	if c.identity != nil {
		return nil
	}
	identity, err := peeridentity.OpenConfigured(identityFilePath(nodeID, memoryPath), nodeID, protected)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(strings.ToLower(advertiseAddr), "https://") {
		return fmt.Errorf("node advertised address must use https for paired cluster traffic")
	}
	c.identity = identity
	return nil
}

func identityFilePath(nodeID, memoryPath string) string {
	if memoryPath != "" {
		return memoryPath + ".identity"
	}
	return peeridentity.DefaultPath(nodeID)
}

// ConsensusDataDir returns the directory holding this node's cluster identity
// and Raft state. It sits beside the node identity so both follow memory_path.
func ConsensusDataDir(nodeID, memoryPath string) string {
	if memoryPath != "" {
		return memoryPath + ".consensus"
	}
	identityPath := peeridentity.DefaultPath(nodeID)
	name := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(identityPath), "identity-"), ".json")
	return filepath.Join(filepath.Dir(identityPath), "consensus-"+name)
}

func (c *identityComponent) path(nodeID, memoryPath string) string {
	if c.identity != nil {
		return c.identity.Path()
	}
	return identityFilePath(nodeID, memoryPath)
}

func (c *identityComponent) certificate() (string, error) {
	if c.identity == nil {
		return "", errors.New("node identity is not initialized")
	}
	return c.identity.CertificatePEM(), nil
}

func (c *identityComponent) Initialized() bool {
	return c.identity != nil
}

func (c *identityComponent) clientTransport() (http.RoundTripper, error) {
	if c.identity == nil {
		return nil, errors.New("node identity is not initialized")
	}
	return c.identity.ClientTransport(), nil
}

func (c *identityComponent) CertificatePEM() string {
	if c.identity == nil {
		return ""
	}
	return c.identity.CertificatePEM()
}

func (c *identityComponent) BootstrapTransport() *http.Transport {
	if c.identity == nil {
		return nil
	}
	return c.identity.BootstrapTransport()
}

func (c *identityComponent) ClientTransportForID(expectedID string) (*http.Transport, error) {
	if c.identity == nil {
		return nil, errors.New("node identity is not initialized")
	}
	return c.identity.ClientTransportForID(expectedID)
}

func (c *identityComponent) BootstrapTransportForID(expectedID string) *http.Transport {
	if c.identity == nil {
		return nil
	}
	return c.identity.BootstrapTransportForID(expectedID)
}

func (c *identityComponent) BootstrapTransportForLANID(expectedID string) *http.Transport {
	if c.identity == nil {
		return nil
	}
	return c.identity.BootstrapTransportForLANID(expectedID)
}

func (c *identityComponent) BootstrapTransportForFingerprint(expectedID, fingerprint string) *http.Transport {
	if c.identity == nil {
		return nil
	}
	return c.identity.BootstrapTransportForFingerprint(expectedID, fingerprint)
}

func (c *identityComponent) TrustPeer(id, certificate string) error {
	if c.identity == nil {
		return errors.New("node identity is not initialized")
	}
	return c.identity.TrustPeer(id, certificate)
}

func (c *identityComponent) ValidatePeer(id, certificate string) error {
	if c.identity == nil {
		return errors.New("node identity is not initialized")
	}
	return c.identity.ValidatePeer(id, certificate)
}

func (c *identityComponent) TrustPeerDetails(id, certificate, role, address string) error {
	if c.identity == nil {
		return errors.New("node identity is not initialized")
	}
	return c.identity.TrustPeerDetails(id, certificate, role, address)
}

func (c *identityComponent) TrustPeerForPairing(id, certificate, role, address string, pinValid bool) error {
	if c.identity == nil {
		return errors.New("node identity is not initialized")
	}
	return c.identity.TrustPeerForPairing(id, certificate, role, address, pinValid)
}

func (c *identityComponent) EjectNode(id string) error {
	if c.identity == nil {
		return errors.New("node identity is not initialized")
	}
	return c.identity.EjectNode(id)
}

func (c *identityComponent) ReplaceBlockedNodeIDs(ids []string) error {
	if c.identity == nil {
		return errors.New("node identity is not initialized")
	}
	return c.identity.ReplaceBlockedNodeIDs(ids)
}

func (c *identityComponent) TrustedIDs() []string {
	if c.identity == nil {
		return nil
	}
	return c.identity.TrustedIDs()
}

func (c *identityComponent) TrustedPeers() map[string]string {
	if c.identity == nil {
		return nil
	}
	return c.identity.TrustedPeers()
}

func (c *identityComponent) RemovePeer(id string) error {
	if c.identity == nil {
		return errors.New("node identity is not initialized")
	}
	return c.identity.RemovePeer(id)
}

func (c *identityComponent) IsTrustedID(id string) bool {
	return c.identity != nil && c.identity.IsTrustedID(id)
}

func (c *identityComponent) IsTrustedOrchestratorID(id string) bool {
	return c.identity != nil && c.identity.IsTrustedOrchestratorID(id)
}

func (c *identityComponent) TrustedOrchestratorAt(address string) (string, error) {
	if c.identity == nil {
		return "", nil
	}
	return c.identity.TrustedOrchestratorAt(address)
}

func (c *identityComponent) HasTrustedOrchestrator() bool {
	return c.identity != nil && c.identity.HasTrustedOrchestrator()
}

func (c *identityComponent) StorePendingRejoinTicket(ticket peeridentity.PendingRejoinTicket) error {
	if c.identity == nil {
		return errors.New("node identity is not initialized")
	}
	return c.identity.StorePendingRejoinTicket(ticket)
}

func (c *identityComponent) PendingRejoinTicket(orchestratorID string, now time.Time) (peeridentity.PendingRejoinTicket, bool, error) {
	if c.identity == nil {
		return peeridentity.PendingRejoinTicket{}, false, errors.New("node identity is not initialized")
	}
	return c.identity.PendingRejoinTicket(orchestratorID, now)
}

func (c *identityComponent) ClearPendingRejoinTicket(orchestratorID, token string) error {
	if c.identity == nil {
		return errors.New("node identity is not initialized")
	}
	return c.identity.ClearPendingRejoinTicket(orchestratorID, token)
}

func (c *identityComponent) requireTrustedPeer(handler http.Handler) http.Handler {
	return c.identity.RequireTrustedPeer(handler)
}

func (c *identityComponent) serverTLSConfig() *tls.Config {
	return c.identity.ServerTLSConfig()
}

// ClusterIdentity returns the initialized identity shared by the node agent
// and any orchestrator promoted on this process.
func (a *Agent) ClusterIdentity() *peeridentity.Identity {
	return a.identityComponent.identity
}

// TrustPeerDetails adds a trusted peer to the node agent's identity.
func (a *Agent) TrustPeerDetails(id, certificate, role, address string) error {
	return a.identityComponent.TrustPeerDetails(id, certificate, role, address)
}

// TrustedPeers returns the node agent's trusted peer certificates.
func (a *Agent) TrustedPeers() map[string]string {
	return a.identityComponent.TrustedPeers()
}

// RemovePeer revokes a trusted peer from the node agent's identity.
func (a *Agent) RemovePeer(id string) error {
	return a.identityComponent.RemovePeer(id)
}
