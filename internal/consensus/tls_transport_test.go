package consensus

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/maistr0/maistr0/internal/closeutil"
	"github.com/maistr0/maistr0/internal/peeridentity"
)

type partitionableTLSStream struct {
	*TLSStreamLayer
	mu          sync.Mutex
	partitioned bool
	connections map[*partitionedConn]struct{}
}

type partitionedConn struct {
	net.Conn
	stream *partitionableTLSStream
}

func (c *partitionedConn) Close() error {
	err := c.Conn.Close()
	c.stream.mu.Lock()
	delete(c.stream.connections, c)
	c.stream.mu.Unlock()
	return err
}

func (s *partitionableTLSStream) track(conn net.Conn) (net.Conn, error) {
	s.mu.Lock()
	if s.partitioned {
		s.mu.Unlock()
		_ = conn.Close()
		return nil, errors.New("test: TLS stream is partitioned")
	}
	tracked := &partitionedConn{Conn: conn, stream: s}
	s.connections[tracked] = struct{}{}
	s.mu.Unlock()
	return tracked, nil
}

func (s *partitionableTLSStream) Accept() (net.Conn, error) {
	for {
		conn, err := s.TLSStreamLayer.Accept()
		if err != nil {
			return nil, err
		}
		if tracked, err := s.track(conn); err == nil {
			return tracked, nil
		}
	}
}

func (s *partitionableTLSStream) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	s.mu.Lock()
	partitioned := s.partitioned
	s.mu.Unlock()
	if partitioned {
		return nil, errors.New("test: TLS stream is partitioned")
	}
	conn, err := s.TLSStreamLayer.Dial(address, timeout)
	if err != nil {
		return nil, err
	}
	return s.track(conn)
}

func (s *partitionableTLSStream) setPartitioned(partitioned bool) {
	s.mu.Lock()
	s.partitioned = partitioned
	connections := make([]*partitionedConn, 0, len(s.connections))
	if partitioned {
		for conn := range s.connections {
			connections = append(connections, conn)
		}
	}
	s.mu.Unlock()
	for _, conn := range connections {
		_ = conn.Close()
	}
}

func TestTLSStreamLayerAuthenticatesClusterAndPeer(t *testing.T) {
	serverIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "server.json"), "raft-server")
	if err != nil {
		t.Fatal(err)
	}
	clientIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "client.json"), "raft-client")
	if err != nil {
		t.Fatal(err)
	}
	if err := serverIdentity.TrustPeer(clientIdentity.ID(), clientIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := clientIdentity.TrustPeer(serverIdentity.ID(), serverIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}

	serverListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverLayer, err := newIdentityTLSLayer(t, serverListener, "cluster-a", serverIdentity, clientIdentity.ID())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = serverLayer.Close() })

	clientListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	clientLayer, err := newIdentityTLSLayer(t, clientListener, "cluster-a", clientIdentity, serverIdentity.ID())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = clientLayer.Close() })

	accepted := make(chan net.Conn, 1)
	acceptErrors := make(chan error, 1)
	go func() {
		conn, err := serverLayer.Accept()
		if err != nil {
			acceptErrors <- err
			return
		}
		accepted <- conn
	}()
	clientConn, err := clientLayer.Dial(raft.ServerAddress(serverLayer.Addr().String()), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer closeutil.Discard(clientConn)
	select {
	case serverConn := <-accepted:
		defer closeutil.Discard(serverConn)
	case err := <-acceptErrors:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("server did not accept the authenticated stream")
	}
}

func TestTLSStreamLayerRejectsDifferentCluster(t *testing.T) {
	serverIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "server.json"), "raft-server")
	if err != nil {
		t.Fatal(err)
	}
	clientIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "client.json"), "raft-client")
	if err != nil {
		t.Fatal(err)
	}
	if err := serverIdentity.TrustPeer(clientIdentity.ID(), clientIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := clientIdentity.TrustPeer(serverIdentity.ID(), serverIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	serverListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverLayer, err := newIdentityTLSLayer(t, serverListener, "cluster-a", serverIdentity, clientIdentity.ID())
	if err != nil {
		t.Fatal(err)
	}
	defer closeutil.Discard(serverLayer)
	clientListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	clientLayer, err := newIdentityTLSLayer(t, clientListener, "cluster-b", clientIdentity, serverIdentity.ID())
	if err != nil {
		t.Fatal(err)
	}
	defer closeutil.Discard(clientLayer)

	accepted := make(chan error, 1)
	go func() {
		_, err := serverLayer.Accept()
		accepted <- err
	}()
	conn, err := clientLayer.Dial(raft.ServerAddress(serverLayer.Addr().String()), time.Second)
	if err == nil {
		_ = conn.Close()
		t.Fatal("stream from a different cluster was accepted")
	}
	_ = serverLayer.Close()
	select {
	case err := <-accepted:
		if err == nil {
			t.Fatal("server accept returned a connection after listener close")
		}
	case <-time.After(time.Second):
		t.Fatal("server accept did not stop after listener close")
	}
}

func TestTLSStreamLayerDialEnforcesPeerPin(t *testing.T) {
	serverIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "server.json"), "raft-server")
	if err != nil {
		t.Fatal(err)
	}
	pinnedIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "pinned.json"), "raft-server")
	if err != nil {
		t.Fatal(err)
	}
	clientIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "client.json"), "raft-client")
	if err != nil {
		t.Fatal(err)
	}
	if err := serverIdentity.TrustPeer(clientIdentity.ID(), clientIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}
	if err := clientIdentity.TrustPeer(pinnedIdentity.ID(), pinnedIdentity.CertificatePEM()); err != nil {
		t.Fatal(err)
	}

	serverListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serverLayer, err := newIdentityTLSLayer(t, serverListener, "cluster-a", serverIdentity, clientIdentity.ID())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = serverLayer.Close() })
	clientListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	clientLayer, err := newIdentityTLSLayer(t, clientListener, "cluster-a", clientIdentity, serverIdentity.ID())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = clientLayer.Close() })

	clientTransport := clientIdentity.ClientTransport()
	clientTLS := clientTransport.TLSClientConfig.Clone()
	clientTransport.CloseIdleConnections()
	clientTLS.VerifyConnection = func(tls.ConnectionState) error { return nil }
	clientLayer.clientTLS = func(raft.ServerAddress) (*tls.Config, error) {
		return clientTLS.Clone(), nil
	}

	acceptResult := make(chan error, 1)
	go func() {
		conn, err := serverLayer.Accept()
		if conn != nil {
			_ = conn.Close()
		}
		acceptResult <- err
	}()
	conn, dialErr := clientLayer.Dial(raft.ServerAddress(serverLayer.Addr().String()), time.Second)
	if conn != nil {
		_ = conn.Close()
	}
	_ = serverLayer.Close()
	select {
	case acceptErr := <-acceptResult:
		// Either outcome is acceptable; the assertion is that Accept returns.
		_ = acceptErr
	case <-time.After(2 * time.Second):
		t.Fatal("server accept did not stop")
	}
	if dialErr == nil {
		t.Fatal("dial accepted a different certificate with the expected peer ID")
	}
}

func TestTLSStreamLayerRaisesMinimumVersionToTLS13(t *testing.T) {
	serverIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "server.json"), "tls-server")
	if err != nil {
		t.Fatal(err)
	}
	clientIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "client.json"), "tls-client")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tls12Listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tls12Listener.Close() })
	serverTLS := clientIdentity.ServerTLSConfig()
	serverTLS.MinVersion = tls.VersionTLS12
	clientTransport := clientIdentity.ClientTransport()
	clientTLS := clientTransport.TLSClientConfig.Clone()
	clientTLS.MinVersion = tls.VersionTLS12
	clientTransport.CloseIdleConnections()
	layer, err := NewTLSStreamLayer(TLSStreamConfig{
		Listener: listener, ClusterID: "tls-version-test", LocalID: clientIdentity.ID(),
		ServerTLS: serverTLS,
		ClientTLS: func(raft.ServerAddress) (*tls.Config, error) {
			return clientTLS.Clone(), nil
		},
		ResolvePeerID: func(raft.ServerAddress) (string, bool) { return serverIdentity.ID(), true },
		ValidatePeer:  func(string, *x509.Certificate) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = layer.Close() })
	if layer.serverTLS.MinVersion != tls.VersionTLS13 {
		t.Fatalf("server minimum TLS version = %d, want TLS 1.3", layer.serverTLS.MinVersion)
	}
	tls12Server := tls.NewListener(tls12Listener, &tls.Config{
		Certificates: []tls.Certificate{serverIdentity.ServerTLSConfig().Certificates[0]},
		MinVersion:   tls.VersionTLS12,
		MaxVersion:   tls.VersionTLS12,
	})
	serverHandshake := make(chan error, 1)
	go func() {
		conn, err := tls12Server.Accept()
		if err != nil {
			serverHandshake <- err
			return
		}
		defer closeutil.Discard(conn)
		serverHandshake <- conn.(*tls.Conn).Handshake()
	}()
	if conn, err := layer.Dial(raft.ServerAddress(tls12Listener.Addr().String()), time.Second); err == nil {
		_ = conn.Close()
		t.Fatal("TLS 1.2-only peer was accepted")
	}
	select {
	case err := <-serverHandshake:
		if err == nil {
			t.Fatal("TLS 1.2-only peer completed a TLS handshake")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("TLS 1.2-only peer did not finish its handshake")
	}
}

func TestTLSStreamLayerEnforcesPolicyOnSelectedServerConfig(t *testing.T) {
	for _, tt := range []struct {
		name          string
		maxVersion    uint16
		certificate   bool
		clientAuth    tls.ClientAuthType
		rejectVersion bool
	}{
		{name: "TLS 1.2", maxVersion: tls.VersionTLS12, certificate: true, rejectVersion: true},
		{name: "missing client certificate", maxVersion: tls.VersionTLS13},
		{name: "untrusted client certificate", maxVersion: tls.VersionTLS13, certificate: true, clientAuth: tls.VerifyClientCertIfGiven},
	} {
		t.Run(tt.name, func(t *testing.T) {
			serverIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "server.json"), "selected-server")
			if err != nil {
				t.Fatal(err)
			}
			clientIdentity, err := peeridentity.Open(filepath.Join(t.TempDir(), "client.json"), "selected-client")
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			serverTLS := serverIdentity.ServerTLSConfig()
			weakTLS := serverTLS.Clone()
			weakTLS.GetConfigForClient = nil
			weakTLS.MinVersion = tls.VersionTLS12
			weakTLS.ClientAuth = tt.clientAuth
			selected := make(chan struct{}, 1)
			serverTLS.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
				selected <- struct{}{}
				return weakTLS, nil
			}
			layer, err := NewTLSStreamLayer(TLSStreamConfig{
				Listener: listener, ClusterID: "selected-config", LocalID: serverIdentity.ID(),
				ServerTLS:        serverTLS,
				ClientTLS:        func(raft.ServerAddress) (*tls.Config, error) { return &tls.Config{}, nil },
				ResolvePeerID:    func(raft.ServerAddress) (string, bool) { return clientIdentity.ID(), true },
				ValidatePeer:     func(string, *x509.Certificate) error { return nil },
				HandshakeTimeout: time.Second,
			})
			if err != nil {
				_ = listener.Close()
				t.Fatal(err)
			}
			acceptDone := make(chan struct{})
			go func() {
				defer close(acceptDone)
				conn, _ := layer.Accept()
				if conn != nil {
					_ = conn.Close()
				}
			}()
			t.Cleanup(func() {
				_ = layer.Close()
				select {
				case <-acceptDone:
				case <-time.After(2 * time.Second):
					t.Error("TLS accept did not stop")
				}
			})

			clientTLS := &tls.Config{
				InsecureSkipVerify: true, // This test checks the server-side handshake policy.
				MinVersion:         tls.VersionTLS12,
				MaxVersion:         tt.maxVersion,
			}
			if tt.certificate {
				clientTLS.Certificates = clientIdentity.ServerTLSConfig().Certificates
			}
			conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", listener.Addr().String(), clientTLS)
			select {
			case <-selected:
			case <-time.After(time.Second):
				t.Fatal("server did not select the callback configuration")
			}
			if weakTLS.MinVersion != tls.VersionTLS12 || weakTLS.ClientAuth != tt.clientAuth {
				t.Fatal("TLS stream modified the caller's selected configuration")
			}
			if conn != nil {
				defer closeutil.Discard(conn)
			}
			if tt.rejectVersion {
				if err == nil {
					t.Fatal("server negotiated TLS 1.2 using the selected configuration")
				}
				return
			}
			if err != nil {
				return
			}
			_ = conn.SetDeadline(time.Now().Add(time.Second))
			if err := writeHandshake(conn, "selected-config", clientIdentity.ID()); err != nil {
				return
			}
			if status, err := readHandshakeStatus(conn); err == nil {
				t.Fatalf("server completed TLS without required client authentication and returned handshake status %d", status)
			}
		})
	}
}

func TestQuorumReplicationOverAuthenticatedTLS(t *testing.T) {
	const members = 3
	identities := make([]*peeridentity.Identity, members)
	listeners := make([]net.Listener, members)
	addresses := make([]raft.ServerAddress, members)
	peerIDs := make(map[raft.ServerAddress]string, members)
	for index := range identities {
		id := fmt.Sprintf("tls-raft-%d", index)
		identity, err := peeridentity.Open(filepath.Join(t.TempDir(), "identity.json"), id)
		if err != nil {
			t.Fatal(err)
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		identities[index], listeners[index] = identity, listener
		addresses[index] = raft.ServerAddress(listener.Addr().String())
		peerIDs[addresses[index]] = id
	}
	for _, local := range identities {
		for _, remote := range identities {
			if local != remote {
				if err := local.TrustPeer(remote.ID(), remote.CertificatePEM()); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	nodes := make([]*Node, members)
	streams := make([]*partitionableTLSStream, members)
	for index, identity := range identities {
		clientTLS := identity.ClientTransport().TLSClientConfig
		layer, err := NewTLSStreamLayer(TLSStreamConfig{
			Listener: listeners[index], ClusterID: "test-cluster", LocalID: identity.ID(),
			ServerTLS: identity.ServerTLSConfig(),
			ClientTLS: func(raft.ServerAddress) (*tls.Config, error) { return clientTLS.Clone(), nil },
			ResolvePeerID: func(address raft.ServerAddress) (string, bool) {
				id, ok := peerIDs[address]
				return id, ok
			},
			ValidatePeer: func(id string, certificate *x509.Certificate) error {
				if certificate.Subject.CommonName != id || !identity.IsTrustedCertificate(certificate) {
					return errors.New("peer identity is not pinned")
				}
				return nil
			},
			HandshakeTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		stream := &partitionableTLSStream{TLSStreamLayer: layer, connections: make(map[*partitionedConn]struct{})}
		streams[index] = stream
		transport := raft.NewNetworkTransport(stream, 3, 2*time.Second, io.Discard)
		cfg := testConfig(identity.ID(), addresses[index], filepath.Join(t.TempDir(), "raft"), transport, index == 0)
		cfg.HeartbeatTimeout = 500 * time.Millisecond
		cfg.ElectionTimeout = 500 * time.Millisecond
		cfg.LeaderLeaseTimeout = 250 * time.Millisecond
		cfg.MembershipTimeout = 5 * time.Second
		node, err := Open(cfg)
		if err != nil {
			_ = transport.Close()
			t.Fatal(err)
		}
		nodes[index] = node
		t.Cleanup(func() {
			if err := node.Close(); err != nil {
				t.Errorf("close node %s: %v", node.ID(), err)
			}
		})
	}
	leader := waitForClusterLeader(t, nodes)
	for index := 1; index < members; index++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := leader.AddVoter(ctx, nodes[index].ID(), string(addresses[index]))
		cancel()
		if err != nil {
			t.Fatalf("add voter %s: %v", nodes[index].ID(), err)
		}
	}
	waitForVoterCount(t, leader, members)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err := leader.Apply(ctx, Mutation{
		OperationID: "tls-replication", Kind: MutationPut, Key: "task/1", Value: []byte("committed"),
	})
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	waitForTLSReplication(t, nodes, "task/1", "committed")

	minorityIndex := indexOfNode(nodes, leader)
	if minorityIndex < 0 {
		t.Fatal("leader is not in the test cluster")
	}
	streams[minorityIndex].setPartitioned(true)
	majority := make([]*Node, 0, 2)
	for index, node := range nodes {
		if index != minorityIndex {
			majority = append(majority, node)
		}
	}
	majorityLeader := waitForClusterLeader(t, majority)
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	_, err = leader.Apply(ctx, Mutation{
		OperationID: "tls-minority", Kind: MutationPut, Key: "task/minority", Value: []byte("must-not-commit"),
	})
	cancel()
	if err == nil {
		t.Fatal("partitioned minority committed a mutation over TLS")
	}
	if value, found := leader.fsm.Read("task/minority"); found {
		t.Fatalf("partitioned minority applied an uncommitted mutation: %q", value)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	_, err = majorityLeader.Apply(ctx, Mutation{
		OperationID: "tls-majority", Kind: MutationPut, Key: "task/majority", Value: []byte("committed"),
	})
	cancel()
	if err != nil {
		t.Fatalf("majority could not commit over TLS: %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	value, found, err := majorityLeader.Read(ctx, "task/minority")
	cancel()
	if err != nil || found {
		t.Fatalf("minority mutation visible on majority: value=%q found=%t error=%v", value, found, err)
	}
	streams[minorityIndex].setPartitioned(false)
	waitForTLSReplication(t, nodes, "task/majority", "committed")
	for _, node := range nodes {
		if value, found := node.fsm.Read("task/minority"); found {
			t.Fatalf("node %s applied the rejected minority mutation: %q", node.ID(), value)
		}
	}
}

func waitForTLSReplication(t *testing.T, nodes []*Node, key, expected string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for _, node := range nodes {
		for {
			value, found := node.fsm.Read(key)
			if found && string(value) == expected {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %s did not apply TLS-replicated key %q", node.ID(), key)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func TestTLSStreamLayerReportsAdvertisedAddress(t *testing.T) {
	identity, err := peeridentity.Open(filepath.Join(t.TempDir(), "identity.json"), "advertised-node")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	clientTLS := identity.ClientTransport().TLSClientConfig.Clone()
	layer, err := NewTLSStreamLayer(TLSStreamConfig{
		Listener: listener, AdvertiseAddress: "192.0.2.10:7454",
		ClusterID: "advertised-cluster", LocalID: identity.ID(),
		ServerTLS:     identity.ServerTLSConfig(),
		ClientTLS:     func(raft.ServerAddress) (*tls.Config, error) { return clientTLS.Clone(), nil },
		ResolvePeerID: func(raft.ServerAddress) (string, bool) { return "", false },
		ValidatePeer:  func(string, *x509.Certificate) error { return nil },
	})
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = layer.Close() })
	if got := layer.Addr().String(); got != "192.0.2.10:7454" {
		t.Fatalf("transport address = %q, want advertised address", got)
	}
	if got := listener.Addr().String(); got == layer.Addr().String() {
		t.Fatal("advertised address unexpectedly changed the bound listener address")
	}
}

func newIdentityTLSLayer(
	t *testing.T,
	listener net.Listener,
	clusterID string,
	identity *peeridentity.Identity,
	remoteID string,
) (*TLSStreamLayer, error) {
	t.Helper()
	serverTLS := identity.ServerTLSConfig()
	serverTLS.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 || !identity.IsTrustedCertificate(state.PeerCertificates[0]) {
			return errors.New("peer certificate is not pinned")
		}
		return nil
	}
	clientTransport := identity.ClientTransport()
	clientTLS := clientTransport.TLSClientConfig.Clone()
	clientTransport.CloseIdleConnections()
	return NewTLSStreamLayer(TLSStreamConfig{
		Listener:  listener,
		ClusterID: clusterID,
		LocalID:   identity.ID(),
		ServerTLS: serverTLS,
		ClientTLS: func(raft.ServerAddress) (*tls.Config, error) {
			return clientTLS.Clone(), nil
		},
		ResolvePeerID: func(raft.ServerAddress) (string, bool) {
			return remoteID, true
		},
		ValidatePeer: func(id string, certificate *x509.Certificate) error {
			if id != remoteID || !identity.IsTrustedCertificate(certificate) {
				return errors.New("peer identity is not pinned")
			}
			return nil
		},
		HandshakeTimeout: time.Second,
	})
}
