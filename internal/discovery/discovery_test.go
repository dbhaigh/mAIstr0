package discovery

import (
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestBestOrchestratorCandidatePrefersCapabilityThenStableID(t *testing.T) {
	t.Parallel()
	self := Announcement{Role: "candidate", ID: "orchestrator-c", Score: 10}
	peers := []Peer{
		{Announcement: Announcement{Role: "candidate", ID: "orchestrator-b", Score: 12}},
		{Announcement: Announcement{Role: "orchestrator", ID: "orchestrator-a", Score: 12}},
		{Announcement: Announcement{Role: "node", ID: "high-scoring-node", Score: 100}},
	}

	winner := BestOrchestratorCandidate(self, peers)
	if winner.ID != "orchestrator-a" || winner.Role != "orchestrator" {
		t.Fatalf("winner = %#v, want orchestrator-a on the capability tie", winner)
	}
	if IsBestOrchestratorCandidate(self, peers) {
		t.Fatal("lower-ranked candidate was elected")
	}
}

func TestBestOrchestratorCandidateElectsSelfWhenAlone(t *testing.T) {
	t.Parallel()
	self := Announcement{Role: "candidate", ID: "orchestrator-a", Score: 1}
	if !IsBestOrchestratorCandidate(self, nil) {
		t.Fatal("the only candidate should win")
	}
}

func TestBestOrchestratorCandidateWithTwoVisibleCandidates(t *testing.T) {
	t.Parallel()
	candidateA := Announcement{Role: "candidate", ID: "orchestrator-a", Score: 1}
	candidateB := Announcement{Role: "candidate", ID: "orchestrator-b", Score: 2}

	if IsBestOrchestratorCandidate(candidateA, []Peer{{Announcement: candidateB}}) {
		t.Fatal("lower-capability candidate won while the higher-capability candidate was visible")
	}
	if !IsBestOrchestratorCandidate(candidateB, []Peer{{Announcement: candidateA}}) {
		t.Fatal("higher-capability candidate lost while both candidates were visible")
	}
}

func TestBestActiveOrchestratorIgnoresCandidates(t *testing.T) {
	t.Parallel()
	peers := []Peer{
		{Announcement: Announcement{Role: "candidate", ID: "candidate-high", Score: 100}},
		{Announcement: Announcement{Role: "orchestrator", ID: "active-low", Score: 10}},
		{Announcement: Announcement{Role: "orchestrator", ID: "active-high", Score: 20}},
		{Announcement: Announcement{Role: "node", ID: "node-high", Score: 200}},
	}

	best, ok := BestActiveOrchestrator(peers)
	if !ok || best.ID != "active-high" {
		t.Fatalf("BestActiveOrchestrator() = %#v, %v; want active-high", best, ok)
	}
}

func TestPartitionedCandidatesCanElectIndependentLocalWinners(t *testing.T) {
	t.Parallel()
	candidateA := Announcement{Role: "candidate", ID: "orchestrator-a", Score: 1}
	candidateB := Announcement{Role: "candidate", ID: "orchestrator-b", Score: 2}

	if !IsBestOrchestratorCandidate(candidateA, nil) || !IsBestOrchestratorCandidate(candidateB, nil) {
		t.Fatal("each isolated partition should elect its only visible candidate")
	}
}

func TestSnapshotExpiresCandidatesAndAllowsPartitionLocalWinner(t *testing.T) {
	t.Parallel()
	listener := &Listener{peers: map[string]Peer{
		"orchestrator-visible": {
			Announcement: Announcement{Role: "candidate", ID: "orchestrator-visible", Score: 100},
			LastSeen:     time.Now().Add(-peerTTL - time.Second),
		},
	}}

	visible := listener.Snapshot()
	if len(visible) != 0 {
		t.Fatalf("Snapshot returned %d expired peers, want none", len(visible))
	}
	local := Announcement{Role: "candidate", ID: "orchestrator-local", Score: 1}
	if !IsBestOrchestratorCandidate(local, visible) {
		t.Fatal("local candidate did not win after the remote candidate's visibility lease expired")
	}
	if len(listener.peers) != 0 {
		t.Fatalf("expired peers were not removed from listener state: %#v", listener.peers)
	}
}

func TestSnapshotDoesNotReturnExpiredPeerEndpoints(t *testing.T) {
	now := time.Now()
	const oldAddress = "https://192.0.2.1:7450"
	const currentAddress = "https://192.0.2.2:7450"
	listener := &Listener{
		peers: map[string]Peer{
			"leader": {Announcement: Announcement{ID: "leader", PeerAddr: oldAddress}, LastSeen: now},
		},
		endpoints: map[string]map[string]endpointObservation{
			"leader": {
				oldAddress:     {lastSeen: now.Add(-peerTTL - time.Second)},
				currentAddress: {lastSeen: now},
			},
		},
	}
	peers := listener.Snapshot()
	if len(peers) != 1 || len(peers[0].Endpoints()) != 1 || peers[0].Endpoints()[0] != currentAddress {
		t.Fatalf("snapshot included an expired endpoint: %#v", peers)
	}
	delete(listener.endpoints["leader"], currentAddress)
	peers = listener.Snapshot()
	if len(peers) != 1 || len(peers[0].Endpoints()) != 0 {
		t.Fatalf("snapshot fell back to an expired advertised endpoint: %#v", peers)
	}
}

func TestOutboundIPForEndpointSelectsLoopbackAndRejectsInvalidURLs(t *testing.T) {
	ip, err := OutboundIPForEndpoint(t.Context(), "https://127.0.0.1:7450")
	if err != nil || !ip.IsLoopback() {
		t.Fatalf("loopback route = %v, %v", ip, err)
	}
	for _, endpoint := range []string{"http://127.0.0.1:7450", "https://", "https://user@127.0.0.1:7450"} {
		if _, err := OutboundIPForEndpoint(t.Context(), endpoint); err == nil {
			t.Errorf("invalid endpoint %q was accepted", endpoint)
		}
	}
}

func TestExcludePeerSuppressesAndCanRestoreAnnouncements(t *testing.T) {
	t.Parallel()
	listener := &Listener{
		peers: map[string]Peer{
			"leader": {
				Announcement: Announcement{Role: "orchestrator", ID: "leader"},
				LastSeen:     time.Now(),
			},
		},
	}
	listener.ExcludePeer("leader")
	if peers := listener.Snapshot(); len(peers) != 0 {
		t.Fatalf("excluded leader is still visible: %#v", peers)
	}
	listener.IncludePeer("leader")
	listener.mu.Lock()
	listener.peers["leader"] = Peer{
		Announcement: Announcement{Role: "orchestrator", ID: "leader"},
		LastSeen:     time.Now(),
	}
	listener.mu.Unlock()
	if peers := listener.Snapshot(); len(peers) != 1 || peers[0].ID != "leader" {
		t.Fatalf("leader was not restored after recovery: %#v", peers)
	}
}

func TestElectedOrchestratorDoesNotPreemptActiveLeader(t *testing.T) {
	t.Parallel()
	self := Announcement{Role: "orchestrator", ID: "orchestrator-old", Score: 10}
	challenger := Peer{Announcement: Announcement{Role: "candidate", ID: "orchestrator-new", Score: 20}}
	if !IsElectedOrchestrator(self, []Peer{challenger}) {
		t.Fatal("current startup winner yielded while a challenger was still preparing")
	}
	challenger.Role = "orchestrator"
	if IsElectedOrchestrator(self, []Peer{challenger}) {
		t.Fatal("lower-capability active orchestrator remained elected")
	}
	if !IsElectedOrchestrator(challenger.Announcement, []Peer{{Announcement: self}}) {
		t.Fatal("higher-capability active orchestrator did not win")
	}
}

func TestListenerWaitReady(t *testing.T) {
	t.Parallel()
	listener := listenAt("127.0.0.1:0", 0, "discovery-readiness-test")
	defer listener.Close()
	if err := listener.WaitReady(3 * time.Second); err != nil {
		t.Fatal(err)
	}
	listener.mu.RLock()
	localAddress := listener.conn.LocalAddr()
	listener.mu.RUnlock()
	udpAddress, ok := localAddress.(*net.UDPAddr)
	if !ok || udpAddress.Port == 0 || udpAddress.Port == Port {
		t.Fatalf("loopback test listener address = %v, want an assigned ephemeral UDP port", localAddress)
	}
	address := udpAddress.String()
	sender, err := net.Dial("udp4", address)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := sender.Close(); err != nil {
			t.Errorf("close UDP sender: %v", err)
		}
	}()
	if _, err := sender.Write([]byte(`{"role":"node","id":"ephemeral-peer"}`)); err != nil {
		t.Fatal(err)
	}
	waitForPeer(t, listener, "ephemeral-peer")
}

func TestInitialListenerBindFailureRecovers(t *testing.T) {
	t.Parallel()
	var attempts atomic.Int32
	bindErr := errors.New("address in use")
	retry := make(chan struct{})
	announcement := []byte(`{"role":"node","id":"peer-after-initial-bind-failure"}`)
	listener := listenWithOptions(0, time.Millisecond, time.Millisecond, func() (net.PacketConn, error) {
		if attempts.Add(1) == 1 {
			return nil, bindErr
		}
		<-retry
		return &fakePacketConn{reads: []fakeRead{{payload: announcement}}}, nil
	})
	defer listener.Close()
	err := listener.WaitReady(time.Second)
	close(retry)
	if !errors.Is(err, bindErr) {
		t.Fatalf("WaitReady error = %v, want initial bind failure", err)
	}
	waitForPeer(t, listener, "peer-after-initial-bind-failure")
	if err := listener.WaitReady(time.Second); err != nil {
		t.Fatalf("WaitReady after recovery: %v", err)
	}
	if got := attempts.Load(); got < 2 {
		t.Fatalf("bind attempts = %d, want at least two", got)
	}
}

func TestListenerReadinessTracksCurrentSocketAfterReadFailure(t *testing.T) {
	first, second := &fakePacketConn{}, &fakePacketConn{}
	var attempts atomic.Int32
	var recoverBind atomic.Bool
	listener := listenWithOptions(0, time.Millisecond, time.Millisecond, func() (net.PacketConn, error) {
		if attempts.Add(1) == 1 {
			return first, nil
		}
		if !recoverBind.Load() {
			return nil, errors.New("temporary bind failure")
		}
		return second, nil
	})
	defer listener.Close()
	if err := listener.WaitReady(time.Second); err != nil {
		t.Fatal(err)
	}
	initial := listener.Health()
	first.mu.Lock()
	first.reads = append(first.reads, fakeRead{err: errors.New("listener read failed")})
	if first.readWake != nil {
		close(first.readWake)
		first.readWake = nil
	}
	first.mu.Unlock()

	deadline := time.Now().Add(time.Second)
	for {
		health := listener.Health()
		if !health.Bound && health.Failures > initial.Failures {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("listener did not report the failed socket: %#v", health)
		}
		time.Sleep(time.Millisecond)
	}
	if err := listener.WaitReady(time.Second); err == nil {
		t.Fatal("listener reported ready while the socket was unavailable")
	}
	recoverBind.Store(true)
	deadline = time.Now().Add(time.Second)
	for !listener.Health().Bound {
		if time.Now().After(deadline) {
			t.Fatal("listener did not recover")
		}
		time.Sleep(time.Millisecond)
	}
	if err := listener.WaitReady(time.Second); err != nil {
		t.Fatalf("listener not ready after recovery: %v", err)
	}
	if listener.Health().Failures <= initial.Failures {
		t.Fatal("recovery erased the listener failure history")
	}
}

func TestIsSameSubnet(t *testing.T) {
	t.Parallel()
	if !IsSameSubnet(net.ParseIP("127.0.0.1")) {
		t.Fatal("expected 127.0.0.1 to be on same subnet (loopback)")
	}
	if !IsSameSubnet(net.ParseIP("::1")) {
		t.Fatal("expected ::1 to be on same subnet (loopback)")
	}
	if IsSameSubnet(nil) {
		t.Fatal("expected nil IP to return false")
	}

	_, testSubnet, err := net.ParseCIDR("192.168.10.0/24")
	if err != nil {
		t.Fatal(err)
	}
	getAddrs := func() ([]net.Addr, error) {
		return []net.Addr{testSubnet}, nil
	}

	if !isSameSubnetWithAddrs(net.ParseIP("192.168.10.50"), getAddrs) {
		t.Fatal("expected 192.168.10.50 to be in 192.168.10.0/24 subnet")
	}
	if isSameSubnetWithAddrs(net.ParseIP("192.168.11.50"), getAddrs) {
		t.Fatal("expected 192.168.11.50 not to be in 192.168.10.0/24 subnet")
	}
	if isSameSubnetWithAddrs(net.ParseIP("10.0.0.1"), getAddrs) {
		t.Fatal("expected 10.0.0.1 not to be in 192.168.10.0/24 subnet")
	}
}

func TestIsSameSubnetAddress(t *testing.T) {
	t.Parallel()
	if !IsSameSubnetAddress("localhost") {
		t.Fatal("expected localhost to be on same subnet")
	}
	if !IsSameSubnetAddress("localhost:7450") {
		t.Fatal("expected localhost:7450 to be on same subnet")
	}
	if !IsSameSubnetAddress("http://localhost:7450") {
		t.Fatal("expected http://localhost:7450 to be on same subnet")
	}
	if !IsSameSubnetAddress("https://127.0.0.1:7450") {
		t.Fatal("expected https://127.0.0.1:7450 to be on same subnet")
	}
	if IsSameSubnetAddress("") {
		t.Fatal("expected empty string to return false")
	}
	if IsSameSubnetAddress("not-an-ip-address-12345.invalid") {
		t.Fatal("expected unresolvable invalid address to return false")
	}
}

func waitForPeer(t *testing.T, listener *Listener, id string) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for {
		for _, peer := range listener.Snapshot() {
			if peer.ID == id {
				return
			}
		}
		select {
		case <-timer.C:
			t.Fatalf("listener did not receive peer %q", id)
		case <-ticker.C:
		}
	}
}
