package discovery

import (
	"encoding/json"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"
)

type sentPacket struct {
	payload string
	to      string
}

// fakePacketConn records writes and serves queued reads until it is closed.
type fakePacketConn struct {
	name     string
	mu       sync.Mutex
	readWake chan struct{}
	closedCh chan struct{}
	sent     *[]sentPacket
	reads    []fakeRead
	writeErr error
	closed   bool
}

type fakeRead struct {
	payload []byte
	err     error
}

type capturedAnnouncementConn struct {
	fakePacketConn
	packets *[][]byte
}

func (c *capturedAnnouncementConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	*c.packets = append(*c.packets, append([]byte(nil), p...))
	return len(p), nil
}

func (c *fakePacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return 0, nil, net.ErrClosed
		}
		if len(c.reads) > 0 {
			next := c.reads[0]
			c.reads = c.reads[1:]
			c.mu.Unlock()
			if next.err != nil {
				return 0, nil, next.err
			}
			return copy(p, next.payload), &net.UDPAddr{}, nil
		}
		if c.readWake == nil {
			c.readWake = make(chan struct{})
		}
		wake := c.readWake
		c.mu.Unlock()
		<-wake
	}
}

func (c *fakePacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	*c.sent = append(*c.sent, sentPacket{payload: c.name, to: addr.String()})
	return len(p), nil
}

func (c *fakePacketConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		if c.readWake != nil {
			close(c.readWake)
			c.readWake = nil
		}
		if c.closedCh == nil {
			c.closedCh = make(chan struct{})
		}
		close(c.closedCh)
	}
	return nil
}

func (c *fakePacketConn) closedSignal() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closedCh == nil {
		c.closedCh = make(chan struct{})
		if c.closed {
			close(c.closedCh)
		}
	}
	return c.closedCh
}

func (c *fakePacketConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *fakePacketConn) LocalAddr() net.Addr              { return &net.UDPAddr{} }
func (c *fakePacketConn) SetDeadline(time.Time) error      { return nil }
func (c *fakePacketConn) SetReadDeadline(time.Time) error  { return nil }
func (c *fakePacketConn) SetWriteDeadline(time.Time) error { return nil }

func ipNet(cidrIP string, prefix int) *net.IPNet {
	return &net.IPNet{IP: net.ParseIP(cidrIP), Mask: net.CIDRMask(prefix, 32)}
}

func TestBroadcastRoutes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		addrs []net.Addr
		want  []string
	}{
		{
			name: "multi-homed same subnet keeps each local address",
			addrs: []net.Addr{
				ipNet("192.168.1.200", 24),
				ipNet("192.168.1.189", 24),
				ipNet("172.21.128.1", 20),
			},
			want: []string{
				"192.168.1.200->192.168.1.255",
				"192.168.1.189->192.168.1.255",
				"172.21.128.1->172.21.143.255",
			},
		},
		{
			name: "skips loopback link-local IPv6 and duplicates",
			addrs: []net.Addr{
				ipNet("127.0.0.1", 8),
				ipNet("169.254.17.246", 16),
				&net.IPNet{IP: net.ParseIP("fe80::1"), Mask: net.CIDRMask(64, 128)},
				ipNet("10.0.0.5", 8),
				ipNet("10.0.0.5", 8),
				&net.IPAddr{IP: net.ParseIP("10.0.0.6")},
			},
			want: []string{"10.0.0.5->10.255.255.255"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []string
			for _, r := range broadcastRoutesFrom(func() ([]net.Addr, error) { return tt.addrs, nil }) {
				got = append(got, r.Local.String()+"->"+r.Broadcast.String())
			}
			if len(got) != len(tt.want) {
				t.Fatalf("routes = %v, want %v", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("routes = %v, want %v", got, tt.want)
				}
			}
		})
	}
}

func TestBeaconSenderBindsEachInterface(t *testing.T) {
	t.Parallel()
	port := ephemeralUDPPort(t)
	routeA := broadcastRoute{Local: net.ParseIP("192.168.1.200").To4(), Broadcast: net.ParseIP("192.168.1.255").To4()}
	routeB := broadcastRoute{Local: net.ParseIP("192.168.1.189").To4(), Broadcast: net.ParseIP("192.168.1.255").To4()}
	destination := func(ip string) string { return net.JoinHostPort(ip, strconv.Itoa(port)) }

	tests := []struct {
		name        string
		bindFail    map[string]bool
		routes      [][]broadcastRoute
		wantSent    []sentPacket
		wantOpens   int
		wantClosedA bool
	}{
		{
			name:   "each route uses a socket bound to its local address",
			routes: [][]broadcastRoute{{routeA, routeB}, {routeA, routeB}},
			wantSent: []sentPacket{
				{"192.168.1.200", destination("192.168.1.255")}, {"192.168.1.189", destination("192.168.1.255")},
				{"192.168.1.200", destination("192.168.1.255")}, {"192.168.1.189", destination("192.168.1.255")},
			},
			wantOpens: 2,
		},
		{
			name:     "bind failure falls back to the default route once",
			bindFail: map[string]bool{"192.168.1.189": true},
			routes:   [][]broadcastRoute{{routeA, routeB}, {routeA, routeB}},
			wantSent: []sentPacket{
				{"192.168.1.200", destination("192.168.1.255")}, {"fallback", destination("192.168.1.255")},
				{"192.168.1.200", destination("192.168.1.255")}, {"fallback", destination("192.168.1.255")},
			},
			wantOpens: 2,
		},
		{
			name:        "sockets for vanished interfaces are closed",
			routes:      [][]broadcastRoute{{routeA, routeB}, {routeB}},
			wantSent:    []sentPacket{{"192.168.1.200", destination("192.168.1.255")}, {"192.168.1.189", destination("192.168.1.255")}, {"192.168.1.189", destination("192.168.1.255")}},
			wantOpens:   2,
			wantClosedA: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var sent []sentPacket
			opened := map[string]*fakePacketConn{}
			opens := 0
			fallback := &fakePacketConn{name: "fallback", sent: &sent}
			sender := newBeaconSenderWithPort(fallback, func(local net.IP) (net.PacketConn, error) {
				opens++
				if tt.bindFail[local.String()] {
					return nil, errors.New("bind refused")
				}
				conn := &fakePacketConn{name: local.String(), sent: &sent}
				opened[local.String()] = conn
				return conn, nil
			}, port)
			for _, routes := range tt.routes {
				sender.send([]byte("{}"), routes)
			}
			if opens != tt.wantOpens {
				t.Fatalf("opens = %d, want %d", opens, tt.wantOpens)
			}
			if len(sent) != len(tt.wantSent) {
				t.Fatalf("sent = %v, want %v", sent, tt.wantSent)
			}
			for i := range sent {
				if sent[i] != tt.wantSent[i] {
					t.Fatalf("sent = %v, want %v", sent, tt.wantSent)
				}
			}
			if a := opened["192.168.1.200"]; a != nil && a.isClosed() != tt.wantClosedA {
				t.Fatalf("socket for vanished interface closed = %v, want %v", a.isClosed(), tt.wantClosedA)
			}
			sender.close()
			for name, conn := range opened {
				if !conn.isClosed() {
					t.Fatalf("socket %s left open after close", name)
				}
			}
			if !fallback.isClosed() {
				t.Fatal("fallback socket left open after close")
			}
		})
	}
}

func TestBeaconSenderReopensAfterWriteError(t *testing.T) {
	t.Parallel()
	var sent []sentPacket
	route := broadcastRoute{Local: net.ParseIP("10.0.0.5").To4(), Broadcast: net.ParseIP("10.255.255.255").To4()}
	var conns []*fakePacketConn
	sender := newBeaconSender(&fakePacketConn{name: "fallback", sent: &sent}, func(local net.IP) (net.PacketConn, error) {
		conn := &fakePacketConn{name: local.String(), sent: &sent}
		if len(conns) == 0 {
			conn.writeErr = errors.New("network unreachable")
		}
		conns = append(conns, conn)
		return conn, nil
	})
	defer sender.close()

	sender.send([]byte("{}"), []broadcastRoute{route})
	sender.send([]byte("{}"), []broadcastRoute{route})
	if len(conns) != 2 || !conns[0].isClosed() {
		t.Fatalf("failed socket was not replaced: %d sockets, first closed=%v", len(conns), len(conns) > 0 && conns[0].isClosed())
	}
	if len(sent) != 1 || sent[0].payload != "10.0.0.5" {
		t.Fatalf("sent = %v, want one packet from the reopened socket", sent)
	}
}

func TestBeaconSenderRetriesInterfaceBind(t *testing.T) {
	t.Parallel()
	var sent []sentPacket
	attempts := 0
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	route := broadcastRoute{Local: net.ParseIP("10.0.0.5").To4(), Broadcast: net.ParseIP("10.255.255.255").To4()}
	sender := newBeaconSender(&fakePacketConn{name: "fallback", sent: &sent}, func(local net.IP) (net.PacketConn, error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("address not available")
		}
		return &fakePacketConn{name: local.String(), sent: &sent}, nil
	})
	sender.now = func() time.Time { return now }
	defer sender.close()

	sender.send([]byte("{}"), []broadcastRoute{route})
	now = now.Add(beaconBindRetry / 2)
	sender.send([]byte("{}"), []broadcastRoute{route})
	if attempts != 1 {
		t.Fatalf("bind attempts before retry interval = %d, want 1", attempts)
	}
	now = now.Add(beaconBindRetry / 2)
	sender.send([]byte("{}"), []broadcastRoute{route})
	if attempts != 2 || len(sent) != 3 || sent[0].payload != "fallback" ||
		sent[1].payload != "fallback" || sent[2].payload != "10.0.0.5" {
		t.Fatalf("after recovery attempts = %d, sends = %v", attempts, sent)
	}
}

func TestBeaconEncodesAuthenticatedAddressesForBoundInterfaces(t *testing.T) {
	var packets [][]byte
	fallback := &capturedAnnouncementConn{packets: &packets}
	sender := newBeaconSender(fallback, func(local net.IP) (net.PacketConn, error) {
		if local.String() == "10.0.0.2" {
			return nil, errors.New("address unavailable")
		}
		return &capturedAnnouncementConn{packets: &packets}, nil
	})
	defer sender.close()
	routes := []broadcastRoute{
		{Local: net.ParseIP("192.168.1.25").To4(), Broadcast: net.ParseIP("192.168.1.255").To4()},
		{Local: net.ParseIP("10.0.0.2").To4(), Broadcast: net.ParseIP("10.0.0.255").To4()},
	}
	base := Announcement{Role: "orchestrator", ID: "multi-interface", PeerAddr: "https://172.16.0.5:7450"}
	secret := []byte("test-only-cluster-secret-32-bytes")
	now := time.Now()
	sender.sendPerRoute(routes, func(route broadcastRoute) ([]byte, error) {
		return marshalInterfaceAnnouncement(base, route.Local, func(ann Announcement, local net.IP) Announcement {
			ann.PeerAddr = AdvertisedAddressOnInterface(ann.PeerAddr, ":7450", local)
			return ann
		}, secret, now)
	})
	if len(packets) != 2 {
		t.Fatalf("sent %d announcements, want 2", len(packets))
	}
	want := []string{"https://192.168.1.25:7450", base.PeerAddr}
	for index, packet := range packets {
		var ann Announcement
		if err := json.Unmarshal(packet, &ann); err != nil {
			t.Fatal(err)
		}
		if ann.PeerAddr != want[index] || !verifyAnnouncement(ann, secret, now) {
			t.Errorf("announcement %d = %#v, want signed address %q", index, ann, want[index])
		}
	}
}

func TestBeaconFallbackRetriesAndStops(t *testing.T) {
	t.Run("recovers after bind failure", func(t *testing.T) {
		var sent []sentPacket
		conn := &fakePacketConn{name: "fallback", sent: &sent}
		attempts := 0
		got := openBeaconFallback(make(chan struct{}), time.Millisecond, time.Millisecond, func() (net.PacketConn, error) {
			attempts++
			if attempts == 1 {
				return nil, errors.New("address in use")
			}
			return conn, nil
		})
		if got != conn || attempts != 2 {
			t.Fatalf("fallback=%v attempts=%d", got, attempts)
		}
		_ = got.Close()
	})
	t.Run("shutdown interrupts retry", func(t *testing.T) {
		stop := make(chan struct{})
		attempted := make(chan struct{})
		result := make(chan net.PacketConn, 1)
		go func() {
			result <- openBeaconFallback(stop, time.Hour, time.Hour, func() (net.PacketConn, error) {
				close(attempted)
				return nil, errors.New("address in use")
			})
		}()
		<-attempted
		close(stop)
		select {
		case conn := <-result:
			if conn != nil {
				t.Fatal("stopped beacon opened a fallback socket")
			}
		case <-time.After(time.Second):
			t.Fatal("stopped beacon did not cancel its bind retry")
		}
	})
	t.Run("shutdown closes a socket opened concurrently", func(t *testing.T) {
		stop := make(chan struct{})
		conn := &fakePacketConn{}
		got := openBeaconFallback(stop, time.Millisecond, time.Millisecond, func() (net.PacketConn, error) {
			close(stop)
			return conn, nil
		})
		if got != nil || !conn.isClosed() {
			t.Fatal("beacon retained a socket after shutdown")
		}
	})
}

func TestAdvertisedAddressOnInterfaceRespectsListenerAndOverrides(t *testing.T) {
	local := net.ParseIP("192.168.1.25")
	for _, tt := range []struct {
		listen, address, want string
	}{
		{":7450", "https://10.0.0.1:7450", "https://192.168.1.25:7450"},
		{"0.0.0.0:7450", "https://10.0.0.1:7450", "https://192.168.1.25:7450"},
		{"10.0.0.1:7450", "https://10.0.0.1:7450", "https://10.0.0.1:7450"},
		{"127.0.0.1:7450", "https://127.0.0.1:7450", "https://127.0.0.1:7450"},
	} {
		if got := AdvertisedAddressOnInterface(tt.address, tt.listen, local); got != tt.want {
			t.Errorf("address %s on %s = %s, want %s", tt.address, tt.listen, got, tt.want)
		}
	}
}

func TestListenerRebindsAfterReadError(t *testing.T) {
	t.Parallel()
	ann, err := json.Marshal(Announcement{Role: "node", ID: "peer-after-rebind"})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name     string
		bindErrs int
	}{
		{name: "rebind succeeds immediately"},
		{name: "rebind retries after a bind failure", bindErrs: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			binds := 0
			first := &fakePacketConn{reads: []fakeRead{{err: errors.New("wsarecvfrom: connection reset")}}}
			second := &fakePacketConn{reads: []fakeRead{{payload: ann}}}
			listener := listenWithOptions(0, time.Millisecond, time.Millisecond, func() (net.PacketConn, error) {
				mu.Lock()
				defer mu.Unlock()
				binds++
				switch {
				case binds == 1:
					return first, nil
				case binds <= 1+tt.bindErrs:
					return nil, errors.New("address in use")
				default:
					return second, nil
				}
			})
			defer listener.Close()
			waitForPeer(t, listener, "peer-after-rebind")
			if err := listener.WaitReady(time.Second); err != nil {
				t.Fatal(err)
			}

			if !first.isClosed() {
				t.Fatal("failed socket was not closed")
			}
			listener.Close()
			select {
			case <-second.closedSignal():
			case <-time.After(time.Second):
				t.Fatal("rebound socket was not closed by Close")
			}
		})
	}
}

func ephemeralUDPPort(t *testing.T) int {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close ephemeral UDP listener: %v", err)
		}
	}()
	return conn.LocalAddr().(*net.UDPAddr).Port
}
