package p2p

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

func TestPreferTCPDialRankerOrdering(t *testing.T) {
	pubTCP4 := multiaddr.StringCast("/ip4/93.184.216.34/tcp/8080")
	pubTCP6 := multiaddr.StringCast("/ip6/2606:2800:220:1:248:1893:25c8:1946/tcp/8080")
	pubQUIC := multiaddr.StringCast("/ip4/93.184.216.34/udp/8080/quic-v1")
	circuit := multiaddr.StringCast("/ip4/93.184.216.34/udp/4001/quic-v1/p2p/Qmd46mi7M7vFMW6kZ1yGvzNZqaHxQ3WXffcuuStPGWuGxi/p2p-circuit")

	ranked := PreferTCPDialRanker([]multiaddr.Multiaddr{circuit, pubQUIC, pubTCP4, pubTCP6})
	if len(ranked) != 4 {
		t.Fatalf("expected 4 ranked addrs, got %d", len(ranked))
	}
	if !ranked[0].Addr.Equal(pubTCP6) || ranked[0].Delay != 0 {
		t.Fatalf("expected IPv6 TCP first at 0ms, got %s (%v)", ranked[0].Addr, ranked[0].Delay)
	}
	if !ranked[1].Addr.Equal(pubTCP4) || ranked[1].Delay != publicFallbackDelay {
		t.Fatalf("expected IPv4 TCP second at %v, got %s (%v)", publicFallbackDelay, ranked[1].Addr, ranked[1].Delay)
	}
	if !ranked[2].Addr.Equal(pubQUIC) || ranked[2].Delay != publicFallbackDelay {
		t.Fatalf("expected QUIC fallback at %v, got %s (%v)", publicFallbackDelay, ranked[2].Addr, ranked[2].Delay)
	}
	if !ranked[3].Addr.Equal(circuit) || ranked[3].Delay != relayFallbackDelay {
		t.Fatalf("expected relay fallback at %v, got %s (%v)", relayFallbackDelay, ranked[3].Addr, ranked[3].Delay)
	}

	// QUIC-only peer must dial immediately (0ms delay), not wait for TCP.
	quicOnly := PreferTCPDialRanker([]multiaddr.Multiaddr{pubQUIC})
	if len(quicOnly) != 1 || quicOnly[0].Delay != 0 {
		t.Fatalf("expected QUIC-only peer to dial immediately, got %+v", quicOnly)
	}

	// Relay-only NAT'd peer must dial immediately (0ms delay).
	relayOnly := PreferTCPDialRanker([]multiaddr.Multiaddr{circuit})
	if len(relayOnly) != 1 || relayOnly[0].Delay != 0 {
		t.Fatalf("expected relay-only peer to dial immediately, got %+v", relayOnly)
	}
}

func TestParseDialAddrsAndSelectBestMultiaddrPreference(t *testing.T) {
	// Bare IPv4 host:port generates TCP + QUIC in preferred order.
	addrs, err := ParseDialAddrs("10.0.0.5:8080", true)
	if err != nil || len(addrs) != 2 {
		t.Fatalf("ParseDialAddrs IPv4: addrs=%v err=%v", addrs, err)
	}
	if addrs[0].String() != "/ip4/10.0.0.5/tcp/8080" || addrs[1].String() != "/ip4/10.0.0.5/udp/8080/quic-v1" {
		t.Fatalf("unexpected TCP-preferred IPv4 addrs: %v", addrs)
	}

	// Bare IPv6 [host]:port with QUIC preferred.
	addrsV6, err := ParseDialAddrs("[::1]:8080", false)
	if err != nil || len(addrsV6) != 2 {
		t.Fatalf("ParseDialAddrs IPv6: addrs=%v err=%v", addrsV6, err)
	}
	if addrsV6[0].String() != "/ip6/::1/udp/8080/quic-v1" || addrsV6[1].String() != "/ip6/::1/tcp/8080" {
		t.Fatalf("unexpected QUIC-preferred IPv6 addrs: %v", addrsV6)
	}

	// Bare DNS hostname:port.
	addrsDNS, err := ParseDialAddrs("backup.example.com:8080", true)
	if err != nil || len(addrsDNS) != 2 {
		t.Fatalf("ParseDialAddrs DNS: addrs=%v err=%v", addrsDNS, err)
	}
	if addrsDNS[0].String() != "/dns/backup.example.com/tcp/8080" {
		t.Fatalf("unexpected DNS addr: %v", addrsDNS)
	}

	// SelectBestMultiaddrWithPreference honors TCP vs QUIC preference.
	pubQUIC := multiaddr.StringCast("/ip4/93.184.216.34/udp/8080/quic-v1")
	pubTCP := multiaddr.StringCast("/ip4/93.184.216.34/tcp/8080")
	if got := SelectBestMultiaddrWithPreference([]multiaddr.Multiaddr{pubQUIC, pubTCP}, true); !got.Equal(pubTCP) {
		t.Fatalf("expected public TCP when preferTCP=true, got %s", got)
	}
	if got := SelectBestMultiaddrWithPreference([]multiaddr.Multiaddr{pubTCP, pubQUIC}, false); !got.Equal(pubQUIC) {
		t.Fatalf("expected public QUIC when preferTCP=false, got %s", got)
	}
}

func TestDialRankerPrefersTCPWithQUICFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Dual-stack server listening on both TCP and QUIC.
	srvRM, err := NewServerResourceManager(DefaultMaxConcurrentStreams())
	if err != nil {
		t.Fatalf("NewServerResourceManager: %v", err)
	}
	srvHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0", "/ip4/127.0.0.1/udp/0/quic-v1"),
		TLSOnlySecurity(),
		libp2p.ResourceManager(srvRM),
	)
	if err != nil {
		t.Fatalf("srvHost: %v", err)
	}
	defer srvHost.Close()

	// 1. TCP-preferred client connects over TCP even when QUIC addr is listed first.
	var quicFirst []multiaddr.Multiaddr
	for _, a := range srvHost.Addrs() {
		if isQUICMultiaddr(a) {
			quicFirst = append(quicFirst, a)
		}
	}
	for _, a := range srvHost.Addrs() {
		if isTCPMultiaddr(a) {
			quicFirst = append(quicFirst, a)
		}
	}

	tcpClient, err := libp2p.New(
		libp2p.NoListenAddrs,
		TLSOnlySecurity(),
		DialRankerOption(TransportTCP),
	)
	if err != nil {
		t.Fatalf("tcpClient: %v", err)
	}
	defer tcpClient.Close()

	if err := tcpClient.Connect(ctx, peer.AddrInfo{ID: srvHost.ID(), Addrs: quicFirst}); err != nil {
		t.Fatalf("tcpClient.Connect: %v", err)
	}
	conns := tcpClient.Network().ConnsToPeer(srvHost.ID())
	if len(conns) == 0 || !strings.Contains(conns[0].RemoteMultiaddr().String(), "/tcp/") {
		t.Fatalf("expected TCP-preferred client to connect over TCP, got %v", conns)
	}

	// 2. QUIC-preferred client connects over QUIC.
	quicClient, err := libp2p.New(
		libp2p.NoListenAddrs,
		TLSOnlySecurity(),
		DialRankerOption(TransportQUIC),
	)
	if err != nil {
		t.Fatalf("quicClient: %v", err)
	}
	defer quicClient.Close()

	if err := quicClient.Connect(ctx, peer.AddrInfo{ID: srvHost.ID(), Addrs: srvHost.Addrs()}); err != nil {
		t.Fatalf("quicClient.Connect: %v", err)
	}
	qConns := quicClient.Network().ConnsToPeer(srvHost.ID())
	if len(qConns) == 0 || !strings.Contains(qConns[0].RemoteMultiaddr().String(), "/quic") {
		t.Fatalf("expected QUIC-preferred client to connect over QUIC, got %v", qConns)
	}

	// 3. TCP-preferred client seamlessly falls back to QUIC when peer is QUIC-only.
	quicOnlySrv, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/udp/0/quic-v1"),
		TLSOnlySecurity(),
	)
	if err != nil {
		t.Fatalf("quicOnlySrv: %v", err)
	}
	defer quicOnlySrv.Close()

	fallbackClient, err := libp2p.New(
		libp2p.NoListenAddrs,
		TLSOnlySecurity(),
		DialRankerOption(TransportTCP),
	)
	if err != nil {
		t.Fatalf("fallbackClient: %v", err)
	}
	defer fallbackClient.Close()

	if err := fallbackClient.Connect(ctx, peer.AddrInfo{ID: quicOnlySrv.ID(), Addrs: quicOnlySrv.Addrs()}); err != nil {
		t.Fatalf("expected TCP-preferred client to fall back to QUIC-only peer: %v", err)
	}
}

func TestHighConcurrencyServerResourceManagerSupports32Streams(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	srvRM, err := NewServerResourceManager(64)
	if err != nil {
		t.Fatalf("NewServerResourceManager(64): %v", err)
	}
	srvHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		TLSOnlySecurity(),
		libp2p.ResourceManager(srvRM),
	)
	if err != nil {
		t.Fatalf("srvHost: %v", err)
	}
	defer srvHost.Close()

	release := make(chan struct{})
	defer close(release)
	srvHost.SetStreamHandler(ProtocolStream, func(s network.Stream) {
		defer s.Close()
		_, _ = s.Write([]byte{0x42})
		<-release
	})

	cliRM, err := NewClientResourceManager(32)
	if err != nil {
		t.Fatalf("NewClientResourceManager(32): %v", err)
	}
	cliHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		TLSOnlySecurity(),
		DialRankerOption(TransportTCP),
		libp2p.ResourceManager(cliRM),
	)
	if err != nil {
		t.Fatalf("cliHost: %v", err)
	}
	defer cliHost.Close()

	if err := cliHost.Connect(ctx, peer.AddrInfo{ID: srvHost.ID(), Addrs: srvHost.Addrs()}); err != nil {
		t.Fatalf("connect: %v", err)
	}

	const targetStreams = 32
	streams := make([]network.Stream, 0, targetStreams)
	defer func() {
		for _, s := range streams {
			s.Reset()
		}
	}()
	for i := 0; i < targetStreams; i++ {
		s, err := cliHost.NewStream(ctx, srvHost.ID(), ProtocolStream)
		if err != nil {
			t.Fatalf("failed to open concurrent bulk stream %d/%d: %v", i+1, targetStreams, err)
		}
		var ack [1]byte
		_ = s.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := s.Read(ack[:]); err != nil || ack[0] != 0x42 {
			t.Fatalf("stream %d/%d failed handshake ack: err=%v ack=%x", i+1, targetStreams, err, ack[0])
		}
		streams = append(streams, s)
	}
}
