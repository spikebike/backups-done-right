package p2p

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/host/autorelay"
	circuitv2_proto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/multiformats/go-multiaddr"
	"p2p-backup/internal/crypto"
)

// addPublicTestDNSAddr appends a synthetic public DNS alias (.internal) alongside
// the local 127.0.0.1 listen addr so go-libp2p's autorelay.cleanupAddressSet
// (which strips 127.0.0.1) publishes a /p2p-circuit addr in loopback tests,
// matching go-libp2p's own autorelay_test.go pattern.
func addPublicTestDNSAddr(addrs []multiaddr.Multiaddr) []multiaddr.Multiaddr {
	out := make([]multiaddr.Multiaddr, 0, len(addrs)*2)
	for _, a := range addrs {
		out = append(out, a)
		s := a.String()
		if strings.HasPrefix(s, "/ip4/127.0.0.1/") {
			out = append(out, multiaddr.StringCast("/dns/tbr-relay.internal"+strings.TrimPrefix(s, "/ip4/127.0.0.1")))
		}
	}
	return out
}

func TestNATIntroductionViaBootstrapRelayAndPQTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Generate deterministic P-384 + ML-DSA-87 identities for Bootstrap, NAT'd Peer A, and Peer B
	mBoot, _ := crypto.GenerateMnemonic()
	mA, _ := crypto.GenerateMnemonic()
	mB, _ := crypto.GenerateMnemonic()
	idBoot, _ := crypto.DeriveIdentity(mBoot, true)
	idA, _ := crypto.DeriveIdentity(mA, true)
	idB, _ := crypto.DeriveIdentity(mB, true)

	// 1. Public Bootstrap / NAT Introducer running BootstrapNATOptions(true) with LoggingRelayACL
	pidA, _ := peer.IDFromPrivateKey(idA.Libp2pPrivKey)
	pidB, _ := peer.IDFromPrivateKey(idB.Libp2pPrivKey)
	var reserveLogged, connectLogged atomic.Bool
	bootRM, _ := NewServerResourceManager(8)
	bootOpts := append([]libp2p.Option{
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.AddrsFactory(addPublicTestDNSAddr),
		libp2p.Identity(idBoot.Libp2pPrivKey),
		TLSOnlySecurity(),
		libp2p.ResourceManager(bootRM),
	}, BootstrapNATOptions(true, relay.WithACL(&LoggingRelayACL{
		OnReserve: func(p peer.ID, addr multiaddr.Multiaddr) {
			if p == pidA {
				reserveLogged.Store(true)
			}
		},
		OnConnect: func(src peer.ID, srcAddr multiaddr.Multiaddr, dest peer.ID) {
			if src == pidB && dest == pidA {
				connectLogged.Store(true)
			}
		},
	}))...)
	bootHost, err := libp2p.New(bootOpts...)
	if err != nil {
		t.Fatalf("bootHost: %v", err)
	}
	defer bootHost.Close()

	// Wait for Circuit Relay v2 hop protocol to finish registering on bootHost
	readyDeadline := time.Now().Add(3 * time.Second)
	for !slices.Contains(bootHost.Mux().Protocols(), circuitv2_proto.ProtoIDv2Hop) {
		if time.Now().After(readyDeadline) {
			t.Fatalf("bootHost never registered %s; protocols=%v", circuitv2_proto.ProtoIDv2Hop, bootHost.Mux().Protocols())
		}
		time.Sleep(10 * time.Millisecond)
	}

	var bootLoopbackAddr multiaddr.Multiaddr
	for _, a := range bootHost.Addrs() {
		if strings.HasPrefix(a.String(), "/ip4/127.0.0.1/") {
			bootLoopbackAddr = a
			break
		}
	}
	if bootLoopbackAddr == nil {
		t.Fatalf("missing loopback addr on bootHost: %v", bootHost.Addrs())
	}
	bootInfo := peer.AddrInfo{ID: bootHost.ID(), Addrs: []multiaddr.Multiaddr{bootLoopbackAddr}}

	// 2. Peer A forced behind NAT (ForceReachabilityPrivate, NoListenAddrs) using AutoRelay via Bootstrap
	peerSource := func(ctx context.Context, _ int) <-chan peer.AddrInfo {
		ch := make(chan peer.AddrInfo, 1)
		ch <- bootInfo
		close(ch)
		return ch
	}
	rmA, _ := NewServerResourceManager(4)
	hostA, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Identity(idA.Libp2pPrivKey),
		TLSOnlySecurity(),
		libp2p.ResourceManager(rmA),
		libp2p.ForceReachabilityPrivate(),
		libp2p.EnableRelay(),
		libp2p.EnableAutoRelayWithPeerSource(
			peerSource,
			autorelay.WithMinCandidates(1),
			autorelay.WithNumRelays(1),
			autorelay.WithBootDelay(50*time.Millisecond),
		),
		libp2p.EnableHolePunching(),
	)
	if err != nil {
		t.Fatalf("hostA: %v", err)
	}
	defer hostA.Close()

	// Peer A handles PQ-TLS wrapped RPC streams over NAT introductions
	srvErrCh := make(chan error, 1)
	hostA.SetStreamHandler(ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pqConn, remoteFP, err := WrapServerStream(ctx, s, idA.PQTLSCert, idB.PQKeyFingerprint)
		if err != nil {
			srvErrCh <- err
			return
		}
		defer pqConn.Close()
		if remoteFP != idB.PQKeyFingerprint {
			srvErrCh <- fmt.Errorf("unexpected client PQ fingerprint %s", remoteFP)
			return
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(pqConn, buf); err != nil {
			srvErrCh <- err
			return
		}
		_, err = pqConn.Write([]byte("nat!"))
		srvErrCh <- err
	})

	// Wait for Peer A to reserve a Circuit Relay v2 slot on Bootstrap and advertise /p2p-circuit
	var advertisedCircuit multiaddr.Multiaddr
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, a := range hostA.Addrs() {
			if strings.Contains(a.String(), "/p2p-circuit") {
				advertisedCircuit = a
				break
			}
		}
		if advertisedCircuit != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if advertisedCircuit == nil {
		t.Fatalf("expected NAT'd Peer A to acquire a /p2p-circuit address via bootstrap %s, got addrs: %v", bootHost.ID(), hostA.Addrs())
	}
	t.Logf("NAT'd Peer A acquired circuit intro addr: %s", advertisedCircuit)

	// Map synthetic .internal DNS back to 127.0.0.1 for local loopback dial by Peer B
	dialCircuitAddr := multiaddr.StringCast(strings.Replace(advertisedCircuit.String(), "/dns/tbr-relay.internal/", "/ip4/127.0.0.1/", 1))

	// 3. Peer B dials Peer A strictly via the /p2p-circuit NAT introduction address
	rmB, _ := NewServerResourceManager(4)
	hostB, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Identity(idB.Libp2pPrivKey),
		TLSOnlySecurity(),
		libp2p.ResourceManager(rmB),
		libp2p.EnableRelay(),
		libp2p.EnableHolePunching(),
	)
	if err != nil {
		t.Fatalf("hostB: %v", err)
	}
	defer hostB.Close()

	if err := hostB.Connect(ctx, peer.AddrInfo{ID: hostA.ID(), Addrs: []multiaddr.Multiaddr{dialCircuitAddr}}); err != nil {
		t.Fatalf("Peer B failed to connect to Peer A via NAT introduction circuit %s: %v", dialCircuitAddr, err)
	}

	// Open a PQ-TLS stream over the introduced connection (allow limited relay stream for intro)
	s, err := hostB.NewStream(network.WithAllowLimitedConn(ctx, "nat-intro-test"), hostA.ID(), ProtocolRPC)
	if err != nil {
		t.Fatalf("Peer B NewStream over circuit failed: %v", err)
	}
	defer s.Close()

	pqConn, remoteFP, err := WrapClientStream(ctx, s, idB.PQTLSCert, idA.PQKeyFingerprint)
	if err != nil {
		t.Fatalf("PQ-TLS handshake over NAT introduction failed: %v", err)
	}
	defer pqConn.Close()

	if remoteFP != idA.PQKeyFingerprint {
		t.Fatalf("unexpected Peer A PQ fingerprint: %s", remoteFP)
	}
	if _, err := pqConn.Write([]byte("ping")); err != nil {
		t.Fatalf("write: %v", err)
	}
	reply := make([]byte, 4)
	if _, err := io.ReadFull(pqConn, reply); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(reply) != "nat!" {
		t.Fatalf("unexpected reply: %q", string(reply))
	}
	if err := <-srvErrCh; err != nil {
		t.Fatalf("Peer A handler error: %v", err)
	}
	if !reserveLogged.Load() {
		t.Fatalf("expected LoggingRelayACL.OnReserve to fire for NAT'd Peer A")
	}
	if !connectLogged.Load() {
		t.Fatalf("expected LoggingRelayACL.OnConnect to fire for Peer B -> Peer A introduction")
	}

	// 4. Verify the signaling-only 128 KiB relay limit blocks bulk shard proxying:
	// Attempting to push 512 KiB over the relayed circuit must be cut off near 128 KiB.
	receivedCh := make(chan int64, 1)
	hostA.SetStreamHandler(ProtocolStream, func(s network.Stream) {
		defer s.Close()
		n, _ := io.Copy(io.Discard, s)
		receivedCh <- n
	})
	bulkStream, err := hostB.NewStream(network.WithAllowLimitedConn(ctx, "bulk-abuse-test"), hostA.ID(), ProtocolStream)
	if err == nil {
		chunk := make([]byte, 64*1024)
		for i := 0; i < 8; i++ { // 512 KiB total (4x the 128 KiB relay data limit)
			if _, werr := bulkStream.Write(chunk); werr != nil {
				break
			}
		}
		_ = bulkStream.Close()
		select {
		case n := <-receivedCh:
			t.Logf("Bulk transfer over signaling-only relay terminated after %d bytes (limit=%d)", n, NATIntroductionRelayLimit().Data)
			if n >= 256*1024 {
				t.Fatalf("expected signaling-only 128 KiB relay limit to cut off bulk transfer, but peer received %d bytes", n)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for relayed bulk stream termination")
		}
	}
}

func TestSelectBestMultiaddr(t *testing.T) {
	lan := multiaddr.StringCast("/ip4/192.168.1.50/udp/4001/quic-v1")
	loopback := multiaddr.StringCast("/ip4/127.0.0.1/tcp/4001")
	pub := multiaddr.StringCast("/ip4/93.184.216.34/udp/4001/quic-v1")
	circuit := multiaddr.StringCast("/ip4/93.184.216.34/udp/4001/quic-v1/p2p/Qmd46mi7M7vFMW6kZ1yGvzNZqaHxQ3WXffcuuStPGWuGxi/p2p-circuit")

	// Direct public addr wins over both LAN and circuit
	got := SelectBestMultiaddr([]multiaddr.Multiaddr{lan, circuit, pub})
	if !got.Equal(pub) {
		t.Fatalf("expected public addr %s, got %s", pub, got)
	}

	// For a NAT'd peer with only LAN + circuit, circuit wins over useless LAN addr
	got = SelectBestMultiaddr([]multiaddr.Multiaddr{lan, circuit})
	if !got.Equal(circuit) {
		t.Fatalf("expected circuit addr %s, got %s", circuit, got)
	}

	// Local test fallback: loopback/LAN returned when neither public nor circuit exist
	got = SelectBestMultiaddr([]multiaddr.Multiaddr{loopback})
	if !got.Equal(loopback) {
		t.Fatalf("expected loopback fallback %s, got %s", loopback, got)
	}
}
