package p2p

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/security/noise"
	libp2ptls "github.com/libp2p/go-libp2p/p2p/security/tls"
	"p2p-backup/internal/crypto"
)

func TestTLSOnlySecurityAndResourceManagers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	serverRM, err := NewServerResourceManager(4)
	if err != nil {
		t.Fatalf("NewServerResourceManager failed: %v", err)
	}
	serverHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		TLSOnlySecurity(),
		libp2p.ResourceManager(serverRM),
	)
	if err != nil {
		t.Fatalf("failed to create server host: %v", err)
	}
	defer serverHost.Close()

	serverHost.SetStreamHandler(ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		buf := make([]byte, 4)
		_, _ = s.Read(buf)
		_, _ = s.Write([]byte("pong"))
	})
	serverHost.SetStreamHandler(ProtocolStream, func(s network.Stream) {
		defer s.Close()
		_, _ = s.Write([]byte("ok"))
	})

	serverInfo := peer.AddrInfo{
		ID:    serverHost.ID(),
		Addrs: serverHost.Addrs(),
	}

	// 1. TLS-only client with bounded ClientResourceManager should connect cleanly.
	clientRM, err := NewClientResourceManager(2)
	if err != nil {
		t.Fatalf("NewClientResourceManager failed: %v", err)
	}
	clientHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		TLSOnlySecurity(),
		libp2p.ResourceManager(clientRM),
	)
	if err != nil {
		t.Fatalf("failed to create client host: %v", err)
	}
	defer clientHost.Close()

	if err := clientHost.Connect(ctx, serverInfo); err != nil {
		t.Fatalf("TLS-only client failed to connect to TLS-only server: %v", err)
	}

	rpcStream, err := clientHost.NewStream(ctx, serverHost.ID(), ProtocolRPC)
	if err != nil {
		t.Fatalf("failed to open RPC stream: %v", err)
	}
	_, _ = rpcStream.Write([]byte("ping"))
	reply := make([]byte, 4)
	if _, err := rpcStream.Read(reply); err != nil {
		t.Fatalf("failed to read RPC reply: %v", err)
	}
	if string(reply) != "pong" {
		t.Fatalf("unexpected RPC reply: %q", string(reply))
	}
	rpcStream.Close()

	dataStream, err := clientHost.NewStream(ctx, serverHost.ID(), ProtocolStream)
	if err != nil {
		t.Fatalf("failed to open data stream: %v", err)
	}
	dataReply := make([]byte, 2)
	if _, err := dataStream.Read(dataReply); err != nil {
		t.Fatalf("failed to read data reply: %v", err)
	}
	if string(dataReply) != "ok" {
		t.Fatalf("unexpected data reply: %q", string(dataReply))
	}
	dataStream.Close()

	// 2. A Noise-only peer must be rejected (no downgrade to classical X25519 Noise).
	noiseHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Security(noise.ID, noise.New),
	)
	if err != nil {
		t.Fatalf("failed to create noise-only host: %v", err)
	}
	defer noiseHost.Close()

	dialCtx, dialCancel := context.WithTimeout(ctx, 3*time.Second)
	defer dialCancel()
	if err := noiseHost.Connect(dialCtx, serverInfo); err == nil {
		t.Fatalf("expected Noise-only peer to be rejected by TLS-only server, but connection succeeded")
	}
}

func TestServerResourceManagerBoundsPerPeerRPCStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	serverRM, err := NewServerResourceManager(4)
	if err != nil {
		t.Fatalf("NewServerResourceManager failed: %v", err)
	}
	serverHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		TLSOnlySecurity(),
		libp2p.ResourceManager(serverRM),
	)
	if err != nil {
		t.Fatalf("failed to create server host: %v", err)
	}
	defer serverHost.Close()

	// Hold inbound RPC streams open so they count toward the per-peer limit.
	release := make(chan struct{})
	defer close(release)
	serverHost.SetStreamHandler(ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		_, _ = s.Write([]byte{1})
		<-release
	})

	clientRM, err := NewClientResourceManager(2)
	if err != nil {
		t.Fatalf("NewClientResourceManager failed: %v", err)
	}
	clientHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		TLSOnlySecurity(),
		libp2p.ResourceManager(clientRM),
	)
	if err != nil {
		t.Fatalf("failed to create client host: %v", err)
	}
	defer clientHost.Close()

	if err := clientHost.Connect(ctx, peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()}); err != nil {
		t.Fatalf("connect failed: %v", err)
	}

	// Per-peer inbound RPC limit is 4; opening 8 concurrent streams must hit the cap.
	var opened []network.Stream
	defer func() {
		for _, s := range opened {
			s.Reset()
		}
	}()

	hitLimit := false
	for i := 0; i < 8; i++ {
		s, err := clientHost.NewStream(ctx, serverHost.ID(), ProtocolRPC)
		if err != nil {
			hitLimit = true
			break
		}
		opened = append(opened, s)
		// Wait for the server handler to accept or reset the stream on resource exhaustion.
		var ack [1]byte
		_ = s.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := s.Read(ack[:]); err != nil {
			hitLimit = true
			break
		}
	}

	if !hitLimit {
		t.Fatalf("expected server resource manager to reject excess per-peer RPC streams, but all 8 succeeded")
	}
}

func TestLibp2pTLSNegotiatesPostQuantumHybridKeyExchange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Use deterministic ECDSA P-384 BDR identities for both endpoints.
	mA, err := crypto.GenerateMnemonic()
	if err != nil {
		t.Fatalf("GenerateMnemonic A: %v", err)
	}
	mB, err := crypto.GenerateMnemonic()
	if err != nil {
		t.Fatalf("GenerateMnemonic B: %v", err)
	}
	idA, err := crypto.DeriveIdentity(mA, true)
	if err != nil {
		t.Fatalf("DeriveIdentity A: %v", err)
	}
	idB, err := crypto.DeriveIdentity(mB, false)
	if err != nil {
		t.Fatalf("DeriveIdentity B: %v", err)
	}

	serverTransport, err := libp2ptls.New(libp2ptls.ID, idA.Libp2pPrivKey, nil)
	if err != nil {
		t.Fatalf("libp2ptls.New(server): %v", err)
	}
	clientTransport, err := libp2ptls.New(libp2ptls.ID, idB.Libp2pPrivKey, nil)
	if err != nil {
		t.Fatalf("libp2ptls.New(client): %v", err)
	}

	serverPID, err := peer.IDFromPrivateKey(idA.Libp2pPrivKey)
	if err != nil {
		t.Fatalf("IDFromPrivateKey(server): %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()

	errCh := make(chan error, 1)
	go func() {
		rawSrv, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer rawSrv.Close()
		sc, err := serverTransport.SecureInbound(ctx, rawSrv, "")
		if err == nil {
			sc.Close()
		}
		errCh <- err
	}()

	rawCli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}
	defer rawCli.Close()

	clientConn, err := clientTransport.SecureOutbound(ctx, rawCli, serverPID)
	if err != nil {
		t.Fatalf("SecureOutbound failed: %v", err)
	}
	defer clientConn.Close()

	type tlsConnStateProvider interface {
		ConnectionState() tls.ConnectionState
	}
	tlsConn, ok := clientConn.(tlsConnStateProvider)
	if !ok {
		t.Fatalf("expected libp2ptls SecureConn to expose ConnectionState()")
	}

	cs := tlsConn.ConnectionState()
	if cs.Version != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3 (0x%x), got 0x%x", tls.VersionTLS13, cs.Version)
	}

	// Verify Go 1.27+ hybrid post-quantum ML-KEM key exchange was negotiated.
	switch cs.CurveID {
	case tls.X25519MLKEM768, tls.SecP384r1MLKEM1024, tls.SecP256r1MLKEM768:
		t.Logf("Verified PQ hybrid TLS 1.3 key exchange: %s", cs.CurveID)
	default:
		t.Fatalf("expected post-quantum hybrid key exchange, got %s (0x%x)", cs.CurveID, uint16(cs.CurveID))
	}

	// Close clientConn before waiting on server goroutine so net.Pipe() unblocks immediately.
	clientConn.Close()
	if err := <-errCh; err != nil {
		t.Fatalf("SecureInbound failed: %v", err)
	}
}

func TestQUICWithTLSOnlyAndP384Identities(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	mA, _ := crypto.GenerateMnemonic()
	mB, _ := crypto.GenerateMnemonic()
	idA, err := crypto.DeriveIdentity(mA, true)
	if err != nil {
		t.Fatalf("DeriveIdentity A: %v", err)
	}
	idB, err := crypto.DeriveIdentity(mB, false)
	if err != nil {
		t.Fatalf("DeriveIdentity B: %v", err)
	}

	serverRM, err := NewServerResourceManager(4)
	if err != nil {
		t.Fatalf("NewServerResourceManager: %v", err)
	}
	serverHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/udp/0/quic-v1"),
		libp2p.Identity(idA.Libp2pPrivKey),
		TLSOnlySecurity(),
		libp2p.ResourceManager(serverRM),
	)
	if err != nil {
		t.Fatalf("failed to create QUIC server host: %v", err)
	}
	defer serverHost.Close()

	clientRM, err := NewClientResourceManager(2)
	if err != nil {
		t.Fatalf("NewClientResourceManager: %v", err)
	}
	clientHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Identity(idB.Libp2pPrivKey),
		TLSOnlySecurity(),
		libp2p.ResourceManager(clientRM),
	)
	if err != nil {
		t.Fatalf("failed to create QUIC client host: %v", err)
	}
	defer clientHost.Close()

	if err := clientHost.Connect(ctx, peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()}); err != nil {
		t.Fatalf("QUIC P-384 connection failed: %v", err)
	}

	// Verify Peerstore holds the verified P-384 public key after QUIC TLS 1.3 handshake.
	resolvedHex, err := crypto.PubKeyHexForPeer(clientHost, serverHost.ID())
	if err != nil {
		t.Fatalf("PubKeyHexForPeer after QUIC connect: %v", err)
	}
	if resolvedHex != idA.PubKeyHex {
		t.Fatalf("resolved P-384 pubkey mismatch: got %s, want %s", resolvedHex, idA.PubKeyHex)
	}
}
