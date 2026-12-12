package p2p

import (
	"context"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/security/noise"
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
