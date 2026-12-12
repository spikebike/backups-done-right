package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"p2p-backup/internal/p2p"
)

func TestBootstrapPeerSnapshotRoundTripSmallSwarm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "bootstrap.db")
	const testPrefix = protocol.ID("/bdr/kad/test-boot/1.0.0")

	// Start a small swarm (just 2 peers — below kad-dht's 10-peer threshold!)
	peerHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		p2p.TLSOnlySecurity(),
	)
	if err != nil {
		t.Fatalf("peerHost: %v", err)
	}
	defer peerHost.Close()

	peerDHT, err := dht.New(peerHost, dht.Mode(dht.ModeServer), dht.ProtocolPrefix(testPrefix))
	if err != nil {
		t.Fatalf("peerDHT: %v", err)
	}
	defer peerDHT.Close()

	bootHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		p2p.TLSOnlySecurity(),
	)
	if err != nil {
		t.Fatalf("bootHost: %v", err)
	}
	defer bootHost.Close()

	store1, err := p2p.OpenSQLiteDatastore(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLiteDatastore(1): %v", err)
	}
	bootDHT, err := dht.New(bootHost, dht.Mode(dht.ModeServer), dht.ProtocolPrefix(testPrefix), dht.Datastore(store1))
	if err != nil {
		t.Fatalf("bootDHT: %v", err)
	}
	defer bootDHT.Close()

	if err := bootHost.Connect(ctx, peer.AddrInfo{ID: peerHost.ID(), Addrs: peerHost.Addrs()}); err != nil {
		t.Fatalf("connect: %v", err)
	}

	saved, err := savePeerSnapshot(ctx, store1, bootHost, bootDHT)
	if err != nil {
		t.Fatalf("savePeerSnapshot: %v", err)
	}
	if saved != 1 {
		t.Fatalf("expected 1 saved peer, got %d", saved)
	}
	_ = bootDHT.Close()
	_ = store1.Close()

	// Reopen DB after simulated VPS reboot and verify the peer is loaded back!
	store2, err := p2p.OpenSQLiteDatastore(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLiteDatastore(2): %v", err)
	}
	defer store2.Close()

	loaded := loadPeerSnapshot(ctx, store2, bootHost.ID())
	if len(loaded) != 1 || loaded[0].ID != peerHost.ID() {
		t.Fatalf("expected peer %s loaded after reboot, got %+v", peerHost.ID(), loaded)
	}
}
