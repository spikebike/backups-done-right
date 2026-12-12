package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
)

type testNode struct {
	host       host.Host
	engine     *Engine
	pubKeyHex  string
	listenAddr string
	blobDir    string
	masterKey  []byte
}

func startTestP2PServer(t *testing.T, baseDir string, name string, dataShards, parityShards int, shardSize int64) *testNode {
	t.Helper()

	mnemonic, err := crypto.GenerateMnemonic()
	if err != nil {
		t.Fatalf("GenerateMnemonic: %v", err)
	}
	id, err := crypto.DeriveIdentity(mnemonic, true)
	if err != nil {
		t.Fatalf("DeriveIdentity: %v", err)
	}
	p2pPriv := id.Libp2pPrivKey

	rm, err := p2p.NewServerResourceManager(8)
	if err != nil {
		t.Fatalf("NewServerResourceManager: %v", err)
	}
	h, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(p2pPriv),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(rm),
	)
	if err != nil {
		t.Fatalf("libp2p.New(%s): %v", name, err)
	}
	t.Cleanup(func() { h.Close() })

	pubKeyHex := id.PubKeyHex

	nodeDir := filepath.Join(baseDir, name)
	blobDir := filepath.Join(nodeDir, "blobs")
	queueDir := filepath.Join(nodeDir, "queue")
	dbPath := filepath.Join(nodeDir, "server.db")
	for _, d := range []string{blobDir, queueDir} {
		_ = os.MkdirAll(d, 0755)
	}

	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB(%s): %v", name, err)
	}
	t.Cleanup(func() { db.Close() })

	eng := NewEngine(EngineConfig{
		DB:                         db,
		SQLitePath:                 dbPath,
		BlobStoreDir:               blobDir,
		QueueDir:                   queueDir,
		DataShards:                 dataShards,
		ParityShards:               parityShards,
		ShardSize:                  shardSize,
		KeepLocalCopy:              true,
		P2PHost:                    h,
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         4,
		KeepDeletedMinutes:         60,
		KeepMetadataMinutes:        60,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          60,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       8,
		MasterKey:                  id.MasterKey,
	})
	t.Cleanup(func() { eng.Wait() })

	handler := NewRPCHandler(eng, pubKeyHex)
	eng.LocalPeerNode = rpc.PeerNode(capnp.NewClient(handler.NewServer()))

	// Register RPC and unified data stream handlers
	h.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		remotePubKey, err := crypto.PubKeyHexForStream(h, s)
		if err != nil {
			s.Close()
			return
		}
		hnd := NewRPCHandler(eng, remotePubKey)
		dec := capnp.NewDecoder(s)
		dec.MaxMessageSize = 64 * 1024 * 1024
		enc := capnp.NewEncoder(s)
		codec := &customCodec{decoder: dec, encoder: enc, closer: s.Close}
		conn := capnprpc.NewConn(transport.New(codec), &capnprpc.Options{
			BootstrapClient: capnp.NewClient(hnd.NewServer()),
		})
		<-conn.Done()
	})
	h.SetStreamHandler(p2p.ProtocolStream, eng.HandleUnifiedStream)

	return &testNode{
		host:       h,
		engine:     eng,
		pubKeyHex:  pubKeyHex,
		listenAddr: h.Addrs()[0].String(),
		blobDir:    blobDir,
		masterKey:  id.MasterKey,
	}
}

func registerTrustedPeer(t *testing.T, a, b *testNode) int64 {
	t.Helper()
	_, err := a.engine.DB.Exec(
		"INSERT INTO peers (public_key, ip_address, status, max_storage_size, last_seen) VALUES (?, ?, 'trusted', 1000, CURRENT_TIMESTAMP)",
		b.pubKeyHex, b.listenAddr,
	)
	if err != nil {
		t.Fatalf("insert peer: %v", err)
	}
	var id int64
	if err := a.engine.DB.QueryRow("SELECT id FROM peers WHERE public_key = ?", b.pubKeyHex).Scan(&id); err != nil {
		t.Fatalf("query peer id: %v", err)
	}
	return id
}

func TestPerPeerEncryptionEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	baseDir := t.TempDir()

	// 2 data shards + 1 parity shard, total shard size 128 KiB (64 KiB per piece)
	nodeA := startTestP2PServer(t, baseDir, "nodeA", 2, 1, 128*1024)
	nodeB := startTestP2PServer(t, baseDir, "nodeB", 2, 1, 128*1024)
	nodeC := startTestP2PServer(t, baseDir, "nodeC", 2, 1, 128*1024)
	nodeD := startTestP2PServer(t, baseDir, "nodeD", 2, 1, 128*1024)

	// Register peers mutually so B, C, D accept uploads from A
	for _, peerNode := range []*testNode{nodeB, nodeC, nodeD} {
		registerTrustedPeer(t, nodeA, peerNode)
		registerTrustedPeer(t, peerNode, nodeA)
	}

	// 1. Ingest data into Node A to fill and seal shard 1 (128 KiB across 2 pieces + spillover blob to seal shard 1)
	blob1 := bytes.Repeat([]byte("CLIENT-BLOB-ONE-"), 4096) // 64 KiB
	blob2 := bytes.Repeat([]byte("CLIENT-BLOB-TWO-"), 4096) // 64 KiB
	blob3 := []byte("spillover-blob-to-trigger-seal-of-shard-1")
	h1 := hex.EncodeToString(crypto.Hash(blob1))
	h2 := hex.EncodeToString(crypto.Hash(blob2))
	h3 := hex.EncodeToString(crypto.Hash(blob3))

	if err := nodeA.engine.IngestItems(ctx, "insecure-local-client", []rpc.ItemData{
		{Meta: rpc.Metadata{Hash: h1, Size: int64(len(blob1))}, Data: blob1},
		{Meta: rpc.Metadata{Hash: h2, Size: int64(len(blob2))}, Data: blob2},
		{Meta: rpc.Metadata{Hash: h3, Size: int64(len(blob3))}, Data: blob3},
	}, false); err != nil {
		t.Fatalf("IngestItems: %v", err)
	}
	nodeA.engine.Wait() // Wait for background RS encodeShard

	// Trigger outbound distribution to B, C, D
	nodeA.engine.TriggerOutbound(ctx)

	var uploadedCount int
	if err := nodeA.engine.DB.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE shard_id = 1 AND status = 'uploaded'").Scan(&uploadedCount); err != nil {
		t.Fatalf("query uploaded_pieces: %v", err)
	}
	if uploadedCount != 3 {
		t.Fatalf("expected 3 uploaded pieces for shard 1, got %d", uploadedCount)
	}

	// 2. Verify that what peers stored on disk does NOT contain raw client blobs (per-peer encrypted!)
	for _, peerNode := range []*testNode{nodeB, nodeC, nodeD} {
		entries, _ := os.ReadDir(peerNode.blobDir)
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			data, err := os.ReadFile(filepath.Join(peerNode.blobDir, e.Name()))
			if err != nil {
				t.Fatalf("read hosted piece: %v", err)
			}
			if bytes.Contains(data, []byte("CLIENT-BLOB-ONE-")) || bytes.Contains(data, []byte("CLIENT-BLOB-TWO-")) {
				t.Fatalf("peer %s stored unencrypted client blob bytes in %s!", peerNode.pubKeyHex[:12], e.Name())
			}
		}
	}

	// 3. Verify Proof-of-Storage challenges PASS against per-peer encrypted pieces
	nodeA.engine.TriggerChallenge(ctx)
	var challengeStatus string
	if err := nodeA.engine.DB.QueryRow("SELECT status FROM challenge_results WHERE status IN ('pass', 'fail') ORDER BY id DESC LIMIT 1").Scan(&challengeStatus); err != nil {
		t.Fatalf("query challenge_results: %v", err)
	}
	if challengeStatus != "pass" {
		t.Fatalf("expected Proof-of-Storage challenge to pass on per-peer encrypted piece, got %q", challengeStatus)
	}

	// 4. Delete Node A's local shard pieces and reconstruct from swarm via EnsureShardLocal
	for i := 0; i < 2; i++ {
		if err := nodeA.engine.BlobStore.Delete(ctx, fmt.Sprintf("shard_1_piece_%d", i)); err != nil {
			t.Fatalf("delete local piece %d: %v", i, err)
		}
	}
	if err := nodeA.engine.EnsureShardLocal(ctx, 1); err != nil {
		t.Fatalf("EnsureShardLocal reconstruction failed: %v", err)
	}

	// Verify reconstructed blobs match originals byte-for-byte
	items, missing, err := nodeA.engine.GetItems(ctx, []string{h1, h2})
	if err != nil || len(missing) > 0 || len(items) != 2 {
		t.Fatalf("GetItems after swarm reconstruction failed: err=%v missing=%v count=%d", err, missing, len(items))
	}
	if !bytes.Equal(items[0].Data, blob1) || !bytes.Equal(items[1].Data, blob2) {
		t.Fatalf("reconstructed blob contents do not match originals")
	}

	// 5. Mirrored Recovery Shard: verify Peer B and Peer C get DIFFERENT ciphertexts & hashes,
	// and a zero-DB recovering Node A' can decrypt and rescue from Peer B using ONLY its MasterKey!
	nodeA.engine.RunSelfBackup(ctx)
	nodeA.engine.Wait()
	nodeA.engine.TriggerSyncMirrored(ctx)

	var mirroredShardID int64
	if err := nodeA.engine.DB.QueryRow("SELECT id FROM shards WHERE mirrored = 1 ORDER BY id DESC LIMIT 1").Scan(&mirroredShardID); err != nil {
		t.Fatalf("query mirrored shard: %v", err)
	}

	// Check hosted special shard hashes on B and C are distinct
	var hashOnB, hashOnC string
	if err := nodeB.engine.DB.QueryRow("SELECT hash FROM hosted_shards WHERE is_special = 1 LIMIT 1").Scan(&hashOnB); err != nil {
		t.Fatalf("Peer B missing mirrored recovery shard: %v", err)
	}
	if err := nodeC.engine.DB.QueryRow("SELECT hash FROM hosted_shards WHERE is_special = 1 LIMIT 1").Scan(&hashOnC); err != nil {
		t.Fatalf("Peer C missing mirrored recovery shard: %v", err)
	}
	if hashOnB == hashOnC {
		t.Fatalf("Peer B and Peer C received identical hashes (%s) for mirrored recovery shard — per-peer encryption failed to decorrelate!", hashOnB)
	}

	// Zero-DB Rescue: simulate fresh server with ONLY Node A's MasterKey & identity dialing Peer B
	rescueDB, err := InitDB(":memory:")
	if err != nil {
		t.Fatalf("InitDB(:memory:): %v", err)
	}
	defer rescueDB.Close()

	rescueEngine := NewEngine(EngineConfig{
		DB:        rescueDB,
		P2PHost:   nodeA.host,
		MasterKey: nodeA.masterKey,
	})

	peerClient, err := NewCapnpPeerClient(ctx, nodeA.engine, nodeB.listenAddr, nodeB.pubKeyHex, nodeA.engine.LocalPeerNode)
	if err != nil {
		t.Fatalf("NewCapnpPeerClient(nodeB): %v", err)
	}
	defer peerClient.Close()

	rescueDest := filepath.Join(baseDir, "rescued")
	if err := rescueEngine.AttemptRescue(ctx, peerClient.GetStub(), nodeB.host.ID(), rescueDest); err != nil {
		t.Fatalf("AttemptRescue from per-peer encrypted mirrored shard failed: %v", err)
	}

	if _, err := os.Stat(filepath.Join(rescueDest, "server.db")); err != nil {
		t.Fatalf("expected rescued server.db at %s: %v", rescueDest, err)
	}
}

func TestAddPeerP384AndEd25519Interop(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	baseDir := t.TempDir()

	// Node A (default P-384) adds both Node B (P-384) and Node C (legacy Ed25519) via AddPeer
	nodeA := startTestP2PServer(t, baseDir, "p384A", 2, 1, 64*1024)
	nodeB := startTestP2PServer(t, baseDir, "p384B", 2, 1, 64*1024)

	// Build a legacy Ed25519 peer node C
	mnemonicC, err := crypto.GenerateMnemonic()
	if err != nil {
		t.Fatalf("GenerateMnemonic: %v", err)
	}
	idC, err := crypto.DeriveIdentityWithType(mnemonicC, true, crypto.IdentityKeyTypeEd25519)
	if err != nil {
		t.Fatalf("DeriveIdentityWithType(ed25519): %v", err)
	}
	rmC, err := p2p.NewServerResourceManager(4)
	if err != nil {
		t.Fatalf("NewServerResourceManager: %v", err)
	}
	hostC, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(idC.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(rmC),
	)
	if err != nil {
		t.Fatalf("libp2p.New(ed25519): %v", err)
	}
	defer hostC.Close()

	dbC, _ := InitDB(filepath.Join(baseDir, "edC.db"))
	defer dbC.Close()
	engC := NewEngine(EngineConfig{
		DB:           dbC,
		BlobStoreDir: filepath.Join(baseDir, "edC_blobs"),
		QueueDir:     filepath.Join(baseDir, "edC_queue"),
		P2PHost:      hostC,
		MasterKey:    idC.MasterKey,
	})
	defer engC.Wait()
	hostC.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		remotePubKey, err := crypto.PubKeyHexForStream(hostC, s)
		if err != nil {
			s.Close()
			return
		}
		hnd := NewRPCHandler(engC, remotePubKey)
		dec := capnp.NewDecoder(s)
		enc := capnp.NewEncoder(s)
		codec := &customCodec{decoder: dec, encoder: enc, closer: s.Close}
		conn := capnprpc.NewConn(transport.New(codec), &capnprpc.Options{
			BootstrapClient: capnp.NewClient(hnd.NewServer()),
		})
		<-conn.Done()
	})

	// 1. AddPeer for P-384 Node B (non-inline PeerID -> must connect & resolve via Peerstore)
	maddrB := fmt.Sprintf("%s/p2p/%s", nodeB.listenAddr, nodeB.host.ID().String())
	if err := nodeA.engine.AddPeer(ctx, maddrB); err != nil {
		t.Fatalf("AddPeer(P-384) failed: %v", err)
	}
	var storedPubB string
	if err := nodeA.engine.DB.QueryRow("SELECT public_key FROM peers WHERE public_key = ?", nodeB.pubKeyHex).Scan(&storedPubB); err != nil {
		t.Fatalf("P-384 peer public key not found in DB after AddPeer: %v", err)
	}

	// 2. AddPeer for legacy Ed25519 Node C
	maddrC := fmt.Sprintf("%s/p2p/%s", hostC.Addrs()[0].String(), hostC.ID().String())
	if err := nodeA.engine.AddPeer(ctx, maddrC); err != nil {
		t.Fatalf("AddPeer(Ed25519) failed: %v", err)
	}
	var storedPubC string
	if err := nodeA.engine.DB.QueryRow("SELECT public_key FROM peers WHERE public_key = ?", idC.PubKeyHex).Scan(&storedPubC); err != nil {
		t.Fatalf("Ed25519 peer public key not found in DB after AddPeer: %v", err)
	}
}
