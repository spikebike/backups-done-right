package server

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnpserver "capnproto.org/go/capnp/v3/server"
	"p2p-backup/internal/rpc"
)

// blockingPreparePeer wraps a normal peerNodeAdapter and blocks the first
// PrepareUpload call on a channel so tests can deterministically simulate a
// slow peer without relying on wall-clock sleeps.
type blockingPreparePeer struct {
	*peerNodeAdapter
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (b *blockingPreparePeer) PrepareUpload(ctx context.Context, call rpc.PeerNode_prepareUpload) error {
	b.once.Do(func() {
		close(b.entered)
		<-b.release
	})
	return b.peerNodeAdapter.PrepareUpload(ctx, call)
}

func TestOutboundWorkerDoesNotBlockFastPeersBehindSlowPeer(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "server.db")
	queueDir := filepath.Join(dir, "queue")
	blobDir := filepath.Join(dir, "blobs")
	_ = os.MkdirAll(queueDir, 0755)
	_ = os.MkdirAll(blobDir, 0755)

	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{
		DB:               db,
		SQLitePath:       dbPath,
		BlobStoreDir:     blobDir,
		QueueDir:         queueDir,
		DataShards:       2,
		ParityShards:     1,
		ShardSize:        2048,
		KeepLocalCopy:    true,
		MasterKey:        bytes.Repeat([]byte{0x55}, 32),
		OutboundInterval: time.Hour, // Rely solely on NotifyOutbound()
	})
	defer eng.Wait()

	// Seed 2 sealed shards (3 pieces each)
	_, _ = db.Exec("INSERT INTO shards (id, status, size, hash, sequence, mirrored, total_pieces) VALUES (1, 'sealed', 2048, 'hash1', 1, 0, 3)")
	_, _ = db.Exec("INSERT INTO shards (id, status, size, hash, sequence, mirrored, total_pieces) VALUES (2, 'sealed', 2048, 'hash2', 2, 0, 3)")

	// Seed 3 peers: Peer 1 is slow (blocks on first PrepareUpload), Peers 2 & 3 are fast.
	slowEntered := make(chan struct{})
	slowRelease := make(chan struct{})
	timestamps := []string{"2026-12-11 10:03:00", "2026-12-11 10:02:00", "2026-12-11 10:01:00"}
	for i := 1; i <= 3; i++ {
		addr := "/ip4/203.0.113." + string(rune('0'+i)) + "/udp/8080/quic-v1"
		_, _ = db.Exec("INSERT INTO peers (id, public_key, ip_address, status, is_manual, source, max_storage_size, last_seen) VALUES (?, ?, ?, 'trusted', 1, 'manual', 100, ?)", i, "pk-"+addr, addr, timestamps[i-1])
		h := NewRPCHandler(eng, "pk-"+addr)
		if i == 1 {
			slowAdapter := &blockingPreparePeer{
				peerNodeAdapter: &peerNodeAdapter{h},
				entered:         slowEntered,
				release:         slowRelease,
			}
			methods := rpc.PeerNode_Methods(nil, slowAdapter)
			eng.RegisterActivePeer(1, rpc.PeerNode(capnp.NewClient(capnpserver.New(methods, slowAdapter, nil))))
		} else {
			eng.RegisterActivePeer(int64(i), rpc.PeerNode(capnp.NewClient(h.NewServer())))
		}
	}

	writeShardPieces := func(shardID int, fill byte) {
		for p := 0; p < 3; p++ {
			name := "shard_" + string(rune('0'+shardID)) + "_piece_" + string(rune('0'+p))
			if err := os.WriteFile(filepath.Join(queueDir, name), bytes.Repeat([]byte{fill + byte(p)}, 1024), 0644); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
		}
	}

	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go eng.StartOutboundWorker(workerCtx)

	// 1. Drop Shard 1 into QueueDir and wake OutboundWorker.
	writeShardPieces(1, 0x10)
	eng.NotifyOutbound()

	// Wait until Slow Peer 1 is blocked inside PrepareUpload on Shard 1.
	select {
	case <-slowEntered:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for slow peer 1 to enter PrepareUpload")
	}

	// 2. While Slow Peer 1 is STILL blocked on Shard 1, drop Shard 2 and wake OutboundWorker!
	writeShardPieces(2, 0x20)
	eng.NotifyOutbound()

	// Fast peers 2 & 3 MUST finish BOTH Shard 1 AND Shard 2 while Slow Peer 1 is still blocked!
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var fastShard2 int
		_ = db.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE shard_id = 2 AND peer_id IN (2, 3) AND status = 'uploaded'").Scan(&fastShard2)
		if fastShard2 == 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	var fastShard2 int
	_ = db.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE shard_id = 2 AND peer_id IN (2, 3) AND status = 'uploaded'").Scan(&fastShard2)
	if fastShard2 != 2 {
		rows, _ := db.Query("SELECT shard_id, piece_index, peer_id, status FROM outbound_pieces ORDER BY shard_id, piece_index")
		if rows != nil {
			for rows.Next() {
				var sid, pid int64
				var idx int
				var st string
				_ = rows.Scan(&sid, &idx, &pid, &st)
				t.Logf("outbound_pieces row: shard=%d piece=%d peer=%d status=%s", sid, idx, pid, st)
			}
			rows.Close()
		}
		entries, _ := os.ReadDir(queueDir)
		for _, ent := range entries {
			t.Logf("queueDir entry: %s", ent.Name())
		}
		close(slowRelease)
		t.Fatalf("expected fast peers 2 & 3 to finish shard 2 while slow peer 1 is still blocked, got %d/2", fastShard2)
	}

	// Verify Slow Peer 1's pending Shard 1 queue file was NOT deleted by the second scan!
	if _, err := os.Stat(filepath.Join(queueDir, "shard_1_piece_0")); err != nil {
		close(slowRelease)
		t.Fatalf("slow peer 1's in-flight queue file was prematurely deleted: %v", err)
	}

	// 3. Unblock Slow Peer 1 and verify all 6 pieces (both shards across all 3 peers) finish cleanly.
	close(slowRelease)
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var totalUploaded int
		_ = db.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE status = 'uploaded'").Scan(&totalUploaded)
		if totalUploaded == 6 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	var totalUploaded int
	_ = db.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE status = 'uploaded'").Scan(&totalUploaded)
	t.Fatalf("expected all 6 pieces across shards 1 & 2 to finish uploading after unblocking peer 1, got %d", totalUploaded)
}

func TestResetStalePendingOutboundOnStartup(t *testing.T) {
	dir := t.TempDir()
	db, err := InitDB(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{DB: db, DataShards: 2, ParityShards: 1, ShardSize: 2048})
	defer eng.Wait()

	_, _ = db.Exec("INSERT INTO shards (id, status, size, total_pieces) VALUES (1, 'sealed', 2048, 3)")
	_, _ = db.Exec("INSERT INTO peers (id, public_key, ip_address, status, outbound_storage_size) VALUES (1, 'pk1', '/ip4/203.0.113.1/tcp/8080', 'trusted', 2048)")
	_, _ = db.Exec("INSERT INTO outbound_pieces (shard_id, piece_index, peer_id, status) VALUES (1, 0, 1, 'pending'), (1, 1, 1, 'uploaded')")

	eng.resetStalePendingOutbound(context.Background())

	var pendingCount, uploadedCount int
	var outboundBytes int64
	_ = db.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE status = 'pending'").Scan(&pendingCount)
	_ = db.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE status = 'uploaded'").Scan(&uploadedCount)
	_ = db.QueryRow("SELECT outbound_storage_size FROM peers WHERE id = 1").Scan(&outboundBytes)
	if pendingCount != 0 || uploadedCount != 1 || outboundBytes != 1024 {
		t.Fatalf("unexpected state after resetStalePendingOutbound: pending=%d uploaded=%d outboundBytes=%d", pendingCount, uploadedCount, outboundBytes)
	}
}
