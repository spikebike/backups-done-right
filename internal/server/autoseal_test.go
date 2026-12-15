package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	"gopkg.in/yaml.v3"
	"lukechampine.com/blake3"
	"p2p-backup/internal/config"
	"p2p-backup/internal/rpc"
)

func TestAutoSealConfigDefaultsAndExplicitZero(t *testing.T) {
	var defCfg config.ServerConfig
	if err := yaml.Unmarshal([]byte("storage:\n  sqlite_path: \"server.db\"\n"), &defCfg); err != nil {
		t.Fatalf("unmarshal default: %v", err)
	}
	if defCfg.EffectiveSealIdleMinutes() != config.DefaultSealIdleMinutes {
		t.Fatalf("default seal_idle_minutes = %d, want %d", defCfg.EffectiveSealIdleMinutes(), config.DefaultSealIdleMinutes)
	}
	if defCfg.EffectiveMaxOpenShardMinutes() != config.DefaultMaxOpenShardMinutes {
		t.Fatalf("default max_open_shard_minutes = %d, want %d", defCfg.EffectiveMaxOpenShardMinutes(), config.DefaultMaxOpenShardMinutes)
	}

	var zeroCfg config.ServerConfig
	raw := "storage:\n  seal_idle_minutes: 0\n  max_open_shard_minutes: 0\n"
	if err := yaml.Unmarshal([]byte(raw), &zeroCfg); err != nil {
		t.Fatalf("unmarshal zero: %v", err)
	}
	if zeroCfg.EffectiveSealIdleMinutes() != 0 {
		t.Fatalf("explicit 0 seal_idle_minutes = %d, want 0", zeroCfg.EffectiveSealIdleMinutes())
	}
	if zeroCfg.EffectiveMaxOpenShardMinutes() != 0 {
		t.Fatalf("explicit 0 max_open_shard_minutes = %d, want 0", zeroCfg.EffectiveMaxOpenShardMinutes())
	}
}

func TestAutoSealIdleAndMaxAgeAndRestartRecovery(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "server.db")
	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{
		DB:                   db,
		SQLitePath:           dbPath,
		BlobStoreDir:         filepath.Join(dir, "blobs"),
		SpoolDir:             filepath.Join(dir, "spool"),
		QueueDir:             filepath.Join(dir, "queue"),
		DataShards:           2,
		ParityShards:         1,
		ShardSize:            4096,
		KeepLocalCopy:        true,
		SealIdleDuration:     10 * time.Minute,
		MaxOpenShardDuration: 1 * time.Hour,
	})
	defer eng.Wait()

	ctx := context.Background()

	// Empty engine -> CheckAutoSeal is a no-op
	if sid, reason, err := eng.CheckAutoSeal(ctx, time.Now().UTC().Add(2*time.Hour)); err != nil || sid != 0 || reason != "" {
		t.Fatalf("empty CheckAutoSeal = (%d, %q, %v), want (0, \"\", nil)", sid, reason, err)
	}

	ingestBlob := func(payload []byte) {
		sum := blake3.Sum256(payload)
		if err := eng.IngestItemsStreamed(ctx, "insecure-local-client", hex.EncodeToString(sum[:]), uint64(len(payload)), bytes.NewReader(payload)); err != nil {
			t.Fatalf("IngestItemsStreamed: %v", err)
		}
	}

	// 1. Ingest a small blob -> before idle duration, should NOT seal
	ingestBlob([]byte("hello partial shard 1"))
	t0 := time.Now().UTC()
	if sid, _, err := eng.CheckAutoSeal(ctx, t0.Add(5*time.Minute)); err != nil || sid != 0 {
		t.Fatalf("CheckAutoSeal before idle elapsed = (%d, %v), want 0", sid, err)
	}

	// 2. Past idle duration -> seals with reason "idle"
	sid, reason, err := eng.CheckAutoSeal(ctx, t0.Add(11*time.Minute))
	if err != nil || sid == 0 || reason != "idle" {
		t.Fatalf("CheckAutoSeal after idle = (%d, %q, %v), want (non-zero, \"idle\", nil)", sid, reason, err)
	}
	eng.Wait()

	var status string
	if err := db.QueryRow("SELECT status FROM shards WHERE id = ?", sid).Scan(&status); err != nil || status != "sealed" {
		t.Fatalf("shard %d status = %q (err=%v), want sealed", sid, status, err)
	}

	// 3. Max-age trigger even when idle timer keeps resetting
	ingestBlob([]byte("hello trickle shard"))
	eng.mu.Lock()
	eng.activeShardOpenedAt = t0.Add(-65 * time.Minute)
	eng.activeShardLastWriteAt = t0.Add(-1 * time.Minute) // recent write, not idle
	eng.mu.Unlock()

	sid2, reason2, err := eng.CheckAutoSeal(ctx, t0)
	if err != nil || sid2 == 0 || reason2 != "max_age" {
		t.Fatalf("CheckAutoSeal max_age = (%d, %q, %v), want (non-zero, \"max_age\", nil)", sid2, reason2, err)
	}
	eng.Wait()

	// 4. Server restart recovery: fresh Engine with zero in-memory activeShardID
	// hydrates existing non-empty 'open' shard from SQLite and seals it cleanly.
	ingestBlob([]byte("persisted across restart"))
	restarted := NewEngine(EngineConfig{
		DB:                   db,
		SQLitePath:           dbPath,
		BlobStoreDir:         filepath.Join(dir, "blobs"),
		SpoolDir:             filepath.Join(dir, "spool"),
		QueueDir:             filepath.Join(dir, "queue"),
		DataShards:           2,
		ParityShards:         1,
		ShardSize:            4096,
		KeepLocalCopy:        true,
		SealIdleDuration:     10 * time.Minute,
		MaxOpenShardDuration: 1 * time.Hour,
	})
	defer restarted.Wait()

	sid3, err := restarted.SealActiveShard(ctx)
	if err != nil || sid3 == 0 {
		t.Fatalf("restarted SealActiveShard = (%d, %v), want non-zero", sid3, err)
	}
	restarted.Wait()
}

type blockingReader struct {
	data    []byte
	offset  int
	started chan struct{}
	release chan struct{}
}

func (b *blockingReader) Read(p []byte) (int, error) {
	if b.offset == 0 {
		close(b.started)
		<-b.release
	}
	if b.offset >= len(b.data) {
		return 0, io.EOF
	}
	n := copy(p, b.data[b.offset:])
	b.offset += n
	return n, nil
}

func TestSealActiveShardWaitsForInFlightStreamWrite(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "server.db")
	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{
		DB:            db,
		SQLitePath:    dbPath,
		BlobStoreDir:  filepath.Join(dir, "blobs"),
		SpoolDir:      filepath.Join(dir, "spool"),
		QueueDir:      filepath.Join(dir, "queue"),
		DataShards:    2,
		ParityShards:  1,
		ShardSize:     4096,
		KeepLocalCopy: true,
	})
	defer eng.Wait()

	payload := bytes.Repeat([]byte("A"), 512)
	sum := blake3.Sum256(payload)
	br := &blockingReader{
		data:    payload,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	ingestDone := make(chan error, 1)
	go func() {
		ingestDone <- eng.IngestItemsStreamed(context.Background(), "insecure-local-client", hex.EncodeToString(sum[:]), uint64(len(payload)), br)
	}()

	// Wait until IngestItemsStreamed has reserved space in the active shard and entered Phase 2.
	<-br.started

	// Seal while Phase 2 stream write is in-flight: must defer sealShard rather than racing with WriteAt!
	sealedID, err := eng.SealActiveShard(context.Background())
	if err != nil || sealedID == 0 {
		t.Fatalf("SealActiveShard during in-flight write = (%d, %v), want non-zero", sealedID, err)
	}

	eng.mu.Lock()
	pending := eng.pendingSealShards[sealedID]
	eng.mu.Unlock()
	if !pending {
		t.Fatalf("expected shard %d to be deferred in pendingSealShards while write is in-flight", sealedID)
	}

	// Release the blocked writer; once it completes, sealShard must run and encode all 3 RS pieces.
	close(br.release)
	if err := <-ingestDone; err != nil {
		t.Fatalf("IngestItemsStreamed failed: %v", err)
	}
	eng.Wait()

	for p := 0; p < 3; p++ {
		piecePath := filepath.Join(dir, "queue", "shard_1_piece_"+string(rune('0'+p)))
		if _, err := os.Stat(piecePath); err != nil {
			t.Fatalf("expected encoded piece %s to exist: %v", piecePath, err)
		}
	}

	// Verify the blob can be read back byte-for-byte from the sealed shard.
	items, missing, err := eng.GetItems(context.Background(), []string{hex.EncodeToString(sum[:])})
	if err != nil || len(missing) != 0 || len(items) != 1 || !bytes.Equal(items[0].Data, payload) {
		t.Fatalf("GetItems mismatch after concurrent seal: err=%v missing=%v len=%d", err, missing, len(items))
	}
}

func TestSealActiveShardRPCAuthAndLiveAutoSealWorkerWake(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "server.db")
	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{
		DB:               db,
		SQLitePath:       dbPath,
		BlobStoreDir:     filepath.Join(dir, "blobs"),
		SpoolDir:         filepath.Join(dir, "spool"),
		QueueDir:         filepath.Join(dir, "queue"),
		DataShards:       2,
		ParityShards:     1,
		ShardSize:        2048,
		KeepLocalCopy:    true,
		MasterKey:        bytes.Repeat([]byte{0x42}, 32),
		SealIdleDuration: 150 * time.Millisecond,
		OutboundInterval: time.Hour, // Intentionally huge to verify instant NotifyOutbound wakeup
	})
	defer eng.Wait()

	// Seed a trusted client and an untrusted client
	_, _ = db.Exec("INSERT INTO clients (public_key, status) VALUES ('trusted-client', 'trusted')")
	_, _ = db.Exec("INSERT INTO clients (public_key, status) VALUES ('pending-client', 'pending')")

	// 1. Untrusted client is rejected on SealActiveShard RPC
	untrustedSrv := rpc.BackupServer(capnp.NewClient(NewRPCHandler(eng, "pending-client").NewServer()))
	defer untrustedSrv.Release()
	futBad, relBad := untrustedSrv.SealActiveShard(context.Background(), nil)
	defer relBad()
	if _, err := futBad.Struct(); err == nil {
		t.Fatalf("expected untrusted client SealActiveShard RPC to fail")
	}

	// 2. Trusted client on empty open shard gets shardId = 0
	trustedSrv := rpc.BackupServer(capnp.NewClient(NewRPCHandler(eng, "trusted-client").NewServer()))
	defer trustedSrv.Release()
	fut0, rel0 := trustedSrv.SealActiveShard(context.Background(), nil)
	defer rel0()
	res0, err := fut0.Struct()
	if err != nil || res0.ShardId() != 0 {
		t.Fatalf("empty SealActiveShard RPC = (%d, %v), want (0, nil)", res0.ShardId(), err)
	}

	// 3. Trusted client uploads a small blob and calls SealActiveShard RPC -> gets shardId > 0
	p1 := []byte("backup payload for --seal")
	h1 := blake3.Sum256(p1)
	if err := eng.IngestItemsStreamed(context.Background(), "trusted-client", hex.EncodeToString(h1[:]), uint64(len(p1)), bytes.NewReader(p1)); err != nil {
		t.Fatalf("IngestItemsStreamed: %v", err)
	}
	fut1, rel1 := trustedSrv.SealActiveShard(context.Background(), nil)
	defer rel1()
	res1, err := fut1.Struct()
	if err != nil || res1.ShardId() == 0 {
		t.Fatalf("SealActiveShard RPC = (%d, %v), want non-zero", res1.ShardId(), err)
	}
	eng.Wait()

	// 4. Live StartAutoSealWorker + StartOutboundWorker wakeup on idle timeout
	for i := 1; i <= 3; i++ {
		addr := "/ip4/198.51.100." + string(rune('0'+i)) + "/udp/8080/quic-v1"
		_, _ = db.Exec("INSERT INTO peers (id, public_key, ip_address, status, is_manual, source, max_storage_size, last_seen) VALUES (?, ?, ?, 'trusted', 1, 'manual', 100, CURRENT_TIMESTAMP)", i, "pk-"+addr, addr)
		eng.RegisterActivePeer(int64(i), rpc.PeerNode(capnp.NewClient(NewRPCHandler(eng, "pk-"+addr).NewServer())))
	}

	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go eng.StartAutoSealWorker(workerCtx)
	go eng.StartOutboundWorker(workerCtx)

	p2 := []byte("auto-seal wake payload")
	h2 := blake3.Sum256(p2)
	if err := eng.IngestItemsStreamed(context.Background(), "trusted-client", hex.EncodeToString(h2[:]), uint64(len(p2)), bytes.NewReader(p2)); err != nil {
		t.Fatalf("IngestItemsStreamed #2: %v", err)
	}

	// Within 2s (far below the 1-hour OutboundInterval!), AutoSealWorker should
	// seal shard #2 and NotifyOutbound should replicate all 3 pieces to peers.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var uploaded int
		_ = db.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE shard_id = 2 AND status = 'uploaded'").Scan(&uploaded)
		if uploaded == 3 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	var uploaded int
	_ = db.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE shard_id = 2 AND status = 'uploaded'").Scan(&uploaded)
	t.Fatalf("expected AutoSealWorker + NotifyOutbound to replicate all 3 pieces of shard 2, got %d", uploaded)
}

func TestKeepLocalCopyFalseRestoresBeforeFullReplicationAndViaQueueDir(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "server.db")
	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{
		DB:            db,
		SQLitePath:    dbPath,
		BlobStoreDir:  filepath.Join(dir, "blobs"),
		SpoolDir:      filepath.Join(dir, "spool"),
		QueueDir:      filepath.Join(dir, "queue"),
		DataShards:    2,
		ParityShards:  1,
		ShardSize:     2048,
		KeepLocalCopy: false, // Default production setting!
		MasterKey:     bytes.Repeat([]byte{0x77}, 32),
	})
	defer eng.Wait()

	ctx := context.Background()
	payload := bytes.Repeat([]byte("R"), 600)
	sum := blake3.Sum256(payload)
	hashHex := hex.EncodeToString(sum[:])

	// 1. Ingest with 0 peers -> before sealing, restore works via LayeredBlobStore (SpoolDir).
	if err := eng.IngestItemsStreamed(ctx, "insecure-local-client", hashHex, uint64(len(payload)), bytes.NewReader(payload)); err != nil {
		t.Fatalf("IngestItemsStreamed: %v", err)
	}
	items, missing, err := eng.GetItems(ctx, []string{hashHex})
	if err != nil || len(missing) != 0 || len(items) != 1 || !bytes.Equal(items[0].Data, payload) {
		t.Fatalf("pre-seal GetItems failed: err=%v missing=%v", err, missing)
	}

	// 2. Seal with 0 peers -> Fix A: BlobStore pieces MUST remain intact until full P2P distribution!
	sid, err := eng.SealActiveShard(ctx)
	if err != nil || sid == 0 {
		t.Fatalf("SealActiveShard: (%d, %v)", sid, err)
	}
	eng.Wait()

	if _, err := eng.BlobStore.Stat(ctx, "shard_1_piece_0"); err != nil {
		t.Fatalf("expected BlobStore piece to be retained until full replication, got err: %v", err)
	}
	items, missing, err = eng.GetItems(ctx, []string{hashHex})
	if err != nil || len(missing) != 0 || len(items) != 1 || !bytes.Equal(items[0].Data, payload) {
		t.Fatalf("post-seal GetItems with 0 peers failed: err=%v missing=%v", err, missing)
	}

	// 3. Overlapping Fix B: Even if BlobStore pieces are manually wiped while QueueDir still holds
	// encoded pieces, EnsureShardLocal reconstructs locally from QueueDir with 0 peers!
	_ = eng.BlobStore.Delete(ctx, "shard_1_piece_0")
	_ = eng.BlobStore.Delete(ctx, "shard_1_piece_1")
	items, missing, err = eng.GetItems(ctx, []string{hashHex})
	if err != nil || len(missing) != 0 || len(items) != 1 || !bytes.Equal(items[0].Data, payload) {
		t.Fatalf("QueueDir fallback GetItems failed: err=%v missing=%v", err, missing)
	}

	// 4. Once all 3 pieces finish uploading to 3 peers, checkShardCompletion frees local BlobStore pieces.
	for i := 1; i <= 3; i++ {
		addr := "/ip4/203.0.113." + string(rune('0'+i)) + "/udp/8080/quic-v1"
		_, _ = db.Exec("INSERT INTO peers (id, public_key, ip_address, status, is_manual, source, max_storage_size, last_seen) VALUES (?, ?, ?, 'trusted', 1, 'manual', 100, CURRENT_TIMESTAMP)", i, "pk-"+addr, addr)
		eng.RegisterActivePeer(int64(i), rpc.PeerNode(capnp.NewClient(NewRPCHandler(eng, "pk-"+addr).NewServer())))
	}
	eng.TriggerOutbound(ctx)
	if _, err := eng.BlobStore.Stat(ctx, "shard_1_piece_0"); err == nil {
		t.Fatalf("expected local BlobStore piece to be purged after full P2P distribution when KeepLocalCopy=false")
	}
}

func TestGetStatusMetricsAndRPCRoundTrip(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "server.db")
	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{
		DB:                   db,
		SQLitePath:           dbPath,
		BlobStoreDir:         filepath.Join(dir, "blobs"),
		SpoolDir:             filepath.Join(dir, "spool"),
		QueueDir:             filepath.Join(dir, "queue"),
		DataShards:           2,
		ParityShards:         1,
		ShardSize:            4096,
		KeepLocalCopy:        true,
		AdminPublicKey:       "admin-pk",
		SealIdleDuration:     15 * time.Minute,
		MaxOpenShardDuration: 24 * time.Hour,
	})
	defer eng.Wait()

	// Seed peers: 2 trusted, 1 adopting, 1 rejected
	_, _ = db.Exec("INSERT INTO peers (public_key, ip_address, status, adoption_status) VALUES ('p1', '/ip4/203.0.113.1/tcp/8080', 'trusted', 'completed')")
	_, _ = db.Exec("INSERT INTO peers (public_key, ip_address, status, adoption_status) VALUES ('p2', '/ip4/203.0.113.2/tcp/8080', 'trusted', 'completed')")
	_, _ = db.Exec("INSERT INTO peers (public_key, ip_address, status, adoption_status) VALUES ('p3', '/ip4/203.0.113.3/tcp/8080', 'discovered', 'testing')")
	_, _ = db.Exec("INSERT INTO peers (public_key, ip_address, status, adoption_status, rejection_reason) VALUES ('p4', '/ip4/203.0.113.4/tcp/8080', 'rejected', 'rejected', 'RTT too low (0.5ms < 4.0ms)')")

	// Seed 3 sealed shards: 1 full (3 pieces), 1 partial (1 piece), 1 unreplicated (0 pieces)
	_, _ = db.Exec("INSERT INTO shards (id, status, size, mirrored, total_pieces) VALUES (1, 'sealed', 4096, 0, 3)")
	_, _ = db.Exec("INSERT INTO shards (id, status, size, mirrored, total_pieces) VALUES (2, 'sealed', 4096, 0, 3)")
	_, _ = db.Exec("INSERT INTO shards (id, status, size, mirrored, total_pieces) VALUES (3, 'sealed', 4096, 0, 3)")
	_, _ = db.Exec("INSERT INTO outbound_pieces (shard_id, piece_index, peer_id, status) VALUES (1, 0, 1, 'uploaded'), (1, 1, 2, 'uploaded'), (1, 2, 3, 'uploaded')")
	_, _ = db.Exec("INSERT INTO outbound_pieces (shard_id, piece_index, peer_id, status) VALUES (2, 0, 1, 'uploaded')")

	// Ingest a small blob into open partial shard #4
	payload := bytes.Repeat([]byte("S"), 512)
	sum := blake3.Sum256(payload)
	if err := eng.IngestItemsStreamed(context.Background(), "insecure-local-client", hex.EncodeToString(sum[:]), uint64(len(payload)), bytes.NewReader(payload)); err != nil {
		t.Fatalf("IngestItemsStreamed: %v", err)
	}

	// Call GetStatus over Cap'n Proto RPC
	srvClient := rpc.BackupServer(capnp.NewClient(NewRPCHandler(eng, "admin-pk").NewServer()))
	defer srvClient.Release()

	fut, rel := srvClient.GetStatus(context.Background(), nil)
	defer rel()
	res, err := fut.Struct()
	if err != nil {
		t.Fatalf("RPC GetStatus: %v", err)
	}
	st, err := res.Status()
	if err != nil {
		t.Fatalf("RPC Status struct: %v", err)
	}

	if st.TotalShards() != 3 || st.FullyReplicatedShards() != 1 || st.PartiallyReplicatedShards() != 1 || st.UnreplicatedShards() != 1 {
		t.Fatalf("unexpected shard counts: total=%d full=%d partial=%d unrep=%d",
			st.TotalShards(), st.FullyReplicatedShards(), st.PartiallyReplicatedShards(), st.UnreplicatedShards())
	}
	if st.TrustedPeers() != 2 || st.AdoptingPeers() != 1 || st.RejectedPeers() != 1 || st.RequiredPeers() != 3 {
		t.Fatalf("unexpected peer counts: trusted=%d adopting=%d rejected=%d required=%d",
			st.TrustedPeers(), st.AdoptingPeers(), st.RejectedPeers(), st.RequiredPeers())
	}
	if st.QueuedBytes() != 512 || st.ShardTargetBytes() != 4096 {
		t.Fatalf("unexpected open shard bytes: queued=%d target=%d", st.QueuedBytes(), st.ShardTargetBytes())
	}
	if st.AutoSealReason() != rpc.AutoSealReasonIdle || st.AutoSealRemainingSeconds() == 0 || st.AutoSealRemainingSeconds() > 900 {
		t.Fatalf("unexpected idle auto-seal countdown: reason=%d rem=%ds", st.AutoSealReason(), st.AutoSealRemainingSeconds())
	}

	// Force max-age to be sooner than idle -> AutoSealReason must switch to MaxAge
	eng.mu.Lock()
	eng.activeShardOpenedAt = time.Now().UTC().Add(-(24*time.Hour - 2*time.Minute))
	eng.mu.Unlock()

	st2, err := eng.GetStatus(context.Background())
	if err != nil {
		t.Fatalf("GetStatus max_age: %v", err)
	}
	if st2.AutoSealReason != rpc.AutoSealReasonMaxAge || st2.AutoSealRemainingSeconds == 0 || st2.AutoSealRemainingSeconds > 125 {
		t.Fatalf("expected max_age countdown ~120s, got reason=%d rem=%ds", st2.AutoSealReason, st2.AutoSealRemainingSeconds)
	}
}
