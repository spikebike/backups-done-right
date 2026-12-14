package tests

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"p2p-backup/internal/client"
	"p2p-backup/internal/crypto"
	clientdb "p2p-backup/internal/db"
	"p2p-backup/internal/rpc"
	"p2p-backup/internal/server"
	"p2p-backup/internal/swarmtest"
)

// flipBitAt flips a single bit (XOR 0x01) at offset inside filePath.
func flipBitAt(t *testing.T, filePath string, offset int64) {
	t.Helper()
	f, err := os.OpenFile(filePath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open %s for bit-flip: %v", filePath, err)
	}
	defer f.Close()

	var b [1]byte
	if _, err := f.ReadAt(b[:], offset); err != nil {
		t.Fatalf("read byte at offset %d in %s: %v", offset, filePath, err)
	}
	b[0] ^= 0x01
	if _, err := f.WriteAt(b[:], offset); err != nil {
		t.Fatalf("write flipped byte at offset %d in %s: %v", offset, filePath, err)
	}
}

// corruptAllHostedPieces flips 1 bit at offset in every peer_* blob hosted by node.
func corruptAllHostedPieces(t *testing.T, node *swarmtest.PeerNode, offset int64) int {
	t.Helper()
	blobDir := filepath.Join(node.Dir, "blobs")
	entries, err := os.ReadDir(blobDir)
	if err != nil {
		t.Fatalf("readdir %s: %v", blobDir, err)
	}
	corrupted := 0
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasPrefix(ent.Name(), "peer_") {
			continue
		}
		flipBitAt(t, filepath.Join(blobDir, ent.Name()), offset)
		corrupted++
	}
	return corrupted
}

// purgeLocalDataShards removes all shard_*_piece_* files from node's local blob dir
// so restore must pull and Reed-Solomon reconstruct strictly from remote peers.
func purgeLocalDataShards(t *testing.T, node *swarmtest.PeerNode) {
	t.Helper()
	blobDir := filepath.Join(node.Dir, "blobs")
	entries, err := os.ReadDir(blobDir)
	if err != nil {
		t.Fatalf("readdir %s: %v", blobDir, err)
	}
	for _, ent := range entries {
		if !ent.IsDir() && strings.HasPrefix(ent.Name(), "shard_") {
			if err := os.Remove(filepath.Join(blobDir, ent.Name())); err != nil {
				t.Fatalf("remove local shard %s: %v", ent.Name(), err)
			}
		}
	}
}

// waitForFullReplication waits until every non-mirrored sealed shard on node has
// reached N+K uploaded pieces across remote peers.
func waitForFullReplication(t *testing.T, ctx context.Context, node *swarmtest.PeerNode, neededPerShard int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var totalSealed, fullRep int
		rows, err := node.DB.QueryContext(ctx, `
			SELECT s.id,
			       (SELECT COUNT(*) FROM outbound_pieces op WHERE op.shard_id = s.id AND op.status = 'uploaded')
			FROM shards s
			WHERE s.status = 'sealed' AND s.mirrored = 0
		`)
		if err == nil {
			for rows.Next() {
				var id int64
				var uploaded int
				if err := rows.Scan(&id, &uploaded); err == nil {
					totalSealed++
					if uploaded >= neededPerShard {
						fullRep++
					}
				}
			}
			rows.Close()
		}
		if totalSealed > 0 && fullRep == totalSealed {
			return totalSealed
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for full replication on %s (sealed=%d, full=%d)", node.Name, totalSealed, fullRep)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestBitFlipCorruptedPeersRSRestoreAndQuarantine verifies end-to-end bit-rot resilience:
//  1. Corrupted remote peers (up to K=2 online peers returning bit-flipped pieces):
//     PullPiece rejects corrupted pieces via BLAKE3 and Reed-Solomon restores 100% of files byte-for-byte.
//  2. Silent local disk bit-rot on the primary server:
//     GetItemsForClient detects the local BLAKE3 mismatch, purges the rotted local piece,
//     self-heals from the swarm via RS, and restores 100% of files byte-for-byte.
//  3. Proof-of-Storage ChallengeWorker bit-flip detection:
//     Detects corrupted bytes on a DHT peer, marks corrupted outbound_pieces 'lost' for repair,
//     and quarantines the peer (trust_tier = -1) after MaxCryptoFailsBeforeQuarantine (3) failures.
//  4. Beyond-parity corruption (> K=2 peers corrupted, leaving < N healthy):
//     Restore fails loudly with an error and leaves zero partial/corrupted files on disk.
func TestBitFlipCorruptedPeersRSRestoreAndQuarantine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cfg := &swarmtest.ScenarioConfig{
		Name:           "bitrot-rs-test",
		TrustedPeers:   6,
		UntrustedPeers: 0,
		FilesPerClient: 48,
		FileSizeBytes:  48 * 1024, // 48 x 48 KiB = 2.25 MiB -> ~3-4 sealed shards at 768 KiB/shard
		ProtocolPrefix: "/tbr-bitrot-test/kad/1.0.0",
	}
	cfg.ErasureCoding.DataShardsN = 3
	cfg.ErasureCoding.ParityShardsK = 2
	cfg.ErasureCoding.PieceSizeBytes = 256 * 1024
	cfg.ErasureCoding.ChallengesPerPiece = 8
	cfg.ErasureCoding.KeepLocalCopy = false
	cfg.Adoption.Enabled = false
	cfg.Workers.OutboundIntervalSeconds = 1
	cfg.Workers.ChallengeIntervalSeconds = 3600 // Manual ChallengeWorker triggering for determinism
	cfg.Workers.DiscoveryIntervalSeconds = 3600
	cfg.Workers.RepairIntervalSeconds = 3600
	cfg.ApplyDefaults()

	cluster, err := swarmtest.NewCluster(ctx, cfg, t.TempDir(), io.Discard)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer cluster.Close()

	// Spawn 6 mutually trusted peers (p1 with client, p2..p6 as remote storage peers)
	nodes := make([]*swarmtest.PeerNode, 6)
	for i := 0; i < 6; i++ {
		n, err := cluster.AddPeerNode(ctx, fmt.Sprintf("p%d", i+1), "trusted", i == 0)
		if err != nil {
			t.Fatalf("AddPeerNode p%d: %v", i+1, err)
		}
		nodes[i] = n
	}
	if err := cluster.ConnectMutuallyTrusted(ctx, nodes); err != nil {
		t.Fatalf("ConnectMutuallyTrusted: %v", err)
	}

	p1 := nodes[0]
	if err := cluster.GenerateAndBackupFiles(ctx, p1, cfg.FilesPerClient, cfg.FileSizeBytes); err != nil {
		t.Fatalf("GenerateAndBackupFiles on p1: %v", err)
	}
	// Seal the remaining open tail shard so 100% of p1's 48 files are erasure-coded & distributed
	if _, err := p1.Engine.SealActiveShard(ctx); err != nil {
		t.Fatalf("SealActiveShard on p1: %v", err)
	}
	p1.Engine.Wait()

	sealedCount := waitForFullReplication(t, ctx, p1, cfg.TotalPiecesPerShard(), 45*time.Second)
	if sealedCount < 3 {
		t.Fatalf("expected at least 3 sealed shards on p1, got %d", sealedCount)
	}

	// Ensure p1 has ZERO local shard copies before Subtest 1
	purgeLocalDataShards(t, p1)

	// --- SUBTEST 1: Flip 1 bit in EVERY hosted piece on 2 ONLINE peers (p5, p6 == K parity) ---
	t.Run("CorruptedRemotePeersWithinParityLimitRestoreCleanly", func(t *testing.T) {
		c5 := corruptAllHostedPieces(t, nodes[4], 128)
		c6 := corruptAllHostedPieces(t, nodes[5], 256)
		if c5 < sealedCount || c6 < sealedCount {
			t.Fatalf("expected >= %d hosted pieces on p5/p6, got c5=%d c6=%d", sealedCount, c5, c6)
		}

		// Both p5 and p6 remain ONLINE and actively serve bit-flipped bytes;
		// p1 must reject them via BLAKE3 and RS-reconstruct from p2, p3, p4!
		if err := cluster.VerifyRestoreAllFiles(ctx, p1); err != nil {
			t.Fatalf("expected 100%% RS restore with 2 corrupted online peers, got error: %v", err)
		}
	})

	// --- SUBTEST 2: Silent local disk bit-rot on p1 self-heals from the swarm ---
	t.Run("SilentLocalDiskBitRotSelfHealsFromSwarm", func(t *testing.T) {
		// Find the first blob location on p1's newly reconstructed local shard and flip 1 bit right inside it
		var shardID, pieceIdx, offset int64
		err := p1.DB.QueryRowContext(ctx, `
			SELECT bl.shard_id, bl.piece_index, bl.offset
			FROM blob_locations bl
			JOIN shards s ON bl.shard_id = s.id
			WHERE s.status = 'sealed' AND s.mirrored = 0
			LIMIT 1
		`).Scan(&shardID, &pieceIdx, &offset)
		if err != nil {
			t.Fatalf("query blob_locations: %v", err)
		}
		localPiecePath := filepath.Join(p1.Dir, "blobs", fmt.Sprintf("shard_%d_piece_%d", shardID, pieceIdx))
		flipBitAt(t, localPiecePath, offset+16)

		// p1 must detect the local BLAKE3 mismatch, purge the rotted local piece,
		// reconstruct it cleanly from healthy peers (p2, p3, p4), and restore byte-for-byte!
		if err := cluster.VerifyRestoreAllFiles(ctx, p1); err != nil {
			t.Fatalf("expected automatic self-healing on local disk bit-rot, got error: %v", err)
		}
	})

	// --- SUBTEST 3: ChallengeWorker detects bit-rot, marks pieces 'lost', and quarantines DHT peer ---
	t.Run("ChallengeWorkerDetectsBitRotMarksLostAndQuarantinesPeer", func(t *testing.T) {
		// Look up p5's peer row ID in p1's DB and switch it to a DHT-adopted Tier 2 peer
		var p5ID int64
		err := p1.DB.QueryRowContext(ctx, "SELECT id FROM peers WHERE public_key = ?", nodes[4].Identity.PubKeyHex).Scan(&p5ID)
		if err != nil {
			t.Fatalf("find p5 peer id in p1 DB: %v", err)
		}
		_, err = p1.DB.ExecContext(ctx,
			"UPDATE peers SET is_manual = 0, source = 'dht', trust_tier = 2, challenge_pass_streak = 5, challenge_fail_count = 0 WHERE id = ?",
			p5ID)
		if err != nil {
			t.Fatalf("configure p5 as DHT peer: %v", err)
		}

		// Delete challenges for all other peers so TriggerChallenge deterministically targets p5's pieces
		_, err = p1.DB.ExecContext(ctx, "DELETE FROM piece_challenges WHERE peer_id != ?", p5ID)
		if err != nil {
			t.Fatalf("clear other peer challenges: %v", err)
		}

		// For every remaining challenge on p5, flip 1 bit at its exact challenge offset in p5's hosted piece
		type chInfo struct {
			pieceHash string
			offset    int64
		}
		rows, err := p1.DB.QueryContext(ctx, "SELECT piece_hash, offset FROM piece_challenges WHERE peer_id = ?", p5ID)
		if err != nil {
			t.Fatalf("query p5 challenges: %v", err)
		}
		var challenges []chInfo
		for rows.Next() {
			var c chInfo
			if err := rows.Scan(&c.pieceHash, &c.offset); err == nil {
				challenges = append(challenges, c)
			}
		}
		rows.Close()
		if len(challenges) < server.MaxCryptoFailsBeforeQuarantine {
			t.Fatalf("expected at least %d challenges for p5, got %d", server.MaxCryptoFailsBeforeQuarantine, len(challenges))
		}
		// Flip 1 bit at every sampled challenge offset (use distinct offsets so double-flipping never cancels)
		flipped := make(map[string]bool)
		for _, ch := range challenges {
			key := fmt.Sprintf("%s:%d", ch.pieceHash, ch.offset)
			if flipped[key] {
				continue
			}
			flipped[key] = true
			flipBitAt(t, filepath.Join(nodes[4].Dir, "blobs", "peer_"+ch.pieceHash), ch.offset)
		}

		// Trigger MaxCryptoFailsBeforeQuarantine (3) challenge cycles (each hits a distinct piece on p5)
		for i := 0; i < server.MaxCryptoFailsBeforeQuarantine; i++ {
			p1.Engine.TriggerChallenge(ctx)
		}

		var trustTier, failCount, streak int
		err = p1.DB.QueryRowContext(ctx,
			"SELECT trust_tier, challenge_fail_count, challenge_pass_streak FROM peers WHERE id = ?",
			p5ID).Scan(&trustTier, &failCount, &streak)
		if err != nil {
			t.Fatalf("query p5 trust state: %v", err)
		}
		if trustTier != server.TrustTierQuarantined {
			t.Fatalf("expected p5 to be QUARANTINED (trust_tier=%d), got trust_tier=%d (fails=%d)",
				server.TrustTierQuarantined, trustTier, failCount)
		}
		if failCount < server.MaxCryptoFailsBeforeQuarantine {
			t.Fatalf("expected failCount >= %d, got %d", server.MaxCryptoFailsBeforeQuarantine, failCount)
		}
		if streak != 0 {
			t.Fatalf("expected pass streak reset to 0 after crypto failures, got %d", streak)
		}

		var lostPieces int
		_ = p1.DB.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM outbound_pieces WHERE peer_id = ? AND status = 'lost'", p5ID).Scan(&lostPieces)
		if lostPieces < server.MaxCryptoFailsBeforeQuarantine {
			t.Fatalf("expected at least %d corrupted outbound_pieces marked 'lost', got %d",
				server.MaxCryptoFailsBeforeQuarantine, lostPieces)
		}

		var failResults int
		_ = p1.DB.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM challenge_results WHERE peer_id = ? AND status = 'fail'", p5ID).Scan(&failResults)
		if failResults < server.MaxCryptoFailsBeforeQuarantine {
			t.Fatalf("expected >= %d 'fail' rows in challenge_results, got %d",
				server.MaxCryptoFailsBeforeQuarantine, failResults)
		}
	})

	// --- SUBTEST 4: Corrupt a 3rd peer (> K parity) -> restore MUST fail loudly with 0 corrupt files ---
	t.Run("BeyondParityCorruptionFailsLoudlyWithZeroCorruptOutput", func(t *testing.T) {
		c4 := corruptAllHostedPieces(t, nodes[3], 512)
		if c4 < sealedCount {
			t.Fatalf("expected >= %d hosted pieces on p4, got %d", sealedCount, c4)
		}
		purgeLocalDataShards(t, p1)

		restoreDir := filepath.Join(p1.Dir, "restored_should_fail")
		_ = os.RemoveAll(restoreDir)

		database, err := clientdb.InitClientDB(p1.ClientDBPath)
		if err != nil {
			t.Fatalf("open client DB: %v", err)
		}
		defer database.Close()

		rpcClient, err := client.NewCapnpRPCClient(
			ctx,
			p1.ClientHost,
			p1.ListenAddr,
			p1.Identity.PubKeyHex,
			p1.Identity.PQKeyFingerprint,
			p1.ClientIdentity.PQTLSCert,
			false,
			false,
		)
		if err != nil {
			t.Fatalf("connect client: %v", err)
		}
		defer rpcClient.Close()

		restorer := client.NewRestorer(database, rpcClient, p1.ClientIdentity.MasterKey, restoreDir, false)
		err = restorer.Restore(ctx, p1.SourceDir, 0)
		if err == nil {
			t.Fatal("expected Restore to fail loudly when 3/5 peers (exceeding parity K=2) are corrupted, but got nil")
		}

		// Verify NO corrupted/partial files were left behind in restoreDir
		if entries, readErr := os.ReadDir(restoreDir); readErr == nil && len(entries) > 0 {
			t.Fatalf("expected 0 files left in %s after failed restore, found %d (e.g. %s)",
				restoreDir, len(entries), entries[0].Name())
		}
	})
}

// tamperingRPCClient wraps a real RPCClient and flips 1 bit in every downloaded
// ciphertext payload to simulate an adversarial or silently-corrupting server.
type tamperingRPCClient struct {
	client.RPCClient
}

func (m *tamperingRPCClient) DownloadItems(ctx context.Context, hashes []string) ([]rpc.ItemData, []string, error) {
	items, missing, err := m.RPCClient.DownloadItems(ctx, hashes)
	if err != nil {
		return nil, nil, err
	}
	for i := range items {
		if len(items[i].Data) > 0 {
			corrupted := make([]byte, len(items[i].Data))
			copy(corrupted, items[i].Data)
			corrupted[len(corrupted)/2] ^= 0x01
			items[i].Data = corrupted
		}
	}
	return items, missing, nil
}

// TestTamperedBlobClientAEADRejectsLoudly verifies that even if a server bypasses
// BLAKE3 checks and serves a 1-bit-flipped ciphertext directly to the client,
// XChaCha20-Poly1305 AEAD rejects it loudly and removes any partial output file.
func TestTamperedBlobClientAEADRejectsLoudly(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	m, err := crypto.GenerateMnemonic()
	if err != nil {
		t.Fatalf("GenerateMnemonic: %v", err)
	}
	id, err := crypto.DeriveIdentity(m, true)
	if err != nil {
		t.Fatalf("DeriveIdentity: %v", err)
	}

	srvDB, err := server.InitDB(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("server InitDB: %v", err)
	}
	defer srvDB.Close()

	eng := server.NewEngine(server.EngineConfig{
		DB:           srvDB,
		BlobStoreDir: filepath.Join(dir, "blobs"),
		SpoolDir:     filepath.Join(dir, "spool"),
		QueueDir:     filepath.Join(dir, "queue"),
		DataShards:   1,
		ParityShards: 0,
		ShardSize:    4 * 1024 * 1024,
		KeepLocalCopy: true,
	})
	_, err = srvDB.ExecContext(ctx,
		"INSERT INTO clients (public_key, status, max_storage_size) VALUES (?, 'trusted', 0)",
		id.PubKeyHex)
	if err != nil {
		t.Fatalf("authorize client: %v", err)
	}

	srcDir := filepath.Join(dir, "src")
	if err := os.MkdirAll(srcDir, 0755); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}
	secretFile := filepath.Join(srcDir, "important.txt")
	if err := os.WriteFile(secretFile, bytes.Repeat([]byte("zero-knowledge-integrity-check-"), 256), 0600); err != nil {
		t.Fatalf("write secret file: %v", err)
	}

	cliDB, err := clientdb.InitClientDB(filepath.Join(dir, "backup.db"))
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer cliDB.Close()

	mockRPC := client.NewMockRPCClient(eng)
	runSingleBackup(t, cliDB, mockRPC, id.MasterKey, srcDir)

	restoreDir := filepath.Join(dir, "restored")
	tamperRPC := &tamperingRPCClient{RPCClient: mockRPC}
	restorer := client.NewRestorer(cliDB, tamperRPC, id.MasterKey, restoreDir, false)

	err = restorer.Restore(ctx, srcDir, 0)
	if err == nil {
		t.Fatal("expected XChaCha20-Poly1305 AEAD to reject 1-bit-flipped ciphertext, got nil error")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "decrypt") {
		t.Fatalf("expected decryption error, got: %v", err)
	}

	restoredFile := filepath.Join(restoreDir, "important.txt")
	if _, statErr := os.Stat(restoredFile); !os.IsNotExist(statErr) {
		t.Fatalf("expected corrupted/partial restored file %s to be removed on AEAD failure, statErr=%v", restoredFile, statErr)
	}
}

func runSingleBackup(t *testing.T, database *sql.DB, rpcClient client.RPCClient, key []byte, srcDir string) {
	t.Helper()
	jobChan := make(chan client.FileJob, 16)
	uploadChan := make(chan client.UploadJob, 16)
	archiveChan := make(chan client.FileArchive, 16)
	dbJobChan := make(chan clientdb.DBJob, 64)

	dbDone := clientdb.StartDBWriter(database, dbJobChan)
	resCh := make(chan clientdb.DBResult, 1)
	dbJobChan <- clientdb.DBJob{
		Query:      "INSERT INTO backups (start_time, status) VALUES (CURRENT_TIMESTAMP, 'running')",
		ResultChan: resCh,
	}
	res := <-resCh
	if res.Err != nil {
		t.Fatalf("insert backup: %v", res.Err)
	}

	crawler := client.NewCrawler(database, dbJobChan, []string{srcDir}, jobChan, 2, false)
	cryptoPool := client.NewCryptoPool(key, 2, uploadChan, archiveChan, false, true, nil, 16, 1)
	uploader := client.NewUploader(dbJobChan, uploadChan, rpcClient, 1, 16, false, false, res.ID, nil)
	stateManager := client.NewStateManager(database, dbJobChan, archiveChan, false)

	go stateManager.Start()
	uploader.Start()
	cryptoPool.Start(jobChan)
	crawler.Start(res.ID)

	cryptoPool.Wait()
	close(uploadChan)
	uploader.Wait()
	close(archiveChan)
	stateManager.Wait()

	finCh := make(chan clientdb.DBResult, 1)
	dbJobChan <- clientdb.DBJob{
		Query:      "UPDATE backups SET status = 'completed', end_time = CURRENT_TIMESTAMP WHERE id = ?",
		Args:       []any{res.ID},
		ResultChan: finCh,
	}
	<-finCh
	close(dbJobChan)
	<-dbDone
}
