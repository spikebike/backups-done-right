package server

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"
)

// StartGCWorker periodically scans for wasted shards and performs garbage collection.
func (e *Engine) StartGCWorker(ctx context.Context) {
	if e.GCIntervalMinutes <= 0 {
		return
	}

	ticker := time.NewTicker(time.Duration(e.GCIntervalMinutes) * time.Minute)
	defer ticker.Stop()

	// Run once at startup
	go e.runGCLoop(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.runGCLoop(ctx)
		}
	}
}

// TriggerGC manually triggers a garbage collection cycle.
func (e *Engine) TriggerGC(ctx context.Context) {
	e.runGCLoop(ctx)
}

// TriggerEncodeShard manually triggers erasure coding for a specific shard.
func (e *Engine) TriggerEncodeShard(shardID int64) {
	e.wg.Add(1)
	e.encodeShard(shardID)
}

type gcCandidate struct {
	shardID   int64
	totalSize int64
	liveBytes int64
	mirrored  bool
}

func (e *Engine) runGCLoop(ctx context.Context) {
	if !e.gcMu.TryLock() {
		return // Another GC sweep is already in progress
	}
	defer e.gcMu.Unlock()

	if e.Verbose {
		log.Println("GCWorker: Starting sweep...")
	}

	// 0. Optional inactivity cleanup: soft-delete blobs of clients not seen for PurgeClientDays.
	if e.PurgeClientDays > 0 {
		e.purgeInactiveClients(ctx)
	}

	// Find sealed shards whose wasted fraction ((size - live_bytes) / size) meets
	// or exceeds WasteThreshold (default 0.25 => < 75% live).
	// A blob is considered live if ref_count > 0 OR its soft-deletion grace window
	// (keep_metadata_minutes for special=1, keep_deleted_minutes for special=0) has not elapsed.
	query := `
		SELECT
			s.id,
			s.size,
			s.mirrored,
			COALESCE(SUM(CASE
				WHEN b.ref_count > 0
				  OR (b.special = 1 AND b.deleted_at >= datetime('now', '-' || ? || ' minutes'))
				  OR (b.special = 0 AND b.deleted_at >= datetime('now', '-' || ? || ' minutes'))
				THEN l.length ELSE 0 END), 0) AS live_bytes
		FROM shards s
		LEFT JOIN blob_locations l ON l.shard_id = s.id
		LEFT JOIN blobs b ON l.blob_hash = b.hash
		WHERE s.status = 'sealed' AND s.size > 0
		GROUP BY s.id
		HAVING (CAST(MAX(0, s.size - live_bytes) AS FLOAT) / s.size) >= ?
		ORDER BY (CAST(MAX(0, s.size - live_bytes) AS FLOAT) / s.size) DESC
	`

	rows, err := e.DB.QueryContext(ctx, query, e.KeepMetadataMinutes, e.KeepDeletedMinutes, e.WasteThreshold)
	if err != nil {
		log.Printf("GCWorker: failed to query wasted shards: %v", err)
		return
	}

	var emptyShards []int64
	var repackShards []gcCandidate
	for rows.Next() {
		var c gcCandidate
		if err := rows.Scan(&c.shardID, &c.totalSize, &c.mirrored, &c.liveBytes); err == nil {
			if c.liveBytes == 0 {
				emptyShards = append(emptyShards, c.shardID)
			} else if !c.mirrored {
				repackShards = append(repackShards, c)
			}
		}
	}
	rows.Close()

	// 1. Fast path: delete 100%-garbage shards immediately (zero downloads, zero repacking).
	processed := 0
	for _, shardID := range emptyShards {
		if ctx.Err() != nil {
			return
		}
		if err := e.deleteIfNoLiveBlobs(ctx, shardID); err != nil {
			log.Printf("GCWorker: failed to delete empty shard %d: %v", shardID, err)
		} else {
			processed++
		}
	}

	// 2. Two-stage streaming pipeline for shards with live blobs needing repack:
	//    Stage 1 (Prefetch/Reconstruct): ensures the next shard is available locally
	//    (instant when KeepLocalCopy=true; parallel N-of-N+K peer pull with standby
	//    parity failover and peer reputation penalties when KeepLocalCopy=false).
	//    Stage 2 (Stream Repack): streams each live blob one-by-one into the active
	//    open shard (verifying BLAKE3 and atomically swapping blob_locations so new
	//    full shards seal, RS-encode, and push to peers concurrently), then releases
	//    the old shard on peers and removes old local pieces.
	if len(repackShards) > 0 {
		type readyShard struct {
			shardID int64
			err     error
		}
		// Buffer size 1 prefetches at most 1 reconstructed shard ahead, overlapping
		// peer downloads with repacking/RS-encoding while bounding temp disk usage.
		readyCh := make(chan readyShard, 1)

		go func() {
			defer close(readyCh)
			for _, cand := range repackShards {
				if ctx.Err() != nil {
					return
				}
				err := e.EnsureShardLocalForGC(ctx, cand.shardID)
				select {
				case readyCh <- readyShard{shardID: cand.shardID, err: err}:
				case <-ctx.Done():
					return
				}
			}
		}()

		for item := range readyCh {
			if ctx.Err() != nil {
				return
			}
			if item.err != nil {
				log.Printf("GCWorker: failed to reconstruct shard %d for repack: %v", item.shardID, item.err)
				continue
			}
			if err := e.repackLocalShard(ctx, item.shardID); err != nil {
				log.Printf("GCWorker: failed to repack shard %d: %v", item.shardID, err)
			} else {
				processed++
			}
		}
	}

	if e.Verbose {
		log.Printf("GCWorker: Sweep complete. Processed %d shard(s).", processed)
	}
}

// purgeInactiveClients soft-deletes blobs belonging to non-admin, non-peer clients
// whose last_seen timestamp is older than PurgeClientDays (disabled when <= 0).
func (e *Engine) purgeInactiveClients(ctx context.Context) {
	rows, err := e.DB.QueryContext(ctx, `
		SELECT c.id, c.public_key
		FROM clients c
		LEFT JOIN peers p ON p.public_key = c.public_key
		WHERE p.id IS NULL
		  AND c.public_key != ?
		  AND c.last_seen < datetime('now', '-' || ? || ' days')
		  AND EXISTS (SELECT 1 FROM blob_owners o WHERE o.client_id = c.id AND o.deleted_at IS NULL)
	`, e.AdminPublicKey, e.PurgeClientDays)
	if err != nil {
		log.Printf("GCWorker: failed to query inactive clients: %v", err)
		return
	}
	type staleClient struct {
		id  uint64
		pub string
	}
	var stale []staleClient
	for rows.Next() {
		var sc staleClient
		if err := rows.Scan(&sc.id, &sc.pub); err == nil {
			stale = append(stale, sc)
		}
	}
	rows.Close()

	for _, sc := range stale {
		purged, err := e.purgeClientByID(ctx, sc.id)
		if err != nil {
			log.Printf("GCWorker: failed to auto-purge inactive client #%d: %v", sc.id, err)
			continue
		}
		shortPub := sc.pub
		if len(shortPub) > 16 {
			shortPub = shortPub[:16]
		}
		log.Printf("GCWorker: Auto-purged inactive client #%d (%s..., inactive > %d days): soft-deleted %d blob(s).",
			sc.id, shortPub, e.PurgeClientDays, purged)
	}
}

func (e *Engine) countLiveBlobsInShard(ctx context.Context, shardID int64) (int, error) {
	var totalLive int
	err := e.DB.QueryRowContext(ctx, `
		SELECT COUNT(DISTINCT l.blob_hash)
		FROM blob_locations l
		JOIN blobs b ON l.blob_hash = b.hash
		WHERE l.shard_id = ? AND (
			b.ref_count > 0 OR
			(b.special = 1 AND b.deleted_at >= datetime('now', '-' || ? || ' minutes')) OR
			(b.special = 0 AND b.deleted_at >= datetime('now', '-' || ? || ' minutes'))
		)
	`, shardID, e.KeepMetadataMinutes, e.KeepDeletedMinutes).Scan(&totalLive)
	return totalLive, err
}

func (e *Engine) deleteIfNoLiveBlobs(ctx context.Context, shardID int64) error {
	live, err := e.countLiveBlobsInShard(ctx, shardID)
	if err != nil {
		return err
	}
	if live > 0 {
		return nil // A blob was revived (e.g. undelete or re-upload) before we deleted it
	}
	if e.Verbose {
		log.Printf("GCWorker: Shard %d is 100%% garbage. Deleting.", shardID)
	}
	return e.deleteWastedShard(ctx, shardID)
}

// repackLocalShard streams every live blob out of shardID (which must already be
// available locally via EnsureShardLocal), verifies its BLAKE3 digest, writes it
// into the active open shard via RepackBlob, and deletes shardID ONLY once zero
// live blobs remain pointing at it.
func (e *Engine) repackLocalShard(ctx context.Context, shardID int64) error {
	rows, err := e.DB.QueryContext(ctx, `
		SELECT l.blob_hash
		FROM blob_locations l
		JOIN blobs b ON l.blob_hash = b.hash
		WHERE l.shard_id = ? AND (
			b.ref_count > 0 OR
			(b.special = 1 AND b.deleted_at >= datetime('now', '-' || ? || ' minutes')) OR
			(b.special = 0 AND b.deleted_at >= datetime('now', '-' || ? || ' minutes'))
		)
		GROUP BY l.blob_hash
		ORDER BY MIN(l.piece_index), MIN(l.offset)
	`, shardID, e.KeepMetadataMinutes, e.KeepDeletedMinutes)
	if err != nil {
		return err
	}
	var liveHashes []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err == nil {
			liveHashes = append(liveHashes, h)
		}
	}
	rows.Close()

	if len(liveHashes) == 0 {
		return e.deleteIfNoLiveBlobs(ctx, shardID)
	}

	if e.Verbose {
		log.Printf("GCWorker: Streaming repack of shard %d (%d live blobs).", shardID, len(liveHashes))
	}

	repackFailures := 0
	for _, hash := range liveHashes {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		blobData, err := e.readBlobFromShardFile(ctx, shardID, hash)
		if err != nil {
			log.Printf("GCWorker: failed to read live blob %s from shard %d: %v (preserving shard)", hash, shardID, err)
			repackFailures++
			continue
		}
		if err := e.RepackBlob(ctx, shardID, hash, blobData); err != nil {
			log.Printf("GCWorker: failed to repack live blob %s from shard %d: %v (preserving shard)", hash, shardID, err)
			repackFailures++
			continue
		}
	}

	// Safety invariant: NEVER delete the old shard if ANY live blob failed to
	// repack or if a live reference still points at shardID!
	if repackFailures > 0 {
		return fmt.Errorf("repack of shard %d had %d failed blob(s); preserving old shard to prevent data loss", shardID, repackFailures)
	}

	remainingLive, err := e.countLiveBlobsInShard(ctx, shardID)
	if err != nil {
		return err
	}
	if remainingLive > 0 {
		return fmt.Errorf("shard %d still has %d live blob(s) after repack; preserving old shard", shardID, remainingLive)
	}

	return e.deleteWastedShard(ctx, shardID)
}

func (e *Engine) readBlobFromShardFile(ctx context.Context, shardID int64, hash string) ([]byte, error) {
	rows, err := e.DB.QueryContext(ctx, "SELECT piece_index, offset, length FROM blob_locations WHERE shard_id = ? AND blob_hash = ? ORDER BY sequence ASC", shardID, hash)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var data []byte
	for rows.Next() {
		var pieceIndex, offset, length int64
		if err := rows.Scan(&pieceIndex, &offset, &length); err != nil {
			return nil, err
		}

		piecePath := fmt.Sprintf("shard_%d_piece_%d", shardID, pieceIndex)
		f, err := e.BlobStore.GetRange(ctx, piecePath, offset, length)
		if err != nil {
			return nil, fmt.Errorf("failed to open piece %d: %w", pieceIndex, err)
		}

		buf, err := io.ReadAll(f)
		f.Close()
		if err != nil {
			return nil, err
		}
		data = append(data, buf...)
	}
	return data, nil
}

func (e *Engine) deleteWastedShard(ctx context.Context, shardID int64) error {
	// 1. Notify all peers holding pieces of shardID to release them and collect
	//    piece counts per peer so outbound_storage_size is decremented accurately.
	type peerPiece struct {
		peerID    int64
		pieceHash string
	}
	var toRelease []peerPiece
	peerPieceCounts := make(map[int64]int64)

	rows, err := e.DB.QueryContext(ctx, `
		SELECT op.peer_id,
		       COALESCE(NULLIF(op.piece_hash, ''), (SELECT pc.piece_hash FROM piece_challenges pc
		                 WHERE pc.shard_id = op.shard_id AND pc.piece_index = op.piece_index AND pc.peer_id = op.peer_id
		                 LIMIT 1), '') AS piece_hash
		FROM outbound_pieces op
		WHERE op.shard_id = ?
	`, shardID)
	if err == nil {
		for rows.Next() {
			var pp peerPiece
			if err := rows.Scan(&pp.peerID, &pp.pieceHash); err == nil {
				peerPieceCounts[pp.peerID]++
				if pp.pieceHash != "" {
					toRelease = append(toRelease, pp)
				}
			}
		}
		rows.Close()
	}

	for _, pp := range toRelease {
		hashBytes, decErr := hex.DecodeString(pp.pieceHash)
		if decErr != nil || len(hashBytes) == 0 {
			continue
		}
		if e.Host != nil {
			releaseCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			client, dialErr := e.GetOrDialPeer(releaseCtx, pp.peerID)
			if dialErr == nil {
				_ = client.ReleasePiece(releaseCtx, hashBytes)
				_ = client.Close()
			}
			cancel()
		} else if peerStub := e.GetActivePeer(pp.peerID); peerStub.IsValid() {
			wrapper := &CapnpPeerClient{clientStub: peerStub}
			_ = wrapper.ReleasePiece(ctx, hashBytes)
		}
	}

	// 2. Atomically delete shard metadata, update peer outbound quotas, and purge
	//    expired blobs / soft-deleted ownership rows no longer referenced by any shard.
	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	pieceSize := e.PieceSize()
	for peerID, cnt := range peerPieceCounts {
		_, _ = tx.ExecContext(ctx, "UPDATE peers SET outbound_storage_size = MAX(0, outbound_storage_size - ?) WHERE id = ?", cnt*pieceSize, peerID)
	}
	_, _ = tx.ExecContext(ctx, "DELETE FROM outbound_pieces WHERE shard_id = ?", shardID)
	_, _ = tx.ExecContext(ctx, "DELETE FROM piece_challenges WHERE shard_id = ?", shardID)
	_, _ = tx.ExecContext(ctx, "DELETE FROM blob_locations WHERE shard_id = ?", shardID)
	_, _ = tx.ExecContext(ctx, "DELETE FROM shards WHERE id = ?", shardID)
	_, _ = tx.ExecContext(ctx, `
		DELETE FROM blob_owners
		WHERE deleted_at IS NOT NULL
		  AND NOT EXISTS (SELECT 1 FROM blob_locations bl WHERE bl.blob_hash = blob_owners.blob_hash)
	`)
	_, _ = tx.ExecContext(ctx, `
		DELETE FROM blobs
		WHERE ref_count = 0
		  AND deleted_at IS NOT NULL
		  AND NOT EXISTS (SELECT 1 FROM blob_locations bl WHERE bl.blob_hash = blobs.hash)
	`)

	if err := tx.Commit(); err != nil {
		return err
	}

	// 3. Delete local BlobStore pieces and any leftover QueueDir pieces.
	for i := 0; i < e.DataShards; i++ {
		piecePath := fmt.Sprintf("shard_%d_piece_%d", shardID, i)
		_ = e.BlobStore.Delete(ctx, piecePath)
	}
	if e.QueueDir != "" {
		for i := 0; i < e.DataShards+e.ParityShards; i++ {
			_ = os.Remove(filepath.Join(e.QueueDir, fmt.Sprintf("shard_%d_piece_%d", shardID, i)))
		}
	}

	return nil
}
