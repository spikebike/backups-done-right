package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// StartChallengeWorker periodically validates that peers are genuinely storing
// the data they accepted, using a cryptographically jittered interval (30s–90s)
// so remote nodes cannot predict challenge timing.
func (e *Engine) StartChallengeWorker(ctx context.Context) {
	baseInterval := e.ChallengeInterval
	if baseInterval <= 0 {
		baseInterval = time.Minute
	}
	timer := time.NewTimer(JitteredDuration(baseInterval))
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			e.runChallengeCycle(ctx)
			timer.Reset(JitteredDuration(baseInterval))
		}
	}
}

// TriggerChallenge manually triggers a Proof-of-Storage challenge cycle.
func (e *Engine) TriggerChallenge(ctx context.Context) {
	e.runChallengeCycle(ctx)
}

// pendingChallenge holds one challenge to issue, collected before the cursor closes.
type pendingChallenge struct {
	challengeID   int64
	shardID       int64
	pieceIndex    int
	peerID        int64
	offset        int64
	expectedData  []byte
	hashHex       string
	peerAddr      string
	peerPubKeyHex string
}

func (e *Engine) runChallengeCycle(ctx context.Context) {
	if e.Verbose {
		log.Println("ChallengeWorker: Starting Proof of Storage challenge cycle...")
	}

	// 1. Replenish the pool if we have local copies of shards
	e.replenishPool(ctx)

	// 2. Pick ONE random challenge from the pool of uploaded pieces, skipping any
	// peer still within its post-pass ChallengeCooldown window (default 10m; 0 = disabled).
	// On half of cycles, prioritize DHT-adopted peers still climbing the
	// graduated trust ramp so newcomers are verified aggressively while
	// probationary (falling back to all peers if none are ramping).
	baseQuery := `
		SELECT pc.id, pc.shard_id, pc.piece_index, pc.peer_id, pc.offset, pc.expected_data, pc.piece_hash,
		       p.ip_address, p.public_key
		FROM piece_challenges pc
		JOIN outbound_pieces op ON pc.shard_id = op.shard_id AND pc.piece_index = op.piece_index AND pc.peer_id = op.peer_id
		JOIN peers p ON pc.peer_id = p.id
		WHERE op.status = 'uploaded'
		  AND p.status != 'blocked'
	`
	var baseArgs []any
	if e.ChallengeCooldown > 0 {
		cutoff := formatSQLiteTime(time.Now().UTC().Add(-e.ChallengeCooldown))
		baseQuery += " AND (p.last_challenge_pass_at IS NULL OR p.last_challenge_pass_at <= ?)"
		baseArgs = append(baseArgs, cutoff)
	}

	var ch pendingChallenge
	var err error = sql.ErrNoRows
	if cryptoRandIntn(2) == 0 {
		probQuery := baseQuery + `
		  AND p.source = 'dht' AND p.is_manual = 0 AND p.trust_tier >= 0 AND p.trust_tier < ?
		ORDER BY RANDOM()
		LIMIT 1
		`
		probArgs := append(append([]any{}, baseArgs...), TrustTierMax)
		err = e.DB.QueryRowContext(ctx, probQuery, probArgs...).Scan(
			&ch.challengeID, &ch.shardID, &ch.pieceIndex, &ch.peerID,
			&ch.offset, &ch.expectedData, &ch.hashHex, &ch.peerAddr, &ch.peerPubKeyHex)
	}
	if err == sql.ErrNoRows {
		err = e.DB.QueryRowContext(ctx, baseQuery+" ORDER BY RANDOM() LIMIT 1", baseArgs...).Scan(
			&ch.challengeID, &ch.shardID, &ch.pieceIndex, &ch.peerID,
			&ch.offset, &ch.expectedData, &ch.hashHex, &ch.peerAddr, &ch.peerPubKeyHex)
	}

	if err == sql.ErrNoRows {
		if e.Verbose {
			log.Println("ChallengeWorker: No pending challenges in the pool.")
		}
		return
	} else if err != nil {
		log.Printf("ChallengeWorker: failed to query challenge: %v", err)
		return
	}

	hashBytes, _ := hex.DecodeString(ch.hashHex)

	client, err := e.GetOrDialPeer(ctx, ch.peerID)
	if err != nil {
		log.Printf("ChallengeWorker: failed to connect to peer %d at %s: %v", ch.peerID, ch.peerAddr, err)
		e.RecordChallengeResult(ctx, ch.peerID, ch.shardID, ch.pieceIndex, "unavailable")
		return
	}
	defer client.Close()

	challengeStart := time.Now()
	receivedData, err := client.ChallengePiece(ctx, hashBytes, uint64(ch.offset))
	challengeRTT := time.Since(challengeStart)

	status := "fail"
	if err != nil {
		log.Printf("ChallengeWorker: ChallengePiece RPC to peer %d failed: %v", ch.peerID, err)
		if isRemotePieceMissingErr(err) {
			// The remote peer is online but no longer has this piece (e.g. after a
			// hardware failure + bare-metal DB recovery onto an empty disk). Mark
			// the piece 'lost' so RepairWorker + OutboundWorker automatically
			// re-replicate it back onto the peer (or another healthy peer).
			_, _ = e.DB.ExecContext(ctx,
				"UPDATE outbound_pieces SET status = 'lost' WHERE shard_id = ? AND piece_index = ? AND peer_id = ? AND status = 'uploaded'",
				ch.shardID, ch.pieceIndex, ch.peerID)
			_, _ = e.DB.ExecContext(ctx,
				"DELETE FROM piece_challenges WHERE shard_id = ? AND piece_index = ? AND peer_id = ?",
				ch.shardID, ch.pieceIndex, ch.peerID)
			_, _ = e.DB.ExecContext(ctx,
				"UPDATE peers SET outbound_storage_size = MAX(0, outbound_storage_size - ?) WHERE id = ?",
				e.PieceSize(), ch.peerID)
			// Audit all remaining pieces we think this peer holds in a single RTT
			// so a hardware-wiped peer gets every lost piece repaired promptly.
			go e.AuditPeerPieces(context.Background(), ch.peerID)
		}
		status = "unavailable"
	} else if bytes.Equal(receivedData, ch.expectedData) {
		status = "pass"
		e.RecordPeerRTT(ctx, ch.peerID, challengeRTT)
	} else {
		// Cryptographic mismatch: remote peer returned corrupted bytes for this piece.
		// Mark the piece 'lost' so RepairWorker automatically re-replicates it to a healthy peer.
		log.Printf("ChallengeWorker: CORRUPTION DETECTED on peer %d shard %d piece %d (offset %d); marking piece lost for repair",
			ch.peerID, ch.shardID, ch.pieceIndex, ch.offset)
		_, _ = e.DB.ExecContext(ctx,
			"UPDATE outbound_pieces SET status = 'lost' WHERE shard_id = ? AND piece_index = ? AND peer_id = ? AND status = 'uploaded'",
			ch.shardID, ch.pieceIndex, ch.peerID)
		_, _ = e.DB.ExecContext(ctx,
			"DELETE FROM piece_challenges WHERE shard_id = ? AND piece_index = ? AND peer_id = ?",
			ch.shardID, ch.pieceIndex, ch.peerID)
		_, _ = e.DB.ExecContext(ctx,
			"UPDATE peers SET outbound_storage_size = MAX(0, outbound_storage_size - ?) WHERE id = ?",
			e.PieceSize(), ch.peerID)
	}

	e.RecordChallengeResult(ctx, ch.peerID, ch.shardID, ch.pieceIndex, status)
	// Consume this challenge so it can't be replayed.
	e.DB.ExecContext(ctx, "DELETE FROM piece_challenges WHERE id = ?", ch.challengeID)

	if e.Verbose {
		log.Printf("ChallengeWorker: Peer %d Piece %d result: %s", ch.peerID, ch.pieceIndex, status)
	}
}

func (e *Engine) replenishPool(ctx context.Context) {
	// Find pieces that have fewer than 3 challenges remaining
	query := `
		SELECT op.shard_id, op.piece_index, op.peer_id, COALESCE(s.hash, '') as parent_hash, COALESCE(s.sequence, 0) as sequence, p.public_key
		FROM outbound_pieces op
		JOIN shards s ON op.shard_id = s.id
		JOIN peers p ON op.peer_id = p.id
		LEFT JOIN piece_challenges pc ON op.shard_id = pc.shard_id AND op.piece_index = pc.piece_index AND op.peer_id = pc.peer_id
		WHERE op.status = 'uploaded'
		GROUP BY op.shard_id, op.piece_index, op.peer_id
		HAVING COUNT(pc.id) < 3
	`
	rows, err := e.DB.QueryContext(ctx, query)
	if err != nil {
		return
	}
	defer rows.Close()

	type pieceToRefill struct {
		shardID    int64
		pieceIndex int
		peerID     int64
		parentHash string
		sequence   uint64
		peerPubKey string
	}
	var targets []pieceToRefill
	for rows.Next() {
		var t pieceToRefill
		if err := rows.Scan(&t.shardID, &t.pieceIndex, &t.peerID, &t.parentHash, &t.sequence, &t.peerPubKey); err == nil {
			targets = append(targets, t)
		}
	}
	rows.Close()

	for _, t := range targets {
		isMirrored := e.IsShardMirrored(ctx, t.shardID)

		// Can we regenerate? Only if we have the piece locally.
		var pieceData []byte
		if isMirrored {
			// For mirrored shards, try BlobStore first, then QueueDir
			blobKey := fmt.Sprintf("shard_%d_piece_0", t.shardID)
			rc, err := e.BlobStore.Get(ctx, blobKey)
			if err == nil {
				data, rerr := io.ReadAll(rc)
				rc.Close()
				if rerr == nil {
					pieceData = padToTargetPieceSize(data, e.ShardSize/int64(e.DataShards))
				}
			}
			if pieceData == nil {
				queuePath := filepath.Join(e.QueueDir, fmt.Sprintf("shard_%d_piece_%d", t.shardID, t.pieceIndex))
				data, err := os.ReadFile(queuePath)
				if err != nil {
					continue // Cannot replenish without data
				}
				pieceData = padToTargetPieceSize(data, e.ShardSize/int64(e.DataShards))
			}
		} else {
			// For standard shards, we can only replenish if the specific piece is still on disk
			queuePath := filepath.Join(e.QueueDir, fmt.Sprintf("shard_%d_piece_%d", t.shardID, t.pieceIndex))
			data, err := os.ReadFile(queuePath)
			if err != nil {
				continue // Cannot replenish without the encoded piece data
			}
			pieceData = data
		}

		if len(pieceData) < 32 {
			continue
		}

		// Apply the peer's XChaCha20 stream cipher so regenerated hashes and
		// challenge fingerprints match the ciphertext stored on that peer.
		if e.peerEncryptionEnabled() {
			if err := XORPeerPieceBytes(pieceData, e.MasterKey, t.peerPubKey, t.parentHash, t.sequence, t.pieceIndex); err != nil {
				continue
			}
		}

		// 1. Get the existing hash from the database to ensure consistency with what the peer tracks.
		hashHex := e.GetPieceHash(ctx, t.shardID, t.pieceIndex, t.peerID)
		if hashHex == "" {
			hashHex = hex.EncodeToString(e.Hash(pieceData))
		}

		// 2. Generate new challenges (cryptographically random offsets)
		maxOffset := len(pieceData) - 32
		for i := 0; i < e.ChallengesPerPiece; i++ {
			offset := cryptoRandIntn(maxOffset)
			expectedData := pieceData[offset : offset+32]
			e.InsertPieceChallenge(ctx, t.shardID, t.pieceIndex, t.peerID, hashHex, offset, expectedData)
		}

		if e.Verbose {
			log.Printf("ChallengeWorker: Replenished %d challenges for Peer %d Piece %d", e.ChallengesPerPiece, t.peerID, t.pieceIndex)
		}
	}
}

// isRemotePieceMissingErr reports whether a ChallengePiece RPC error indicates
// that the remote peer is reachable and explicitly does not have the piece on disk.
func isRemotePieceMissingErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not actively tracked") ||
		strings.Contains(msg, "no such file") ||
		strings.Contains(msg, "failed to stat shard file") ||
		strings.Contains(msg, "not found") ||
		strings.Contains(msg, "does not exist") ||
		strings.Contains(msg, "nosuchkey")
}

// padToTargetPieceSize pads data with zeros to reach targetSize if it's smaller.
func padToTargetPieceSize(data []byte, targetSize int64) []byte {
	if int64(len(data)) < targetSize {
		padded := make([]byte, targetSize)
		copy(padded, data)
		return padded
	}
	return data
}
