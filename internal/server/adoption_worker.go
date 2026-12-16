package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"time"

	"p2p-backup/internal/crypto"
)

// StartAdoptionWorker periodically checks for peers whose next randomized
// adoption checkpoint is due, issuing intermediate Proof-of-Storage challenges
// and a final full-retrieval check before promoting peers to probationary trust.
func (e *Engine) StartAdoptionWorker(ctx context.Context) {
	if e.Verbose {
		log.Println("AdoptionWorker: Starting...")
	}

	pollInterval := e.AdoptionPollInterval
	if pollInterval <= 0 {
		pollInterval = time.Minute
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if e.AdoptionEnabled {
				e.runAdoptionCycle(ctx)
			}
		}
	}
}

func (e *Engine) runAdoptionCycle(ctx context.Context) {
	// Find peers in 'testing' status whose randomized next-check deadline has
	// elapsed (with legacy fallback to adoption_start_at + AdoptionPeriodMinutes).
	query := `
		SELECT id, public_key, adoption_stage, adoption_total_stages
		FROM peers
		WHERE adoption_status = 'testing'
		  AND (
			(adoption_next_check_at IS NOT NULL AND adoption_next_check_at <= CURRENT_TIMESTAMP)
			OR (adoption_next_check_at IS NULL AND adoption_start_at IS NOT NULL AND datetime(adoption_start_at, '+' || ? || ' minutes') <= CURRENT_TIMESTAMP)
		  )
	`
	rows, err := e.DB.QueryContext(ctx, query, e.AdoptionPeriodMinutes)
	if err != nil {
		log.Printf("AdoptionWorker: failed to query testing peers: %v", err)
		return
	}
	defer rows.Close()

	type targetPeer struct {
		id          int64
		pubKeyHex   string
		stage       int
		totalStages int
	}
	var targets []targetPeer
	for rows.Next() {
		var t targetPeer
		if err := rows.Scan(&t.id, &t.pubKeyHex, &t.stage, &t.totalStages); err == nil {
			if t.totalStages <= 0 {
				t.totalStages = DefaultAdoptionStages
			}
			targets = append(targets, t)
		}
	}
	rows.Close()

	for _, t := range targets {
		isFinalStage := t.stage >= t.totalStages-1

		if !isFinalStage {
			passed, hasChallenge, err := e.verifyAdoptionChallengeStage(ctx, t.id)
			if err != nil || !passed {
				log.Printf("AdoptionWorker: Peer %d FAILED adoption stage %d/%d: %v", t.id, t.stage+1, t.totalStages, err)
				_, _ = e.DB.ExecContext(ctx,
					"UPDATE peers SET adoption_status = 'failed', status = 'discovered', adoption_next_check_at = NULL WHERE id = ?",
					t.id)
				e.cleanupAdoptionPieces(ctx, t.id)
				continue
			}

			if hasChallenge {
				nextStage := t.stage + 1
				nextDelay := NextAdoptionCheckDelayDuration(e.EffectiveAdoptionPeriod(), nextStage, t.totalStages)
				nextCheckAt := formatSQLiteTime(time.Now().UTC().Add(nextDelay))
				_, _ = e.DB.ExecContext(ctx,
					"UPDATE peers SET adoption_stage = ?, adoption_next_check_at = ? WHERE id = ?",
					nextStage, nextCheckAt, t.id)
				if e.Verbose {
					log.Printf("AdoptionWorker: Peer %d PASSED surprise challenge stage %d/%d; next check in %s",
						t.id, t.stage+1, t.totalStages, nextDelay.Round(time.Second))
				}
				continue
			}
			// Legacy row with no pre-sampled adoption challenges: fall through to final full verification.
		}

		if err := e.verifyAdoption(ctx, t.id); err != nil {
			log.Printf("AdoptionWorker: Peer %d FAILED final adoption retrieval: %v", t.id, err)
			_, _ = e.DB.ExecContext(ctx,
				"UPDATE peers SET adoption_status = 'failed', status = 'discovered', adoption_next_check_at = NULL WHERE id = ?",
				t.id)
			e.cleanupAdoptionPieces(ctx, t.id)
		} else {
			if e.Verbose {
				log.Printf("AdoptionWorker: Peer %d PASSED all %d adoption stages and is now TRUSTED (starting at trust_tier=0 probationary quota)", t.id, t.totalStages)
			}
			_, _ = e.DB.ExecContext(ctx, `
				UPDATE peers
				SET adoption_status = 'completed',
				    status = 'trusted',
				    trust_tier = 0,
				    trusted_since = CURRENT_TIMESTAMP,
				    challenge_pass_streak = 0,
				    adoption_stage = ?,
				    adoption_next_check_at = NULL
				WHERE id = ?
			`, t.totalStages, t.id)
			e.PeersAdopted.Add(1)
			_, _ = e.EnsureInitialContract(ctx, t.id)
			e.cleanupAdoptionPieces(ctx, t.id)
		}
	}
}

// verifyAdoptionChallengeStage runs one unpredictable intermediate 32-byte
// Proof-of-Storage check against a peer's adoption test piece.
// Returns (passed, hasChallenge, err). If no unused adoption_challenges exist
// (e.g. legacy DB), returns (true, false, nil) so the caller falls through to
// full retrieval verification.
func (e *Engine) verifyAdoptionChallengeStage(ctx context.Context, peerID int64) (bool, bool, error) {
	var challengeID int64
	var pieceHash string
	var offset int64
	var expectedData []byte

	err := e.DB.QueryRowContext(ctx, `
		SELECT id, piece_hash, offset, expected_data
		FROM adoption_challenges
		WHERE peer_id = ? AND used = 0
		ORDER BY RANDOM()
		LIMIT 1
	`, peerID).Scan(&challengeID, &pieceHash, &offset, &expectedData)
	if err == sql.ErrNoRows {
		return true, false, nil
	}
	if err != nil {
		return false, true, err
	}

	client, err := e.GetOrDialPeer(ctx, peerID)
	if err != nil {
		return false, true, fmt.Errorf("failed to dial peer %d for intermediate challenge: %w", peerID, err)
	}
	defer client.Close()

	hashBytes, err := hex.DecodeString(pieceHash)
	if err != nil {
		return false, true, fmt.Errorf("invalid piece hash %q: %w", pieceHash, err)
	}

	challengeStart := time.Now()
	received, err := client.ChallengePiece(ctx, hashBytes, uint64(offset))
	challengeRTT := time.Since(challengeStart)
	if err != nil {
		return false, true, fmt.Errorf("ChallengePiece RPC failed: %w", err)
	}

	// Consume the challenge so it cannot be replayed.
	_, _ = e.DB.ExecContext(ctx, "UPDATE adoption_challenges SET used = 1 WHERE id = ?", challengeID)

	if !bytes.Equal(received, expectedData) {
		return false, true, fmt.Errorf("proof-of-storage mismatch at offset %d for test piece %s", offset, pieceHash[:min(12, len(pieceHash))])
	}
	e.RecordPeerRTT(ctx, peerID, challengeRTT)
	return true, true, nil
}

func (e *Engine) cleanupAdoptionPieces(ctx context.Context, peerID int64) {
	_, _ = e.DB.ExecContext(ctx, "DELETE FROM adoption_challenges WHERE peer_id = ?", peerID)

	rows, err := e.DB.QueryContext(ctx, "SELECT hash, size FROM adoption_tests WHERE peer_id = ?", peerID)
	if err != nil {
		return
	}

	type pieceInfo struct {
		hash string
		size int64
	}
	var pieces []pieceInfo
	var totalSize int64

	for rows.Next() {
		var p pieceInfo
		if err := rows.Scan(&p.hash, &p.size); err == nil {
			pieces = append(pieces, p)
			totalSize += p.size
		}
	}
	rows.Close()

	if len(pieces) > 0 {
		peerStub := e.GetActivePeer(peerID)
		if peerStub.IsValid() {
			wrapper := &CapnpPeerClient{clientStub: peerStub}
			for _, p := range pieces {
				hashBytes, _ := hex.DecodeString(p.hash)
				_ = wrapper.ReleasePiece(ctx, hashBytes)
			}
		} else {
			// Try to dial and release
			client, err := e.GetOrDialPeer(ctx, peerID)
			if err == nil {
				for _, p := range pieces {
					hashBytes, _ := hex.DecodeString(p.hash)
					_ = client.ReleasePiece(ctx, hashBytes)
				}
				client.Close()
			}
		}

		// Clean up adoption_tests for test pieces
		_, _ = e.DB.ExecContext(ctx, "DELETE FROM adoption_tests WHERE peer_id = ?", peerID)
		_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET outbound_storage_size = MAX(0, outbound_storage_size - ?) WHERE id = ?", totalSize, peerID)
	}
}

func (e *Engine) verifyAdoption(ctx context.Context, peerID int64) error {
	// 1. Get all test pieces for this peer
	rows, err := e.DB.QueryContext(ctx, "SELECT hash, size FROM adoption_tests WHERE peer_id = ?", peerID)
	if err != nil {
		return err
	}
	defer rows.Close()

	type testPiece struct {
		hash string
		size int64
	}
	var pieces []testPiece
	for rows.Next() {
		var p testPiece
		if err := rows.Scan(&p.hash, &p.size); err == nil {
			pieces = append(pieces, p)
		}
	}
	rows.Close()

	if len(pieces) == 0 {
		return fmt.Errorf("no test pieces found for peer %d", peerID)
	}

	var pubKeyHex string
	err = e.DB.QueryRowContext(ctx, "SELECT public_key FROM peers WHERE id = ?", peerID).Scan(&pubKeyHex)
	if err != nil {
		return fmt.Errorf("failed to get pubkey for peer: %w", err)
	}
	pid, err := crypto.PeerIDFromPubKeyHex(pubKeyHex)
	if err != nil {
		return fmt.Errorf("failed to get peer.ID: %w", err)
	}

	for _, p := range pieces {
		if e.Verbose {
			log.Printf("AdoptionWorker: Requesting full retrieval of test piece %s from peer %d...", p.hash[:min(12, len(p.hash))], peerID)
		}

		err := e.PullPieceRaw(ctx, pid, p.hash, io.Discard)
		if err != nil {
			return fmt.Errorf("pull error for %s: %w", p.hash, err)
		}
	}

	return nil
}
