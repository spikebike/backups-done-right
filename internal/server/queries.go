package server

import (
	"context"
	"crypto/subtle"
	"fmt"
	"strings"
	"time"
)

// --- Shard Queries ---

// IsShardMirrored returns whether a shard uses mirrored (full-copy) replication.
func (e *Engine) IsShardMirrored(ctx context.Context, shardID int64) bool {
	var isMirrored bool
	_ = e.DB.QueryRowContext(ctx, "SELECT mirrored FROM shards WHERE id = ?", shardID).Scan(&isMirrored)
	return isMirrored
}

// --- Storage Queries ---

// GetTotalStorageUsed returns the total bytes stored in local shards and peer-hosted shards.
func (e *Engine) GetTotalStorageUsed(ctx context.Context) (localBytes, peerBytes int64) {
	_ = e.DB.QueryRowContext(ctx, "SELECT COALESCE(SUM(size), 0) FROM shards").Scan(&localBytes)
	_ = e.DB.QueryRowContext(ctx, "SELECT COALESCE(SUM(size), 0) FROM hosted_shards").Scan(&peerBytes)
	return
}

// CheckGlobalStorageLimit returns an error if adding additionalBytes would exceed MaxStorageBytes.
// Returns nil if no limit is configured or the limit is not exceeded.
func (e *Engine) CheckGlobalStorageLimit(ctx context.Context, additionalBytes int64) error {
	if e.MaxStorageBytes <= 0 {
		return nil
	}
	localTotal, peerTotal := e.GetTotalStorageUsed(ctx)
	if (localTotal + peerTotal + additionalBytes) > e.MaxStorageBytes {
		return fmt.Errorf("global server storage limit exceeded (%d GB)", e.MaxStorageBytes/(1024*1024*1024))
	}
	return nil
}

// CoarseStorageBucket rounds positive available bytes down to a power-of-2
// bucket (in GiB, MiB, or KiB) so untrusted peers receive an honest capacity
// hint without leaking exact backup growth rates. Returns -1 when availBytes <= 0.
func CoarseStorageBucket(availBytes int64) int64 {
	if availBytes <= 0 {
		return -1
	}
	const (
		kib = int64(1024)
		mib = int64(1024 * 1024)
		gib = int64(1024 * 1024 * 1024)
	)
	unit := kib
	switch {
	case availBytes >= gib:
		unit = gib
	case availBytes >= mib:
		unit = mib
	case availBytes < kib:
		return availBytes
	}
	n := availBytes / unit
	var p int64 = 1
	for p<<1 > 0 && p<<1 <= n {
		p <<= 1
	}
	return p * unit
}

// AdvertisedAvailableStorage returns the available storage headroom this server
// advertises to targetPeerPubKey in Announce RPCs:
//   - 0  : no storage.max_storage_gb cap configured (uncapped)
//   - -1 : storage.max_storage_gb is full (<= 0 bytes remaining)
//   - >0 : exact remaining bytes for trusted peers, or CoarseStorageBucket(avail)
//          for untrusted/new peers.
func (e *Engine) AdvertisedAvailableStorage(ctx context.Context, targetPeerPubKey string) int64 {
	if e.MaxStorageBytes <= 0 {
		return 0
	}
	localTotal, peerTotal := e.GetTotalStorageUsed(ctx)
	avail := e.MaxStorageBytes - (localTotal + peerTotal)
	if avail <= 0 {
		return -1
	}
	if targetPeerPubKey != "" && e.DB != nil {
		var status string
		if err := e.DB.QueryRowContext(ctx, "SELECT status FROM peers WHERE public_key = ?", targetPeerPubKey).Scan(&status); err == nil && status == "trusted" {
			return avail
		}
	}
	return CoarseStorageBucket(avail)
}

// --- Peer Queries ---

// CountUploadedPiecesForPeer returns number of uploaded outbound_pieces for a peer.
func (e *Engine) CountUploadedPiecesForPeer(ctx context.Context, peerID int64) int {
	var count int
	_ = e.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbound_pieces WHERE peer_id = ? AND status = 'uploaded'", peerID).Scan(&count)
	return count
}

// --- Challenge Queries ---

// RecordChallengeResult inserts a challenge result for a peer's piece and
// updates the peer's graduated trust tier / challenge pass streak.
func (e *Engine) RecordChallengeResult(ctx context.Context, peerID, shardID int64, pieceIndex int, status string) {
	e.DB.ExecContext(ctx, "INSERT INTO challenge_results (peer_id, shard_id, piece_index, status) VALUES (?, ?, ?, ?)", peerID, shardID, pieceIndex, status)
	e.updatePeerTrustOnChallenge(ctx, peerID, status, time.Now().UTC())
}

// InsertPieceChallenge stores a new proof-of-storage challenge for a peer's piece.
func (e *Engine) InsertPieceChallenge(ctx context.Context, shardID int64, pieceIndex int, peerID int64, pieceHash string, offset int, expectedData []byte) {
	e.DB.ExecContext(ctx, "INSERT INTO piece_challenges (shard_id, piece_index, peer_id, piece_hash, offset, expected_data) VALUES (?, ?, ?, ?, ?, ?)",
		shardID, pieceIndex, peerID, pieceHash, offset, expectedData)
}

// GetPieceHash returns the stored wire piece hash for an uploaded outbound piece.
// Reads outbound_pieces.piece_hash first so restores still succeed even after all
// piece_challenges rows have been consumed, falling back to piece_challenges for legacy rows.
func (e *Engine) GetPieceHash(ctx context.Context, shardID int64, pieceIndex int, peerID int64) string {
	var hash string
	_ = e.DB.QueryRowContext(ctx,
		"SELECT COALESCE(piece_hash, '') FROM outbound_pieces WHERE shard_id = ? AND piece_index = ? AND peer_id = ? LIMIT 1",
		shardID, pieceIndex, peerID).Scan(&hash)
	if hash != "" {
		return hash
	}
	_ = e.DB.QueryRowContext(ctx, "SELECT piece_hash FROM piece_challenges WHERE shard_id = ? AND piece_index = ? AND peer_id = ? LIMIT 1",
		shardID, pieceIndex, peerID).Scan(&hash)
	return hash
}

// --- Post-Quantum Identity Pinning ---

// GetPinnedPQKey returns the pinned ML-DSA-87 fingerprint associated with a
// node's ECDSA P-384 public key hex, or empty string if this node has not yet
// completed a PQ-TLS handshake.
func (e *Engine) GetPinnedPQKey(ctx context.Context, pubKeyHex string) string {
	if pubKeyHex == "" {
		return ""
	}
	if e.AdminPublicKey != "" && pubKeyHex == e.AdminPublicKey && e.AdminPQPublicKey != "" {
		return strings.ToLower(strings.TrimSpace(e.AdminPQPublicKey))
	}
	if v, ok := e.pqKeyCache.Load(pubKeyHex); ok {
		if fp, ok := v.(string); ok && fp != "" {
			return fp
		}
	}
	if e.DB == nil {
		return ""
	}

	var fp string
	_ = e.DB.QueryRowContext(ctx, "SELECT pq_public_key FROM peers WHERE public_key = ? AND pq_public_key != ''", pubKeyHex).Scan(&fp)
	if fp == "" {
		_ = e.DB.QueryRowContext(ctx, "SELECT pq_public_key FROM clients WHERE public_key = ? AND pq_public_key != ''", pubKeyHex).Scan(&fp)
	}
	if fp != "" {
		fp = strings.ToLower(strings.TrimSpace(fp))
		e.pqKeyCache.Store(pubKeyHex, fp)
	}
	return fp
}

// VerifyOrBindPQKey enforces strict binding between a node's outer ECDSA P-384
// public key and its inner ML-DSA-87 fingerprint. If a fingerprint is already
// pinned and differs, an error is returned (blocking key substitution); on
// first contact, the verified fingerprint is bound in memory and SQLite.
func (e *Engine) VerifyOrBindPQKey(ctx context.Context, pubKeyHex, pqFingerprint string) error {
	if pubKeyHex == "" || pqFingerprint == "" {
		return fmt.Errorf("missing public key or PQ fingerprint for binding")
	}
	normalized := strings.ToLower(strings.TrimSpace(pqFingerprint))

	if existing := e.GetPinnedPQKey(ctx, pubKeyHex); existing != "" {
		if len(existing) != len(normalized) || subtle.ConstantTimeCompare([]byte(existing), []byte(normalized)) != 1 {
			return fmt.Errorf("ML-DSA-87 fingerprint mismatch for %s: pinned=%s, presented=%s", pubKeyHex[:min(16, len(pubKeyHex))], existing, normalized)
		}
	}

	e.pqKeyCache.Store(pubKeyHex, normalized)
	if e.DB != nil {
		_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET pq_public_key = ? WHERE public_key = ? AND pq_public_key = ''", normalized, pubKeyHex)
		_, _ = e.DB.ExecContext(ctx, "UPDATE clients SET pq_public_key = ? WHERE public_key = ? AND pq_public_key = ''", normalized, pubKeyHex)
	}
	return nil
}
