package server

import (
	"context"
	crypto_rand "crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"p2p-backup/internal/rpc"

	"lukechampine.com/blake3"
)

type QueueJob struct {
	ShardID         int64
	PieceIndex      int
	FilePath        string
	ShardKey        string // Used if FilePath is empty (for S3-hosted shards)
	Size            int64
	HashHex         string
	IsMirrored      bool
	ParentShardHash string
	Sequence        uint64
	TotalPieces     int
}

const maxPeerUploadBatchSize = 8

type peerUploadQueue struct {
	jobs   []QueueJob
	active bool
}

// OutboundWorker periodically scans the queue directory for erasure-coded pieces
// and dispatches them to continuous per-peer workers without blocking fast peers
// behind slow ones.
func (e *Engine) StartOutboundWorker(ctx context.Context) {
	// Reset any stale 'pending' pieces left over from a prior unclean shutdown.
	e.resetStalePendingOutbound(ctx)

	interval := e.OutboundInterval
	if interval <= 0 {
		interval = 60 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// Mirror sync runs on the same configurable cadence
	mirrorTicker := time.NewTicker(interval)
	defer mirrorTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-e.outboundWake:
			e.processQueue(ctx, false)
		case <-ticker.C:
			e.processQueue(ctx, false)
		case <-mirrorTicker.C:
			e.syncMirroredShards(ctx)
		}
	}
}

// resetStalePendingOutbound cleans up orphaned 'pending' outbound_pieces rows
// from a previous process crash before any peer workers have started.
func (e *Engine) resetStalePendingOutbound(ctx context.Context) {
	if e.DB == nil {
		return
	}
	e.outboundPeerMu.Lock()
	activePeers := len(e.outboundPeerQueues)
	e.outboundPeerMu.Unlock()
	if activePeers > 0 {
		return
	}
	rows, err := e.DB.QueryContext(ctx, "SELECT peer_id, COUNT(*) FROM outbound_pieces WHERE status = 'pending' GROUP BY peer_id")
	if err != nil {
		return
	}
	type staleCount struct {
		peerID int64
		count  int64
	}
	var stale []staleCount
	for rows.Next() {
		var s staleCount
		if err := rows.Scan(&s.peerID, &s.count); err == nil {
			stale = append(stale, s)
		}
	}
	rows.Close()
	if len(stale) == 0 {
		return
	}
	pieceSize := e.PieceSize()
	for _, s := range stale {
		_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET outbound_storage_size = MAX(0, outbound_storage_size - ?) WHERE id = ?", s.count*pieceSize, s.peerID)
	}
	_, _ = e.DB.ExecContext(ctx, "DELETE FROM outbound_pieces WHERE status = 'pending'")
}

// TriggerOutbound manually triggers a scan of the outbound queue and waits for
// all active per-peer upload workers to drain (synchronous helper for tests).
func (e *Engine) TriggerOutbound(ctx context.Context) {
	e.processQueue(ctx, true)
}

// dispatchPeerJobs appends batch to peerID's continuous FIFO worker queue and
// spawns a worker goroutine for peerID if one is not already running.
func (e *Engine) dispatchPeerJobs(ctx context.Context, peerID int64, batch []QueueJob) {
	if len(batch) == 0 {
		return
	}
	e.outboundPeerMu.Lock()
	if e.outboundPeerQueues == nil {
		e.outboundPeerQueues = make(map[int64]*peerUploadQueue)
	}
	q, exists := e.outboundPeerQueues[peerID]
	if !exists {
		q = &peerUploadQueue{}
		e.outboundPeerQueues[peerID] = q
	}
	q.jobs = append(q.jobs, batch...)
	if !q.active {
		q.active = true
		e.outboundActiveWG.Add(1)
		go e.runPeerUploadWorker(ctx, peerID, q)
	}
	e.outboundPeerMu.Unlock()
}

func (e *Engine) runPeerUploadWorker(ctx context.Context, peerID int64, q *peerUploadQueue) {
	defer e.outboundActiveWG.Done()
	for {
		e.outboundPeerMu.Lock()
		if len(q.jobs) == 0 {
			q.active = false
			delete(e.outboundPeerQueues, peerID)
			e.outboundPeerMu.Unlock()
			return
		}
		if ctx.Err() != nil {
			remaining := q.jobs
			q.jobs = nil
			q.active = false
			delete(e.outboundPeerQueues, peerID)
			e.outboundPeerMu.Unlock()
			e.failJobs(context.Background(), peerID, remaining)
			return
		}
		n := len(q.jobs)
		if n > maxPeerUploadBatchSize {
			n = maxPeerUploadBatchSize
		}
		batch := make([]QueueJob, n)
		copy(batch, q.jobs[:n])
		q.jobs = q.jobs[n:]
		e.outboundPeerMu.Unlock()

		e.performUploadBatch(ctx, peerID, batch)
	}
}

// TriggerSyncMirrored manually triggers a sync of mirrored shards.
func (e *Engine) TriggerSyncMirrored(ctx context.Context) {
	e.syncMirroredShards(ctx)
}

func (e *Engine) syncMirroredShards(ctx context.Context) {
	// Find all mirrored shards
	rows, err := e.DB.QueryContext(ctx, "SELECT id, hash, sequence, total_pieces FROM shards WHERE mirrored = 1")
	if err != nil {
		return
	}
	defer rows.Close()

	type mShard struct {
		id    int64
		hash  string
		seq   uint64
		total int
	}
	var mirrored []mShard
	for rows.Next() {
		var s mShard
		if err := rows.Scan(&s.id, &s.hash, &s.seq, &s.total); err == nil {
			mirrored = append(mirrored, s)
		}
	}
	rows.Close()

	for _, s := range mirrored {
		// For each mirrored shard, find peers who don't have it yet.
		query := `
			SELECT p.id, p.ip_address, p.public_key 
			FROM peers p
			LEFT JOIN outbound_pieces op ON p.id = op.peer_id AND op.shard_id = ? AND op.piece_index = 0
			WHERE p.status NOT IN ('blocked', 'rejected')
			  AND (op.shard_id IS NULL OR (op.status != 'uploaded' AND op.status != 'pending'))
		`
		pRows, err := e.DB.QueryContext(ctx, query, s.id)
		if err != nil {
			continue
		}

		shardKey := fmt.Sprintf("shard_%d_piece_0", s.id)
		size, err := e.BlobStore.Stat(ctx, shardKey)
		if err != nil {
			pRows.Close()
			continue
		}

		// Ensure the padding is accounted for in the size sent over the wire
		targetPieceSize := e.ShardSize / int64(e.DataShards)
		if size < targetPieceSize {
			size = targetPieceSize
		}

		type peerTarget struct {
			id        int64
			pubKeyHex string
		}
		var peers []peerTarget
		for pRows.Next() {
			var peerID int64
			var peerAddr, peerPubKey string
			if err := pRows.Scan(&peerID, &peerAddr, &peerPubKey); err == nil {
				peers = append(peers, peerTarget{id: peerID, pubKeyHex: peerPubKey})
			}
		}
		pRows.Close()

		for _, peer := range peers {
			job := QueueJob{
				ShardID:         s.id,
				PieceIndex:      0,
				ShardKey:        shardKey,
				Size:            size,
				IsMirrored:      true,
				ParentShardHash: s.hash,
				Sequence:        s.seq,
				TotalPieces:     s.total,
			}

			// SYMMETRY FIX: Increment quota before starting the upload
			e.DB.ExecContext(ctx, "UPDATE peers SET outbound_storage_size = outbound_storage_size + ? WHERE id = ?", size, peer.id)

			// SYMMETRY FIX: Insert pending record so finalizeJobSuccess can update it or failJob can delete it
			e.DB.ExecContext(ctx, "INSERT OR REPLACE INTO outbound_pieces (shard_id, piece_index, peer_id, status) VALUES (?, ?, ?, 'pending')", job.ShardID, job.PieceIndex, peer.id)

			e.performUploadBatch(ctx, peer.id, []QueueJob{job})
		}
	}
}

func (e *Engine) processQueue(ctx context.Context, waitForDrain bool) {
	e.outboundScanMu.Lock()
	entries, err := os.ReadDir(e.QueueDir)
	if err != nil {
		e.outboundScanMu.Unlock()
		log.Printf("OutboundWorker: Failed to read queue dir: %v", err)
		return
	}

	var jobs []QueueJob

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "shard_") {
			continue
		}

		parts := strings.Split(entry.Name(), "_")
		if len(parts) != 4 {
			continue
		}

		shardID, err1 := strconv.ParseInt(parts[1], 10, 64)
		pieceIndex, err2 := strconv.Atoi(parts[3])
		if err1 != nil || err2 != nil {
			continue
		}

		filePath := filepath.Join(e.QueueDir, entry.Name())
		stat, err := os.Stat(filePath)
		if err != nil {
			continue
		}

		var job QueueJob
		job.ShardID = shardID
		job.PieceIndex = pieceIndex
		job.FilePath = filePath
		job.Size = stat.Size()

		err = e.DB.QueryRowContext(ctx, "SELECT mirrored, hash, sequence, total_pieces FROM shards WHERE id = ?", shardID).Scan(&job.IsMirrored, &job.ParentShardHash, &job.Sequence, &job.TotalPieces)
		if err == sql.ErrNoRows {
			log.Printf("OutboundWorker: shard %d no longer exists in DB. Deleting orphaned piece: %s", shardID, filePath)
			os.Remove(filePath)
			continue
		} else if err != nil {
			continue
		}

		// Normalize mirrored piece wire size; per-peer encrypted hash is computed
		// in performUploadBatch once the target peer is assigned.
		targetPieceSize := e.ShardSize / int64(e.DataShards)
		if job.IsMirrored && job.Size < targetPieceSize {
			job.Size = targetPieceSize
		}

		// Ensure we don't re-queue a standard piece that is already pending or uploaded to an
		// active-contract peer. Pieces held ONLY by a 'non_renewing' or 'expired' peer are
		// intentionally allowed to re-upload to a healthy replacement before release!
		// IMPORTANT: Only delete the queue file when status == 'uploaded' — a 'pending' piece is
		// actively being streamed by a per-peer worker and still needs its queue file on disk!
		if !job.IsMirrored {
			var existingStatus string
			err = e.DB.QueryRowContext(ctx, `
				SELECT op.status
				FROM outbound_pieces op
				LEFT JOIN peer_contracts pc ON pc.peer_id = op.peer_id
				WHERE op.shard_id = ? AND op.piece_index = ?
				  AND op.status IN ('pending', 'uploaded')
				  AND COALESCE(pc.status, 'active') = 'active'
				LIMIT 1
			`, job.ShardID, job.PieceIndex).Scan(&existingStatus)
			if err == nil {
				if existingStatus == "uploaded" {
					_ = os.Remove(filePath)
				}
				continue
			}
		}

		jobs = append(jobs, job)
	}

	if len(jobs) == 0 {
		e.outboundScanMu.Unlock()
		if waitForDrain {
			e.outboundActiveWG.Wait()
		}
		return
	}

	// Group jobs by target PeerID
	peerBatches := make(map[int64][]QueueJob)

	// Transaction to map pieces to peers and track quotas
	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		e.outboundScanMu.Unlock()
		log.Printf("OutboundWorker: failed to start tx for assignment: %v", err)
		return
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	for _, job := range jobs {
		query := `
			SELECT p.id, p.ip_address, p.status, p.is_manual, p.source, p.trust_tier, p.max_storage_size, p.outbound_storage_size, p.rtt_ms, p.available_storage_bytes,
			       COALESCE(pc.status, ''), COALESCE(pc.quota_bytes, 0), COALESCE(pc.renewals, 0), COALESCE(pc.decoy_threshold, 0)
			FROM peers p
			LEFT JOIN peer_contracts pc ON pc.peer_id = p.id
			LEFT JOIN outbound_pieces op ON p.id = op.peer_id AND op.shard_id = ?
		`
		if job.IsMirrored {
			query += " AND op.piece_index = ? "
		}

		query += `
		WHERE (
			(? = 1) OR 
			(
				(p.status = 'untrusted' AND ? = 0 AND p.outbound_storage_size + ? <= ?)
				OR 
				(p.status = 'trusted' AND (p.max_storage_size = 0 OR p.outbound_storage_size + ? <= p.max_storage_size * 1024 * 1024 * 1024))
			)
		)
		AND (op.shard_id IS NULL OR (op.status != 'uploaded' AND op.status != 'pending'))
		AND p.status NOT IN ('blocked', 'rejected')
		ORDER BY p.last_seen DESC
		`
		limitBytes := e.UntrustedPeerUploadLimitMB * 1024 * 1024
		pieceSizeUnit := e.ShardSize / int64(e.DataShards)

		isMirroredInt := 0
		if job.IsMirrored {
			isMirroredInt = 1
		}

		adoptionEnabledInt := 0
		if e.AdoptionEnabled {
			adoptionEnabledInt = 1
		}

		var cRows *sql.Rows
		var qErr error
		if job.IsMirrored {
			cRows, qErr = tx.QueryContext(ctx, query, job.ShardID, job.PieceIndex, isMirroredInt, adoptionEnabledInt, job.Size, limitBytes, job.Size)
		} else {
			cRows, qErr = tx.QueryContext(ctx, query, job.ShardID, isMirroredInt, adoptionEnabledInt, job.Size, limitBytes, job.Size)
		}
		if qErr != nil {
			log.Printf("OutboundWorker: peer assignment query failed: %v", qErr)
			continue
		}

		type candidatePeer struct {
			id             int64
			ipAddr         string
			status         string
			isManual       int
			source         string
			trustTier      int
			maxStorageGB   int64
			outboundBytes  int64
			rttMs          float64
			availableBytes int64
			contractStatus string
			contractQuota  int64
			contractRenew  int
			decoyThreshold int
		}
		var candidates []candidatePeer
		for cRows.Next() {
			var c candidatePeer
			if err := cRows.Scan(&c.id, &c.ipAddr, &c.status, &c.isManual, &c.source, &c.trustTier, &c.maxStorageGB, &c.outboundBytes, &c.rttMs, &c.availableBytes, &c.contractStatus, &c.contractQuota, &c.contractRenew, &c.decoyThreshold); err == nil {
				if !job.IsMirrored {
					// Never assign new pieces to peers whose contract is non_renewing or expired.
					if c.contractStatus == ContractStatusNonRenewing || c.contractStatus == ContractStatusExpired {
						continue
					}
					// Skip peers still in their secret decoy trial before trusting with real shards.
					if c.decoyThreshold > 0 && c.contractRenew < c.decoyThreshold {
						continue
					}
					// Skip peers advertising explicitly full (-1) or insufficient headroom for this piece.
					if c.availableBytes < 0 || (c.availableBytes > 0 && c.availableBytes < job.Size) {
						continue
					}
					// Enforce bilateral contract quota and graduated trust-tier quota ramp
					if c.status == "trusted" {
						effectiveQuota := EffectivePeerQuotaBytesWithRules(e.TrustTiers, c.isManual == 1, c.source, c.trustTier, c.maxStorageGB, pieceSizeUnit)
						if effectiveQuota < 0 {
							continue // Quarantined due to repeated cryptographic failures
						}
						if c.contractStatus == ContractStatusActive && c.contractQuota > 0 {
							if c.contractRenew > 0 {
								// Bilaterally negotiated/renewed contract quota takes precedence (bounded by admin max_storage_size).
								effectiveQuota = c.contractQuota
								if c.maxStorageGB > 0 {
									capBytes := c.maxStorageGB * 1024 * 1024 * 1024
									if capBytes < effectiveQuota {
										effectiveQuota = capBytes
									}
								}
							} else if c.trustTier == 0 && (effectiveQuota == 0 || c.contractQuota < effectiveQuota) {
								effectiveQuota = c.contractQuota
							}
						}
						if effectiveQuota > 0 && c.outboundBytes+job.Size > effectiveQuota {
							continue // Peer must sustain more challenge passes or renew contract for higher quota
						}
					}
				}
				candidates = append(candidates, c)
			}
		}
		cRows.Close()

		if len(candidates) == 0 {
			continue
		}

		// Headroom score: uncapped/unknown (0) ranks alongside high capacity so unconfigured
		// peers aren't starved; peers with explicitly advertised headroom rank descending.
		availScore := func(avail int64) int64 {
			if avail == 0 {
				return math.MaxInt64
			}
			return avail
		}

		// When peer_prefer_lowest_rtt is enabled, rank candidates by lowest RTT
		// above peer_min_rtt_ms first, then unknown RTT, then below-min-RTT peers
		// (e.g. manually added LAN peers), using available storage headroom as tie-breaker
		// (and preserving last_seen DESC when both tie). When RTT preference is disabled,
		// prefer peers with the most available storage headroom first.
		if e.PeerPreferLowestRTT {
			rttTier := func(rtt float64) int {
				if rtt > 0 && (e.PeerMinRTTMs <= 0 || rtt >= e.PeerMinRTTMs) {
					return 0
				}
				if rtt <= 0 {
					return 1
				}
				return 2
			}
			sort.SliceStable(candidates, func(i, j int) bool {
				ti, tj := rttTier(candidates[i].rttMs), rttTier(candidates[j].rttMs)
				if ti != tj {
					return ti < tj
				}
				if ti == 0 && candidates[i].rttMs != candidates[j].rttMs {
					return candidates[i].rttMs < candidates[j].rttMs
				}
				if ti == 2 && candidates[i].rttMs != candidates[j].rttMs {
					return candidates[i].rttMs > candidates[j].rttMs
				}
				ai, aj := availScore(candidates[i].availableBytes), availScore(candidates[j].availableBytes)
				if ai != aj {
					return ai > aj
				}
				return false
			})
		} else {
			sort.SliceStable(candidates, func(i, j int) bool {
				ai, aj := availScore(candidates[i].availableBytes), availScore(candidates[j].availableBytes)
				if ai != aj {
					return ai > aj
				}
				return false
			})
		}

		var peerID int64
		if job.IsMirrored {
			peerID = candidates[0].id
		} else {
			// Gather subnets already holding a piece of this shard when subnet diversity is enabled.
			usedSubnets := make(map[string]bool)
			if e.PeerSubnetIPv4Bits > 0 || e.PeerSubnetIPv6Bits > 0 {
				sRows, sErr := tx.QueryContext(ctx, `
					SELECT p.ip_address
					FROM outbound_pieces op
					JOIN peers p ON op.peer_id = p.id
					WHERE op.shard_id = ? AND op.status IN ('pending', 'uploaded')
				`, job.ShardID)
				if sErr == nil {
					for sRows.Next() {
						var existingAddr string
						if err := sRows.Scan(&existingAddr); err == nil {
							if key := SubnetKey(existingAddr, e.PeerSubnetIPv4Bits, e.PeerSubnetIPv6Bits); key != "" {
								usedSubnets[key] = true
							}
						}
					}
					sRows.Close()
				}
			}

			// Strongly prefer a peer in a distinct subnet (or disabled subnet family returning "").
			selected := int64(0)
			for _, c := range candidates {
				subnet := SubnetKey(c.ipAddr, e.PeerSubnetIPv4Bits, e.PeerSubnetIPv6Bits)
				if subnet == "" || !usedSubnets[subnet] {
					selected = c.id
					break
				}
			}

			if selected == 0 {
				if e.PeerRequireSubnetDiversity {
					// Manually added peers always bypass strict subnet diversity restrictions.
					for _, c := range candidates {
						if c.isManual == 1 {
							selected = c.id
							break
						}
					}
				}
			}

			if selected == 0 {
				if e.PeerRequireSubnetDiversity {
					if e.Verbose {
						log.Printf("OutboundWorker: deferring shard %d piece %d (peer_require_subnet_diversity=true, all %d eligible DHT peers share existing subnets)", job.ShardID, job.PieceIndex, len(candidates))
					}
					continue
				}
				// Soft-preference fallback: use the top candidate so small swarms still replicate.
				selected = candidates[0].id
				if e.Verbose {
					log.Printf("OutboundWorker: soft subnet diversity fallback for shard %d piece %d (peer %d shares subnet %s)", job.ShardID, job.PieceIndex, selected, SubnetKey(candidates[0].ipAddr, e.PeerSubnetIPv4Bits, e.PeerSubnetIPv6Bits))
				}
			}
			peerID = selected
		}

		_, err = tx.ExecContext(ctx, "INSERT OR REPLACE INTO outbound_pieces (shard_id, piece_index, peer_id, status) VALUES (?, ?, ?, 'pending')", job.ShardID, job.PieceIndex, peerID)
		if err != nil {
			log.Printf("OutboundWorker: failed to mark shard %d piece %d pending for peer %d: %v", job.ShardID, job.PieceIndex, peerID, err)
			continue
		}

		// Temporarily inflate constraint tracking map
		_, err = tx.ExecContext(ctx, "UPDATE peers SET outbound_storage_size = outbound_storage_size + ? WHERE id = ?", job.Size, peerID)
		if err != nil {
			log.Printf("OutboundWorker: failed to reserve outbound quota for peer %d: %v", peerID, err)
			continue
		}

		peerBatches[peerID] = append(peerBatches[peerID], job)
	}

	if err := tx.Commit(); err != nil {
		e.outboundScanMu.Unlock()
		log.Printf("OutboundWorker: failed to commit peer assignment tx: %v", err)
		return
	}
	committed = true
	e.outboundScanMu.Unlock()

	// Dispatch each peer's batch to its continuous per-peer worker queue without
	// blocking fast peers behind slow ones.
	for peerID, batch := range peerBatches {
		e.dispatchPeerJobs(ctx, peerID, batch)
	}
	if waitForDrain {
		e.outboundActiveWG.Wait()
	}
}

func (e *Engine) performUploadBatch(ctx context.Context, peerID int64, jobs []QueueJob) {
	var peerPubKey string
	if err := e.DB.QueryRowContext(ctx, "SELECT public_key FROM peers WHERE id = ?", peerID).Scan(&peerPubKey); err != nil {
		e.failJobs(ctx, peerID, jobs)
		log.Printf("OutboundWorker: failed to look up public key for peer %d: %v", peerID, err)
		return
	}

	// Single-pass network path: stream each piece from disk ONCE through
	// XChaCha20 + BLAKE3 and append the 32-byte digest as a trailing footer
	// (eliminates the double disk read, double XChaCha20 pass, and OfferItems RPC).
	if e.Host != nil {
		e.performSinglePassUploadBatch(ctx, peerID, peerPubKey, jobs)
		return
	}

	// Mock/in-memory fallback when e.Host == nil (unit tests without libp2p host).
	var hashedJobs []QueueJob
	for _, job := range jobs {
		if job.HashHex == "" {
			hashHex, err := e.hashPieceForPeer(ctx, job, job.Size, peerPubKey)
			if err != nil {
				log.Printf("OutboundWorker: failed to hash piece %s for peer %d: %v", job.FilePath, peerID, err)
				e.failJob(ctx, peerID, job)
				continue
			}
			job.HashHex = hashHex
		}
		hashedJobs = append(hashedJobs, job)
	}
	if len(hashedJobs) == 0 {
		return
	}
	jobs = hashedJobs

	client, err := e.GetOrDialPeer(ctx, peerID)
	if err != nil {
		e.failJobs(ctx, peerID, jobs)
		log.Printf("OutboundWorker: batch dial failed for peer %d", peerID)
		return
	}
	defer client.Close()

	neededJobs, notNeededJobs, duplicateJobs, err := e.negotiateUpload(ctx, client, jobs)
	if err != nil {
		e.RemoveActivePeer(peerID)
		e.failJobs(ctx, peerID, jobs)
		return
	}

	for _, job := range duplicateJobs {
		e.failJob(ctx, peerID, job)
	}

	if len(neededJobs) > 0 {
		streamItems, openFiles := e.prepareStreamItems(ctx, neededJobs, peerPubKey)
		defer func() {
			for _, f := range openFiles {
				if f != nil {
					f.Close()
				}
			}
		}()

		if len(streamItems) > 0 {
			e.streamSemaphore <- struct{}{}
			err := e.PushPieceBatched(ctx, peerID, streamItems)
			<-e.streamSemaphore

			if err != nil {
				log.Printf("OutboundWorker: batched push failed for peer %d: %v", peerID, err)
				for _, j := range neededJobs {
					e.failJob(ctx, peerID, j)
					e.RecordChallengeResult(ctx, peerID, j.ShardID, j.PieceIndex, "unavailable")
				}
				return
			}

			e.finalizeUploads(ctx, peerID, peerPubKey, neededJobs)
		}
	}

	e.finalizeUploads(ctx, peerID, peerPubKey, notNeededJobs)
}

func (e *Engine) performSinglePassUploadBatch(ctx context.Context, peerID int64, peerPubKey string, jobs []QueueJob) {
	client, err := e.GetOrDialPeer(ctx, peerID)
	if err != nil {
		e.failJobs(ctx, peerID, jobs)
		log.Printf("OutboundWorker: batch dial failed for peer %d", peerID)
		return
	}
	defer client.Close()

	var (
		readyJobs      []QueueJob
		meta           []rpc.Metadata
		streamItems    []rpc.StreamItem
		openFiles      []io.Closer
		computedHashes = make([][32]byte, len(jobs))
	)
	defer func() {
		for _, f := range openFiles {
			if f != nil {
				f.Close()
			}
		}
	}()

	for i, job := range jobs {
		var f io.ReadCloser
		var openErr error
		if job.FilePath != "" {
			f, openErr = os.Open(job.FilePath)
		} else {
			f, openErr = e.BlobStore.Get(ctx, job.ShardKey)
		}
		if openErr != nil {
			log.Printf("OutboundWorker: failed to open shard piece %s: %v", job.FilePath, openErr)
			e.failJob(ctx, peerID, job)
			continue
		}

		var reader io.Reader = &PadReader{Reader: f, TotalSize: job.Size}
		if e.peerEncryptionEnabled() {
			encReader, encErr := NewPeerCipherReader(reader, e.MasterKey, peerPubKey, job.ParentShardHash, job.Sequence, job.PieceIndex)
			if encErr != nil {
				f.Close()
				log.Printf("OutboundWorker: failed to init per-peer cipher for shard %d piece %d: %v", job.ShardID, job.PieceIndex, encErr)
				e.failJob(ctx, peerID, job)
				continue
			}
			reader = encReader
		}

		var uploadToken [32]byte
		if _, rerr := crypto_rand.Read(uploadToken[:]); rerr != nil {
			f.Close()
			e.failJob(ctx, peerID, job)
			continue
		}

		openFiles = append(openFiles, f)
		readyJobs = append(readyJobs, job)
		meta = append(meta, rpc.Metadata{
			Hash:            hex.EncodeToString(uploadToken[:]),
			Size:            job.Size,
			Type:            1, // 1 = PeerShard
			IsSpecial:       job.IsMirrored,
			PieceIndex:      job.PieceIndex,
			ParentShardHash: job.ParentShardHash,
			SequenceNumber:  job.Sequence,
			TotalPieces:     job.TotalPieces,
		})
		streamItems = append(streamItems, rpc.StreamItem{
			Header: rpc.StreamItemHeader{
				OpCode: rpc.OpCodePush,
				Hash:   uploadToken,
				Size:   uint64(job.Size),
				Flags:  rpc.FlagTypePeerShard | rpc.FlagTrailingHash,
			},
			Data:         reader,
			ComputedHash: &computedHashes[i],
		})
	}

	if len(readyJobs) == 0 {
		return
	}

	if err := client.PrepareUpload(ctx, meta); err != nil {
		e.RemoveActivePeer(peerID)
		e.failJobs(ctx, peerID, readyJobs)
		log.Printf("OutboundWorker: PrepareUpload failed for peer %d: %v", peerID, err)
		return
	}

	e.streamSemaphore <- struct{}{}
	pushErr := e.PushPieceBatched(ctx, peerID, streamItems)
	<-e.streamSemaphore

	if pushErr != nil {
		log.Printf("OutboundWorker: single-pass batched push failed for peer %d: %v", peerID, pushErr)
		for _, j := range readyJobs {
			e.failJob(ctx, peerID, j)
			e.RecordChallengeResult(ctx, peerID, j.ShardID, j.PieceIndex, "unavailable")
		}
		return
	}

	for idx := range readyJobs {
		readyJobs[idx].HashHex = hex.EncodeToString(streamItems[idx].ComputedHash[:])
	}
	e.finalizeUploads(ctx, peerID, peerPubKey, readyJobs)
}

func (e *Engine) negotiateUpload(ctx context.Context, client *CapnpPeerClient, jobs []QueueJob) ([]QueueJob, []QueueJob, []QueueJob, error) {
	var meta []rpc.Metadata
	jobMap := make(map[string]QueueJob)
	var uniqueJobs []QueueJob
	var duplicateJobs []QueueJob

	for _, job := range jobs {
		if _, exists := jobMap[job.HashHex]; exists {
			duplicateJobs = append(duplicateJobs, job)
			continue
		}

		jobMap[job.HashHex] = job
		uniqueJobs = append(uniqueJobs, job)

		meta = append(meta, rpc.Metadata{
			Hash:            job.HashHex,
			Size:            job.Size,
			Type:            1, // 1 = PeerShard
			IsSpecial:       job.IsMirrored,
			PieceIndex:      job.PieceIndex,
			ParentShardHash: job.ParentShardHash,
			SequenceNumber:  job.Sequence,
			TotalPieces:     job.TotalPieces,
		})
	}

	needed, err := client.OfferItems(ctx, meta)
	if err != nil {
		return nil, nil, nil, err
	}

	if len(needed) > 0 {
		err = client.PrepareUpload(ctx, meta)
		if err != nil {
			return nil, nil, nil, err
		}
	}

	var neededJobs []QueueJob
	var notNeededJobs []QueueJob
	neededMap := make(map[uint32]bool)
	for _, idx := range needed {
		neededMap[idx] = true
	}

	for i, job := range uniqueJobs {
		if neededMap[uint32(i)] {
			neededJobs = append(neededJobs, job)
		} else {
			notNeededJobs = append(notNeededJobs, job)
		}
	}

	return neededJobs, notNeededJobs, duplicateJobs, nil
}

func (e *Engine) prepareStreamItems(ctx context.Context, jobs []QueueJob, peerPubKey string) ([]rpc.StreamItem, []io.Closer) {
	var streamItems []rpc.StreamItem
	var openFiles []io.Closer

	for _, job := range jobs {
		var f io.ReadCloser
		var err error
		if job.FilePath != "" {
			f, err = os.Open(job.FilePath)
		} else {
			f, err = e.BlobStore.Get(ctx, job.ShardKey)
		}
		if err != nil {
			log.Printf("OutboundWorker: failed to open shard piece %s: %v", job.FilePath, err)
			continue
		}

		// Stream exact job.Size bytes (zero-padding if the on-disk file is shorter)
		var reader io.Reader = &PadReader{Reader: f, TotalSize: job.Size}

		// Wrap in per-peer XChaCha20 stream cipher (zero size overhead, zero extra RAM)
		if e.peerEncryptionEnabled() {
			encReader, encErr := NewPeerCipherReader(reader, e.MasterKey, peerPubKey, job.ParentShardHash, job.Sequence, job.PieceIndex)
			if encErr != nil {
				f.Close()
				log.Printf("OutboundWorker: failed to init per-peer cipher for shard %d piece %d: %v", job.ShardID, job.PieceIndex, encErr)
				continue
			}
			reader = encReader
		}

		openFiles = append(openFiles, f)

		hashBytes, _ := hex.DecodeString(job.HashHex)
		streamItem := rpc.StreamItem{
			Header: rpc.StreamItemHeader{
				OpCode: rpc.OpCodePush,
				Flags:  rpc.FlagTypePeerShard,
				Size:   uint64(job.Size),
			},
			Data: reader,
		}
		copy(streamItem.Header.Hash[:], hashBytes)
		streamItems = append(streamItems, streamItem)
	}

	return streamItems, openFiles
}

func (e *Engine) finalizeUploads(ctx context.Context, peerID int64, peerPubKey string, jobs []QueueJob) {
	for _, j := range jobs {
		e.finalizeJobSuccess(ctx, peerID, peerPubKey, j)
		if !j.IsMirrored || strings.Contains(j.FilePath, "server_queue") {
			os.Remove(j.FilePath)
		}
		e.checkShardCompletion(ctx, j.ShardID)
	}
}

func (e *Engine) failJobs(ctx context.Context, peerID int64, jobs []QueueJob) {
	for _, j := range jobs {
		e.failJob(ctx, peerID, j)
	}
}

func (e *Engine) failJob(ctx context.Context, peerID int64, job QueueJob) {
	e.DB.ExecContext(ctx, "UPDATE peers SET outbound_storage_size = MAX(0, outbound_storage_size - ?) WHERE id = ?", job.Size, peerID)
	e.DB.ExecContext(ctx, "DELETE FROM outbound_pieces WHERE shard_id = ? AND piece_index = ? AND peer_id = ?", job.ShardID, job.PieceIndex, peerID)
}

func (e *Engine) finalizeJobSuccess(ctx context.Context, peerID int64, peerPubKey string, job QueueJob) {
	e.DB.ExecContext(ctx, "UPDATE outbound_pieces SET status = 'uploaded', piece_hash = ? WHERE shard_id = ? AND piece_index = ? AND peer_id = ?", job.HashHex, job.ShardID, job.PieceIndex, peerID)
	e.RecordChallengeResult(ctx, peerID, job.ShardID, job.PieceIndex, "ok")

	if e.ChallengesPerPiece > 0 {
		maxOffset := int(job.Size) - 32
		if maxOffset > 0 {
			for i := 0; i < e.ChallengesPerPiece; i++ {
				offset := cryptoRandIntn(maxOffset)
				expectedData := make([]byte, 32)

				if job.FilePath != "" {
					f, err := os.Open(job.FilePath)
					if err == nil {
						_, rerr := f.ReadAt(expectedData, int64(offset))
						f.Close()
						if rerr != nil && rerr != io.EOF {
							continue
						}
					} else {
						continue
					}
				} else {
					rc, err := e.BlobStore.GetRange(ctx, job.ShardKey, int64(offset), 32)
					if err == nil {
						_, rerr := io.ReadFull(rc, expectedData)
						rc.Close()
						if rerr != nil && rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
							continue
						}
					} else {
						continue
					}
				}

				// Match the exact ciphertext bytes stored on this peer in O(1) time.
				if e.peerEncryptionEnabled() {
					if err := XORPeerPieceRangeAt(expectedData, uint64(offset), e.MasterKey, peerPubKey, job.ParentShardHash, job.Sequence, job.PieceIndex); err != nil {
						continue
					}
				}

				e.InsertPieceChallenge(ctx, job.ShardID, job.PieceIndex, peerID, job.HashHex, offset, expectedData)
			}
		}
	}

	if e.Verbose {
		log.Printf("OutboundWorker: Successfully uploaded piece %d of shard %d to peer %d", job.PieceIndex, job.ShardID, peerID)
	}
}

func (e *Engine) checkShardCompletion(ctx context.Context, shardID int64) {
	isMirrored := e.IsShardMirrored(ctx, shardID)

	if isMirrored {
		return
	}

	var count int
	err := e.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbound_pieces WHERE shard_id = ? AND status = 'uploaded'", shardID).Scan(&count)
	if err != nil {
		log.Printf("OutboundWorker: check completion failed: %v", err)
		return
	}

	if count >= (e.DataShards + e.ParityShards) {
		if !e.KeepLocalCopy {
			for i := 0; i < e.DataShards; i++ {
				pieceKey := fmt.Sprintf("shard_%d_piece_%d", shardID, i)
				e.BlobStore.Delete(ctx, pieceKey)
			}
			if e.Verbose {
				log.Printf("OutboundWorker: Shard %d fully distributed. Deleted local pieces (KeepLocalCopy=false).", shardID)
			}
		} else {
			if e.Verbose {
				log.Printf("OutboundWorker: Shard %d fully distributed. Kept local copy (KeepLocalCopy=true).", shardID)
			}
		}
	}
}

func (e *Engine) hashPieceForPeer(ctx context.Context, job QueueJob, targetSize int64, peerPubKey string) (string, error) {
	var f io.ReadCloser
	var err error
	if job.FilePath != "" {
		f, err = os.Open(job.FilePath)
	} else {
		f, err = e.BlobStore.Get(ctx, job.ShardKey)
	}
	if err != nil {
		return "", err
	}
	defer f.Close()

	var reader io.Reader = &PadReader{Reader: f, TotalSize: targetSize}
	if e.peerEncryptionEnabled() {
		encReader, err := NewPeerCipherReader(reader, e.MasterKey, peerPubKey, job.ParentShardHash, job.Sequence, job.PieceIndex)
		if err != nil {
			return "", err
		}
		reader = encReader
	}

	hasher := blake3.New(32, nil)
	buf := e.StreamBufferPool.Get().([]byte)
	defer e.StreamBufferPool.Put(buf)

	if _, err := io.CopyBuffer(hasher, reader, buf); err != nil {
		return "", err
	}

	return hex.EncodeToString(hasher.Sum(nil)), nil
}
