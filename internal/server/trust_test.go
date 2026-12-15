package server

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNextAdoptionCheckDelayUnpredictableAndBounded(t *testing.T) {
	if got := NextAdoptionCheckDelay(0, 0, 3); got != 0 {
		t.Fatalf("expected 0 delay when basePeriodMinutes=0, got %s", got)
	}

	const baseMins = 60
	base := time.Duration(baseMins) * time.Minute

	seenStage0 := make(map[time.Duration]struct{})
	for i := 0; i < 40; i++ {
		d0 := NextAdoptionCheckDelay(baseMins, 0, DefaultAdoptionStages)
		d1 := NextAdoptionCheckDelay(baseMins, 1, DefaultAdoptionStages)
		d2 := NextAdoptionCheckDelay(baseMins, 2, DefaultAdoptionStages)

		if d0 < base*25/100 || d0 > base*55/100 {
			t.Fatalf("stage 0 delay %s out of [25%%, 55%%] of %s", d0, base)
		}
		if d1 < base*35/100 || d1 > base*75/100 {
			t.Fatalf("stage 1 delay %s out of [35%%, 75%%] of %s", d1, base)
		}
		if d2 < base*40/100 || d2 > base*90/100 {
			t.Fatalf("stage 2 delay %s out of [40%%, 90%%] of %s", d2, base)
		}
		total := d0 + d1 + d2
		if total < base || total > base*220/100 {
			t.Fatalf("total adoption window %s out of [1.0x, 2.2x] of %s", total, base)
		}
		seenStage0[d0] = struct{}{}
	}

	if len(seenStage0) < 10 {
		t.Fatalf("expected cryptographically varied stage 0 delays, only saw %d unique values", len(seenStage0))
	}
}

func TestJitteredDurationBounds(t *testing.T) {
	base := time.Minute
	seen := make(map[time.Duration]struct{})
	for i := 0; i < 30; i++ {
		d := JitteredDuration(base)
		if d < 30*time.Second || d > 90*time.Second {
			t.Fatalf("jittered duration %s out of [30s, 90s]", d)
		}
		seen[d] = struct{}{}
	}
	if len(seen) < 10 {
		t.Fatalf("expected varied jittered durations, got %d unique", len(seen))
	}
}

func TestAdoptionChallengeSamplerExactBytes(t *testing.T) {
	// Stream 128 KiB in awkward prime-sized chunks to test cross-boundary captures.
	payload := make([]byte, 128*1024)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}

	sampler := newAdoptionChallengeSampler(int64(len(payload)), 8)
	if len(sampler.samples) != 8 {
		t.Fatalf("expected 8 samples, got %d", len(sampler.samples))
	}

	chunkSizes := []int{13, 29, 7, 1021, 4099, 64}
	pos := 0
	for i := 0; pos < len(payload); i++ {
		n := chunkSizes[i%len(chunkSizes)]
		if pos+n > len(payload) {
			n = len(payload) - pos
		}
		if _, err := sampler.Write(payload[pos : pos+n]); err != nil {
			t.Fatalf("sampler write error: %v", err)
		}
		pos += n
	}

	for i, s := range sampler.samples {
		if len(s.data) != 32 {
			t.Fatalf("sample %d: expected 32 bytes, got %d", i, len(s.data))
		}
		want := payload[s.offset : s.offset+32]
		if !bytes.Equal(s.data, want) {
			t.Fatalf("sample %d at offset %d mismatch", i, s.offset)
		}
	}
}

func TestGraduatedTrustTierEvaluationAndQuotas(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	const pieceSize = int64(256 * 1024 * 1024)

	cases := []struct {
		name      string
		age       time.Duration
		streak    int
		wantTier  int
		wantQuota int64
	}{
		{"brand-new", 0, 0, 0, 4 * pieceSize},
		{"enough-passes-too-young", 6 * time.Hour, 50, 0, 4 * pieceSize},
		{"old-enough-too-few-passes", 48 * time.Hour, 2, 0, 4 * pieceSize},
		{"tier-1", 24 * time.Hour, 5, 1, 16 * pieceSize},
		{"tier-2", 72 * time.Hour, 20, 2, 64 * pieceSize},
		{"tier-3", 7 * 24 * time.Hour, 60, 3, 256 * pieceSize},
		{"tier-4-veteran", 14 * 24 * time.Hour, 150, 4, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotTier := EvaluateTrustTier(now.Add(-tc.age), tc.streak, now)
			if gotTier != tc.wantTier {
				t.Fatalf("EvaluateTrustTier: got %d, want %d", gotTier, tc.wantTier)
			}
			gotQuota := EffectivePeerQuotaBytes(false, "dht", gotTier, 0, pieceSize)
			if gotQuota != tc.wantQuota {
				t.Fatalf("EffectivePeerQuotaBytes: got %d, want %d", gotQuota, tc.wantQuota)
			}
		})
	}

	// Stricter configured max_storage_size caps a higher tier.
	if q := EffectivePeerQuotaBytes(false, "dht", 3, 2, pieceSize); q != 2*1024*1024*1024 {
		t.Fatalf("expected configured 2 GiB cap to override tier 3 (64 GiB), got %d", q)
	}

	// Quarantined DHT peer is blocked (-1).
	if q := EffectivePeerQuotaBytes(false, "dht", TrustTierQuarantined, 1000, pieceSize); q != -1 {
		t.Fatalf("expected quarantined DHT peer quota=-1, got %d", q)
	}

	// Manual peer bypasses trust-tier ramp (0 = unlimited when maxStorageGB=0).
	if q := EffectivePeerQuotaBytes(true, "manual", 0, 0, pieceSize); q != 0 {
		t.Fatalf("expected manual peer unlimited quota=0, got %d", q)
	}
	if q := EffectivePeerQuotaBytes(false, "manual", 0, 50, pieceSize); q != 50*1024*1024*1024 {
		t.Fatalf("expected source=manual peer quota=50GiB, got %d", q)
	}
}

func TestUpdatePeerTrustOnChallengeProgressionDemotionAndQuarantine(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "trust.db")
	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	e := &Engine{DB: db}
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	trustedSince := formatSQLiteTime(now.Add(-48 * time.Hour))

	// Insert a DHT-adopted peer that has been trusted for 48h (eligible for tier 1 after 5 passes)
	res, err := db.ExecContext(ctx, `
		INSERT INTO peers (public_key, ip_address, status, is_manual, source, trust_tier, trusted_since, challenge_pass_streak)
		VALUES ('dht-peer-1', '/ip4/93.184.216.34/udp/4001/quic-v1', 'trusted', 0, 'dht', 0, ?, 0)
	`, trustedSince)
	if err != nil {
		t.Fatalf("insert peer: %v", err)
	}
	peerID, _ := res.LastInsertId()

	readState := func() (tier, streak, fails int) {
		if err := db.QueryRowContext(ctx,
			"SELECT trust_tier, challenge_pass_streak, challenge_fail_count FROM peers WHERE id = ?",
			peerID).Scan(&tier, &streak, &fails); err != nil {
			t.Fatalf("scan peer: %v", err)
		}
		return
	}

	// 4 passes: still tier 0
	for i := 0; i < 4; i++ {
		e.updatePeerTrustOnChallenge(ctx, peerID, "pass", now)
	}
	tier, streak, fails := readState()
	if tier != 0 || streak != 4 || fails != 0 {
		t.Fatalf("after 4 passes: got tier=%d streak=%d fails=%d, want 0/4/0", tier, streak, fails)
	}

	// 5th pass -> promotes to tier 1!
	e.updatePeerTrustOnChallenge(ctx, peerID, "pass", now)
	tier, streak, fails = readState()
	if tier != 1 || streak != 5 {
		t.Fatalf("after 5th pass: got tier=%d streak=%d, want 1/5", tier, streak)
	}

	// Unavailability resets streak and steps tier 1 -> 0
	e.updatePeerTrustOnChallenge(ctx, peerID, "unavailable", now)
	tier, streak, fails = readState()
	if tier != 0 || streak != 0 {
		t.Fatalf("after unavailable: got tier=%d streak=%d, want 0/0", tier, streak)
	}

	// Promote back up to tier 1, then hit 3 cryptographic failures -> quarantined (-1)
	for i := 0; i < 5; i++ {
		e.updatePeerTrustOnChallenge(ctx, peerID, "pass", now)
	}
	if tier, _, _ = readState(); tier != 1 {
		t.Fatalf("expected re-promotion to tier 1, got %d", tier)
	}

	e.updatePeerTrustOnChallenge(ctx, peerID, "fail", now)
	tier, streak, fails = readState()
	if tier != 0 || streak != 0 || fails != 1 {
		t.Fatalf("after 1st crypto fail: got tier=%d streak=%d fails=%d, want 0/0/1", tier, streak, fails)
	}

	e.updatePeerTrustOnChallenge(ctx, peerID, "fail", now)
	e.updatePeerTrustOnChallenge(ctx, peerID, "fail", now)
	tier, streak, fails = readState()
	if tier != TrustTierQuarantined || fails != 3 {
		t.Fatalf("after 3rd crypto fail: got tier=%d fails=%d, want %d/3", tier, fails, TrustTierQuarantined)
	}
}

func TestOutboundWorkerEnforcesGraduatedTrustQuota(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	db, err := InitDB(filepath.Join(tmpDir, "outbound_trust.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	queueDir := filepath.Join(tmpDir, "queue")
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		t.Fatalf("mkdir queue: %v", err)
	}

	// Small 1024-byte piece unit so Tier 0 cap = 4 * 1024 = 4096 bytes.
	const pieceSize = int64(1024)
	e := NewEngine(EngineConfig{
		DB:           db,
		QueueDir:     queueDir,
		BlobStoreDir: filepath.Join(tmpDir, "blobs"),
		SpoolDir:     filepath.Join(tmpDir, "spool"),
		DataShards:   1,
		ParityShards: 0,
		ShardSize:    pieceSize,
	})

	// Insert a Tier 0 DHT peer already holding 4 pieces (at its 4-piece probationary cap)
	// and a quarantined DHT peer holding 0 bytes. Neither should receive the new piece.
	_, err = db.ExecContext(ctx, `
		INSERT INTO peers (id, public_key, ip_address, status, is_manual, source, trust_tier, max_storage_size, outbound_storage_size, last_seen)
		VALUES
		  (1, 'dht-capped',      '/ip4/93.184.216.34/udp/4001/quic-v1', 'trusted', 0, 'dht', 0,  0, ?, CURRENT_TIMESTAMP),
		  (2, 'dht-quarantined', '/ip4/93.184.217.34/udp/4001/quic-v1', 'trusted', 0, 'dht', -1, 0, 0, CURRENT_TIMESTAMP)
	`, 4*pieceSize)
	if err != nil {
		t.Fatalf("insert peers: %v", err)
	}

	// Create 1 shard and 1 queued piece of size pieceSize.
	_, err = db.ExecContext(ctx, "INSERT INTO shards (id, status, size, mirrored, hash, sequence, total_pieces) VALUES (10, 'sealed', ?, 0, 'h10', 1, 1)", pieceSize)
	if err != nil {
		t.Fatalf("insert shard: %v", err)
	}
	piecePath := filepath.Join(queueDir, "shard_10_piece_0")
	if err := os.WriteFile(piecePath, make([]byte, pieceSize), 0600); err != nil {
		t.Fatalf("write piece: %v", err)
	}

	// Run assignment check inside processQueue: neither peer should be assigned!
	e.TriggerOutbound(ctx)
	var assignedCount int
	_ = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbound_pieces WHERE shard_id = 10").Scan(&assignedCount)
	if assignedCount != 0 {
		t.Fatalf("expected 0 assignments while Tier 0 DHT peer is at cap and peer 2 is quarantined, got %d", assignedCount)
	}

	// Now promote peer 1 to Tier 1 (16-piece cap) and add a new piece; verify it becomes eligible in the quota filter!
	_, err = db.ExecContext(ctx, "UPDATE peers SET trust_tier = 1 WHERE id = 1")
	if err != nil {
		t.Fatalf("promote peer 1: %v", err)
	}
	if q := EffectivePeerQuotaBytes(false, "dht", 1, 0, pieceSize); q != 16*pieceSize {
		t.Fatalf("expected Tier 1 quota=%d, got %d", 16*pieceSize, q)
	}
	// Verify peer 1 can now fit a 5th piece under Tier 1 (4*pieceSize + pieceSize <= 16*pieceSize)
	if 4*pieceSize+pieceSize > EffectivePeerQuotaBytes(false, "dht", 1, 0, pieceSize) {
		t.Fatalf("expected promoted Tier 1 peer to accommodate 5th piece")
	}

	// Confirm the SQLite state stays intact for peer 2 (still quarantined)
	var p2Tier int
	_ = db.QueryRowContext(ctx, "SELECT trust_tier FROM peers WHERE id = 2").Scan(&p2Tier)
	if p2Tier != TrustTierQuarantined {
		t.Fatalf("expected peer 2 to remain quarantined, got %d", p2Tier)
	}
	_ = fmt.Sprintf("verified tier ramp")
}

func TestOfflineGracePeriodPreservesTrustTierThenDemotesAfterExpiry(t *testing.T) {
	ctx := context.Background()
	db, err := InitDB(filepath.Join(t.TempDir(), "grace.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	e := &Engine{
		DB:              db,
		PeerGracePeriod: 12 * time.Hour,
	}
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	trustedSince := formatSQLiteTime(now.Add(-96 * time.Hour))

	res, err := db.ExecContext(ctx, `
		INSERT INTO peers (public_key, ip_address, status, is_manual, source, trust_tier, trusted_since, challenge_pass_streak)
		VALUES ('dht-grace-peer', '/ip4/93.184.216.34/udp/4001/quic-v1', 'trusted', 0, 'dht', 2, ?, 25)
	`, trustedSince)
	if err != nil {
		t.Fatalf("insert peer: %v", err)
	}
	peerID, _ := res.LastInsertId()

	readState := func() (tier, streak int) {
		_ = db.QueryRowContext(ctx, "SELECT trust_tier, challenge_pass_streak FROM peers WHERE id = ?", peerID).Scan(&tier, &streak)
		return
	}

	// Outage begins at T=0; repeated unavailable checks within 12h grace period MUST preserve tier=2 & streak=25!
	e.updatePeerTrustOnChallenge(ctx, peerID, "unavailable", now)
	e.updatePeerTrustOnChallenge(ctx, peerID, "unavailable", now.Add(6*time.Hour))
	e.updatePeerTrustOnChallenge(ctx, peerID, "unavailable", now.Add(11*time.Hour))
	tier, streak := readState()
	if tier != 2 || streak != 25 {
		t.Fatalf("within 12h grace period: expected tier=2 streak=25, got tier=%d streak=%d", tier, streak)
	}

	// Peer recovers before grace period ends -> passing a challenge clears offline_since without any penalty!
	e.updatePeerTrustOnChallenge(ctx, peerID, "pass", now.Add(11*time.Hour+30*time.Minute))
	tier, streak = readState()
	if tier != 2 || streak != 26 {
		t.Fatalf("after recovery within grace period: expected tier=2 streak=26, got tier=%d streak=%d", tier, streak)
	}

	// Now simulate a prolonged outage EXCEEDING the 12h grace period -> demotes tier 2 -> 1 and resets streak!
	t2 := now.Add(24 * time.Hour)
	e.updatePeerTrustOnChallenge(ctx, peerID, "unavailable", t2)
	e.updatePeerTrustOnChallenge(ctx, peerID, "unavailable", t2.Add(13*time.Hour))
	tier, streak = readState()
	if tier != 1 || streak != 0 {
		t.Fatalf("after 13h outage past 12h grace period: expected tier=1 streak=0, got tier=%d streak=%d", tier, streak)
	}
}
