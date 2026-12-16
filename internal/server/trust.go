package server

import (
	"context"
	crypto_rand "crypto/rand"
	"database/sql"
	"log"
	"math/big"
	"time"
)

const (
	// DefaultAdoptionStages is the number of randomized verification checkpoints
	// a DHT peer must pass before promotion to trusted:
	//   Stages 0..(N-2): unpredictable 32-byte Proof-of-Storage challenges
	//   Stage  N-1:      full 100% retrieval + BLAKE3 verification of all test pieces
	DefaultAdoptionStages = 3

	// AdoptionChallengesPerPiece is the number of random 32-byte offsets sampled
	// per test piece during StartAdoptionTest for intermediate surprise checks.
	AdoptionChallengesPerPiece = 4

	// TrustTierMax is the veteran tier where DHT peers reach full/unlimited quota.
	TrustTierMax = 4

	// TrustTierQuarantined indicates a DHT peer with repeated cryptographic
	// challenge failures; no new outbound pieces will be assigned to it.
	TrustTierQuarantined = -1

	// MaxCryptoFailsBeforeQuarantine is the number of cryptographic challenge
	// mismatches ("fail") after which a DHT peer is quarantined from new uploads.
	MaxCryptoFailsBeforeQuarantine = 3

	sqliteTimeFormat = "2006-01-02 15:04:05"
)

// TrustTierRule defines the sustained tenure, consecutive challenge pass
// streak, and maximum piece quota for one tier in the graduated trust ramp.
type TrustTierRule struct {
	Tier          int
	MinAge        time.Duration
	MinPassStreak int
	MaxPieces     int64 // 0 means unlimited (subject to peer max_storage_size)
}

// defaultTrustTiers ramps DHT peers gradually from 1 GiB (4 x 256MB) up to full
// quota over 14 days of sustained Proof-of-Storage honesty.
var defaultTrustTiers = []TrustTierRule{
	{Tier: 0, MinAge: 0, MinPassStreak: 0, MaxPieces: 4},                    // 1 GiB probationary
	{Tier: 1, MinAge: 24 * time.Hour, MinPassStreak: 5, MaxPieces: 16},      // 4 GiB after 1 day + 5 passes
	{Tier: 2, MinAge: 72 * time.Hour, MinPassStreak: 20, MaxPieces: 64},     // 16 GiB after 3 days + 20 passes
	{Tier: 3, MinAge: 7 * 24 * time.Hour, MinPassStreak: 60, MaxPieces: 256}, // 64 GiB after 7 days + 60 passes
	{Tier: 4, MinAge: 14 * 24 * time.Hour, MinPassStreak: 150, MaxPieces: 0}, // Full/unlimited after 14 days + 150 passes
}

// DefaultTrustTiers returns a copy of the default production 14-day trust ramp.
func DefaultTrustTiers() []TrustTierRule {
	out := make([]TrustTierRule, len(defaultTrustTiers))
	copy(out, defaultTrustTiers)
	return out
}

func resolveTrustTiers(rules []TrustTierRule) []TrustTierRule {
	if len(rules) == 0 {
		return defaultTrustTiers
	}
	return rules
}

// cryptoRandInt64Range returns a cryptographically uniform integer in [minVal, maxVal].
func cryptoRandInt64Range(minVal, maxVal int64) int64 {
	if maxVal <= minVal {
		return minVal
	}
	span := maxVal - minVal + 1
	n, err := crypto_rand.Int(crypto_rand.Reader, big.NewInt(span))
	if err != nil {
		return minVal + span/2
	}
	return minVal + n.Int64()
}

// cryptoRandIntn returns a cryptographically uniform integer in [0, n).
func cryptoRandIntn(n int) int {
	if n <= 1 {
		return 0
	}
	v, err := crypto_rand.Int(crypto_rand.Reader, big.NewInt(int64(n)))
	if err != nil {
		return 0
	}
	return int(v.Int64())
}

// JitteredDuration returns a cryptographically randomized duration in
// [base/2, base + base/2] around base so challenge workers do not fire on a
// predictable fixed heartbeat.
func JitteredDuration(base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	half := int64(base / 2)
	if half <= 0 {
		return base
	}
	return time.Duration(cryptoRandInt64Range(half, int64(base)+half))
}

// NextAdoptionCheckDelay computes a cryptographically randomized delay before
// the given adoption stage fires, based on a period in minutes.
func NextAdoptionCheckDelay(basePeriodMinutes, stage, totalStages int) time.Duration {
	if basePeriodMinutes <= 0 {
		return 0
	}
	return NextAdoptionCheckDelayDuration(time.Duration(basePeriodMinutes)*time.Minute, stage, totalStages)
}

// NextAdoptionCheckDelayDuration computes a cryptographically randomized delay
// before the given adoption stage fires, making both intermediate Proof-of-Storage
// checks and the final full-retrieval deadline unpredictable to the remote peer.
//
// Across DefaultAdoptionStages (3), the total adoption duration spans a random
// window between 1.0x and 2.2x of basePeriod:
//   - Stage 0 (first surprise challenge):  [25%, 55%] of basePeriod
//   - Intermediate stages:                 [35%, 75%] of basePeriod
//   - Final stage (full piece retrieval):  [40%, 90%] of basePeriod
func NextAdoptionCheckDelayDuration(basePeriod time.Duration, stage, totalStages int) time.Duration {
	if basePeriod <= 0 {
		return 0
	}
	if totalStages <= 0 {
		totalStages = DefaultAdoptionStages
	}

	var minPct, maxPct int64
	switch {
	case stage <= 0:
		minPct, maxPct = 25, 55
	case stage >= totalStages-1:
		minPct, maxPct = 40, 90
	default:
		minPct, maxPct = 35, 75
	}

	minNs := int64(basePeriod) * minPct / 100
	maxNs := int64(basePeriod) * maxPct / 100
	return time.Duration(cryptoRandInt64Range(minNs, maxNs))
}

// EvaluateTrustTier computes the highest graduated trust tier earned using the
// default production schedule.
func EvaluateTrustTier(trustedSince time.Time, passStreak int, now time.Time) int {
	return EvaluateTrustTierWithRules(defaultTrustTiers, trustedSince, passStreak, now)
}

// EvaluateTrustTierWithRules computes the highest graduated trust tier earned
// using the supplied tier schedule.
func EvaluateTrustTierWithRules(rules []TrustTierRule, trustedSince time.Time, passStreak int, now time.Time) int {
	if trustedSince.IsZero() || passStreak < 0 {
		return 0
	}
	age := now.Sub(trustedSince)
	if age < 0 {
		age = 0
	}

	tiers := resolveTrustTiers(rules)
	earned := 0
	for i, req := range tiers {
		tierNum := req.Tier
		if tierNum == 0 && i > 0 {
			tierNum = i
		}
		if age >= req.MinAge && passStreak >= req.MinPassStreak {
			earned = tierNum
		}
	}
	return earned
}

// TrustTierQuotaBytes returns the byte cap for a tier under the default schedule.
func TrustTierQuotaBytes(tier int, pieceSize int64) int64 {
	return TrustTierQuotaBytesWithRules(defaultTrustTiers, tier, pieceSize)
}

// TrustTierQuotaBytesWithRules returns the byte cap for a given graduated trust
// tier under the supplied tier schedule (0 = unlimited, -1 = quarantined).
func TrustTierQuotaBytesWithRules(rules []TrustTierRule, tier int, pieceSize int64) int64 {
	if tier < 0 {
		return -1
	}
	if pieceSize <= 0 {
		pieceSize = 256 * 1024 * 1024
	}
	tiers := resolveTrustTiers(rules)
	if tier >= len(tiers) {
		return 0 // Veteran tier: unlimited
	}
	maxPieces := tiers[tier].MaxPieces
	if maxPieces <= 0 {
		return 0
	}
	return maxPieces * pieceSize
}

// EffectivePeerQuotaBytes computes the effective outbound byte quota for a
// trusted peer using the default trust schedule.
func EffectivePeerQuotaBytes(isManual bool, source string, trustTier int, maxStorageGB int64, pieceSize int64) int64 {
	return EffectivePeerQuotaBytesWithRules(defaultTrustTiers, isManual, source, trustTier, maxStorageGB, pieceSize)
}

// EffectivePeerQuotaBytesWithRules computes the effective outbound byte quota
// for a trusted peer using the supplied trust tier schedule.
//   - Manually configured peers (isManual == true or source != "dht") are
//     governed solely by maxStorageGB (0 = unlimited).
//   - DHT-adopted peers are subject to the graduated trust ramp, taking the
//     stricter of their current trust-tier quota and maxStorageGB (if set).
//
// Return values:
//   - > 0 : maximum outbound bytes allowed
//   - == 0: unlimited
//   - < 0 : quarantined (do not assign new outbound pieces)
func EffectivePeerQuotaBytesWithRules(rules []TrustTierRule, isManual bool, source string, trustTier int, maxStorageGB int64, pieceSize int64) int64 {
	var configuredBytes int64
	if maxStorageGB > 0 {
		configuredBytes = maxStorageGB * 1024 * 1024 * 1024
	}

	if isManual || source != "dht" {
		return configuredBytes
	}

	tierCap := TrustTierQuotaBytesWithRules(rules, trustTier, pieceSize)
	if tierCap < 0 {
		return -1
	}
	if tierCap == 0 {
		return configuredBytes
	}
	if configuredBytes > 0 && configuredBytes < tierCap {
		return configuredBytes
	}
	return tierCap
}

func formatSQLiteTime(t time.Time) string {
	return t.UTC().Format(sqliteTimeFormat)
}

func parseSQLiteTime(raw string) time.Time {
	if raw == "" {
		return time.Time{}
	}
	for _, layout := range []string{sqliteTimeFormat, time.RFC3339, "2006-01-02T15:04:05Z"} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

// updatePeerTrustOnChallenge adjusts a peer's challenge pass streak, failure
// count, and graduated trust tier in response to a Proof-of-Storage result.
func (e *Engine) updatePeerTrustOnChallenge(ctx context.Context, peerID int64, status string, now time.Time) {
	if e.DB == nil {
		return
	}

	var isManual int
	var source string
	var trustTier, passStreak, failCount int
	var trustedSince sql.NullString
	var firstSeen sql.NullString
	var offlineSince sql.NullString

	err := e.DB.QueryRowContext(ctx, `
		SELECT is_manual, source, trust_tier, challenge_pass_streak, challenge_fail_count, trusted_since, first_seen, offline_since
		FROM peers WHERE id = ?
	`, peerID).Scan(&isManual, &source, &trustTier, &passStreak, &failCount, &trustedSince, &firstSeen, &offlineSince)
	if err != nil {
		return
	}

	isDHTPeer := isManual == 0 && source == "dht"
	since := parseSQLiteTime(trustedSince.String)
	if since.IsZero() {
		since = parseSQLiteTime(firstSeen.String)
	}

	switch status {
	case "pass":
		passStreak++
		newTier := trustTier
		if isDHTPeer && trustTier >= 0 {
			evaluated := EvaluateTrustTierWithRules(e.TrustTiers, since, passStreak, now.UTC())
			if evaluated > newTier {
				newTier = evaluated
				log.Printf("TrustRamp: Peer %d promoted to trust_tier=%d (streak=%d)", peerID, newTier, passStreak)
			}
		}
		_, _ = e.DB.ExecContext(ctx,
			"UPDATE peers SET challenge_pass_streak = ?, trust_tier = ?, offline_since = NULL, last_seen = CURRENT_TIMESTAMP WHERE id = ?",
			passStreak, newTier, peerID)

	case "ok":
		// Successful upload/contact clears any offline grace-period tracking.
		_, _ = e.DB.ExecContext(ctx,
			"UPDATE peers SET offline_since = NULL, last_seen = CURRENT_TIMESTAMP WHERE id = ?",
			peerID)

	case "fail":
		// Cryptographic proof that the peer returned wrong/corrupted bytes (no grace period).
		passStreak = 0
		failCount++
		newTier := trustTier
		if isDHTPeer {
			if failCount >= MaxCryptoFailsBeforeQuarantine {
				newTier = TrustTierQuarantined
				log.Printf("TrustRamp: Peer %d QUARANTINED after %d cryptographic challenge failures", peerID, failCount)
			} else {
				newTier = 0
				log.Printf("TrustRamp: Peer %d demoted to trust_tier=0 after cryptographic challenge failure (%d/%d)", peerID, failCount, MaxCryptoFailsBeforeQuarantine)
			}
		}
		_, _ = e.DB.ExecContext(ctx,
			"UPDATE peers SET challenge_pass_streak = ?, challenge_fail_count = ?, trust_tier = ?, offline_since = NULL WHERE id = ?",
			passStreak, failCount, newTier, peerID)

	case "unavailable":
		// Swarm-relative liveness guard: do not punish a peer during our own local
		// connectivity outage. If we have >= 2 trusted peers and NO other trusted peer
		// has been reachable recently (within PeerGracePeriod or 10m), treat as local outage.
		if e.isLikelyLocalOutage(ctx, peerID, now) {
			if e.Verbose {
				log.Printf("TrustRamp: Skipping unavailability penalty for peer %d (all other trusted peers also unreachable — likely local outage)", peerID)
			}
			return
		}

		// Track when this outage started so brief hardware repairs / reboots
		// within PeerGracePeriod do not unfairly wipe a peer's trust tier.
		offAt := parseSQLiteTime(offlineSince.String)
		if offAt.IsZero() {
			offAt = now.UTC()
			_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET offline_since = ? WHERE id = ?", formatSQLiteTime(offAt), peerID)
		}

		if e.PeerGracePeriod > 0 && now.UTC().Sub(offAt) < e.PeerGracePeriod {
			if e.Verbose {
				log.Printf("TrustRamp: Peer %d unavailable (%s / %s grace period) — preserving trust_tier=%d",
					peerID, now.UTC().Sub(offAt).Round(time.Second), e.PeerGracePeriod, trustTier)
			}
			return
		}

		// Grace period elapsed: reset streak and step down one tier (floored at 0)
		// so prolonged outages gradually reduce a peer's trust allocation.
		passStreak = 0
		newTier := trustTier
		if isDHTPeer && newTier > 0 {
			newTier--
			log.Printf("TrustRamp: Peer %d stepped down to trust_tier=%d after unavailability past grace period", peerID, newTier)
		}
		_, _ = e.DB.ExecContext(ctx,
			"UPDATE peers SET challenge_pass_streak = ?, trust_tier = ? WHERE id = ?",
			passStreak, newTier, peerID)
	}
}

// isLikelyLocalOutage returns true when we have at least one other trusted peer
// and NONE of those other trusted peers have been observed reachable recently,
// indicating our own network connection is likely down rather than the remote peer.
func (e *Engine) isLikelyLocalOutage(ctx context.Context, excludePeerID int64, now time.Time) bool {
	if e.DB == nil {
		return false
	}
	var otherTrusted int
	if err := e.DB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM peers WHERE status = 'trusted' AND id != ?",
		excludePeerID,
	).Scan(&otherTrusted); err != nil || otherTrusted == 0 {
		return false // Only 1 trusted peer (or query error): cannot distinguish via swarm
	}

	window := e.PeerGracePeriod
	if window <= 0 {
		window = 10 * time.Minute
	}
	cutoff := formatSQLiteTime(now.UTC().Add(-window))

	var recentHealthy int
	if err := e.DB.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM peers
		WHERE status = 'trusted'
		  AND id != ?
		  AND last_seen IS NOT NULL
		  AND last_seen >= ?
		  AND offline_since IS NULL
	`, excludePeerID, cutoff).Scan(&recentHealthy); err != nil {
		return false
	}
	return recentHealthy == 0
}
