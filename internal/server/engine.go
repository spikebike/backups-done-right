package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"p2p-backup/internal/config"

	"github.com/klauspost/reedsolomon"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"golang.org/x/time/rate"
	"lukechampine.com/blake3"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
)

// Engine handles the core server logic for receiving and storing blobs.
type Engine struct {
	DB                         *sql.DB
	SQLitePath                 string
	BlobStoreDir               string
	SpoolDir                   string
	QueueDir                   string
	BlobStore                  BlobStore
	DataShards                 int
	ParityShards               int
	Verbose                    bool
	ExtraVerbose               bool
	ShardSize                  int64
	Host                       host.Host
	ListenAddress              string
	KeepLocalCopy              bool
	KeepDeletedMinutes         int
	KeepMetadataMinutes        int
	PurgeClientDays            int
	DisableClientDelete        bool
	WasteThreshold             float64
	GCIntervalMinutes          int
	SelfBackupIntervalMinutes  int
	PeerEvictionHours          int
	PeerEvictionDuration       time.Duration
	PeerGracePeriod            time.Duration
	MaxStorageBytes            int64
	UntrustedPeerUploadLimitMB int64
	BasePieceBuffer            int
	ChallengesPerPiece         int
	AdminPublicKey             string
	AdminPQPublicKey           string
	PQTLSCert                  tls.Certificate
	PQKeyFingerprint           string
	pqKeyCache                 sync.Map // pubKeyHex -> pinned ML-DSA-87 fingerprint
	ContactInfo                string
	StandaloneMode             bool
	ConfigPath                 string
	// Automatic Adoption & Graduated Trust
	AdoptionEnabled         bool
	AdoptionPeriodMinutes   int
	AdoptionPeriod          time.Duration // Overrides AdoptionPeriodMinutes when > 0
	AdoptionStages          int
	AdoptionChallengePieces int
	AdoptionPollInterval    time.Duration
	TrustTiers              []TrustTierRule
	// Bilateral Storage Contracts
	ContractInitialPieces   int
	ContractInitialDuration time.Duration
	ContractMaxDuration     time.Duration
	ContractRenewalNotice    int     // Percentage (1-50, default 25)
	ContractCheckInterval    time.Duration
	ContractMinUptimePct     int     // Default 90 (10% allowed downtime per contract term)
	ContractMaxCryptoFailPct float64 // Default 0.1 (0.1% bitrot tolerance before demotion/quarantine)
	ContractDecoyRenewals    int     // Max secret decoy renewals before trusting new DHT peers with real shards (0 = disabled)
	// Worker Intervals & Auto-Seal
	OutboundInterval     time.Duration
	ChallengeInterval    time.Duration
	ChallengeCooldown    time.Duration // Per-peer cooldown after a passed challenge (0 = disabled)
	DiscoveryInterval    time.Duration
	RepairInterval       time.Duration
	SealIdleDuration     time.Duration
	MaxOpenShardDuration time.Duration
	StreamIdleTimeout    time.Duration // Keep-alive idle timeout on /tbr/stream/2.0.0 (default 60s)
	// Bandwidth Throttling
	UploadLimiter   *rate.Limiter
	DownloadLimiter *rate.Limiter
	// Discovery & Placement
	BootstrapPeers             []string
	DHTProtocolPrefix          string
	PeerMinRTTMs               float64
	PeerPreferLowestRTT        bool
	PeerSubnetIPv4Bits         int
	PeerSubnetIPv6Bits         int
	PeerRequireSubnetDiversity bool
	PreferredTransport         string
	PingPeerFunc               func(ctx context.Context, pid peer.ID) (time.Duration, error)
	PullPieceFunc              func(ctx context.Context, peerID int64, checksumHex string, out io.Writer) error // Optional test override for PullPiece
	ChallengePieceFunc         func(ctx context.Context, peerID int64, pieceHash []byte, offset uint64) ([]byte, error) // Optional test override for ChallengePiece
	// Peer Management
	LocalPeerNode         rpc.PeerNode
	ActivePeers           map[int64]rpc.PeerNode
	ActivePeersMu         sync.RWMutex
	StartTime             time.Time
	MasterKey             []byte
	mu                     sync.Mutex // Protects pendingItems and shard reservation
	pendingItems           map[string]rpc.Metadata
	activeShardID          int64
	activeShardSize        int64
	activeShardOpenedAt    time.Time
	activeShardLastWriteAt time.Time
	inFlightShardWrites    map[int64]int
	pendingSealShards      map[int64]bool
	wg                     sync.WaitGroup
	streamSemaphore        chan struct{}
	outboundWake           chan struct{}
	outboundScanMu         sync.Mutex
	outboundPeerMu         sync.Mutex
	outboundPeerQueues     map[int64]*peerUploadQueue
	outboundActiveWG       sync.WaitGroup
	gcMu                   sync.Mutex // Prevents concurrent overlapping GC sweeps
	pendingInboundStreams  sync.Map
	StreamBufferPool      sync.Pool
	DHT                   *dht.IpfsDHT // Shared DHT for peer lookups
	PeersAdopted          atomic.Int64 // Total peers promoted to trusted via AdoptionWorker since startup
}

// EngineConfig holds all configuration parameters for the server Engine.
type EngineConfig struct {
	DB                         *sql.DB
	ConfigPath                 string
	SQLitePath                 string
	BlobStoreDir               string
	SpoolDir                   string
	QueueDir                   string
	S3Config                   config.S3Config
	DataShards                 int
	ParityShards               int
	ShardSize                  int64
	KeepLocalCopy              bool
	P2PHost                    host.Host
	ListenAddress              string
	UntrustedPeerUploadLimitMB int
	Verbose                    bool
	ExtraVerbose               bool
	ChallengesPerPiece         int
	KeepDeletedMinutes         int
	KeepMetadataMinutes        int
	PurgeClientDays            int
	DisableClientDelete        bool
	WasteThreshold             float64
	GCIntervalMinutes          int
	SelfBackupIntervalMinutes  int
	PeerEvictionHours          int
	PeerEvictionDuration       time.Duration // Overrides PeerEvictionHours when > 0 (default 24h)
	PeerGracePeriod            time.Duration // Offline grace period before trust-tier demotion (default 12h)
	BasePieceBuffer            int
	MaxStorageGB               int
	MaxUploadKBPS              int
	MaxDownloadKBPS            int
	MasterKey                  []byte
	PQTLSCert                  tls.Certificate
	PQKeyFingerprint           string
	AdminPublicKey             string
	AdminPQPublicKey           string
	ContactInfo                string
	MaxConcurrentStreams       int
	StandaloneMode             bool
	AdoptionEnabled         bool
	AdoptionPeriodMinutes   int
	AdoptionPeriod          time.Duration // Overrides AdoptionPeriodMinutes when > 0
	AdoptionStages          int
	AdoptionChallengePieces int
	AdoptionPollInterval    time.Duration
	TrustTiers              []TrustTierRule
	ContractInitialPieces   int
	ContractInitialDuration time.Duration
	ContractMaxDuration     time.Duration
	ContractRenewalNotice    int
	ContractCheckInterval    time.Duration
	ContractMinUptimePct     int
	ContractMaxCryptoFailPct float64
	ContractDecoyRenewals    int
	OutboundInterval        time.Duration
	ChallengeInterval       time.Duration
	ChallengeCooldown       time.Duration
	DiscoveryInterval       time.Duration
	RepairInterval          time.Duration
	SealIdleDuration        time.Duration
	MaxOpenShardDuration    time.Duration
	BootstrapPeers             []string
	DHTProtocolPrefix          string
	PeerMinRTTMs               float64
	PeerPreferLowestRTT        bool
	PeerSubnetIPv4Bits         int
	PeerSubnetIPv6Bits         int
	PeerRequireSubnetDiversity bool
	PreferredTransport         string
	PingPeerFunc               func(ctx context.Context, pid peer.ID) (time.Duration, error)
	PullPieceFunc              func(ctx context.Context, peerID int64, checksumHex string, out io.Writer) error // Optional test override for PullPiece
	ChallengePieceFunc         func(ctx context.Context, peerID int64, pieceHash []byte, offset uint64) ([]byte, error) // Optional test override for ChallengePiece
}

// NewEngine creates a new server Engine from the provided configuration.
func NewEngine(cfg EngineConfig) *Engine {
	if cfg.UntrustedPeerUploadLimitMB <= 0 {
		cfg.UntrustedPeerUploadLimitMB = 1024
	}
	if cfg.DataShards <= 0 {
		cfg.DataShards = 10
	}
	if cfg.ParityShards < 0 {
		cfg.ParityShards = 4
	}
	if cfg.ShardSize <= 0 {
		cfg.ShardSize = int64(cfg.DataShards) * 256 * 1024 * 1024 // Default piece size to 256MB
	}
	if cfg.ShardSize < int64(cfg.DataShards) {
		cfg.ShardSize = int64(cfg.DataShards)
	}
	if cfg.MaxConcurrentStreams <= 0 {
		cfg.MaxConcurrentStreams = p2p.DefaultMaxConcurrentStreams()
	}
	if cfg.ChallengesPerPiece <= 0 {
		if cfg.KeepLocalCopy {
			cfg.ChallengesPerPiece = 8
		} else {
			cfg.ChallengesPerPiece = 16 // Double pre-sampled challenges when local copy is deleted after P2P sync
		}
	}
	if cfg.WasteThreshold <= 0 {
		cfg.WasteThreshold = 0.25 // Repack sealed shards when >= 25% wasted (< 75% live)
	}
	if cfg.GCIntervalMinutes <= 0 {
		cfg.GCIntervalMinutes = 60 // 60 minutes default
	}
	if cfg.SelfBackupIntervalMinutes <= 0 {
		cfg.SelfBackupIntervalMinutes = 60 // 1 hour
	}
	if cfg.PeerEvictionHours <= 0 {
		cfg.PeerEvictionHours = 24 // 24 hours default
	}
	if cfg.BasePieceBuffer <= 0 {
		cfg.BasePieceBuffer = 4 // Default 4 pieces buffer
	}
	if cfg.KeepMetadataMinutes <= 0 {
		cfg.KeepMetadataMinutes = 60 * 24 * 30 // 30 days default
	}

	spoolDir := cfg.SpoolDir
	if spoolDir == "" {
		spoolDir = filepath.Join(cfg.BlobStoreDir, "spool")
	}

	var maxBytes int64
	if cfg.MaxStorageGB > 0 {
		maxBytes = int64(cfg.MaxStorageGB) * 1024 * 1024 * 1024
	}

	var uploadLimiter, downloadLimiter *rate.Limiter
	if cfg.MaxUploadKBPS > 0 {
		uploadLimiter = rate.NewLimiter(rate.Limit(cfg.MaxUploadKBPS*1024), cfg.MaxUploadKBPS*1024)
	}
	if cfg.MaxDownloadKBPS > 0 {
		downloadLimiter = rate.NewLimiter(rate.Limit(cfg.MaxDownloadKBPS*1024), cfg.MaxDownloadKBPS*1024)
	}

	var primaryBlobStore BlobStore
	if cfg.S3Config.Enabled {
		bs, err := NewS3BlobStore(cfg.S3Config)
		if err != nil {
			log.Fatalf("Failed to initialize S3 BlobStore: %v", err)
		}
		primaryBlobStore = bs
	} else {
		primaryBlobStore = NewLocalBlobStore(cfg.BlobStoreDir)
	}

	spoolBlobStore := NewLocalBlobStore(spoolDir)
	blobStore := NewLayeredBlobStore(primaryBlobStore, spoolBlobStore)

	adoptionPeriod := cfg.AdoptionPeriod
	if adoptionPeriod <= 0 && cfg.AdoptionPeriodMinutes > 0 {
		adoptionPeriod = time.Duration(cfg.AdoptionPeriodMinutes) * time.Minute
	}
	adoptionStages := cfg.AdoptionStages
	if adoptionStages <= 0 {
		adoptionStages = DefaultAdoptionStages
	}
	adoptionPoll := cfg.AdoptionPollInterval
	if adoptionPoll <= 0 {
		adoptionPoll = time.Minute
	}
	outboundInterval := cfg.OutboundInterval
	if outboundInterval <= 0 {
		outboundInterval = 60 * time.Second
	}
	challengeInterval := cfg.ChallengeInterval
	if challengeInterval <= 0 {
		challengeInterval = time.Minute
	}
	discoveryInterval := cfg.DiscoveryInterval
	if discoveryInterval <= 0 {
		discoveryInterval = 15 * time.Minute
	}
	repairInterval := cfg.RepairInterval
	if repairInterval <= 0 {
		repairInterval = 15 * time.Minute
	}
	evictionDur := cfg.PeerEvictionDuration
	if evictionDur <= 0 {
		if cfg.PeerEvictionHours > 0 {
			evictionDur = time.Duration(cfg.PeerEvictionHours) * time.Hour
		} else {
			evictionDur = 24 * time.Hour
		}
	}
	gracePeriod := cfg.PeerGracePeriod
	if gracePeriod < 0 {
		gracePeriod = 0
	} else if gracePeriod == 0 && cfg.PeerEvictionDuration == 0 && cfg.PeerEvictionHours == 0 {
		gracePeriod = 12 * time.Hour
	} else if gracePeriod == 0 && evictionDur > 0 {
		gracePeriod = evictionDur / 2
	}
	trustTiers := cfg.TrustTiers
	if len(trustTiers) == 0 {
		trustTiers = DefaultTrustTiers()
	}
	contractInitialPieces := cfg.ContractInitialPieces
	if contractInitialPieces <= 0 {
		contractInitialPieces = 4
	}
	contractInitialDur := cfg.ContractInitialDuration
	if contractInitialDur <= 0 {
		contractInitialDur = 24 * time.Hour
	}
	contractMaxDur := cfg.ContractMaxDuration
	if contractMaxDur <= 0 {
		contractMaxDur = 30 * 24 * time.Hour
	}
	if contractMaxDur < contractInitialDur {
		contractMaxDur = contractInitialDur
	}
	contractRenewalNotice := cfg.ContractRenewalNotice
	if contractRenewalNotice <= 0 || contractRenewalNotice > 50 {
		contractRenewalNotice = 25
	}
	contractCheckInterval := cfg.ContractCheckInterval
	if contractCheckInterval <= 0 {
		contractCheckInterval = 5 * time.Minute
	}
	contractMinUptimePct := cfg.ContractMinUptimePct
	if contractMinUptimePct <= 0 || contractMinUptimePct >= 100 {
		contractMinUptimePct = 90 // 10% allowed downtime per contract term
	}
	contractMaxCryptoFailPct := cfg.ContractMaxCryptoFailPct
	if contractMaxCryptoFailPct <= 0 {
		contractMaxCryptoFailPct = 0.1 // 0.1% tolerated isolated sector corruption
	}

	return &Engine{
		DB:                         cfg.DB,
		SQLitePath:                 cfg.SQLitePath,
		BlobStoreDir:               cfg.BlobStoreDir,
		SpoolDir:                   spoolDir,
		BlobStore:                  blobStore,
		QueueDir:                   cfg.QueueDir,
		DataShards:                 cfg.DataShards,
		ParityShards:               cfg.ParityShards,
		Verbose:                    cfg.Verbose,
		ExtraVerbose:               cfg.ExtraVerbose,
		ShardSize:                  cfg.ShardSize,
		Host:                       cfg.P2PHost,
		ListenAddress:              cfg.ListenAddress,
		KeepLocalCopy:              cfg.KeepLocalCopy,
		KeepDeletedMinutes:         cfg.KeepDeletedMinutes,
		KeepMetadataMinutes:        cfg.KeepMetadataMinutes,
		PurgeClientDays:            cfg.PurgeClientDays,
		DisableClientDelete:        cfg.DisableClientDelete,
		WasteThreshold:             cfg.WasteThreshold,
		GCIntervalMinutes:          cfg.GCIntervalMinutes,
		SelfBackupIntervalMinutes:  cfg.SelfBackupIntervalMinutes,
		PeerEvictionHours:          cfg.PeerEvictionHours,
		PeerEvictionDuration:       evictionDur,
		PeerGracePeriod:            gracePeriod,
		MaxStorageBytes:            maxBytes,
		BasePieceBuffer:            cfg.BasePieceBuffer,
		ChallengesPerPiece:         cfg.ChallengesPerPiece,
		UploadLimiter:              uploadLimiter,
		DownloadLimiter:            downloadLimiter,
		UntrustedPeerUploadLimitMB: int64(cfg.UntrustedPeerUploadLimitMB),
		ActivePeers:                make(map[int64]rpc.PeerNode),
		StartTime:                  time.Now(),
		MasterKey:                  cfg.MasterKey,
		PQTLSCert:                  cfg.PQTLSCert,
		PQKeyFingerprint:           cfg.PQKeyFingerprint,
		AdminPublicKey:             cfg.AdminPublicKey,
		AdminPQPublicKey:           cfg.AdminPQPublicKey,
		ContactInfo:                cfg.ContactInfo,
		StandaloneMode:             cfg.StandaloneMode,
		ConfigPath:                 cfg.ConfigPath,
		AdoptionEnabled:            cfg.AdoptionEnabled,
		AdoptionPeriodMinutes:      cfg.AdoptionPeriodMinutes,
		AdoptionPeriod:             adoptionPeriod,
		AdoptionStages:             adoptionStages,
		AdoptionChallengePieces:    cfg.AdoptionChallengePieces,
		AdoptionPollInterval:       adoptionPoll,
		TrustTiers:                 trustTiers,
		ContractInitialPieces:      contractInitialPieces,
		ContractInitialDuration:    contractInitialDur,
		ContractMaxDuration:        contractMaxDur,
		ContractRenewalNotice:      contractRenewalNotice,
		ContractCheckInterval:      contractCheckInterval,
		ContractMinUptimePct:       contractMinUptimePct,
		ContractMaxCryptoFailPct:   contractMaxCryptoFailPct,
		ContractDecoyRenewals:      cfg.ContractDecoyRenewals,
		OutboundInterval:           outboundInterval,
		ChallengeInterval:          challengeInterval,
		ChallengeCooldown:          cfg.ChallengeCooldown,
		DiscoveryInterval:          discoveryInterval,
		RepairInterval:             repairInterval,
		SealIdleDuration:           cfg.SealIdleDuration,
		MaxOpenShardDuration:       cfg.MaxOpenShardDuration,
		BootstrapPeers:             cfg.BootstrapPeers,
		DHTProtocolPrefix:          cfg.DHTProtocolPrefix,
		PeerMinRTTMs:               cfg.PeerMinRTTMs,
		PeerPreferLowestRTT:        cfg.PeerPreferLowestRTT,
		PeerSubnetIPv4Bits:         cfg.PeerSubnetIPv4Bits,
		PeerSubnetIPv6Bits:         cfg.PeerSubnetIPv6Bits,
		PeerRequireSubnetDiversity: cfg.PeerRequireSubnetDiversity,
		PreferredTransport:         p2p.NormalizePreferredTransport(cfg.PreferredTransport),
		PingPeerFunc:               cfg.PingPeerFunc,
		PullPieceFunc:              cfg.PullPieceFunc,
		ChallengePieceFunc:         cfg.ChallengePieceFunc,
		pendingItems:               make(map[string]rpc.Metadata),
		inFlightShardWrites:        make(map[int64]int),
		pendingSealShards:          make(map[int64]bool),
		streamSemaphore:            make(chan struct{}, cfg.MaxConcurrentStreams),
		outboundWake:               make(chan struct{}, 1),
		outboundPeerQueues:         make(map[int64]*peerUploadQueue),
		StreamBufferPool: sync.Pool{
			New: func() any {
				return make([]byte, 4*1024*1024) // 4MB buffer specifically for io.CopyBuffer
			},
		},
	}
}

// PreferTCP reports whether this engine prefers TCP over QUIC for direct
// connections and bulk /tbr/stream/2.0.0 transfers.
func (e *Engine) PreferTCP() bool {
	return p2p.PreferTCP(e.PreferredTransport)
}

// PieceSize returns the per-piece byte size (ShardSize / DataShards), falling
// back to 256 MiB if unset.
func (e *Engine) PieceSize() int64 {
	if e.ShardSize > 0 && e.DataShards > 0 {
		return e.ShardSize / int64(e.DataShards)
	}
	return 256 * 1024 * 1024
}

// EffectiveAdoptionPeriod returns the configured adoption test baseline duration.
func (e *Engine) EffectiveAdoptionPeriod() time.Duration {
	if e.AdoptionPeriod > 0 {
		return e.AdoptionPeriod
	}
	if e.AdoptionPeriodMinutes > 0 {
		return time.Duration(e.AdoptionPeriodMinutes) * time.Minute
	}
	return 0
}

// NotifyOutbound wakes StartOutboundWorker immediately when new erasure-coded
// pieces are ready in QueueDir instead of waiting for the next poll tick.
func (e *Engine) NotifyOutbound() {
	if e.outboundWake == nil {
		return
	}
	select {
	case e.outboundWake <- struct{}{}:
	default:
	}
}

// hydrateActiveShardLocked loads any existing 'open' shard from SQLite into
// memory (e.g. after a server restart). Caller must hold e.mu.
func (e *Engine) hydrateActiveShardLocked(ctx context.Context, now time.Time) error {
	if e.activeShardID != 0 || e.DB == nil {
		return nil
	}
	var id, size int64
	var createdStr sql.NullString
	err := e.DB.QueryRowContext(ctx, "SELECT id, size, COALESCE(created_at, '') FROM shards WHERE status = 'open' ORDER BY id ASC LIMIT 1").Scan(&id, &size, &createdStr)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	e.activeShardID = id
	e.activeShardSize = size
	if size > 0 {
		openedAt := now
		if createdStr.Valid && createdStr.String != "" {
			if t, perr := time.Parse(time.RFC3339, createdStr.String); perr == nil {
				openedAt = t
			} else if t, perr := time.Parse(sqliteTimeFormat, createdStr.String); perr == nil {
				openedAt = t
			}
		}
		e.activeShardOpenedAt = openedAt
		e.activeShardLastWriteAt = now
	}
	return nil
}

// finishInFlightShardWritesLocked decrements in-flight stream counts for
// touched shards and launches sealShard for any sealed shard whose last
// writer just finished. Caller must hold e.mu.
func (e *Engine) finishInFlightShardWritesLocked(touched map[int64]struct{}) {
	for sid := range touched {
		if e.inFlightShardWrites[sid] > 1 {
			e.inFlightShardWrites[sid]--
			continue
		}
		delete(e.inFlightShardWrites, sid)
		if e.pendingSealShards[sid] {
			delete(e.pendingSealShards, sid)
			e.wg.Add(1)
			go e.sealShard(sid)
		}
	}
}

func (e *Engine) finishInFlightShardWrites(touched map[int64]struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.finishInFlightShardWritesLocked(touched)
}

// sealActiveShardLocked seals the currently open shard (if non-empty) and
// opens a fresh empty shard. Caller must hold e.mu.
func (e *Engine) sealActiveShardLocked(ctx context.Context) (int64, int64, error) {
	if err := e.hydrateActiveShardLocked(ctx, time.Now().UTC()); err != nil {
		return 0, 0, err
	}
	if e.activeShardID == 0 || e.activeShardSize == 0 {
		return 0, 0, nil
	}
	shardID := e.activeShardID
	sealedBytes := e.activeShardSize
	totalPieces := e.DataShards + e.ParityShards
	if _, err := e.DB.ExecContext(ctx, "UPDATE shards SET size = ?, status = 'sealed', total_pieces = ? WHERE id = ?", sealedBytes, totalPieces, shardID); err != nil {
		return 0, 0, err
	}
	res, err := e.DB.ExecContext(ctx, "INSERT INTO shards (status, size, sequence) VALUES ('open', 0, ?)", time.Now().Unix())
	if err != nil {
		return 0, 0, err
	}
	e.activeShardID, _ = res.LastInsertId()
	e.activeShardSize = 0
	e.activeShardOpenedAt = time.Time{}
	e.activeShardLastWriteAt = time.Time{}

	if e.inFlightShardWrites == nil {
		e.inFlightShardWrites = make(map[int64]int)
	}
	if e.pendingSealShards == nil {
		e.pendingSealShards = make(map[int64]bool)
	}
	if e.inFlightShardWrites[shardID] > 0 {
		// Wait for concurrent Phase 2 stream writes to finish before moving spool files.
		e.pendingSealShards[shardID] = true
	} else {
		e.wg.Add(1)
		go e.sealShard(shardID)
	}
	return shardID, sealedBytes, nil
}

// SealActiveShard seals the currently open shard (if it has buffered bytes)
// and triggers erasure coding + distribution to peers so tail data does not
// remain local-only until a full ShardSize boundary is reached.
func (e *Engine) SealActiveShard(ctx context.Context) (int64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	shardID, _, err := e.sealActiveShardLocked(ctx)
	return shardID, err
}

// CheckAutoSeal inspects the active open shard against SealIdleDuration and
// MaxOpenShardDuration and seals it if either threshold has elapsed.
// Returns (sealedShardID, reason, err) where reason is "idle", "max_age", or "".
func (e *Engine) CheckAutoSeal(ctx context.Context, now time.Time) (int64, string, error) {
	if e.SealIdleDuration <= 0 && e.MaxOpenShardDuration <= 0 {
		return 0, "", nil
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.hydrateActiveShardLocked(ctx, now); err != nil {
		return 0, "", err
	}
	if e.activeShardID == 0 || e.activeShardSize == 0 {
		return 0, "", nil
	}

	reason := ""
	if e.SealIdleDuration > 0 && !e.activeShardLastWriteAt.IsZero() && now.Sub(e.activeShardLastWriteAt) >= e.SealIdleDuration {
		reason = "idle"
	} else if e.MaxOpenShardDuration > 0 && !e.activeShardOpenedAt.IsZero() && now.Sub(e.activeShardOpenedAt) >= e.MaxOpenShardDuration {
		reason = "max_age"
	}
	if reason == "" {
		return 0, "", nil
	}

	shardID, sealedBytes, err := e.sealActiveShardLocked(ctx)
	if err != nil {
		return 0, "", err
	}
	if shardID > 0 {
		log.Printf("AutoSealWorker: Sealed open shard %d (%d bytes, reason=%s)", shardID, sealedBytes, reason)
	}
	return shardID, reason, nil
}

// StartAutoSealWorker periodically checks whether the active open shard has
// exceeded SealIdleDuration or MaxOpenShardDuration and seals it automatically
// so incremental backups replicate off-site without waiting to fill a full shard.
func (e *Engine) StartAutoSealWorker(ctx context.Context) {
	if e.SealIdleDuration <= 0 && e.MaxOpenShardDuration <= 0 {
		return
	}

	pollInterval := 30 * time.Second
	if e.SealIdleDuration > 0 && e.SealIdleDuration/2 < pollInterval {
		pollInterval = e.SealIdleDuration / 2
	}
	if e.MaxOpenShardDuration > 0 && e.MaxOpenShardDuration/2 < pollInterval {
		pollInterval = e.MaxOpenShardDuration / 2
	}
	if pollInterval < 50*time.Millisecond {
		pollInterval = 50 * time.Millisecond
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, _, err := e.CheckAutoSeal(ctx, time.Now().UTC()); err != nil {
				log.Printf("AutoSealWorker: check failed: %v", err)
			}
		}
	}
}

// AuditPeerPieces performs a single-RTT read-only existence check against
// peerID for every piece we believe it currently hosts (outbound_pieces with
// status='uploaded'). Any pieces the peer reports missing (e.g. after a
// hardware failure + bare-metal DB recovery onto an empty disk) are marked
// 'lost' immediately and queued for repair + re-upload back onto the swarm.
func (e *Engine) AuditPeerPieces(ctx context.Context, peerID int64) int {
	if e.DB == nil {
		return 0
	}

	rows, err := e.DB.QueryContext(ctx, `
		SELECT op.shard_id, op.piece_index, COALESCE(s.mirrored, 0),
		       COALESCE(NULLIF(op.piece_hash, ''), (SELECT pc.piece_hash FROM piece_challenges pc
		                 WHERE pc.shard_id = op.shard_id AND pc.piece_index = op.piece_index AND pc.peer_id = op.peer_id
		                 LIMIT 1), '') AS piece_hash
		FROM outbound_pieces op
		JOIN shards s ON s.id = op.shard_id
		WHERE op.peer_id = ? AND op.status = 'uploaded'
	`, peerID)
	if err != nil {
		return 0
	}

	type trackedPiece struct {
		shardID    int64
		pieceIndex int
		isMirrored bool
		pieceHash  string
	}
	var tracked []trackedPiece
	var auditMetas []rpc.Metadata
	for rows.Next() {
		var tp trackedPiece
		var mirrored int
		if err := rows.Scan(&tp.shardID, &tp.pieceIndex, &mirrored, &tp.pieceHash); err == nil && tp.pieceHash != "" {
			tp.isMirrored = mirrored == 1
			tracked = append(tracked, tp)
			auditMetas = append(auditMetas, rpc.Metadata{
				Hash: tp.pieceHash,
				Size: 0, // Size == 0 signals a read-only existence audit in OfferItems
				Type: 1,
			})
		}
	}
	rows.Close()

	if len(auditMetas) == 0 {
		return 0
	}

	auditCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	client, err := e.GetOrDialPeer(auditCtx, peerID)
	if err != nil {
		return 0
	}
	defer client.Close()

	missingIndices, err := client.OfferItems(auditCtx, auditMetas)
	if err != nil || len(missingIndices) == 0 {
		return 0
	}

	lostCount := 0
	hasMirroredLoss := false
	hasStandardLoss := false
	pieceSize := e.PieceSize()

	for _, idx := range missingIndices {
		if int(idx) < 0 || int(idx) >= len(tracked) {
			continue
		}
		tp := tracked[idx]
		res, err := e.DB.ExecContext(ctx,
			"UPDATE outbound_pieces SET status = 'lost' WHERE shard_id = ? AND piece_index = ? AND peer_id = ? AND status = 'uploaded'",
			tp.shardID, tp.pieceIndex, peerID)
		if err != nil {
			continue
		}
		if n, _ := res.RowsAffected(); n > 0 {
			lostCount++
			if tp.isMirrored {
				hasMirroredLoss = true
			} else {
				hasStandardLoss = true
			}
			_, _ = e.DB.ExecContext(ctx,
				"DELETE FROM piece_challenges WHERE shard_id = ? AND piece_index = ? AND peer_id = ?",
				tp.shardID, tp.pieceIndex, peerID)
			_, _ = e.DB.ExecContext(ctx,
				"UPDATE peers SET outbound_storage_size = MAX(0, outbound_storage_size - ?) WHERE id = ?",
				pieceSize, peerID)
		}
	}

	if lostCount > 0 {
		log.Printf("AuditPeerPieces: Peer %d is missing %d previously hosted piece(s); triggering immediate repair & re-replication.", peerID, lostCount)
		go func() {
			bgCtx := context.Background()
			if hasStandardLoss {
				e.TriggerRepair(bgCtx)
				e.TriggerOutbound(bgCtx)
			}
			if hasMirroredLoss {
				e.TriggerSyncMirrored(bgCtx)
			}
		}()
	}

	return lostCount
}

// ReconcileHostedShards verifies that every hosted_shards row still exists in
// the local BlobStore. After a hardware failure + DB recovery onto a blank disk,
// this purges stale metadata for wiped peer pieces and updates per-peer storage
// accounting so the reborn server does not report missing pieces as hosted.
func (e *Engine) ReconcileHostedShards(ctx context.Context) int {
	if e.DB == nil || e.BlobStore == nil {
		return 0
	}
	rows, err := e.DB.QueryContext(ctx, "SELECT hash, peer_id, size FROM hosted_shards")
	if err != nil {
		return 0
	}
	type hostedRow struct {
		hash   string
		peerID int64
		size   int64
	}
	var stale []hostedRow
	for rows.Next() {
		var r hostedRow
		if err := rows.Scan(&r.hash, &r.peerID, &r.size); err == nil {
			if _, statErr := e.BlobStore.Stat(ctx, "peer_"+r.hash); statErr != nil {
				stale = append(stale, r)
			}
		}
	}
	rows.Close()

	for _, r := range stale {
		_, _ = e.DB.ExecContext(ctx, "DELETE FROM hosted_shards WHERE hash = ? AND peer_id = ?", r.hash, r.peerID)
		_, _ = e.DB.ExecContext(ctx,
			"UPDATE peers SET current_storage_size = MAX(0, current_storage_size - ?), current_shards = MAX(0, current_shards - 1) WHERE id = ?",
			r.size, r.peerID)
	}
	if len(stale) > 0 {
		log.Printf("ReconcileHostedShards: removed %d missing hosted shard records from recovered DB", len(stale))
	}
	return len(stale)
}

// Wait blocks until all background tasks (like encoding and active per-peer
// outbound upload workers) are finished.
func (e *Engine) Wait() {
	e.wg.Wait()
	e.outboundActiveWG.Wait()
}

// AuthorizeAndCheckQuota verifies that a client is trusted and has enough quota.
func (e *Engine) AuthorizeAndCheckQuota(ctx context.Context, pubKeyHex string, incomingBytes int64) error {
	if pubKeyHex == "insecure-local-client" {
		return nil // Always allow insecure local testing
	}

	// Check if the caller is a known Peer (peers are allowed to backup their DBs to us)
	var isPeer bool
	err := e.DB.QueryRowContext(ctx, "SELECT 1 FROM peers WHERE public_key = ?", pubKeyHex).Scan(&isPeer)
	if err == nil {
		return nil // Peer is authorized (constrained by untrusted_peer_upload_limit during shard offer)
	}

	status, quota, current, err := e.AuthorizeClient(ctx, pubKeyHex)
	if err != nil {
		return err
	}

	if status != "trusted" {
		return fmt.Errorf("client %s is not trusted (status: %s)", pubKeyHex[:min(16, len(pubKeyHex))], status)
	}

	// quota == 0 means unlimited (consistent with peers.max_storage_size);
	// global server storage limits are still enforced separately.
	if quota > 0 && current+incomingBytes > quota {
		return fmt.Errorf("client quota exceeded: %d/%d MB", (current+incomingBytes)/(1024*1024), quota/(1024*1024))
	}

	return nil
}

// PrepareUpload checks which of the offered blobs the server already has.
// It returns an UploadPlan containing indices of blobs that need to be uploaded.
// OfferItems checks which of the offered items the server already has.
func (e *Engine) OfferItems(ctx context.Context, pubKey string, items []rpc.Metadata) (rpc.UploadPlan, error) {
	var totalSize int64
	for _, b := range items {
		totalSize += b.Size
	}

	// 1. Quota Check
	isClient, _ := e.isClient(ctx, pubKey)
	if isClient {
		if err := e.AuthorizeAndCheckQuota(ctx, pubKey, totalSize); err != nil {
			return rpc.UploadPlan{}, err
		}
	} else if pubKey != "" {
		// Peer reciprocity check if not client
		if err := e.checkPeerQuota(ctx, pubKey, totalSize); err != nil {
			return rpc.UploadPlan{}, err
		}
	}

	var plan rpc.UploadPlan
	if len(items) == 0 {
		return plan, nil
	}

	// 2. Existence Check (LOCKED for pendingItems update)
	e.mu.Lock()
	defer e.mu.Unlock()

	for i, item := range items {
		exists := false
		if isClient {
			exists = e.HasItem(ctx, item.Hash)
			if item.Size == 0 {
				// Read-only client existence probe (used by `client backup --dry-run`):
				// do not populate pendingItems or mutate blob_owners/ref_count/deleted_at.
				if !exists {
					plan.NeededIndices = append(plan.NeededIndices, int32(i))
				}
				continue
			}
		} else if item.Size == 0 {
			// Read-only peer existence audit (used when a peer reconnects after
			// an outage/hardware wipe to quickly detect all lost pieces in 1 RTT).
			peerID, _ := e.GetPeerIDByPubKey(ctx, pubKey)
			if peerID > 0 {
				var existsForPeer bool
				_ = e.DB.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hosted_shards WHERE hash = ? AND peer_id = ?)", item.Hash, peerID).Scan(&existsForPeer)
				exists = existsForPeer
			}
			if !exists {
				plan.NeededIndices = append(plan.NeededIndices, int32(i))
			}
			continue
		} else {
			// Peer existence and deduplication check
			var existsGlobally bool
			// Check if we have this hash anywhere in hosted_shards (from any peer)
			e.DB.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hosted_shards WHERE hash = ?)", item.Hash).Scan(&existsGlobally)

			if existsGlobally {
				peerID, _ := e.GetPeerIDByPubKey(ctx, pubKey)
				if peerID > 0 {
					// Use UPSERT to increment ref_count if already exists for this peer,
					// or insert a new record with ref_count=1 if it doesn't.
					_, err := e.DB.ExecContext(ctx,
						`INSERT INTO hosted_shards (hash, size, peer_id, is_special, piece_index, parent_shard_hash, sequence, total_pieces, ref_count)
						 VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
						 ON CONFLICT(hash, peer_id) DO UPDATE SET ref_count = ref_count + 1`,
						item.Hash, item.Size, peerID, item.IsSpecial, item.PieceIndex, item.ParentShardHash, item.SequenceNumber, item.TotalPieces)
					if err == nil {
						// Update peer metrics
						_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET current_storage_size = current_storage_size + ?, total_shards = total_shards + 1, current_shards = current_shards + 1 WHERE id = ?", item.Size, peerID)
						exists = true
					}
				}
			}
		}

		if !exists {
			plan.NeededIndices = append(plan.NeededIndices, int32(i))
			e.pendingItems[item.Hash] = item
		} else if isClient {
			// Record per-client ownership idempotently and keep ref_count exact
			// (avoids inflating ref_count on client reset and tracks shared dedup owners).
			_ = recordBlobOwnerExec(ctx, e.DB, item.Hash, pubKey)
		}
	}

	if e.Verbose {
		log.Printf("Offered %d items, requesting %d missing items from %s", len(items), len(plan.NeededIndices), pubKey)
	}

	return plan, nil
}

func (e *Engine) isClient(ctx context.Context, pubKey string) (bool, error) {
	if pubKey == "insecure-local-client" {
		return true, nil
	}
	var exists bool
	err := e.DB.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM clients WHERE public_key = ?)", pubKey).Scan(&exists)
	return exists, err
}

func (e *Engine) checkPeerQuota(ctx context.Context, pubKeyHex string, incomingSize int64) error {
	var peerID int64
	var status string
	var currentSize int64
	err := e.DB.QueryRowContext(ctx, "SELECT id, status, current_storage_size FROM peers WHERE public_key = ?", pubKeyHex).Scan(&peerID, &status, &currentSize)
	if err != nil {
		return fmt.Errorf("unregistered peer rejected: %w", err)
	}

	if status == "untrusted" {
		myPiecesOnPeer := e.CountUploadedPiecesForPeer(ctx, peerID)
		pieceSize := e.ShardSize / int64(e.DataShards)
		limitBytes := (int64(myPiecesOnPeer) + int64(e.BasePieceBuffer)) * pieceSize
		if currentSize+incomingSize > limitBytes {
			return fmt.Errorf("peer upload quota exceeded: %d bytes over limit", (currentSize+incomingSize)-limitBytes)
		}
	}
	return nil
}

// Hash returns a BLAKE3 hash of the data.
func (e *Engine) Hash(data []byte) []byte {
	return crypto.Hash(data)
}

// EnsureShardLocal ensures that all data piece files for a shard exist on local
// storage. If any are missing, it pulls a cryptographically random N pieces in
// parallel across all N+K holders (preventing slow or parity peers from dodging
// retrieval) with automatic standby failover and peer penalties.
func (e *Engine) EnsureShardLocal(ctx context.Context, shardID int64) error {
	return e.ensureShardLocal(ctx, shardID, false)
}

// EnsureShardLocalForGC reconstructs a missing shard for GC: it first issues a
// 32-byte Proof-of-Storage challenge to ALL N+K shard members in parallel
// (penalizing any failing/corrupt peer), then pulls a cryptographically random N
// pieces from the healthy members with standby failover.
func (e *Engine) EnsureShardLocalForGC(ctx context.Context, shardID int64) error {
	return e.ensureShardLocal(ctx, shardID, true)
}

// challengeAllShardMembers issues one 32-byte Proof-of-Storage challenge in parallel
// to every peer holding an uploaded piece of shardID, recording pass/fail/unavailable
// results and returning the set of piece indices whose challenge failed.
func (e *Engine) challengeAllShardMembers(ctx context.Context, shardID int64) map[int]bool {
	failedPieces := make(map[int]bool)
	if e.Host == nil && e.ChallengePieceFunc == nil {
		return failedPieces
	}

	rows, err := e.DB.QueryContext(ctx, `
		SELECT pc.id, pc.piece_index, pc.peer_id, pc.offset, pc.expected_data, pc.piece_hash
		FROM piece_challenges pc
		JOIN outbound_pieces op ON pc.shard_id = op.shard_id AND pc.piece_index = op.piece_index AND pc.peer_id = op.peer_id
		WHERE pc.shard_id = ? AND op.status = 'uploaded'
		GROUP BY pc.peer_id, pc.piece_index
	`, shardID)
	if err != nil {
		return failedPieces
	}
	type shardChallenge struct {
		challengeID  int64
		pieceIndex   int
		peerID       int64
		offset       int
		expectedData []byte
		hashHex      string
	}
	var challenges []shardChallenge
	for rows.Next() {
		var c shardChallenge
		if err := rows.Scan(&c.challengeID, &c.pieceIndex, &c.peerID, &c.offset, &c.expectedData, &c.hashHex); err == nil {
			challenges = append(challenges, c)
		}
	}
	rows.Close()

	if len(challenges) == 0 {
		return failedPieces
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, ch := range challenges {
		wg.Add(1)
		go func(c shardChallenge) {
			defer wg.Done()
			cCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()

			hashBytes, _ := hex.DecodeString(c.hashHex)
			start := time.Now()
			var received []byte
			var cErr error
			if e.ChallengePieceFunc != nil {
				received, cErr = e.ChallengePieceFunc(cCtx, c.peerID, hashBytes, uint64(c.offset))
			} else {
				client, dialErr := e.GetOrDialPeer(cCtx, c.peerID)
				if dialErr != nil {
					cErr = dialErr
				} else {
					received, cErr = client.ChallengePiece(cCtx, hashBytes, uint64(c.offset))
					_ = client.Close()
				}
			}
			rtt := time.Since(start)

			status := "fail"
			if cErr != nil {
				status = "unavailable"
			} else if bytes.Equal(received, c.expectedData) {
				status = "pass"
				e.RecordPeerRTT(ctx, c.peerID, rtt)
			}

			e.RecordChallengeResult(ctx, c.peerID, shardID, c.pieceIndex, status)
			_, _ = e.DB.ExecContext(ctx, "DELETE FROM piece_challenges WHERE id = ?", c.challengeID)

			if status != "pass" {
				mu.Lock()
				failedPieces[c.pieceIndex] = true
				mu.Unlock()
			}
		}(ch)
	}
	wg.Wait()
	return failedPieces
}

func (e *Engine) ensureShardLocal(ctx context.Context, shardID int64, challengeAllFirst bool) error {
	isMirrored := e.IsShardMirrored(ctx, shardID)

	var parentShardHash string
	var shardSeq uint64
	_ = e.DB.QueryRowContext(ctx, "SELECT COALESCE(hash, ''), COALESCE(sequence, 0) FROM shards WHERE id = ?", shardID).Scan(&parentShardHash, &shardSeq)

	if isMirrored {
		pieceKey := fmt.Sprintf("shard_%d_piece_0", shardID)
		if _, err := e.BlobStore.Stat(ctx, pieceKey); err == nil {
			return nil
		}

		if e.Verbose {
			log.Printf("EnsureShardLocal: Mirrored Shard %d piece 0 missing locally. Attempting swarm reconstruction.", shardID)
		}

		rows, err := e.DB.QueryContext(ctx, `
			SELECT op.peer_id, p.public_key
			FROM outbound_pieces op
			JOIN peers p ON op.peer_id = p.id
			WHERE op.shard_id = ? AND op.piece_index = 0 AND op.status = 'uploaded'
		`, shardID)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var peerID int64
			var peerPubKey string
			if err := rows.Scan(&peerID, &peerPubKey); err != nil {
				continue
			}

			pieceHash := e.GetPieceHash(ctx, shardID, 0, peerID)

			buf := new(bytes.Buffer)
			err = e.PullPiece(ctx, peerID, pieceHash, buf)
			if err != nil {
				continue
			}

			data := buf.Bytes()
			if e.peerEncryptionEnabled() {
				if err := XORPeerPieceBytes(data, e.MasterKey, peerPubKey, parentShardHash, shardSeq, 0); err != nil {
					log.Printf("EnsureShardLocal: failed to decrypt mirrored shard %d from peer %d: %v", shardID, peerID, err)
					continue
				}
			}

			if err := e.BlobStore.Put(ctx, pieceKey, bytes.NewReader(data), int64(len(data))); err != nil {
				continue
			}
			return nil
		}
		return fmt.Errorf("failed to recover mirrored special shard %d", shardID)
	}

	// For standard shards, check if all DataShards exist locally in BlobStore.
	allLocal := true
	shardsData := make([][]byte, e.DataShards+e.ParityShards)
	for i := 0; i < e.DataShards; i++ {
		pieceKey := fmt.Sprintf("shard_%d_piece_%d", shardID, i)
		rc, err := e.BlobStore.Get(ctx, pieceKey)
		if err == nil {
			data, err := io.ReadAll(rc)
			rc.Close()
			if err == nil {
				shardsData[i] = data
			} else {
				allLocal = false
			}
		} else {
			allLocal = false
		}
	}

	if allLocal {
		return nil
	}

	// Overlapping local fallback: check QueueDir for any encoded pieces that have
	// not yet been uploaded (or are awaiting peers) before dialing remote peers.
	if e.QueueDir != "" {
		for i := 0; i < e.DataShards+e.ParityShards; i++ {
			if shardsData[i] != nil {
				continue
			}
			queuePath := filepath.Join(e.QueueDir, fmt.Sprintf("shard_%d_piece_%d", shardID, i))
			if data, err := os.ReadFile(queuePath); err == nil && len(data) > 0 {
				shardsData[i] = data
			}
		}
	}

	// Count pieces already available locally (BlobStore + QueueDir)
	piecesFound := 0
	for i := 0; i < e.DataShards+e.ParityShards; i++ {
		if shardsData[i] != nil {
			piecesFound++
		}
	}

	if piecesFound < e.DataShards {
		if e.Verbose {
			log.Printf("EnsureShardLocal: Shard %d missing pieces locally (have %d/%d). Attempting parallel swarm reconstruction.", shardID, piecesFound, e.DataShards)
		}

		// When collecting a shard for GC, challenge ALL N+K shard members first so
		// every holder proves possession (preventing slow/parity peers from cheating).
		var challengeFailed map[int]bool
		if challengeAllFirst {
			challengeFailed = e.challengeAllShardMembers(ctx, shardID)
		}

		// 2. Find which peers hold pieces of this shard.
		rows, err := e.DB.QueryContext(ctx, `
			SELECT op.piece_index, op.peer_id, p.public_key
			FROM outbound_pieces op
			JOIN peers p ON op.peer_id = p.id
			WHERE op.shard_id = ? AND op.status = 'uploaded'
		`, shardID)
		if err != nil {
			return err
		}
		defer rows.Close()

		type pieceCandidate struct {
			index      int
			peerID     int64
			peerPubKey string
			pieceHash  string
		}
		var healthyCands []pieceCandidate
		var demotedCands []pieceCandidate
		for rows.Next() {
			var p pieceCandidate
			if err := rows.Scan(&p.index, &p.peerID, &p.peerPubKey); err == nil {
				if p.index < 0 || p.index >= len(shardsData) || shardsData[p.index] != nil {
					continue
				}
				p.pieceHash = e.GetPieceHash(ctx, shardID, p.index, p.peerID)
				if p.pieceHash == "" {
					continue
				}
				if challengeFailed[p.index] {
					demotedCands = append(demotedCands, p)
				} else {
					healthyCands = append(healthyCands, p)
				}
			}
		}
		rows.Close()

		// Cryptographically shuffle healthy candidates so a random N out of all N+K
		// shard holders are selected for full-piece download (preventing peers from
		// dodging retrieval bandwidth via artificial latency or parity placement).
		// Any peers that failed the pre-GC challenge are shuffled at the tail as last-resort standbys.
		shuffleCandidates := func(s []pieceCandidate) {
			for i := len(s) - 1; i > 0; i-- {
				j := cryptoRandIntn(i + 1)
				s[i], s[j] = s[j], s[i]
			}
		}
		shuffleCandidates(healthyCands)
		shuffleCandidates(demotedCands)
		candidates := append(healthyCands, demotedCands...)

		pullFn := e.PullPiece
		if e.PullPieceFunc != nil {
			pullFn = e.PullPieceFunc
		}

		type pullOutcome struct {
			cand    pieceCandidate
			data    []byte
			err     error
			corrupt bool
		}

		needed := e.DataShards - piecesFound
		pullCtx, cancelPulls := context.WithCancel(ctx)
		defer cancelPulls()

		resCh := make(chan pullOutcome, len(candidates))
		nextIdx := 0
		inFlight := 0

		launchOne := func() bool {
			for nextIdx < len(candidates) {
				c := candidates[nextIdx]
				nextIdx++
				if shardsData[c.index] != nil {
					continue
				}
				inFlight++
				go func(cand pieceCandidate) {
					pCtx, pCancel := context.WithTimeout(pullCtx, 60*time.Second)
					defer pCancel()

					buf := new(bytes.Buffer)
					if err := pullFn(pCtx, cand.peerID, cand.pieceHash, buf); err != nil {
						isCorrupt := strings.Contains(err.Error(), "checksum mismatch") || strings.Contains(err.Error(), "hash mismatch")
						resCh <- pullOutcome{cand: cand, err: err, corrupt: isCorrupt}
						return
					}
					data := buf.Bytes()

					// Verify wire (peer-encrypted) BLAKE3 hash before decrypting.
					if hex.EncodeToString(e.Hash(data)) != cand.pieceHash {
						resCh <- pullOutcome{cand: cand, err: fmt.Errorf("hash mismatch for piece %d", cand.index), corrupt: true}
						return
					}

					// Unwrap per-peer XChaCha20 stream encryption before Reed-Solomon reconstruction.
					if e.peerEncryptionEnabled() {
						if err := XORPeerPieceBytes(data, e.MasterKey, cand.peerPubKey, parentShardHash, shardSeq, cand.index); err != nil {
							resCh <- pullOutcome{cand: cand, err: fmt.Errorf("decrypt piece %d: %w", cand.index, err)}
							return
						}
					}

					resCh <- pullOutcome{cand: cand, data: data}
				}(c)
				return true
			}
			return false
		}

		// Launch strictly `needed` pulls in parallel (0% wasted download bandwidth on healthy peers).
		for i := 0; i < needed; i++ {
			if !launchOne() {
				break
			}
		}

		for inFlight > 0 {
			out := <-resCh
			inFlight--

			if out.err != nil {
				// Penalize failing/corrupt peers so their reputation/trust tier degrades,
				// unless this pull was cancelled simply because we already got N valid pieces.
				if pullCtx.Err() == nil {
					if out.corrupt {
						log.Printf("EnsureShardLocal: CORRUPT piece %d from peer %d: %v (penalizing peer)", out.cand.index, out.cand.peerID, out.err)
						e.RecordChallengeResult(ctx, out.cand.peerID, shardID, out.cand.index, "fail")
					} else {
						log.Printf("EnsureShardLocal: failed to download piece %d from peer %d: %v (recording unavailable)", out.cand.index, out.cand.peerID, out.err)
						e.RecordChallengeResult(ctx, out.cand.peerID, shardID, out.cand.index, "unavailable")
					}
				}
				if piecesFound < e.DataShards {
					launchOne()
				}
				continue
			}

			// A full piece that passed BLAKE3 verification over every byte is a
			// valid Proof-of-Storage, so count it as a challenge pass.
			e.RecordChallengeResult(ctx, out.cand.peerID, shardID, out.cand.index, "pass")
			if shardsData[out.cand.index] == nil {
				shardsData[out.cand.index] = out.data
				piecesFound++
			}
			if piecesFound >= e.DataShards {
				cancelPulls()
			}
		}
	}

	if piecesFound < e.DataShards {
		return fmt.Errorf("failed to download enough pieces for reconstruction (have %d, need %d)", piecesFound, e.DataShards)
	}

	// Skip RS reconstruction math completely when all N data pieces (0..DataShards-1)
	// were retrieved directly!
	allDataPresent := true
	for i := 0; i < e.DataShards; i++ {
		if shardsData[i] == nil {
			allDataPresent = false
			break
		}
	}
	if !allDataPresent {
		rs, err := reedsolomon.New(e.DataShards, e.ParityShards)
		if err != nil {
			return err
		}
		if err := rs.Reconstruct(shardsData); err != nil {
			return fmt.Errorf("RS reconstruction failed: %w", err)
		}
	}

	// Save reconstructed data pieces back to store
	for i := 0; i < e.DataShards; i++ {
		pieceKey := fmt.Sprintf("shard_%d_piece_%d", shardID, i)
		if _, err := e.BlobStore.Stat(ctx, pieceKey); err != nil {
			if err := e.BlobStore.Put(ctx, pieceKey, bytes.NewReader(shardsData[i]), int64(len(shardsData[i]))); err != nil {
				return fmt.Errorf("failed to write reconstructed piece %d: %w", i, err)
			}
		}
	}

	return nil
}

func (e *Engine) HasItem(ctx context.Context, hash string) bool {
	var exists bool
	_ = e.DB.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?)", hash).Scan(&exists)
	return exists
}

// UploadItems saves the provided items to the blob store (client-server data path).
func (e *Engine) UploadItems(ctx context.Context, clientPubKey string, items []rpc.ItemData) error {
	var totalSize int64
	for _, b := range items {
		totalSize += int64(len(b.Data))
	}

	if err := e.AuthorizeAndCheckQuota(ctx, clientPubKey, totalSize); err != nil {
		return err
	}

	return e.IngestItems(ctx, clientPubKey, items, false)
}

// IngestItems handles the saving of multiple items by wrapping IngestItemsStreamed.
// If isGC is true, it skips checksum verification.
func (e *Engine) IngestItems(ctx context.Context, clientPubKey string, items []rpc.ItemData, isGC bool) error {
	for _, b := range items {
		if !isGC {
			calculatedHash := hex.EncodeToString(crypto.Hash(b.Data))
			if calculatedHash != b.Meta.Hash {
				log.Printf("WARNING: Checksum mismatch for item! claimed=%s, actual=%s", b.Meta.Hash, calculatedHash)
				continue
			}
		}

		err := e.IngestItemsStreamed(ctx, clientPubKey, b.Meta.Hash, uint64(len(b.Data)), bytes.NewReader(b.Data))
		if err != nil {
			return fmt.Errorf("failed to ingest item %s: %w", b.Meta.Hash, err)
		}
	}
	return nil
}

// ShardReservation tracks a pre-allocated segment in a shard file.
type ShardReservation struct {
	ShardID    int64
	PieceIndex int
	Offset     int64
	Length     int64
}

// IngestItemsStreamed saves a single item from a stream directly into shards.
func (e *Engine) IngestItemsStreamed(ctx context.Context, clientPubKey string, hash string, size uint64, r io.Reader) error {
	// 1. PHASE 1: Validation & Space Reservation (LOCKED)
	e.mu.Lock()

	// Check if already ingested (using DB)
	var exists int
	err := e.DB.QueryRowContext(ctx, "SELECT 1 FROM blobs WHERE hash = ?", hash).Scan(&exists)
	if err == nil {
		_ = recordBlobOwnerExec(ctx, e.DB, hash, clientPubKey)
		e.mu.Unlock()
		return nil // Already exists
	}

	// Quota Check
	if err := e.CheckGlobalStorageLimit(ctx, int64(size)); err != nil {
		e.mu.Unlock()
		return err
	}

	// Initialize in-memory shard state if needed
	now := time.Now().UTC()
	if err := e.hydrateActiveShardLocked(ctx, now); err != nil {
		e.mu.Unlock()
		return err
	}
	if e.activeShardID == 0 {
		res, err := e.DB.ExecContext(ctx, "INSERT INTO shards (status, size, sequence) VALUES ('open', 0, ?)", now.Unix())
		if err != nil {
			e.mu.Unlock()
			return err
		}
		e.activeShardID, _ = res.LastInsertId()
		e.activeShardSize = 0
	}

	isSpecial := false
	if meta, ok := e.pendingItems[hash]; ok {
		isSpecial = meta.IsSpecial
	}

	// Perform reservations
	remaining := int64(size)
	var reservations []ShardReservation
	var sealedShards []int64
	touchedShards := make(map[int64]struct{})
	targetPieceSize := e.ShardSize / int64(e.DataShards)
	if targetPieceSize == 0 {
		targetPieceSize = 1
	}

	for remaining > 0 {
		if e.activeShardSize >= e.ShardSize {
			// Seal current shard in DB
			totalPieces := e.DataShards + e.ParityShards
			e.DB.ExecContext(ctx, "UPDATE shards SET size = ?, status = 'sealed', total_pieces = ? WHERE id = ?", e.activeShardSize, totalPieces, e.activeShardID)
			sealedShards = append(sealedShards, e.activeShardID)

			// Create new shard
			res, _ := e.DB.ExecContext(ctx, "INSERT INTO shards (status, size, sequence) VALUES ('open', 0, ?)", time.Now().Unix())
			e.activeShardID, _ = res.LastInsertId()
			e.activeShardSize = 0
			e.activeShardOpenedAt = time.Time{}
			e.activeShardLastWriteAt = time.Time{}
		}

		if e.activeShardSize == 0 {
			e.activeShardOpenedAt = now
		}
		e.activeShardLastWriteAt = now

		spaceInShard := e.ShardSize - e.activeShardSize
		pieceIndex := int(e.activeShardSize / targetPieceSize)
		localOffset := e.activeShardSize % targetPieceSize
		spaceInPiece := targetPieceSize - localOffset

		toWrite := remaining
		if toWrite > spaceInShard {
			toWrite = spaceInShard
		}
		if toWrite > spaceInPiece {
			toWrite = spaceInPiece
		}

		reservations = append(reservations, ShardReservation{
			ShardID:    e.activeShardID,
			PieceIndex: pieceIndex,
			Offset:     localOffset,
			Length:     toWrite,
		})
		touchedShards[e.activeShardID] = struct{}{}

		e.activeShardSize += toWrite
		remaining -= toWrite
	}

	// Register in-flight writes and any shards sealed during reservation so
	// sealShard never runs while a concurrent stream is still writing to spool.
	if e.inFlightShardWrites == nil {
		e.inFlightShardWrites = make(map[int64]int)
	}
	if e.pendingSealShards == nil {
		e.pendingSealShards = make(map[int64]bool)
	}
	for sid := range touchedShards {
		e.inFlightShardWrites[sid]++
	}
	for _, sid := range sealedShards {
		if e.inFlightShardWrites[sid] > 0 {
			e.pendingSealShards[sid] = true
		} else {
			e.wg.Add(1)
			go e.sealShard(sid)
		}
	}

	// Important: Immediately update the current open shard size in DB so other engine instances (if any) see it
	e.DB.ExecContext(ctx, "UPDATE shards SET size = ? WHERE id = ?", e.activeShardSize, e.activeShardID)

	e.mu.Unlock() // <<< RELEASE LOCK FOR STREAMING >>>

	writesReleased := false
	defer func() {
		if !writesReleased {
			e.finishInFlightShardWrites(touchedShards)
		}
	}()

	// 2. PHASE 2: Data Streaming (UNLOCKED)
	for _, res := range reservations {
		shardPath := filepath.Join(e.SpoolDir, fmt.Sprintf("shard_%d_piece_%d", res.ShardID, res.PieceIndex))
		if err := os.MkdirAll(e.SpoolDir, 0755); err != nil {
			return err
		}
		f, err := os.OpenFile(shardPath, os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			return err
		}
		// Phase 2: Unlocked Streaming
		// We write to the reserved segment using WriteAt to ensure concurrency safety.
		// Multiple streams can safely write to different parts of the same file concurrently.
		buf := e.StreamBufferPool.Get().([]byte)

		var written int64
		for written < res.Length {
			toRead := int64(len(buf))
			if toRead > res.Length-written {
				toRead = res.Length - written
			}

			nr, er := r.Read(buf[:toRead])
			if nr > 0 {
				nw, ew := f.WriteAt(buf[:nr], res.Offset+written)
				if nw > 0 {
					written += int64(nw)
				}
				if ew != nil {
					e.StreamBufferPool.Put(buf)
					return fmt.Errorf("shard write failed at offset %d: %w", res.Offset+written, ew)
				}
			}
			if er != nil {
				if er == io.EOF && written < res.Length {
					e.StreamBufferPool.Put(buf)
					return fmt.Errorf("unexpected EOF: got %d, expected %d", written, res.Length)
				}
				if er != io.EOF {
					e.StreamBufferPool.Put(buf)
					return er
				}
				break
			}
		}
		e.StreamBufferPool.Put(buf)
		f.Close()
	}

	// 3. PHASE 3: DB Finalization (Re-Lock)
	e.mu.Lock()
	defer e.mu.Unlock()

	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(ctx, "INSERT OR IGNORE INTO blobs (hash, size, special) VALUES (?, ?, ?)", hash, size, isSpecial)
	if err != nil {
		return err
	}
	if err := recordBlobOwnerExec(ctx, tx, hash, clientPubKey); err != nil {
		return err
	}

	for i, res := range reservations {
		tx.ExecContext(ctx, "INSERT INTO blob_locations (blob_hash, shard_id, piece_index, offset, length, sequence) VALUES (?, ?, ?, ?, ?, ?)", hash, res.ShardID, res.PieceIndex, res.Offset, res.Length, i)
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	// Release in-flight write refs now that blob_locations are committed and spool
	// writes are closed; any shard awaiting seal launches sealShard immediately.
	e.finishInFlightShardWritesLocked(touchedShards)
	writesReleased = true

	if clientPubKey != "" && clientPubKey != "insecure-local-client" {
		e.DB.ExecContext(ctx, "UPDATE clients SET current_storage_size = current_storage_size + ?, last_seen = CURRENT_TIMESTAMP WHERE public_key = ?", size, clientPubKey)
	}

	delete(e.pendingItems, hash)
	return nil
}

// RepackBlob moves an existing live blob from oldShardID into the server's active
// open shard (sealing, RS-encoding, and dispatching to OutboundWorker automatically
// whenever the new shard fills). It verifies BLAKE3(data) == hash before writing,
// preserves original blobs/blob_owners metadata untouched, and atomically swaps
// blob_locations in SQLite so a crash mid-repack never loses live data.
func (e *Engine) RepackBlob(ctx context.Context, oldShardID int64, hash string, data []byte) error {
	if len(data) == 0 {
		return fmt.Errorf("repack blob %s: empty payload", hash)
	}
	if actual := hex.EncodeToString(e.Hash(data)); actual != hash {
		return fmt.Errorf("repack blob %s: BLAKE3 integrity mismatch (got %s)", hash, actual)
	}

	// 1. PHASE 1: Space reservation in the active open shard (LOCKED)
	e.mu.Lock()

	// Ensure the blob is still located in oldShardID (could have been moved/deleted concurrently).
	var stillThere int
	if err := e.DB.QueryRowContext(ctx, "SELECT 1 FROM blob_locations WHERE shard_id = ? AND blob_hash = ? LIMIT 1", oldShardID, hash).Scan(&stillThere); err != nil {
		e.mu.Unlock()
		return nil
	}

	now := time.Now().UTC()
	if err := e.hydrateActiveShardLocked(ctx, now); err != nil {
		e.mu.Unlock()
		return err
	}
	if e.activeShardID == 0 || e.activeShardID == oldShardID {
		res, err := e.DB.ExecContext(ctx, "INSERT INTO shards (status, size, sequence) VALUES ('open', 0, ?)", now.Unix())
		if err != nil {
			e.mu.Unlock()
			return err
		}
		e.activeShardID, _ = res.LastInsertId()
		e.activeShardSize = 0
	}

	remaining := int64(len(data))
	var reservations []ShardReservation
	var sealedShards []int64
	touchedShards := make(map[int64]struct{})
	targetPieceSize := e.ShardSize / int64(e.DataShards)
	if targetPieceSize == 0 {
		targetPieceSize = 1
	}

	for remaining > 0 {
		if e.activeShardSize >= e.ShardSize {
			totalPieces := e.DataShards + e.ParityShards
			_, _ = e.DB.ExecContext(ctx, "UPDATE shards SET size = ?, status = 'sealed', total_pieces = ? WHERE id = ?", e.activeShardSize, totalPieces, e.activeShardID)
			sealedShards = append(sealedShards, e.activeShardID)

			res, err := e.DB.ExecContext(ctx, "INSERT INTO shards (status, size, sequence) VALUES ('open', 0, ?)", time.Now().Unix())
			if err != nil {
				e.mu.Unlock()
				return err
			}
			e.activeShardID, _ = res.LastInsertId()
			e.activeShardSize = 0
			e.activeShardOpenedAt = time.Time{}
			e.activeShardLastWriteAt = time.Time{}
		}

		if e.activeShardSize == 0 {
			e.activeShardOpenedAt = now
		}
		e.activeShardLastWriteAt = now

		spaceInShard := e.ShardSize - e.activeShardSize
		pieceIndex := int(e.activeShardSize / targetPieceSize)
		localOffset := e.activeShardSize % targetPieceSize
		spaceInPiece := targetPieceSize - localOffset

		toWrite := remaining
		if toWrite > spaceInShard {
			toWrite = spaceInShard
		}
		if toWrite > spaceInPiece {
			toWrite = spaceInPiece
		}

		reservations = append(reservations, ShardReservation{
			ShardID:    e.activeShardID,
			PieceIndex: pieceIndex,
			Offset:     localOffset,
			Length:     toWrite,
		})
		touchedShards[e.activeShardID] = struct{}{}

		e.activeShardSize += toWrite
		remaining -= toWrite
	}

	if e.inFlightShardWrites == nil {
		e.inFlightShardWrites = make(map[int64]int)
	}
	if e.pendingSealShards == nil {
		e.pendingSealShards = make(map[int64]bool)
	}
	for sid := range touchedShards {
		e.inFlightShardWrites[sid]++
	}
	for _, sid := range sealedShards {
		if e.inFlightShardWrites[sid] > 0 {
			e.pendingSealShards[sid] = true
		} else {
			e.wg.Add(1)
			go e.sealShard(sid)
		}
	}

	_, _ = e.DB.ExecContext(ctx, "UPDATE shards SET size = ? WHERE id = ?", e.activeShardSize, e.activeShardID)
	e.mu.Unlock()

	writesReleased := false
	defer func() {
		if !writesReleased {
			e.finishInFlightShardWrites(touchedShards)
		}
	}()

	// 2. PHASE 2: Write verified blob segments to SpoolDir (UNLOCKED)
	if err := os.MkdirAll(e.SpoolDir, 0755); err != nil {
		return err
	}
	var pos int64
	for _, res := range reservations {
		shardPath := filepath.Join(e.SpoolDir, fmt.Sprintf("shard_%d_piece_%d", res.ShardID, res.PieceIndex))
		f, err := os.OpenFile(shardPath, os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			return err
		}
		nw, werr := f.WriteAt(data[pos:pos+res.Length], res.Offset)
		cerr := f.Close()
		if werr != nil {
			return fmt.Errorf("repack write failed at offset %d: %w", res.Offset, werr)
		}
		if int64(nw) != res.Length {
			return fmt.Errorf("repack short write: wrote %d, expected %d", nw, res.Length)
		}
		if cerr != nil {
			return cerr
		}
		pos += res.Length
	}

	// 3. PHASE 3: Atomically swap blob_locations from oldShardID -> new shard(s)
	e.mu.Lock()
	defer e.mu.Unlock()

	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, "DELETE FROM blob_locations WHERE shard_id = ? AND blob_hash = ?", oldShardID, hash); err != nil {
		return err
	}
	for i, res := range reservations {
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO blob_locations (blob_hash, shard_id, piece_index, offset, length, sequence) VALUES (?, ?, ?, ?, ?, ?)",
			hash, res.ShardID, res.PieceIndex, res.Offset, res.Length, i); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	e.finishInFlightShardWritesLocked(touchedShards)
	writesReleased = true
	return nil
}

// GetHostedItems retrieves peer shards hosted by this server. Returns found items, missing hashes, and error.
func (e *Engine) GetHostedItems(ctx context.Context, hashes []string) ([]rpc.ItemData, []string, error) {
	var found []rpc.ItemData
	var missing []string

	for _, h := range hashes {
		key := "peer_" + h
		rc, err := e.BlobStore.Get(ctx, key)
		if err != nil {
			missing = append(missing, h)
			continue
		}
		
		fullData, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			missing = append(missing, h)
			continue
		}

		found = append(found, rpc.ItemData{
			Meta: rpc.Metadata{
				Hash:      h,
				Size:      int64(len(fullData)),
				IsSpecial: false,
			},
			Data: fullData,
		})
	}

	return found, missing, nil
}

// GetItemsForClient retrieves only the requested blobs that clientPubKey is
// authorized to read (present in blob_owners for clientPubKey, or legacy
// unowned blobs with 0 blob_owners rows). Blobs owned exclusively by other
// clients are reported as missing so Host A cannot read Host B's files.
func (e *Engine) GetItemsForClient(ctx context.Context, clientPubKey string, hashes []string) ([]rpc.ItemData, []string, error) {
	if clientPubKey == "" {
		return nil, hashes, nil
	}
	clientID, hasOwnerID, _ := resolveBlobOwnerID(ctx, e.DB, clientPubKey)
	var allowed []string
	var denied []string
	for _, h := range hashes {
		var ownerCount int
		_ = e.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM blob_owners WHERE blob_hash = ?", h).Scan(&ownerCount)
		if ownerCount > 0 {
			if !hasOwnerID {
				denied = append(denied, h)
				continue
			}
			var isOwner bool
			_ = e.DB.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM blob_owners WHERE blob_hash = ? AND client_id = ? AND deleted_at IS NULL)", h, clientID).Scan(&isOwner)
			if !isOwner {
				denied = append(denied, h)
				continue
			}
		}
		allowed = append(allowed, h)
	}
	found, missing, err := e.GetItems(ctx, allowed)
	missing = append(missing, denied...)
	return found, missing, err
}

// GetItems retrieves the requested items. Returns found items, missing hashes, and error.
func (e *Engine) GetItems(ctx context.Context, hashes []string) ([]rpc.ItemData, []string, error) {
	var found []rpc.ItemData
	var missing []string

	for _, h := range hashes {
		var isSpecial bool
		err := e.DB.QueryRowContext(ctx, "SELECT special FROM blobs WHERE hash = ?", h).Scan(&isSpecial)
		if err != nil {
			log.Printf("GetItems: blob not found for %s: %v", h, err)
			missing = append(missing, h)
			continue
		}

		// Find shard locations
		rows, err := e.DB.QueryContext(ctx, "SELECT shard_id, piece_index, offset, length FROM blob_locations WHERE blob_hash = ? ORDER BY sequence ASC", h)
		if err != nil {
			log.Printf("GetItems: failed to query locations for %s: %v", h, err)
			missing = append(missing, h)
			continue
		}

		type blobLoc struct {
			shardID    int64
			pieceIndex int64
			offset     int64
			length     int64
		}
		var locs []blobLoc
		for rows.Next() {
			var loc blobLoc
			if err := rows.Scan(&loc.shardID, &loc.pieceIndex, &loc.offset, &loc.length); err == nil {
				locs = append(locs, loc)
			}
		}
		rows.Close()

		var fullData []byte
		readFailed := false
		if len(locs) > 0 {
			readBlobFromShards := func() ([]byte, error) {
				var out []byte
				for _, loc := range locs {
					shardPath := fmt.Sprintf("shard_%d_piece_%d", loc.shardID, loc.pieceIndex)
					f, err := e.BlobStore.GetRange(ctx, shardPath, loc.offset, loc.length)
					if err != nil {
						// Local shard copy may have been purged (keep_local_copy=false); reconstruct from swarm peers.
						if reconErr := e.EnsureShardLocal(ctx, loc.shardID); reconErr != nil {
							return nil, fmt.Errorf("failed to reconstruct shard %d: %w", loc.shardID, reconErr)
						}
						f, err = e.BlobStore.GetRange(ctx, shardPath, loc.offset, loc.length)
						if err != nil {
							return nil, fmt.Errorf("failed to open reconstructed shard piece %d for shard %d: %w", loc.pieceIndex, loc.shardID, err)
						}
					}
					data, err := io.ReadAll(f)
					f.Close()
					if err != nil || int64(len(data)) != loc.length {
						return nil, fmt.Errorf("short/failed read from shard piece %d for shard %d (got %d, want %d): %w", loc.pieceIndex, loc.shardID, len(data), loc.length, err)
					}
					out = append(out, data...)
				}
				return out, nil
			}

			var err error
			fullData, err = readBlobFromShards()
			if err != nil {
				log.Printf("GetItems: %v (blob %s)", err, h[:min(12, len(h))])
				readFailed = true
			} else if hex.EncodeToString(e.Hash(fullData)) != h {
				// Local shard piece suffered silent bit-rot! Purge corrupted local pieces
				// for this blob and attempt automatic Reed-Solomon self-healing from the swarm.
				log.Printf("GetItems: BIT-ROT DETECTED in local shard for blob %s; purging corrupted piece(s) and self-healing from swarm", h[:min(12, len(h))])
				for _, loc := range locs {
					_ = e.BlobStore.Delete(ctx, fmt.Sprintf("shard_%d_piece_%d", loc.shardID, loc.pieceIndex))
				}
				fullData, err = readBlobFromShards()
				if err != nil || hex.EncodeToString(e.Hash(fullData)) != h {
					log.Printf("GetItems: self-heal failed or hash still mismatched for blob %s: %v", h[:min(12, len(h))], err)
					readFailed = true
				}
			}
			if readFailed {
				missing = append(missing, h)
				continue
			}
		} else {
			// Fallback to direct file if no locations (legacy or standalone)
			var err error
			f, err := e.BlobStore.Get(ctx, h)
			if err != nil {
				log.Printf("GetItems: failed to open legacy blob %s: %v", h, err)
				missing = append(missing, h)
				continue
			}
			fullData, err = io.ReadAll(f)
			f.Close()
			if err != nil || hex.EncodeToString(e.Hash(fullData)) != h {
				log.Printf("GetItems: failed to read or verify legacy blob %s: %v", h, err)
				missing = append(missing, h)
				continue
			}
		}

		found = append(found, rpc.ItemData{
			Meta: rpc.Metadata{
				Hash:      h,
				Size:      int64(len(fullData)),
				IsSpecial: isSpecial,
			},
			Data: fullData,
		})
	}

	return found, missing, nil
}

// Reserved blob_owners.client_id values for non-client internal/test owners so
// they never pollute the clients table (positive IDs reference clients.id).
const (
	OwnerIDSystemSelfBackup int64 = 0
	OwnerIDInsecureLocal    int64 = -1
)

type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type sqlRowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// resolveBlobOwnerID maps a caller public key to its compact integer client_id
// for blob_owners (avoiding repeating 240-char P-384 hex keys per blob).
func resolveBlobOwnerID(ctx context.Context, q sqlRowQuerier, clientPubKey string) (int64, bool, error) {
	switch clientPubKey {
	case "", "system-gc":
		return 0, false, nil
	case "system-self-backup":
		return OwnerIDSystemSelfBackup, true, nil
	case "insecure-local-client":
		return OwnerIDInsecureLocal, true, nil
	}
	var id int64
	err := q.QueryRowContext(ctx, "SELECT id FROM clients WHERE public_key = ?", clientPubKey).Scan(&id)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}

// recordBlobOwnerExec idempotently records clientPubKey as an active owner of
// hash (resurrecting any previously soft-deleted ownership row) and synchronizes
// blobs.ref_count from active blob_owners (clearing blobs.deleted_at).
func recordBlobOwnerExec(ctx context.Context, exec sqlExecer, hash, clientPubKey string) error {
	clientID, ok, err := resolveBlobOwnerID(ctx, exec, clientPubKey)
	if err != nil || !ok {
		return err
	}
	if _, err := exec.ExecContext(ctx, `
		INSERT INTO blob_owners (blob_hash, client_id, deleted_at)
		VALUES (?, ?, NULL)
		ON CONFLICT(blob_hash, client_id) DO UPDATE SET deleted_at = NULL
	`, hash, clientID); err != nil {
		return err
	}
	_, err = exec.ExecContext(ctx, `
		UPDATE blobs
		SET ref_count = (SELECT COUNT(*) FROM blob_owners WHERE blob_hash = ? AND deleted_at IS NULL),
		    deleted_at = NULL
		WHERE hash = ?
	`, hash, hash)
	return err
}

// DeleteItems soft-deletes clientPubKey's ownership of the specified blobs.
// A blob is only marked deleted (ref_count = 0, deleted_at = CURRENT_TIMESTAMP)
// once its last active owning client has released it; another client's private or
// shared blobs can never be deleted by an unowned caller.
//
// Ransomware protections:
//  1. When DisableClientDelete is true (append-only mode), non-admin clients are
//     rejected outright so patient ransomware cannot trigger GC expiration.
//  2. Special recovery blobs (special = 1) can never be deleted by clients.
//  3. Ownership rows are soft-deleted (`blob_owners.deleted_at`) rather than hard-
//     deleted so an admin can cancel a malicious prune via UndeleteClientBlobs
//     within the KeepDeletedMinutes retention window.
func (e *Engine) DeleteItems(ctx context.Context, clientPubKey string, hashes []string) error {
	if len(hashes) == 0 || clientPubKey == "" {
		return nil
	}

	if e.DisableClientDelete && clientPubKey != "system-self-backup" && (e.AdminPublicKey == "" || clientPubKey != e.AdminPublicKey) {
		return fmt.Errorf("append-only mode enabled: client deletions are disabled by server policy")
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	clientID, ok, err := resolveBlobOwnerID(ctx, tx, clientPubKey)
	if err != nil || !ok {
		return err
	}

	for _, h := range hashes {
		// Ransomware protection: clients may never delete special recovery blobs
		// (`special = 1`, i.e., backup.db bundles or server self-backups) via DeleteItems.
		if clientPubKey != "system-self-backup" {
			var isSpecial bool
			if err := tx.QueryRowContext(ctx, "SELECT special FROM blobs WHERE hash = ?", h).Scan(&isSpecial); err == nil && isSpecial {
				continue
			}
		}

		res, err := tx.ExecContext(ctx,
			"UPDATE blob_owners SET deleted_at = CURRENT_TIMESTAMP WHERE blob_hash = ? AND client_id = ? AND deleted_at IS NULL",
			h, clientID,
		)
		if err != nil {
			return err
		}
		affected, _ := res.RowsAffected()
		if affected == 0 {
			// Caller did not actively own this blob; do not touch other clients' or server's blobs.
			continue
		}

		var remaining int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM blob_owners WHERE blob_hash = ? AND deleted_at IS NULL", h).Scan(&remaining); err != nil {
			return err
		}
		if remaining > 0 {
			if _, err := tx.ExecContext(ctx, "UPDATE blobs SET ref_count = ? WHERE hash = ?", remaining, h); err != nil {
				return err
			}
		} else {
			if _, err := tx.ExecContext(ctx, "UPDATE blobs SET ref_count = 0, deleted_at = CURRENT_TIMESTAMP WHERE hash = ?", h); err != nil {
				return err
			}
		}
	}

	return tx.Commit()
}

// UndeleteClientBlobs restores soft-deleted blob_owners rows (and clears
// blobs.deleted_at / recalculates blobs.ref_count) for clientID so an admin can
// roll back a ransomware `client prune` within the KeepDeletedMinutes window.
// Only blobs that still have live shard locations in blob_locations are restored.
// If sinceSeconds > 0, only deletions within the last sinceSeconds are restored.
// The client's status (e.g., 'blocked') is intentionally left unchanged.
func (e *Engine) UndeleteClientBlobs(ctx context.Context, callerPubKey string, clientID uint64, sinceSeconds int64) (int64, error) {
	if err := e.RequireAdmin(callerPubKey); err != nil {
		return 0, err
	}
	if clientID == 0 {
		return 0, fmt.Errorf("invalid client ID")
	}

	var exists int
	if err := e.DB.QueryRowContext(ctx, "SELECT 1 FROM clients WHERE id = ?", clientID).Scan(&exists); err != nil {
		if err == sql.ErrNoRows {
			return 0, fmt.Errorf("client ID %d not found", clientID)
		}
		return 0, err
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	var rows *sql.Rows
	if sinceSeconds > 0 {
		rows, err = tx.QueryContext(ctx, `
			SELECT o.blob_hash
			FROM blob_owners o
			WHERE o.client_id = ?
			  AND o.deleted_at IS NOT NULL
			  AND o.deleted_at >= datetime('now', '-' || ? || ' seconds')
			  AND EXISTS (SELECT 1 FROM blob_locations bl WHERE bl.blob_hash = o.blob_hash)
		`, clientID, sinceSeconds)
	} else {
		rows, err = tx.QueryContext(ctx, `
			SELECT o.blob_hash
			FROM blob_owners o
			WHERE o.client_id = ?
			  AND o.deleted_at IS NOT NULL
			  AND EXISTS (SELECT 1 FROM blob_locations bl WHERE bl.blob_hash = o.blob_hash)
		`, clientID)
	}
	if err != nil {
		return 0, err
	}

	var hashes []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err == nil {
			hashes = append(hashes, h)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	for _, h := range hashes {
		if _, err := tx.ExecContext(ctx,
			"UPDATE blob_owners SET deleted_at = NULL WHERE blob_hash = ? AND client_id = ?",
			h, clientID,
		); err != nil {
			return 0, err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE blobs
			SET ref_count = (SELECT COUNT(*) FROM blob_owners WHERE blob_hash = ? AND deleted_at IS NULL),
			    deleted_at = NULL
			WHERE hash = ?
		`, h, h); err != nil {
			return 0, err
		}
	}

	if len(hashes) > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE clients
			SET current_storage_size = COALESCE((
				SELECT SUM(b.size)
				FROM blob_owners o
				JOIN blobs b ON b.hash = o.blob_hash
				WHERE o.client_id = ? AND o.deleted_at IS NULL
			), 0)
			WHERE id = ?
		`, clientID, clientID); err != nil {
			return 0, err
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return int64(len(hashes)), nil
}

// PurgeClientBlobs soft-deletes all active blob ownerships for clientID (including
// special metadata bundles), decrements blobs.ref_count (preserving any shared
// deduplicated chunks still owned by other clients), and marks the client blocked.
// Blobs remain recoverable via UndeleteClientBlobs during the KeepDeletedMinutes
// / KeepMetadataMinutes grace window before GCWorker reclaims their shards.
// Admin authorization is strictly required.
func (e *Engine) PurgeClientBlobs(ctx context.Context, callerPubKey string, clientID uint64) (int64, error) {
	if err := e.RequireAdmin(callerPubKey); err != nil {
		return 0, err
	}
	if clientID == 0 {
		return 0, fmt.Errorf("invalid client ID")
	}
	return e.purgeClientByID(ctx, clientID)
}

func (e *Engine) purgeClientByID(ctx context.Context, clientID uint64) (int64, error) {
	var exists int
	if err := e.DB.QueryRowContext(ctx, "SELECT 1 FROM clients WHERE id = ?", clientID).Scan(&exists); err != nil {
		if err == sql.ErrNoRows {
			return 0, fmt.Errorf("client ID %d not found", clientID)
		}
		return 0, err
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT blob_hash
		FROM blob_owners
		WHERE client_id = ? AND deleted_at IS NULL
	`, clientID)
	if err != nil {
		return 0, err
	}
	var hashes []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err == nil {
			hashes = append(hashes, h)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	if _, err := tx.ExecContext(ctx,
		"UPDATE blob_owners SET deleted_at = CURRENT_TIMESTAMP WHERE client_id = ? AND deleted_at IS NULL",
		clientID,
	); err != nil {
		return 0, err
	}

	for _, h := range hashes {
		var remaining int
		if err := tx.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM blob_owners WHERE blob_hash = ? AND deleted_at IS NULL",
			h,
		).Scan(&remaining); err != nil {
			return 0, err
		}
		if remaining > 0 {
			if _, err := tx.ExecContext(ctx, "UPDATE blobs SET ref_count = ? WHERE hash = ?", remaining, h); err != nil {
				return 0, err
			}
		} else {
			if _, err := tx.ExecContext(ctx, "UPDATE blobs SET ref_count = 0, deleted_at = CURRENT_TIMESTAMP WHERE hash = ?", h); err != nil {
				return 0, err
			}
		}
	}

	if _, err := tx.ExecContext(ctx,
		"UPDATE clients SET status = 'blocked', current_storage_size = 0 WHERE id = ?",
		clientID,
	); err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return int64(len(hashes)), nil
}

// ListAllItems returns hashes of all active, non-special blobs owned by clientPubKey.
// Scoping by clientPubKey prevents one client's `prune` from seeing or deleting
// another client's blobs, and filtering special = 0 prevents `prune` from deleting
// special recovery metadata bundles or server self-backups.
func (e *Engine) ListAllItems(ctx context.Context, clientPubKey string) ([]string, error) {
	clientID, ok, err := resolveBlobOwnerID(ctx, e.DB, clientPubKey)
	if err != nil || !ok {
		return nil, err
	}
	rows, err := e.DB.QueryContext(ctx, `
		SELECT b.hash
		FROM blob_owners o
		JOIN blobs b ON b.hash = o.blob_hash
		WHERE o.client_id = ? AND o.deleted_at IS NULL AND b.special = 0 AND b.deleted_at IS NULL
	`, clientID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var hashes []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err == nil {
			hashes = append(hashes, h)
		}
	}
	return hashes, rows.Err()
}

// ListSpecialItems returns metadata for all special items (client-server data path).
func (e *Engine) ListSpecialItems(ctx context.Context, pubKey string) ([]rpc.Metadata, error) {
	// First check if it's a client
	var isClient bool
	e.DB.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM clients WHERE public_key = ?)", pubKey).Scan(&isClient)

	if isClient || pubKey == "insecure-local-client" {
		clientID, _, _ := resolveBlobOwnerID(ctx, e.DB, pubKey)
		rows, err := e.DB.QueryContext(ctx, `
			SELECT b.hash, b.size, b.special
			FROM blobs b
			WHERE b.special = 1 AND b.deleted_at IS NULL
			  AND (
				EXISTS (SELECT 1 FROM blob_owners o WHERE o.blob_hash = b.hash AND o.client_id = ? AND o.deleted_at IS NULL)
				OR NOT EXISTS (SELECT 1 FROM blob_owners o WHERE o.blob_hash = b.hash)
			  )
			ORDER BY b.created_at ASC, b.rowid ASC
		`, clientID)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var items []rpc.Metadata
		for rows.Next() {
			var m rpc.Metadata
			if err := rows.Scan(&m.Hash, &m.Size, &m.IsSpecial); err == nil {
				m.Type = 0 // ClientBlob
				items = append(items, m)
			}
		}
		return items, nil
	}

	// Otherwise treat as a peer
	rows, err := e.DB.QueryContext(ctx, "SELECT hash, size, piece_index, parent_shard_hash, sequence, total_pieces FROM hosted_shards WHERE peer_id = (SELECT id FROM peers WHERE public_key = ?) AND is_special = 1", pubKey)
	if err != nil {
		return nil, fmt.Errorf("failed to query special pieces: %w", err)
	}
	defer rows.Close()

	var items []rpc.Metadata
	for rows.Next() {
		var m rpc.Metadata
		if err := rows.Scan(&m.Hash, &m.Size, &m.PieceIndex, &m.ParentShardHash, &m.SequenceNumber, &m.TotalPieces); err == nil {
			m.IsSpecial = true
			m.Type = 1 // PeerShard
			items = append(items, m)
		}
	}
	return items, nil
}

// encodeShard applies Reed-Solomon erasure coding to a sealed shard.
// PadReader wraps an io.Reader and pads the output with zeros until it reaches a specific size.
type PadReader struct {
	Reader    io.Reader
	TotalSize int64
	readSoFar int64
}

func (p *PadReader) Read(buf []byte) (int, error) {
	if p.readSoFar >= p.TotalSize {
		return 0, io.EOF
	}

	n, err := p.Reader.Read(buf)
	if n > 0 {
		p.readSoFar += int64(n)
	}

	// If we hit EOF but haven't reached TotalSize, start padding
	if err == io.EOF && p.readSoFar < p.TotalSize {
		paddingNeeded := int(p.TotalSize - p.readSoFar)
		if paddingNeeded > len(buf)-n {
			paddingNeeded = len(buf) - n
		}
		for i := 0; i < paddingNeeded; i++ {
			buf[n+i] = 0
		}
		p.readSoFar += int64(paddingNeeded)
		return n + paddingNeeded, nil
	}

	return n, err
}

func (e *Engine) sealShard(shardID int64) {
	defer e.wg.Done()

	if e.Verbose {
		log.Printf("Sealing shard %d...", shardID)
	}

	// Move each staged piece (0..DataShards-1) from SpoolDir into BlobStore.
	// On local disk, PutFile performs an O(1) zero-copy os.Rename.
	for i := 0; i < e.DataShards; i++ {
		pieceKey := fmt.Sprintf("shard_%d_piece_%d", shardID, i)
		localPath := filepath.Join(e.SpoolDir, pieceKey)

		stat, err := os.Stat(localPath)
		if err != nil {
			if os.IsNotExist(err) {
				// Shard piece might be empty if no blobs were allocated to it.
				continue
			}
			log.Printf("sealShard error: failed to stat local piece %d: %v", i, err)
			return
		}

		if err := e.BlobStore.PutFile(context.Background(), pieceKey, localPath, stat.Size()); err != nil {
			log.Printf("sealShard error: failed to move piece %d to BlobStore: %v", i, err)
			return
		}
	}

	// Now proceed to erasure coding
	e.wg.Add(1)
	e.encodeShard(shardID)
}

func (e *Engine) encodeShard(shardID int64) {
	defer e.wg.Done()

	// In standalone mode, skip erasure coding entirely
	if e.StandaloneMode {
		if e.Verbose {
			log.Printf("encodeShard: skipping shard %d (standalone mode)", shardID)
		}
		return
	}
	if e.Verbose {
		log.Printf("Starting erasure coding for shard %d", shardID)
	}

	ctx := context.Background()

	// Check if this is a mirrored (metadata) shard
	if e.IsShardMirrored(ctx, shardID) {
		e.encodeMirroredShard(ctx, shardID)
	} else {
		e.encodeStandardShard(ctx, shardID)
	}
}

func (e *Engine) encodeMirroredShard(ctx context.Context, shardID int64) {
	piece0Key := fmt.Sprintf("shard_%d_piece_0", shardID)
	targetPieceSize := e.ShardSize / int64(e.DataShards)

	// Mirroring profile: Every peer gets a full copy of the shard data,
	// padded to the target piece size (e.g. 128/256 MiB).
	if e.Verbose {
		log.Printf("encodeShard: Shard %d is MIRRORED. Padded to %d MB piece.", shardID, targetPieceSize/(1024*1024))
	}

	hasher := blake3.New(32, nil)
	buf := e.StreamBufferPool.Get().([]byte)
	defer e.StreamBufferPool.Put(buf)

	// Zero-copy fast path: if piece_0 is already stored locally at exact targetPieceSize,
	// hash it directly without rewriting or buffering in RAM.
	if blobPath, ok := localBlobPath(e.BlobStore, piece0Key); ok {
		if stat, err := os.Stat(blobPath); err == nil && stat.Size() == targetPieceSize {
			f, err := os.Open(blobPath)
			if err == nil {
				_, copyErr := io.CopyBuffer(hasher, f, buf)
				f.Close()
				if copyErr != nil {
					log.Printf("encodeShard error: failed to hash mirrored piece: %v", copyErr)
					return
				}
				shardHash := hex.EncodeToString(hasher.Sum(nil))
				if _, err := e.DB.Exec("UPDATE shards SET hash = ? WHERE id = ?", shardHash, shardID); err != nil {
					log.Printf("encodeShard error: failed to update shard hash in DB: %v", err)
				}
				log.Printf("ErasureCoder: Successfully prepared special shard %d for mirroring (%d MB, hash: %s)", shardID, targetPieceSize/(1024*1024), shardHash[:16])
				return
			}
		}
	}

	inFile, err := e.BlobStore.Get(ctx, piece0Key)
	if err != nil {
		log.Printf("encodeShard error: failed to open piece_0 for shard %d: %v", shardID, err)
		return
	}

	// Stream-pad to a temporary file in SpoolDir using a pooled buffer instead of
	// allocating a full 128-256 MiB bytes.Buffer in memory, then PutFile (os.Rename).
	tmpDir := e.SpoolDir
	if tmpDir == "" {
		tmpDir = os.TempDir()
	}
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		inFile.Close()
		log.Printf("encodeShard error: failed to create spool dir: %v", err)
		return
	}
	tmpFile, err := os.CreateTemp(tmpDir, fmt.Sprintf("mirrored_%d_*.tmp", shardID))
	if err != nil {
		inFile.Close()
		log.Printf("encodeShard error: failed to create temp mirrored piece: %v", err)
		return
	}
	tmpPath := tmpFile.Name()

	pr := &PadReader{Reader: inFile, TotalSize: targetPieceSize}
	teeReader := io.TeeReader(pr, hasher)
	_, copyErr := io.CopyBuffer(tmpFile, teeReader, buf)
	inFile.Close()
	closeErr := tmpFile.Close()
	if copyErr != nil {
		_ = os.Remove(tmpPath)
		log.Printf("encodeShard error: failed to copy/pad mirrored piece: %v", copyErr)
		return
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		log.Printf("encodeShard error: failed to close temp mirrored piece: %v", closeErr)
		return
	}

	// Save the padded hash to DB so syncMirroredShards can find it
	shardHash := hex.EncodeToString(hasher.Sum(nil))
	if _, err := e.DB.Exec("UPDATE shards SET hash = ? WHERE id = ?", shardHash, shardID); err != nil {
		log.Printf("encodeShard error: failed to update shard hash in DB: %v", err)
	}

	if err := e.BlobStore.PutFile(ctx, piece0Key, tmpPath, targetPieceSize); err != nil {
		_ = os.Remove(tmpPath)
		log.Printf("encodeShard error: failed to put padded mirrored piece back: %v", err)
		return
	}

	log.Printf("ErasureCoder: Successfully prepared special shard %d for mirroring (padded to %d MB, hash: %s)", shardID, targetPieceSize/(1024*1024), shardHash[:16])
}

func (e *Engine) encodeStandardShard(ctx context.Context, shardID int64) {
	// --- Standard RS Encoding for Data Shards ---
	targetPieceSize := e.ShardSize / int64(e.DataShards)

	enc, err := reedsolomon.NewStream(e.DataShards, e.ParityShards)
	if err != nil {
		log.Printf("encodeShard error: failed to create stream encoder: %v", err)
		return
	}

	if err := os.MkdirAll(e.QueueDir, 0755); err != nil {
		log.Printf("encodeShard error: failed to create queue dir: %v", err)
		return
	}

	var (
		inClosers    []io.Closer
		inReaders    = make([]io.Reader, e.DataShards)
		pieceHashers = make([]*blake3.Hasher, e.DataShards)
		dataTmpPaths = make([]string, e.DataShards)
	)
	closeAll := func(closers []io.Closer) {
		for _, c := range closers {
			if c != nil {
				_ = c.Close()
			}
		}
	}
	removeTmpPaths := func(paths ...[]string) {
		for _, group := range paths {
			for _, p := range group {
				if p != "" {
					_ = os.Remove(p)
				}
			}
		}
	}

	// 1. Prepare single-pass data readers:
	//    - Full local BlobStore pieces (size == targetPieceSize): hardlink O(1) into
	//      QueueDir (zero bytes written) and read once for RS parity + BLAKE3 hash.
	//    - Partial/empty/S3 pieces or cross-mount QueueDir: stream-pad through TeeReader
	//      into QueueDir + BLAKE3 hash while feeding RS parity in a single pass.
	for i := 0; i < e.DataShards; i++ {
		pieceKey := fmt.Sprintf("shard_%d_piece_%d", shardID, i)
		tmpPath := filepath.Join(e.QueueDir, fmt.Sprintf("shard_%d_piece_%d.tmp", shardID, i))
		pieceHashers[i] = blake3.New(32, nil)

		linked := false
		if blobPath, ok := localBlobPath(e.BlobStore, pieceKey); ok {
			if stat, statErr := os.Stat(blobPath); statErr == nil && stat.Size() == targetPieceSize {
				_ = os.Remove(tmpPath)
				if linkErr := os.Link(blobPath, tmpPath); linkErr == nil {
					f, openErr := os.Open(blobPath)
					if openErr == nil {
						dataTmpPaths[i] = tmpPath
						inClosers = append(inClosers, f)
						inReaders[i] = io.TeeReader(f, pieceHashers[i])
						linked = true
					} else {
						_ = os.Remove(tmpPath)
					}
				}
			}
		}
		if linked {
			continue
		}

		// Fallback: read from BlobStore (or empty reader), zero-pad to targetPieceSize,
		// write to QueueDir .tmp, and hash — all in the same pass as enc.Encode.
		var reader io.Reader
		inf, getErr := e.BlobStore.Get(ctx, pieceKey)
		if getErr != nil {
			reader = bytes.NewReader(nil)
		} else {
			reader = inf
			inClosers = append(inClosers, inf)
		}

		outFile, createErr := os.Create(tmpPath)
		if createErr != nil {
			log.Printf("encodeShard error: failed to create data piece %d: %v", i, createErr)
			closeAll(inClosers)
			removeTmpPaths(dataTmpPaths)
			return
		}
		dataTmpPaths[i] = tmpPath
		inClosers = append(inClosers, outFile)

		pr := &PadReader{Reader: reader, TotalSize: targetPieceSize}
		inReaders[i] = io.TeeReader(pr, io.MultiWriter(outFile, pieceHashers[i]))
	}

	outFiles := make([]*os.File, e.ParityShards)
	outWriters := make([]io.Writer, e.ParityShards)
	parityTmpPaths := make([]string, e.ParityShards)

	for i := 0; i < e.ParityShards; i++ {
		outPath := filepath.Join(e.QueueDir, fmt.Sprintf("shard_%d_piece_%d.tmp", shardID, e.DataShards+i))
		f, createErr := os.Create(outPath)
		if createErr != nil {
			log.Printf("encodeShard error: failed to create parity piece %d: %v", i, createErr)
			for j := 0; j < i; j++ {
				_ = outFiles[j].Close()
			}
			closeAll(inClosers)
			removeTmpPaths(dataTmpPaths, parityTmpPaths)
			return
		}
		outFiles[i] = f
		outWriters[i] = f
		parityTmpPaths[i] = outPath
	}

	// 2. Single-pass RS encode to generate K parity pieces while hashing all N data pieces
	if e.ParityShards > 0 {
		err = enc.Encode(inReaders, outWriters)
	} else {
		buf := e.StreamBufferPool.Get().([]byte)
		for i := 0; i < e.DataShards && err == nil; i++ {
			_, err = io.CopyBuffer(io.Discard, inReaders[i], buf)
		}
		e.StreamBufferPool.Put(buf)
	}

	// Close all input/output file handles before renaming or cleaning up
	closeAll(inClosers)
	for _, f := range outFiles {
		if f != nil {
			if closeErr := f.Close(); err == nil && closeErr != nil {
				err = closeErr
			}
		}
	}

	if err != nil {
		log.Printf("encodeShard error: failed to encode parity for shard %d: %v", shardID, err)
		removeTmpPaths(dataTmpPaths, parityTmpPaths)
		return
	}

	// 3. Combine per-piece digests into deterministic shard hash and save to DB
	rootHasher := blake3.New(32, nil)
	for i := 0; i < e.DataShards; i++ {
		rootHasher.Write(pieceHashers[i].Sum(nil))
	}
	shardHash := hex.EncodeToString(rootHasher.Sum(nil))
	if _, dbErr := e.DB.Exec("UPDATE shards SET hash = ? WHERE id = ?", shardHash, shardID); dbErr != nil {
		log.Printf("encodeShard error: failed to update shard hash in DB: %v", dbErr)
	}

	if e.Verbose {
		log.Printf("ErasureCoder: Successfully erasure coded shard %d into %d pieces", shardID, e.DataShards+e.ParityShards)
	}

	// 4. Finalize all pieces: atomically rename to remove .tmp suffix
	for i := 0; i < e.DataShards; i++ {
		finalPath := filepath.Join(e.QueueDir, fmt.Sprintf("shard_%d_piece_%d", shardID, i))
		_ = os.Rename(dataTmpPaths[i], finalPath)
	}
	for i := 0; i < e.ParityShards; i++ {
		finalPath := filepath.Join(e.QueueDir, fmt.Sprintf("shard_%d_piece_%d", shardID, e.DataShards+i))
		_ = os.Rename(parityTmpPaths[i], finalPath)
	}

	e.NotifyOutbound()
}

// PreparePeerUpload validates peer storage limits and records metadata for
// shards that a peer is about to push via /tbr/stream/2.0.0.
func (e *Engine) PreparePeerUpload(ctx context.Context, pubKeyHex string, items []rpc.Metadata) error {
	var peerID int64
	err := e.DB.QueryRowContext(ctx, "SELECT id FROM peers WHERE public_key = ?", pubKeyHex).Scan(&peerID)
	if err != nil {
		return fmt.Errorf("unregistered peer rejected: %w", err)
	}

	var totalSize int64
	for _, m := range items {
		if m.Size < 0 || uint64(m.Size) > rpc.MaxStreamItemSize {
			return fmt.Errorf("invalid piece size %d", m.Size)
		}
		totalSize += m.Size
	}
	if err := e.checkPeerQuota(ctx, pubKeyHex, totalSize); err != nil {
		return err
	}
	if err := e.CheckGlobalStorageLimit(ctx, totalSize); err != nil {
		return err
	}

	for _, m := range items {
		// Record metadata for subsequent push streams (keyed by upload token or pre-computed piece hash)
		e.pendingInboundStreams.Store(m.Hash, PendingStreamMeta{
			PeerID:          peerID,
			IsSpecial:       m.IsSpecial,
			PieceIndex:      m.PieceIndex,
			ParentShardHash: m.ParentShardHash,
			SequenceNumber:  m.SequenceNumber,
			TotalPieces:     m.TotalPieces,
			Size:            uint64(m.Size),
		})
	}
	return nil
}

// UploadPeerItems receives the actual peer shard data and saves it to disk (peer-to-peer data path).
func (e *Engine) UploadPeerItems(ctx context.Context, pubKeyHex string, items []rpc.ItemData) error {
	if pubKeyHex != "" {
		// Re-verify quota
		var status string
		var currentSize, maxStorageBytes int64
		var peerID int64
		err := e.DB.QueryRowContext(ctx, "SELECT id, status, current_storage_size, max_storage_size FROM peers WHERE public_key = ?", pubKeyHex).Scan(&peerID, &status, &currentSize, &maxStorageBytes)
		if err == nil {
			var incomingSize int64
			for _, item := range items {
				incomingSize += int64(len(item.Data))
			}

			limitBytes := maxStorageBytes
			if status == "untrusted" {
				myPiecesOnPeer := e.CountUploadedPiecesForPeer(ctx, peerID)
				pieceSize := e.ShardSize / int64(e.DataShards)
				limitBytes = (int64(myPiecesOnPeer) + int64(e.BasePieceBuffer)) * pieceSize
			}

			if limitBytes > 0 && currentSize+incomingSize > limitBytes {
				return fmt.Errorf("peer upload quota exceeded")
			}

			// Global server limit check
			if err := e.CheckGlobalStorageLimit(ctx, incomingSize); err != nil {
				return err
			}
		}
	}

	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, "INSERT OR IGNORE INTO hosted_shards (hash, size, peer_id, is_special, piece_index, parent_shard_hash, sequence, total_pieces) VALUES (?, ?, (SELECT id FROM peers WHERE public_key = ?), ?, ?, ?, ?, ?)")
	if err != nil {
		return fmt.Errorf("failed to prepare insert statement: %w", err)
	}
	defer stmt.Close()

	for _, item := range items {
		// Write to blob store
		if err := e.BlobStore.Put(ctx, "peer_"+item.Meta.Hash, bytes.NewReader(item.Data), int64(len(item.Data))); err != nil {
			return fmt.Errorf("failed to write peer shard %s: %w", item.Meta.Hash, err)
		}

		// Update DB
		res, err := stmt.ExecContext(ctx, item.Meta.Hash, len(item.Data), pubKeyHex, item.Meta.IsSpecial, item.Meta.PieceIndex, item.Meta.ParentShardHash, item.Meta.SequenceNumber, item.Meta.TotalPieces)
		if err != nil {
			return fmt.Errorf("failed to insert peer shard %s into db: %w", item.Meta.Hash, err)
		}

		rowsAffected, _ := res.RowsAffected()
		if rowsAffected > 0 && pubKeyHex != "" && pubKeyHex != "insecure-local-client" {
			_, err = tx.ExecContext(ctx, "UPDATE peers SET current_storage_size = current_storage_size + ?, total_shards = total_shards + 1, current_shards = current_shards + 1 WHERE public_key = ?", int64(len(item.Data)), pubKeyHex)
			if err != nil {
				return fmt.Errorf("failed to update peer storage size: %w", err)
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	if e.Verbose {
		log.Printf("Successfully saved %d peer shards to storage", len(items))
	}

	return nil
}

// GetStatus returns the current runtime metrics and replication state of the server.
func (e *Engine) GetStatus(ctx context.Context) (rpc.StatusInfo, error) {
	now := time.Now().UTC()
	status := rpc.StatusInfo{
		UptimeSeconds:    uint64(time.Since(e.StartTime).Seconds()),
		ShardTargetBytes: uint64(max(e.ShardSize, 0)),
	}
	if !e.StandaloneMode {
		status.RequiredPeers = uint32(e.DataShards + e.ParityShards)
	}

	// 1. Total local full (sealed) shards
	err := e.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM shards WHERE status = 'sealed'").Scan(&status.TotalShards)
	if err != nil && err != sql.ErrNoRows {
		log.Printf("GetStatus: failed to count shards: %v", err)
	}

	// 2. Replication stats & off-site storage still needed for unreplicated/partial shards
	// For mirrored shards: we want at least 2 copies of size s.size.
	// For standard shards: we want DataShards + ParityShards unique pieces of size PieceSize().
	query := `
		SELECT 
			COUNT(CASE WHEN is_full = 1 THEN 1 END) as fully_replicated,
			COUNT(CASE WHEN is_full = 0 AND piece_count > 0 THEN 1 END) as partially_replicated,
			COUNT(CASE WHEN is_full = 0 AND piece_count = 0 THEN 1 END) as unreplicated,
			COALESCE(SUM(storage_needed_bytes), 0) as storage_needed_bytes
		FROM (
			SELECT 
				s.id, 
				s.mirrored,
				COUNT(DISTINCT op.peer_id) as piece_count,
				CASE 
					WHEN s.mirrored = 1 AND COUNT(DISTINCT op.peer_id) >= 2 THEN 1
					WHEN s.mirrored = 0 AND COUNT(DISTINCT op.piece_index) >= ? THEN 1
					ELSE 0 
				END as is_full,
				CASE
					WHEN s.mirrored = 1 THEN MAX(0, 2 - COUNT(DISTINCT op.peer_id)) * s.size
					ELSE MAX(0, ? - COUNT(DISTINCT op.piece_index)) * ?
				END as storage_needed_bytes
			FROM shards s
			LEFT JOIN outbound_pieces op ON s.id = op.shard_id AND op.status = 'uploaded'
			WHERE s.status = 'sealed'
			GROUP BY s.id
		)
	`
	requiredPieces := e.DataShards + e.ParityShards
	pieceSize := e.PieceSize()
	var storageNeeded int64
	err = e.DB.QueryRowContext(ctx, query, requiredPieces, requiredPieces, pieceSize).Scan(
		&status.FullyReplicatedShards,
		&status.PartiallyReplicatedShards,
		&status.UnreplicatedShards,
		&storageNeeded,
	)
	if err != nil && err != sql.ErrNoRows {
		log.Printf("GetStatus: failed to count replication: %v", err)
	} else if !e.StandaloneMode && storageNeeded > 0 {
		status.StorageNeededBytes = uint64(storageNeeded)
	}

	// 3. Hosted Peer Shards (shards other people have sent us)
	err = e.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM hosted_shards").Scan(&status.HostedPeerShards)
	if err != nil && err != sql.ErrNoRows {
		log.Printf("GetStatus: failed to count hosted shards: %v", err)
	}

	// 4. Queued Data (size of 'open' shards) & auto-seal countdown
	err = e.DB.QueryRowContext(ctx, "SELECT COALESCE(SUM(size), 0) FROM shards WHERE status = 'open'").Scan(&status.QueuedBytes)
	if err != nil {
		log.Printf("GetStatus: failed to calculate queued bytes: %v", err)
	}

	if status.QueuedBytes > 0 && !e.StandaloneMode && (e.SealIdleDuration > 0 || e.MaxOpenShardDuration > 0) {
		e.mu.Lock()
		_ = e.hydrateActiveShardLocked(ctx, now)
		if e.activeShardSize > 0 {
			var bestRem time.Duration
			bestReason := rpc.AutoSealReasonNone

			if e.SealIdleDuration > 0 && !e.activeShardLastWriteAt.IsZero() {
				rem := e.SealIdleDuration - now.Sub(e.activeShardLastWriteAt)
				if rem < 0 {
					rem = 0
				}
				bestRem = rem
				bestReason = rpc.AutoSealReasonIdle
			}
			if e.MaxOpenShardDuration > 0 && !e.activeShardOpenedAt.IsZero() {
				rem := e.MaxOpenShardDuration - now.Sub(e.activeShardOpenedAt)
				if rem < 0 {
					rem = 0
				}
				if bestReason == rpc.AutoSealReasonNone || rem < bestRem {
					bestRem = rem
					bestReason = rpc.AutoSealReasonMaxAge
				}
			}
			status.AutoSealReason = bestReason
			if bestReason != rpc.AutoSealReasonNone && bestRem > 0 {
				status.AutoSealRemainingSeconds = uint64((bestRem + time.Second - 1) / time.Second)
			}
		}
		e.mu.Unlock()
	}

	// 5. Peer swarm summary
	err = e.DB.QueryRowContext(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN status = 'trusted' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN adoption_status = 'testing' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END), 0)
		FROM peers
	`).Scan(&status.TrustedPeers, &status.AdoptingPeers, &status.RejectedPeers)
	if err != nil && err != sql.ErrNoRows {
		log.Printf("GetStatus: failed to count peers: %v", err)
	}

	return status, nil
}

// ChallengePiece natively streams exactly 32 byte sequences from a specifically identified offset inherently testing active disk persistence.
func (e *Engine) ChallengePiece(ctx context.Context, pubKeyHex string, checksum []byte, offset uint64) ([]byte, error) {
	hashStr := hex.EncodeToString(checksum)

	var peerID int64
	_ = e.DB.QueryRowContext(ctx, "SELECT id FROM peers WHERE public_key = ?", pubKeyHex).Scan(&peerID)

	var fileSize int64
	err := e.DB.QueryRowContext(ctx, "SELECT size FROM hosted_shards WHERE hash = ? AND peer_id = ?", hashStr, peerID).Scan(&fileSize)
	if err != nil {
		return nil, fmt.Errorf("shard %s not actively tracked for this peer", hashStr)
	}

	key := "peer_" + hashStr
	if fileSize <= 0 {
		// Fallback for any legacy row missing size metadata
		fileSize, err = e.BlobStore.Stat(ctx, key)
		if err != nil {
			return nil, fmt.Errorf("failed to stat shard file: %w", err)
		}
	}
	if int64(offset)+32 > fileSize {
		return nil, fmt.Errorf("offset %d + 32 exceeds file size %d for shard %s", offset, fileSize, hashStr)
	}

	rc, err := e.BlobStore.GetRange(ctx, key, int64(offset), 32)
	if err != nil {
		return nil, fmt.Errorf("failed to read shard at offset %d: %w", offset, err)
	}
	defer rc.Close()

	buf := make([]byte, 32)
	if _, err := io.ReadFull(rc, buf); err != nil {
		return nil, fmt.Errorf("read failed at offset %d (file size %d): %w", offset, fileSize, err)
	}

	return buf, nil
}

// ReleasePiece deletes a hosted shard piece from storage and updates the peer's quota.
func (e *Engine) ReleasePiece(ctx context.Context, hashBytes []byte, pubKeyHex string) error {
	hashStr := hex.EncodeToString(hashBytes)

	// 1. Verify we host this shard for this peer
	var size int64
	err := e.DB.QueryRowContext(ctx, "SELECT size FROM hosted_shards WHERE hash = ? AND peer_id = (SELECT id FROM peers WHERE public_key = ?)", hashStr, pubKeyHex).Scan(&size)
	if err == sql.ErrNoRows {
		return nil // Already deleted or not found
	} else if err != nil {
		return fmt.Errorf("failed to query hosted shard: %w", err)
	}

	// 2. Transactional cleanup
	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Decrement ref_count and delete only if it reaches 0
	_, err = tx.ExecContext(ctx, `
		UPDATE hosted_shards 
		SET ref_count = MAX(0, ref_count - 1) 
		WHERE hash = ? AND peer_id = (SELECT id FROM peers WHERE public_key = ?)
	`, hashStr, pubKeyHex)
	if err != nil {
		return fmt.Errorf("failed to decrement ref_count: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		DELETE FROM hosted_shards 
		WHERE hash = ? AND peer_id = (SELECT id FROM peers WHERE public_key = ?) AND ref_count <= 0
	`, hashStr, pubKeyHex)
	if err != nil {
		return fmt.Errorf("failed to delete hosted shard record: %w", err)
	}

	// Update peer quota
	if pubKeyHex != "" && pubKeyHex != "insecure-local-client" {
		_, err = tx.ExecContext(ctx, "UPDATE peers SET current_storage_size = MAX(0, current_storage_size - ?), current_shards = MAX(0, current_shards - 1) WHERE public_key = ?", size, pubKeyHex)
		if err != nil {
			return fmt.Errorf("failed to update peer quota: %w", err)
		}
	}

	// 3. Check if anyone else hosts this shard piece before deleting the physical file
	var othersCount int
	_ = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM hosted_shards WHERE hash = ?", hashStr).Scan(&othersCount)

	if err := tx.Commit(); err != nil {
		return err
	}

	if othersCount == 0 {
		if err := e.BlobStore.Delete(ctx, "peer_"+hashStr); err != nil {
			log.Printf("Warning: failed to remove shard file peer_%s: %v", hashStr, err)
		}
	}

	if e.Verbose {
		log.Printf("Successfully released piece %s for peer %s", hashStr, pubKeyHex[:16])
	}

	return nil
}
