package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

type BackupSource struct {
	Path     string   `yaml:"path"`
	Excludes []string `yaml:"excludes"`
}

// ClientConfig represents the configuration for the trusted client node.
type ClientConfig struct {
	Mnemonic string `yaml:"mnemonic,omitempty"`  // 24-word recovery phrase (standalone client)
	HostName string `yaml:"host_name,omitempty"` // Optional host name for provisioned group/fleet hosts
	HostKey  string `yaml:"host_key,omitempty"`  // Optional 64-char hex derived per-host key (replaces mnemonic on managed hosts)
	Server   struct {
		Address             string `yaml:"address"`
		ExpectedServerKey   string `yaml:"expected_server_key"`             // Hex PKIX public key (ECDSA P-384) of the server
		ExpectedServerPQKey string `yaml:"expected_server_pq_key"`          // 64-char hex BLAKE3-256 fingerprint of the server's ML-DSA-87 key
		PreferredTransport  string `yaml:"preferred_transport,omitempty"`   // Preferred transport: "tcp" (default, fastest bulk throughput) or "quic"
	} `yaml:"server"`

	Crypto struct {
		Password          string `yaml:"password"`            // Legacy (unused); encryption derives from mnemonic or shared_key
		SharedKey         string `yaml:"shared_key"`          // Optional 64-char hex 256-bit key or BIP-39 mnemonic for cross-client dedup within a trust group
		BlockSizeBytes    int    `yaml:"block_size_bytes"`
		EnableCompression *bool  `yaml:"enable_compression"` // Defaults to true if omitted
	} `yaml:"crypto"`

	Pipeline struct {
		ScanThreads      int `yaml:"scan_threads"`
		CryptoThreads    int `yaml:"crypto_threads,omitempty"`
		UploadThreads    int `yaml:"upload_threads"`
		MaxPipelineMemMB int `yaml:"max_pipeline_mem_mb"`
		BatchUploadSize  int `yaml:"batch_upload_size"`
	} `yaml:"pipeline"`

	Storage struct {
		SQLitePath string `yaml:"sqlite_path"`
		SpoolDir   string `yaml:"spool_dir"`
		UploadDir  string `yaml:"upload_dir"`
	} `yaml:"storage"`

	Retention struct {
		KeepAll         bool `yaml:"keep_all,omitempty"`          // If true, never expire historical versions (prune only deletes orphaned server blobs)
		KeepLast        *int `yaml:"keep_last,omitempty"`         // Keep the newest N versions of each file (default 1)
		KeepDaily       *int `yaml:"keep_daily,omitempty"`        // Keep 1 version/day for the last N days with changes (default 7)
		KeepWeekly      *int `yaml:"keep_weekly,omitempty"`       // Keep 1 version/week for the last N ISO weeks with changes (default 4)
		KeepMonthly     *int `yaml:"keep_monthly,omitempty"`      // Keep 1 version/month for the last N months with changes (default 12)
		KeepYearly      *int `yaml:"keep_yearly,omitempty"`       // Keep 1 version/year for the last N years with changes (default 3)
		KeepDeletedDays *int `yaml:"keep_deleted_days,omitempty"` // Days to retain versions of deleted files before expiring (default 30; 0 = keep forever)
		AutoPrune       bool `yaml:"auto_prune,omitempty"`        // If true, automatically run retention prune at the end of `client backup`
	} `yaml:"retention,omitempty"`

	ExcludeCaches     *bool          `yaml:"exclude_caches,omitempty"` // Default true: skip directories containing CACHEDIR.TAG or .nobackup
	Excludes          []string       `yaml:"excludes,omitempty"`       // Global exclude patterns/paths (supports ~ and ** globs, e.g. "**/.cache")
	BackupDirectories []BackupSource `yaml:"backup_directories"`
}

// DefaultDesktopCacheExcludes returns a conservative starter list of OS and
// browser cache glob patterns written into newly generated client.yaml files.
func DefaultDesktopCacheExcludes() []string {
	return []string{
		"**/.cache",
		"**/Cache",
		"**/CacheStorage",
		"**/Code Cache",
		"**/GPUCache",
		"**/storage/default/*/cache",
		"**/.local/share/Trash",
	}
}

// EffectiveExcludeCaches reports whether CACHEDIR.TAG and .nobackup directories
// should be skipped automatically during crawling (defaults to true when omitted).
func (c *ClientConfig) EffectiveExcludeCaches() bool {
	if c == nil || c.ExcludeCaches == nil {
		return true
	}
	return *c.ExcludeCaches
}

// PeerConfig represents a remote peer in the server configuration.
type PeerConfig struct {
	Name           string `yaml:"name"`
	Address        string `yaml:"address"`
	Port           int    `yaml:"port"`
	TLSPublicKey   string `yaml:"tls_public_key"`
	StorageLimitGB int    `yaml:"storage_limit_gb"`
}

// TrustTierConfig defines one configurable tier in the graduated trust ramp.
type TrustTierConfig struct {
	MinAgeSeconds int   `yaml:"min_age_seconds"` // Minimum seconds since trusted_since
	MinPassStreak int   `yaml:"min_pass_streak"` // Minimum consecutive Proof-of-Storage passes
	MaxPieces     int64 `yaml:"max_pieces"`      // Maximum outbound pieces allowed (0 = unlimited)
}

// S3Config holds configuration for the S3-compatible BlobStore.
type S3Config struct {
	Enabled   bool   `yaml:"enabled"`
	Endpoint  string `yaml:"endpoint"`
	Region    string `yaml:"region"`
	AccessKey string `yaml:"access_key"`
	SecretKey string `yaml:"secret_key"`
	Bucket    string `yaml:"bucket"`
	UseSSL    bool   `yaml:"use_ssl"`
}

// Default off-site peer diversity & RTT settings for production servers.
// Set any numeric value to 0 in server.yaml to disable it (e.g. for local/LAN testing).
const (
	DefaultPeerMinRTTMs        = 4.0
	DefaultPeerPreferLowestRTT = true
	DefaultPeerSubnetIPv4Bits  = 24
	DefaultPeerSubnetIPv6Bits  = 60

	DefaultSealIdleMinutes          = 15
	DefaultMaxOpenShardMinutes      = 1440 // 24 hours
	DefaultChallengeCooldownMinutes = 10   // Skip re-challenging a peer for 10m after any passed challenge (0 = disabled)

	DefaultPreferredTransport = "tcp"

	// Default client GFS version retention policy applied by `client prune`.
	DefaultRetentionKeepLast        = 1
	DefaultRetentionKeepDaily       = 7
	DefaultRetentionKeepWeekly      = 4
	DefaultRetentionKeepMonthly     = 12
	DefaultRetentionKeepYearly      = 3
	DefaultRetentionKeepDeletedDays = 30
)

// ServerConfig represents the configuration for the zero-knowledge server node.
type ServerConfig struct {
	Mnemonic         string `yaml:"mnemonic"`            // 24-word recovery phrase
	AdminPublicKey   string `yaml:"admin_public_key"`    // Authorized client P-384 public key (hex) for management
	AdminPQPublicKey string `yaml:"admin_pq_public_key"` // Optional 64-char hex ML-DSA-87 fingerprint pinned for the admin client
	ContactInfo      string `yaml:"contact_info"`        // Optional contact info (email, social, etc.)
	Network          struct {
		ListenAddress              string   `yaml:"listen_address"`
		EnableUPnP                 bool     `yaml:"enable_upnp"`
		StandaloneMode             bool     `yaml:"standalone_mode"` // If true, no peers, no erasure coding, no challenges
		MaxUploadKBPS              int      `yaml:"max_upload_kbps"`
		MaxDownloadKBPS            int      `yaml:"max_download_kbps"`
		MaxConcurrentStreams       int      `yaml:"max_concurrent_streams"`
		PreferredTransport         string   `yaml:"preferred_transport"`           // Preferred transport for direct peer links: "tcp" (default) or "quic"
		PeerMinRTTMs               *float64 `yaml:"peer_min_rtt_ms"`               // Minimum RTT in ms for automatic DHT adoption (default 4; 0 = disabled)
		PeerPreferLowestRTT        *bool    `yaml:"peer_prefer_lowest_rtt"`        // Prefer lowest RTT (above peer_min_rtt_ms) when placing pieces (default true)
		PeerSubnetIPv4Bits         *int     `yaml:"peer_subnet_ipv4_bits"`         // IPv4 prefix length for peer subnet diversity (default 24; 0 = disabled)
		PeerSubnetIPv6Bits         *int     `yaml:"peer_subnet_ipv6_bits"`         // IPv6 prefix length for peer subnet diversity (default 60; 0 = disabled)
		PeerRequireSubnetDiversity bool     `yaml:"peer_require_subnet_diversity"` // If true, refuse placing two RS pieces of a shard onto DHT peers in the same subnet; default false (soft preference)
	} `yaml:"network"`

	ErasureCoding struct {
		DataShardsN          int   `yaml:"data_shards_n"`
		ParityShardsK        int   `yaml:"parity_shards_k"`
		TargetPieceSizeMB    int   `yaml:"target_piece_size_mb"`
		TargetPieceSizeBytes int64 `yaml:"target_piece_size_bytes"` // Optional exact byte override (e.g. for sub-MB test pieces)
		ChallengesPerPiece   int   `yaml:"challenges_per_piece"`
	} `yaml:"erasure_coding"`

	Storage struct {
		SQLitePath                 string  `yaml:"sqlite_path"`
		SpoolDir                   string  `yaml:"spool_dir"`
		QueueDir                   string  `yaml:"queue_dir"`
		BlobStoreDir               string  `yaml:"blob_store_dir"`
		MasterPassword             string  `yaml:"master_password"`              // Used to encrypt server's own database backups
		KeepLocalCopy              bool    `yaml:"keep_local_copy"`              // If false, deletes local 256MB shards after P2P sync
		KeepDeletedMinutes         int     `yaml:"keep_deleted_minutes"`         // Minutes to keep blobs after client deletes them
		KeepMetadataMinutes        int     `yaml:"keep_metadata_minutes"`        // Minutes to keep server rescue bundles & client backup.db after update (default 30 days)
		PurgeClientDays            int     `yaml:"purge_client_days"`            // Automatically purge blobs of inactive clients not seen for N days (default 0 = disabled)
		DisableClientDelete        bool    `yaml:"disable_client_delete"`        // Append-only mode: reject DeleteItems (prune) from non-admin clients to protect against ransomware
		WasteThreshold             float64 `yaml:"waste_threshold"`              // Percentage (0.0 to 1.0) of deleted bytes to trigger GC
		MaxStorageGB               int     `yaml:"max_storage_gb"`               // Maximum total disk space to use for all shards
		GCIntervalMinutes          int      `yaml:"gc_interval_minutes"`          // How often to run the GC worker
		SelfBackupIntervalMinutes  int      `yaml:"self_backup_interval_minutes"` // How often to backup the server's own database
		SealIdleMinutes            *int     `yaml:"seal_idle_minutes"`            // Seal active open shard after N idle minutes with no writes (default 15; 0 = disabled)
		MaxOpenShardMinutes        *int     `yaml:"max_open_shard_minutes"`       // Seal active open shard after N minutes since first write even under steady trickle (default 1440 / 24h; 0 = disabled)
		PeerEvictionHours          int      `yaml:"peer_eviction_hours"`          // Hours before a peer is considered dead and its data migrated (default 24h)
		PeerEvictionSeconds        int      `yaml:"peer_eviction_seconds"`        // Optional seconds override for accelerated testing
		PeerGracePeriodHours       int      `yaml:"peer_grace_period_hours"`      // Hours an offline peer is spared trust-tier demotion during hardware repair (default 12h)
		PeerGracePeriodSeconds     int      `yaml:"peer_grace_period_seconds"`    // Optional seconds override for accelerated testing
		UntrustedPeerUploadLimitMB int      `yaml:"untrusted_peer_upload_limit_mb"`
		BasePieceBuffer            int      `yaml:"base_piece_buffer"`
		S3                         S3Config `yaml:"s3"`
	} `yaml:"storage"`

	Discovery struct {
		Enabled        bool     `yaml:"enabled"`
		ProtocolPrefix string   `yaml:"protocol_prefix"` // Optional private DHT prefix (e.g. "/tbr/kad/1.0.0"); empty uses the public IPFS DHT
		BootstrapPeers []string `yaml:"bootstrap_peers"`
	} `yaml:"discovery"`

	Adoption struct {
		Enabled             bool `yaml:"enabled"`
		TestPeriodMinutes   int  `yaml:"test_period_minutes"`
		TestPeriodSeconds   int  `yaml:"test_period_seconds"`   // Optional seconds override for accelerated testing
		Stages              int  `yaml:"stages"`                // Number of randomized verification stages (default 3)
		ChallengePieces     int  `yaml:"challenge_pieces"`
		PollIntervalSeconds int  `yaml:"poll_interval_seconds"` // Adoption worker poll interval (default 60s)
	} `yaml:"adoption"`

	Workers struct {
		OutboundIntervalSeconds  int  `yaml:"outbound_interval_seconds"`  // Default 60s
		ChallengeIntervalSeconds int  `yaml:"challenge_interval_seconds"` // Default 60s (jittered ±50%)
		ChallengeCooldownMinutes *int `yaml:"challenge_cooldown_minutes"` // Per-peer cooldown after a passed challenge (default 10m; 0 = disabled)
		DiscoveryIntervalSeconds int  `yaml:"discovery_interval_seconds"` // Default 900s (15m)
		RepairIntervalSeconds    int  `yaml:"repair_interval_seconds"`    // Default 900s (15m)
	} `yaml:"workers"`

	TrustRamp struct {
		Tiers []TrustTierConfig `yaml:"tiers"` // Optional custom graduated trust ramp tiers (empty = production 14-day schedule)
	} `yaml:"trust_ramp"`

	Contracts struct {
		InitialPieces          int `yaml:"initial_pieces"`           // Starting bilateral contract quota in pieces (default 4)
		InitialDurationHours   int `yaml:"initial_duration_hours"`   // Starting bilateral contract duration in hours (default 24)
		InitialDurationSeconds int `yaml:"initial_duration_seconds"` // Optional seconds override for accelerated testing
		MaxContractDays        int `yaml:"max_contract_days"`        // Max contract duration ceiling on renewal doubling (default 30 days)
		MaxContractSeconds     int `yaml:"max_contract_seconds"`     // Optional seconds override for accelerated testing
		RenewalNoticePct       int `yaml:"renewal_notice_pct"`       // Renew/migrate during final N% of term (default 25)
		CheckIntervalSeconds   int     `yaml:"check_interval_seconds"`   // Contract worker poll interval (default 300s)
		MinUptimePct           int     `yaml:"min_uptime_pct"`           // Target uptime % per contract term (default 90 => 10% allowed downtime: 2.4h/1d, 16.8h/1w, 3d/30d)
		MaxCryptoFailPct       float64 `yaml:"max_crypto_fail_pct"`      // Max tolerated cryptographic challenge fail rate % for isolated sector corruption (default 0.1)
		DecoyRenewals          int     `yaml:"decoy_renewals"`           // Optional secret decoy renewals before trusting new DHT peers with real shards (default 0 = disabled)
	} `yaml:"contracts"`

	StatusWeb struct {
		Enabled        bool   `yaml:"enabled"`         // Optional read-only HTTP status dashboard (default false)
		ListenAddress  string `yaml:"listen_address"`  // Bind address (default "127.0.0.1:8081")
		RefreshSeconds int    `yaml:"refresh_seconds"` // Browser auto-refresh interval in seconds (default 10)
		AuthToken      string `yaml:"auth_token"`      // Optional Bearer / Basic Auth password when binding beyond loopback
	} `yaml:"status_web"`

	AllowedClients []string     `yaml:"allowed_clients"`
	Peers          []PeerConfig `yaml:"peers"`
}

// LoadClientConfig reads and parses the client YAML configuration file.
func LoadClientConfig(path string) (*ClientConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read client config file: %w", err)
	}

	var cfg ClientConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal client config: %w", err)
	}

	return &cfg, nil
}

// LoadServerConfig reads and parses the server YAML configuration file.
func LoadServerConfig(path string) (*ServerConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read server config file: %w", err)
	}

	var cfg ServerConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal server config: %w", err)
	}

	return &cfg, nil
}

// EffectivePeerMinRTTMs returns the configured minimum RTT (ms) for DHT peer
// adoption, defaulting to DefaultPeerMinRTTMs when omitted in server.yaml.
// An explicit 0 (or negative value) disables the check.
func (c *ServerConfig) EffectivePeerMinRTTMs() float64 {
	if c == nil || c.Network.PeerMinRTTMs == nil {
		return DefaultPeerMinRTTMs
	}
	if *c.Network.PeerMinRTTMs <= 0 {
		return 0
	}
	return *c.Network.PeerMinRTTMs
}

// EffectivePeerPreferLowestRTT returns whether outbound placement prefers the
// lowest-RTT eligible peers above peer_min_rtt_ms (default true).
func (c *ServerConfig) EffectivePeerPreferLowestRTT() bool {
	if c == nil || c.Network.PeerPreferLowestRTT == nil {
		return DefaultPeerPreferLowestRTT
	}
	return *c.Network.PeerPreferLowestRTT
}

// EffectivePeerSubnetIPv4Bits returns the IPv4 prefix length for peer subnet
// diversity (default 24; explicit 0 disables IPv4 subnet checks).
func (c *ServerConfig) EffectivePeerSubnetIPv4Bits() int {
	if c == nil || c.Network.PeerSubnetIPv4Bits == nil {
		return DefaultPeerSubnetIPv4Bits
	}
	v := *c.Network.PeerSubnetIPv4Bits
	if v <= 0 {
		return 0
	}
	if v > 32 {
		return 32
	}
	return v
}

// EffectivePeerSubnetIPv6Bits returns the IPv6 prefix length for peer subnet
// diversity (default 60; explicit 0 disables IPv6 subnet checks).
func (c *ServerConfig) EffectivePeerSubnetIPv6Bits() int {
	if c == nil || c.Network.PeerSubnetIPv6Bits == nil {
		return DefaultPeerSubnetIPv6Bits
	}
	v := *c.Network.PeerSubnetIPv6Bits
	if v <= 0 {
		return 0
	}
	if v > 128 {
		return 128
	}
	return v
}

// EffectiveSealIdleMinutes returns the idle timeout (in minutes) before an open
// non-empty shard is automatically sealed (default 15; explicit 0 disables it).
func (c *ServerConfig) EffectiveSealIdleMinutes() int {
	if c == nil || c.Storage.SealIdleMinutes == nil {
		return DefaultSealIdleMinutes
	}
	if *c.Storage.SealIdleMinutes <= 0 {
		return 0
	}
	return *c.Storage.SealIdleMinutes
}

// EffectiveMaxOpenShardMinutes returns the maximum age (in minutes) an open
// non-empty shard may remain unsealed (default 1440 / 24h; explicit 0 disables it).
func (c *ServerConfig) EffectiveMaxOpenShardMinutes() int {
	if c == nil || c.Storage.MaxOpenShardMinutes == nil {
		return DefaultMaxOpenShardMinutes
	}
	if *c.Storage.MaxOpenShardMinutes <= 0 {
		return 0
	}
	return *c.Storage.MaxOpenShardMinutes
}

// EffectiveChallengeCooldownMinutes returns the per-peer cooldown (in minutes)
// after a successful challenge before ChallengeWorker will challenge that peer
// again (default 10; explicit 0 disables the cooldown for accelerated testing).
func (c *ServerConfig) EffectiveChallengeCooldownMinutes() int {
	if c == nil || c.Workers.ChallengeCooldownMinutes == nil {
		return DefaultChallengeCooldownMinutes
	}
	if *c.Workers.ChallengeCooldownMinutes <= 0 {
		return 0
	}
	return *c.Workers.ChallengeCooldownMinutes
}

// EffectivePreferredTransport returns "tcp" (default) or "quic".
func (c *ServerConfig) EffectivePreferredTransport() string {
	if c != nil && c.Network.PreferredTransport == "quic" {
		return "quic"
	}
	return DefaultPreferredTransport
}

// EffectivePreferredTransport returns "tcp" (default) or "quic".
func (c *ClientConfig) EffectivePreferredTransport() string {
	if c != nil && c.Server.PreferredTransport == "quic" {
		return "quic"
	}
	return DefaultPreferredTransport
}

func effectiveRetentionInt(ptr *int, def int) int {
	if ptr == nil {
		return def
	}
	if *ptr < 0 {
		return 0
	}
	return *ptr
}

func (c *ClientConfig) EffectiveKeepLast() int {
	if c == nil {
		return DefaultRetentionKeepLast
	}
	return effectiveRetentionInt(c.Retention.KeepLast, DefaultRetentionKeepLast)
}

func (c *ClientConfig) EffectiveKeepDaily() int {
	if c == nil {
		return DefaultRetentionKeepDaily
	}
	return effectiveRetentionInt(c.Retention.KeepDaily, DefaultRetentionKeepDaily)
}

func (c *ClientConfig) EffectiveKeepWeekly() int {
	if c == nil {
		return DefaultRetentionKeepWeekly
	}
	return effectiveRetentionInt(c.Retention.KeepWeekly, DefaultRetentionKeepWeekly)
}

func (c *ClientConfig) EffectiveKeepMonthly() int {
	if c == nil {
		return DefaultRetentionKeepMonthly
	}
	return effectiveRetentionInt(c.Retention.KeepMonthly, DefaultRetentionKeepMonthly)
}

func (c *ClientConfig) EffectiveKeepYearly() int {
	if c == nil {
		return DefaultRetentionKeepYearly
	}
	return effectiveRetentionInt(c.Retention.KeepYearly, DefaultRetentionKeepYearly)
}

func (c *ClientConfig) EffectiveKeepDeletedDays() int {
	if c == nil {
		return DefaultRetentionKeepDeletedDays
	}
	return effectiveRetentionInt(c.Retention.KeepDeletedDays, DefaultRetentionKeepDeletedDays)
}
