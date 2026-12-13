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
		ExpectedServerKey   string `yaml:"expected_server_key"`    // Hex PKIX public key (ECDSA P-384) of the server
		ExpectedServerPQKey string `yaml:"expected_server_pq_key"` // 64-char hex BLAKE3-256 fingerprint of the server's ML-DSA-87 key
	} `yaml:"server"`

	Crypto struct {
		Password          string `yaml:"password"`            // Legacy (unused); encryption derives from mnemonic or shared_key
		SharedKey         string `yaml:"shared_key"`          // Optional 64-char hex 256-bit key or BIP-39 mnemonic for cross-client dedup within a trust group
		BlockSizeBytes    int    `yaml:"block_size_bytes"`
		EnableCompression *bool  `yaml:"enable_compression"` // Defaults to true if omitted
	} `yaml:"crypto"`

	Pipeline struct {
		ScanThreads      int `yaml:"scan_threads"`
		CryptoThreads    int `yaml:"crypto_threads"`
		UploadThreads    int `yaml:"upload_threads"`
		MaxPipelineMemMB int `yaml:"max_pipeline_mem_mb"`
		BatchUploadSize  int `yaml:"batch_upload_size"`
	} `yaml:"pipeline"`

	Storage struct {
		SQLitePath string `yaml:"sqlite_path"`
		SpoolDir   string `yaml:"spool_dir"`
		UploadDir  string `yaml:"upload_dir"`
	} `yaml:"storage"`

	BackupDirectories []BackupSource `yaml:"backup_directories"`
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

// ServerConfig represents the configuration for the zero-knowledge server node.
type ServerConfig struct {
	Mnemonic         string `yaml:"mnemonic"`            // 24-word recovery phrase
	AdminPublicKey   string `yaml:"admin_public_key"`    // Authorized client P-384 public key (hex) for management
	AdminPQPublicKey string `yaml:"admin_pq_public_key"` // Optional 64-char hex ML-DSA-87 fingerprint pinned for the admin client
	ContactInfo    string `yaml:"contact_info"`     // Optional contact info (email, social, etc.)
	Network struct {
		ListenAddress          string `yaml:"listen_address"`
		EnableUPnP             bool   `yaml:"enable_upnp"`
		StandaloneMode         bool   `yaml:"standalone_mode"` // If true, no peers, no erasure coding, no challenges
		MaxUploadKBPS          int    `yaml:"max_upload_kbps"`
		MaxDownloadKBPS        int    `yaml:"max_download_kbps"`
		MaxConcurrentStreams   int    `yaml:"max_concurrent_streams"`
		RequireSubnetDiversity bool   `yaml:"require_subnet_diversity"` // If true, refuse placing two RS pieces of a shard in the same public /24 (IPv4) or /48 (IPv6); default false (soft preference)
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
		DisableClientDelete        bool    `yaml:"disable_client_delete"`        // Append-only mode: reject DeleteItems (prune) from non-admin clients to protect against ransomware
		WasteThreshold             float64 `yaml:"waste_threshold"`              // Percentage (0.0 to 1.0) of deleted bytes to trigger GC
		MaxStorageGB               int     `yaml:"max_storage_gb"`               // Maximum total disk space to use for all shards
		GCIntervalMinutes          int     `yaml:"gc_interval_minutes"`          // How often to run the GC worker
		SelfBackupIntervalMinutes  int     `yaml:"self_backup_interval_minutes"` // How often to backup the server's own database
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
		ProtocolPrefix string   `yaml:"protocol_prefix"` // Optional private DHT prefix (e.g. "/bdr/kad/1.0.0"); empty uses the public IPFS DHT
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
		OutboundIntervalSeconds  int `yaml:"outbound_interval_seconds"`  // Default 60s
		ChallengeIntervalSeconds int `yaml:"challenge_interval_seconds"` // Default 60s (jittered ±50%)
		DiscoveryIntervalSeconds int `yaml:"discovery_interval_seconds"` // Default 900s (15m)
		RepairIntervalSeconds    int `yaml:"repair_interval_seconds"`    // Default 900s (15m)
	} `yaml:"workers"`

	TrustRamp struct {
		Tiers []TrustTierConfig `yaml:"tiers"` // Optional custom graduated trust ramp tiers (empty = production 14-day schedule)
	} `yaml:"trust_ramp"`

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
