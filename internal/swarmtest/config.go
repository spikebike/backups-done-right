package swarmtest

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
	"p2p-backup/internal/config"
	"p2p-backup/internal/server"
)

// ScenarioConfig defines a fully config-driven multi-node TBR swarm simulation
// with zero hardcoded piece sizes, adoption timers, or trust-ramp schedules.
type ScenarioConfig struct {
	Name                 string `yaml:"name"`
	TrustedPeers         int    `yaml:"trusted_peers"`
	UntrustedPeers       int    `yaml:"untrusted_peers"`
	UntrustedWithClients bool   `yaml:"untrusted_with_clients"`
	FilesPerClient       int    `yaml:"files_per_client"`
	FileSizeBytes        int    `yaml:"file_size_bytes"`
	ProtocolPrefix       string `yaml:"protocol_prefix"`

	ErasureCoding struct {
		DataShardsN        int   `yaml:"data_shards_n"`
		ParityShardsK      int   `yaml:"parity_shards_k"`
		PieceSizeBytes     int64 `yaml:"piece_size_bytes"`
		PeerPieceSizesMB   []int `yaml:"peer_piece_sizes_mb"` // Optional per-peer piece size overrides in MiB (indexed by spawn order)
		ChallengesPerPiece int   `yaml:"challenges_per_piece"`
		KeepLocalCopy      bool  `yaml:"keep_local_copy"`
	} `yaml:"erasure_coding"`

	Adoption struct {
		Enabled             bool `yaml:"enabled"`
		TestPeriodSeconds   int  `yaml:"test_period_seconds"`
		Stages              int  `yaml:"stages"`
		ChallengePieces     int  `yaml:"challenge_pieces"`
		PollIntervalSeconds int  `yaml:"poll_interval_seconds"`
	} `yaml:"adoption"`

	Workers struct {
		OutboundIntervalSeconds  int `yaml:"outbound_interval_seconds"`
		ChallengeIntervalSeconds int `yaml:"challenge_interval_seconds"`
		DiscoveryIntervalSeconds int `yaml:"discovery_interval_seconds"`
		RepairIntervalSeconds    int `yaml:"repair_interval_seconds"`
	} `yaml:"workers"`

	TrustRamp struct {
		MinTrustTier int                      `yaml:"min_trust_tier"` // Optional: require every DHT peer relation on client-owning nodes to reach at least this tier
		Tiers        []config.TrustTierConfig `yaml:"tiers"`
	} `yaml:"trust_ramp"`

	Phases struct {
		Phase1SettleTimeoutSeconds   int  `yaml:"phase1_settle_timeout_seconds"`
		Phase2ConvergeTimeoutSeconds int  `yaml:"phase2_converge_timeout_seconds"`
		SealAfterBackup              bool `yaml:"seal_after_backup"`          // Immediately seal each node's open partial shard after backup
		PurgeLocalBeforeRestore      bool `yaml:"purge_local_before_restore"` // Delete local shard_* files in blobs/ & queue/ before Phase 3 restore to prove pure remote RS recovery
		KillPeersBeforeRestore       int  `yaml:"kill_peers_before_restore"`
		StatusIntervalSeconds        int  `yaml:"status_interval_seconds"`
		VerboseNodes                 bool `yaml:"verbose_nodes"`
	} `yaml:"phases"`

	DisasterRecovery struct {
		Enabled                bool   `yaml:"enabled"`
		TargetPeer             string `yaml:"target_peer"`              // Peer to completely wipe & recover (default "p1")
		OfflineSeconds         int    `yaml:"offline_seconds"`          // Duration target stays offline before reinstall (within grace period)
		GracePeriodSeconds     int    `yaml:"grace_period_seconds"`     // Offline grace period before trust-tier demotion
		EvictionSeconds        int    `yaml:"eviction_seconds"`         // Eviction window before RepairWorker marks pieces lost
		RecoveryTimeoutSeconds int    `yaml:"recovery_timeout_seconds"` // Max wait for a surviving peer to connect and deliver the recovery shard
	} `yaml:"disaster_recovery"`

	StatusWeb struct {
		Enabled           bool   `yaml:"enabled"`             // Start an embedded live status web dashboard on p1
		ListenAddress     string `yaml:"listen_address"`      // Bind address (default "127.0.0.1:0" for an ephemeral free port)
		RefreshSeconds    int    `yaml:"refresh_seconds"`     // Browser auto-refresh interval in seconds (default 2)
		StartDelaySeconds int    `yaml:"start_delay_seconds"` // Wait N seconds after printing URL before launching uploads
		EndDelaySeconds   int    `yaml:"end_delay_seconds"`   // Optional pause after completion so user can inspect final dashboard state
	} `yaml:"status_web"`
}

// LoadScenarioConfig reads a YAML swarm scenario file and applies sensible defaults.
func LoadScenarioConfig(path string) (*ScenarioConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read scenario config %q: %w", path, err)
	}
	var cfg ScenarioConfig
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("parse scenario config %q: %w", path, err)
	}
	cfg.ApplyDefaults()
	return &cfg, nil
}

// ApplyDefaults fills any unset fields with coherent defaults.
func (c *ScenarioConfig) ApplyDefaults() {
	if c.Name == "" {
		c.Name = "tbr-swarm-scenario"
	}
	if c.TrustedPeers < 0 {
		c.TrustedPeers = 0
	}
	if c.UntrustedPeers < 0 {
		c.UntrustedPeers = 0
	}
	if c.TrustedPeers == 0 && c.UntrustedPeers == 0 {
		c.TrustedPeers = 4
	}
	if c.TrustedPeers == 0 && c.UntrustedPeers > 0 {
		c.UntrustedWithClients = true
	}
	if c.FilesPerClient <= 0 {
		c.FilesPerClient = 128
	}
	if c.FileSizeBytes <= 0 {
		c.FileSizeBytes = 32 * 1024
	}
	if c.ProtocolPrefix == "" {
		c.ProtocolPrefix = "/tbr-swarmtest/kad/1.0.0"
	}
	if c.ErasureCoding.DataShardsN <= 0 {
		c.ErasureCoding.DataShardsN = 3
	}
	if c.ErasureCoding.ParityShardsK < 0 {
		c.ErasureCoding.ParityShardsK = 2
	}
	if c.ErasureCoding.PieceSizeBytes <= 0 {
		c.ErasureCoding.PieceSizeBytes = 256 * 1024
	}
	if c.ErasureCoding.ChallengesPerPiece <= 0 {
		c.ErasureCoding.ChallengesPerPiece = 8
	}
	if c.Adoption.Stages <= 0 {
		c.Adoption.Stages = server.DefaultAdoptionStages
	}
	if c.Adoption.ChallengePieces <= 0 {
		c.Adoption.ChallengePieces = 1
	}
	if c.Adoption.PollIntervalSeconds <= 0 {
		c.Adoption.PollIntervalSeconds = 2
	}
	if c.Workers.OutboundIntervalSeconds <= 0 {
		c.Workers.OutboundIntervalSeconds = 2
	}
	if c.Workers.ChallengeIntervalSeconds <= 0 {
		c.Workers.ChallengeIntervalSeconds = 2
	}
	if c.Workers.DiscoveryIntervalSeconds <= 0 {
		c.Workers.DiscoveryIntervalSeconds = 5
	}
	if c.Workers.RepairIntervalSeconds <= 0 {
		c.Workers.RepairIntervalSeconds = 15
	}
	if c.Phases.Phase1SettleTimeoutSeconds <= 0 {
		c.Phases.Phase1SettleTimeoutSeconds = 120
	}
	if c.Phases.Phase2ConvergeTimeoutSeconds <= 0 {
		c.Phases.Phase2ConvergeTimeoutSeconds = 600
	}
	if c.Phases.StatusIntervalSeconds <= 0 {
		c.Phases.StatusIntervalSeconds = 5
	}
	if c.DisasterRecovery.Enabled {
		if c.DisasterRecovery.TargetPeer == "" {
			c.DisasterRecovery.TargetPeer = "p1"
		}
		if c.DisasterRecovery.OfflineSeconds <= 0 {
			c.DisasterRecovery.OfflineSeconds = 4
		}
		if c.DisasterRecovery.GracePeriodSeconds <= 0 {
			c.DisasterRecovery.GracePeriodSeconds = 60
		}
		if c.DisasterRecovery.EvictionSeconds <= 0 {
			c.DisasterRecovery.EvictionSeconds = 120
		}
		if c.DisasterRecovery.RecoveryTimeoutSeconds <= 0 {
			c.DisasterRecovery.RecoveryTimeoutSeconds = 60
		}
	}
	if c.StatusWeb.Enabled {
		if c.StatusWeb.ListenAddress == "" {
			c.StatusWeb.ListenAddress = "127.0.0.1:0"
		}
		if c.StatusWeb.RefreshSeconds <= 0 {
			c.StatusWeb.RefreshSeconds = 2
		}
	}
}

// TrustTierRules converts the YAML trust ramp schedule into server.TrustTierRule slices.
func (c *ScenarioConfig) TrustTierRules() []server.TrustTierRule {
	if len(c.TrustRamp.Tiers) == 0 {
		return server.DefaultTrustTiers()
	}
	rules := make([]server.TrustTierRule, 0, len(c.TrustRamp.Tiers))
	for i, tc := range c.TrustRamp.Tiers {
		rules = append(rules, server.TrustTierRule{
			Tier:          i,
			MinAge:        time.Duration(tc.MinAgeSeconds) * time.Second,
			MinPassStreak: tc.MinPassStreak,
			MaxPieces:     tc.MaxPieces,
		})
	}
	return rules
}

// TotalPiecesPerShard returns N + K.
func (c *ScenarioConfig) TotalPiecesPerShard() int {
	return c.ErasureCoding.DataShardsN + c.ErasureCoding.ParityShardsK
}

// PieceSizeForPeer returns the piece size in bytes for the 0-indexed peer
// spawn order, honoring ErasureCoding.PeerPieceSizesMB when provided.
func (c *ScenarioConfig) PieceSizeForPeer(index int) int64 {
	if index >= 0 && index < len(c.ErasureCoding.PeerPieceSizesMB) && c.ErasureCoding.PeerPieceSizesMB[index] > 0 {
		return int64(c.ErasureCoding.PeerPieceSizesMB[index]) * 1024 * 1024
	}
	return c.ErasureCoding.PieceSizeBytes
}
