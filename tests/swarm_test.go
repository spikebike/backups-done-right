package tests

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"p2p-backup/internal/swarmtest"
)

func TestSwarmCollectiveBehavior4TrustedPlus2Untrusted(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-node swarm E2E test in -short mode")
	}

	cfg, err := swarmtest.LoadScenarioConfig(filepath.Join("..", "scenarios", "fast_6peers.yaml"))
	if err != nil {
		t.Fatalf("LoadScenarioConfig: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	var logBuf bytes.Buffer
	cluster, err := swarmtest.NewCluster(ctx, cfg, t.TempDir(), &logBuf)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer cluster.Close()

	if err := cluster.RunScenario(ctx); err != nil {
		t.Log(logBuf.String())
		t.Fatalf("RunScenario failed: %v", err)
	}
	t.Log(logBuf.String())
}

func TestSwarmHardwareFailureDisasterRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-node disaster recovery swarm test in -short mode")
	}

	cfg, err := swarmtest.LoadScenarioConfig(filepath.Join("..", "scenarios", "fast_disaster_recovery.yaml"))
	if err != nil {
		t.Fatalf("LoadScenarioConfig: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	var logBuf bytes.Buffer
	cluster, err := swarmtest.NewCluster(ctx, cfg, t.TempDir(), &logBuf)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer cluster.Close()

	if err := cluster.RunScenario(ctx); err != nil {
		t.Log(logBuf.String())
		t.Fatalf("Disaster recovery RunScenario failed: %v", err)
	}
	t.Log(logBuf.String())
}

func TestSwarmAll6UntrustedPeersTrustRamp(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-node all-untrusted swarm E2E test in -short mode")
	}

	cfg, err := swarmtest.LoadScenarioConfig(filepath.Join("..", "scenarios", "fast_6untrusted.yaml"))
	if err != nil {
		t.Fatalf("LoadScenarioConfig: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	var logBuf bytes.Buffer
	cluster, err := swarmtest.NewCluster(ctx, cfg, t.TempDir(), &logBuf)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer cluster.Close()

	if err := cluster.RunScenario(ctx); err != nil {
		t.Log(logBuf.String())
		t.Fatalf("All-untrusted RunScenario failed: %v", err)
	}
	t.Log(logBuf.String())
}

func TestSwarmMixedPieceSizes64_128_256MiB(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-node mixed-piece-size swarm E2E test in -short mode")
	}

	cfg, err := swarmtest.LoadScenarioConfig(filepath.Join("..", "scenarios", "mixed_piece_sizes_7peers.yaml"))
	if err != nil {
		t.Fatalf("LoadScenarioConfig: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	var logBuf bytes.Buffer
	cluster, err := swarmtest.NewCluster(ctx, cfg, t.TempDir(), &logBuf)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer cluster.Close()

	if err := cluster.RunScenario(ctx); err != nil {
		t.Log(logBuf.String())
		t.Fatalf("Mixed piece size RunScenario failed: %v", err)
	}
	t.Log(logBuf.String())
}

func TestSwarmDemo5Peers3Plus1WithStatusWeb(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-node demo swarm E2E test in -short mode")
	}

	cfg, err := swarmtest.LoadScenarioConfig(filepath.Join("..", "scenarios", "demo_5peers_3plus1.yaml"))
	if err != nil {
		t.Fatalf("LoadScenarioConfig: %v", err)
	}
	// Skip interactive human wait timers in automated test runs.
	cfg.StatusWeb.StartDelaySeconds = 0
	cfg.StatusWeb.EndDelaySeconds = 0

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	var logBuf bytes.Buffer
	cluster, err := swarmtest.NewCluster(ctx, cfg, t.TempDir(), &logBuf)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer cluster.Close()

	if err := cluster.RunScenario(ctx); err != nil {
		t.Log(logBuf.String())
		t.Fatalf("Demo 5-peer 3+1 RunScenario failed: %v", err)
	}
	if cluster.StatusWebURL == "" {
		t.Fatalf("expected StatusWebURL to be populated during demo scenario")
	}
	t.Log(logBuf.String())
}
