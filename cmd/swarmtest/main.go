package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"p2p-backup/internal/swarmtest"
)

func main() {
	configPath := flag.String("config", "scenarios/watch_6peers.yaml", "Path to the YAML swarm scenario config")
	workDir := flag.String("workdir", "", "Optional directory for node state/DBs (defaults to an auto-cleaned temp dir)")
	keepWorkDir := flag.Bool("keep", false, "Keep the temporary workdir after completion for SQLite inspection")
	verboseNodes := flag.Bool("v", false, "Override config to enable verbose per-node logs")
	flag.Parse()

	cfg, err := swarmtest.LoadScenarioConfig(*configPath)
	if err != nil {
		log.Fatalf("Failed to load scenario config: %v", err)
	}
	if *verboseNodes {
		cfg.Phases.VerboseNodes = true
	}

	dir := *workDir
	autoTemp := false
	if dir == "" {
		dir, err = os.MkdirTemp("", "bdr-swarm-*")
		if err != nil {
			log.Fatalf("Failed to create temp workdir: %v", err)
		}
		autoTemp = true
	}
	if autoTemp && !*keepWorkDir {
		defer os.RemoveAll(dir)
	} else {
		fmt.Printf("Swarm state directory (preserved): %s\n", dir)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		fmt.Printf("\nReceived %v, shutting down swarm cleanly...\n", sig)
		cancel()
	}()

	cluster, err := swarmtest.NewCluster(ctx, cfg, dir, os.Stdout)
	if err != nil {
		log.Fatalf("Failed to create swarm cluster: %v", err)
	}
	defer cluster.Close()

	if err := cluster.RunScenario(ctx); err != nil {
		log.Fatalf("Swarm scenario failed: %v", err)
	}
}
