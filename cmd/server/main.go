package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"p2p-backup/internal/config"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	internalrpc "p2p-backup/internal/rpc"
	"p2p-backup/internal/server"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
)

type verbosity int

func (v *verbosity) String() string {
	return fmt.Sprintf("%d", *v)
}

func (v *verbosity) Set(s string) error {
	if s == "true" || s == "" {
		*v++
	} else {
		// handle -v=1 etc
		fmt.Sscanf(s, "%d", v)
	}
	return nil
}

func (v *verbosity) IsBoolFlag() bool {
	return true
}

func main() {
	configPath := flag.String("config", "server.yaml", "Path to the server configuration file")
	var v verbosity
	flag.Var(&v, "v", "Enable verbose logging (use -v -v for extra verbosity)")
	flag.Parse()

	// Handle subcommands
	if len(flag.Args()) > 0 {
		command := flag.Arg(0)
		switch command {
		case "keygen", "genkey":
			m, err := crypto.GenerateMnemonic()
			if err != nil {
				log.Fatalf("Failed to generate mnemonic: %v", err)
			}
			id, err := crypto.DeriveIdentity(m, true)
			if err != nil {
				log.Fatalf("Failed to derive identity: %v", err)
			}

			fmt.Println("=== NEW SERVER IDENTITY GENERATED ===")
			fmt.Printf("Mnemonic: %s\n\n", m)
			fmt.Printf("Public Key (P-384, Hex): %s\n", id.PubKeyHex)
			fmt.Printf("PQ Key Fingerprint (ML-DSA-87, Hex): %s\n", id.PQKeyFingerprint)
			fmt.Println("======================================")
			fmt.Println("IMPORTANT: Write down the mnemonic. It is the ONLY way to recover your server.")
			return

		case "identity":
			cfg, err := config.LoadServerConfig(*configPath)
			if err != nil {
				log.Fatalf("Failed to load config: %v", err)
			}
			if cfg.Mnemonic == "" {
				log.Fatal("Identity command requires a mnemonic in the config file")
			}
			id, err := crypto.DeriveIdentity(cfg.Mnemonic, true)
			if err != nil {
				log.Fatalf("Failed to derive identity: %v", err)
			}
			fmt.Printf("Server Public Key (P-384, Hex): %s\n", id.PubKeyHex)
			fmt.Printf("Server PQ Key Fingerprint (ML-DSA-87, Hex): %s\n", id.PQKeyFingerprint)
			return

		case "recover":
			recoverFlags := flag.NewFlagSet("recover", flag.ExitOnError)
			mnemonicStr := recoverFlags.String("mnemonic", "", "The 24-word recovery mnemonic")
			recoverFlags.Parse(flag.Args()[1:])

			if *mnemonicStr == "" {
				log.Fatal("recover command requires --mnemonic")
			}
			destDir := ""
			if recoverFlags.NArg() > 0 {
				destDir = recoverFlags.Arg(0)
			}
			runRecover(*mnemonicStr, destDir, v > 0)
			return

		case "help":
			fmt.Println("Usage: server [options] [command]")
			fmt.Println("\nCommands:")
			fmt.Println("  keygen      Generate a new 24-word recovery mnemonic and public key")
			fmt.Println("  identity    Show public key derived from mnemonic in config")
			fmt.Println("  recover     Recover server state from P2P peers")
			fmt.Println("  help        Show this help message")
			fmt.Println("\nOptions:")
			flag.PrintDefaults()
			return
		}
	}

	verbose := v > 0
	extraVerbose := v > 1

	cfg, err := config.LoadServerConfig(*configPath)
	if err != nil {
		log.Printf("Warning: Failed to load config file %s: %v. Using defaults.", *configPath, err)
		cfg = &config.ServerConfig{}
		cfg.Storage.SQLitePath = "server_state.db"
		cfg.Storage.BlobStoreDir = "server_blobs"
	}

	// 1. Identity Derivation (Mnemonic Mandatory)
	if cfg.Mnemonic == "" {
		log.Fatal("Mnemonic is mandatory in server.yaml. Run 'server keygen' to generate one.")
	}

	if verbose {
		log.Println("Deriving identity and master key from mnemonic...")
	}
	id, err := crypto.DeriveIdentity(cfg.Mnemonic, true)
	if err != nil {
		log.Fatalf("Failed to derive identity from mnemonic: %v", err)
	}

	queueDir := cfg.Storage.QueueDir
	if queueDir == "" {
		queueDir = "server_queue"
	}

	// Ensure directories exist
	dirs := []string{
		filepath.Dir(cfg.Storage.SQLitePath),
		cfg.Storage.BlobStoreDir,
		cfg.Storage.SpoolDir,
		queueDir,
	}
	for _, dir := range dirs {
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0755); err != nil {
				log.Fatalf("Failed to create directory %s: %v", dir, err)
			}
		}
	}

	// Initialize Database
	db, err := server.InitDB(cfg.Storage.SQLitePath)
	if err != nil {
		log.Fatalf("Failed to initialize server database: %v", err)
	}
	defer db.Close()

	// Initialize Engine
	dataShards := cfg.ErasureCoding.DataShardsN
	if dataShards <= 0 {
		dataShards = 10
	}
	parityShards := cfg.ErasureCoding.ParityShardsK
	if parityShards <= 0 {
		parityShards = 4
	}

	pieceSize := cfg.ErasureCoding.TargetPieceSizeBytes
	if pieceSize <= 0 {
		pieceSizeMB := cfg.ErasureCoding.TargetPieceSizeMB
		if pieceSizeMB <= 0 {
			pieceSizeMB = 256
		}
		pieceSize = int64(pieceSizeMB) * 1024 * 1024 // e.g., 256MB per distributed piece
	}
	shardSize := int64(dataShards) * pieceSize

	challengesPerPiece := cfg.ErasureCoding.ChallengesPerPiece
	if challengesPerPiece <= 0 {
		challengesPerPiece = 8
	}

	keepDeletedMinutes := cfg.Storage.KeepDeletedMinutes
	if keepDeletedMinutes <= 0 {
		keepDeletedMinutes = 60 * 24 * 30 // 30 days default
	}

	keepMetadataMinutes := cfg.Storage.KeepMetadataMinutes
	if keepMetadataMinutes <= 0 {
		keepMetadataMinutes = 60 * 24 * 7 // 7 days default
	}

	wasteThreshold := cfg.Storage.WasteThreshold
	if wasteThreshold <= 0 {
		wasteThreshold = 0.5
	}

	gcIntervalMinutes := cfg.Storage.GCIntervalMinutes
	if gcIntervalMinutes <= 0 {
		gcIntervalMinutes = 720 // 12 hours default
	}

	// Parse listen port
	listenAddr := cfg.Network.ListenAddress
	if listenAddr == "" {
		listenAddr = "0.0.0.0:8080"
	}

	hostAddr, portStr, err := net.SplitHostPort(listenAddr)
	if err != nil {
		log.Fatalf("Invalid listen address %s: %v", listenAddr, err)
	}

	var listenAddrs []string
	if hostAddr == "0.0.0.0" || hostAddr == "" {
		// Listen on all interfaces (IPv4 and IPv6)
		listenAddrs = append(listenAddrs,
			fmt.Sprintf("/ip4/0.0.0.0/tcp/%s", portStr),
			fmt.Sprintf("/ip4/0.0.0.0/udp/%s/quic-v1", portStr),
			fmt.Sprintf("/ip6/::/tcp/%s", portStr),
			fmt.Sprintf("/ip6/::/udp/%s/quic-v1", portStr),
		)
	} else if strings.Contains(hostAddr, ":") {
		// IPv6 address
		listenAddrs = append(listenAddrs,
			fmt.Sprintf("/ip6/%s/tcp/%s", hostAddr, portStr),
			fmt.Sprintf("/ip6/%s/udp/%s/quic-v1", hostAddr, portStr),
		)
	} else {
		// IPv4 address
		listenAddrs = append(listenAddrs,
			fmt.Sprintf("/ip4/%s/tcp/%s", hostAddr, portStr),
			fmt.Sprintf("/ip4/%s/udp/%s/quic-v1", hostAddr, portStr),
		)
	}
	p2pPrivKey := id.Libp2pPrivKey

	rm, rmErr := p2p.NewServerResourceManager(cfg.Network.MaxConcurrentStreams)
	if rmErr != nil {
		log.Fatalf("Failed to initialize resource manager: %v", rmErr)
	}

	var hostRef p2p.HostRef
	p2pOpts := []libp2p.Option{
		libp2p.ListenAddrStrings(listenAddrs...),
		libp2p.Identity(p2pPrivKey),
		p2p.TLSOnlySecurity(), // Enforce TLS 1.3 (Go hybrid ML-KEM) and disable Noise downgrade
		libp2p.ResourceManager(rm),
	}
	// NAT Traversal: AutoNAT, signaling-only Relay v2 (if public), AutoRelay via
	// bootstrap + connected peers (if behind NAT), DCUtR UDP hole punching, and optional UPnP.
	p2pOpts = append(p2pOpts, p2p.ServerNATOptions(&hostRef, cfg.Discovery.BootstrapPeers, cfg.Network.EnableUPnP)...)

	p2pHost, err := libp2p.New(p2pOpts...)
	if err != nil {
		log.Fatalf("Failed to start libp2p host: %v", err)
	}
	hostRef.Set(p2pHost)

	fmt.Printf("Server listening on %s (libp2p QUIC/TCP)...\n", listenAddr)
	fmt.Printf("Peer ID: %s\n", p2pHost.ID().String())
	for _, addr := range p2pHost.Addrs() {
		fmt.Printf("  - %s/p2p/%s\n", addr.String(), p2pHost.ID().String())
	}

	// 2. Identity: Canonical public key hex for the RPC handler
	myPubKeyHex := id.PubKeyHex

	var adoptionPeriod time.Duration
	if cfg.Adoption.TestPeriodSeconds > 0 {
		adoptionPeriod = time.Duration(cfg.Adoption.TestPeriodSeconds) * time.Second
	} else if cfg.Adoption.TestPeriodMinutes > 0 {
		adoptionPeriod = time.Duration(cfg.Adoption.TestPeriodMinutes) * time.Minute
	}
	var customTrustTiers []server.TrustTierRule
	for i, tc := range cfg.TrustRamp.Tiers {
		customTrustTiers = append(customTrustTiers, server.TrustTierRule{
			Tier:          i,
			MinAge:        time.Duration(tc.MinAgeSeconds) * time.Second,
			MinPassStreak: tc.MinPassStreak,
			MaxPieces:     tc.MaxPieces,
		})
	}

	var peerEvictionDur time.Duration
	if cfg.Storage.PeerEvictionSeconds > 0 {
		peerEvictionDur = time.Duration(cfg.Storage.PeerEvictionSeconds) * time.Second
	} else if cfg.Storage.PeerEvictionHours > 0 {
		peerEvictionDur = time.Duration(cfg.Storage.PeerEvictionHours) * time.Hour
	}
	var peerGraceDur time.Duration
	if cfg.Storage.PeerGracePeriodSeconds > 0 {
		peerGraceDur = time.Duration(cfg.Storage.PeerGracePeriodSeconds) * time.Second
	} else if cfg.Storage.PeerGracePeriodHours > 0 {
		peerGraceDur = time.Duration(cfg.Storage.PeerGracePeriodHours) * time.Hour
	}

	engine := server.NewEngine(server.EngineConfig{
		DB:                         db,
		ConfigPath:                 *configPath,
		SQLitePath:                 cfg.Storage.SQLitePath,
		BlobStoreDir:               cfg.Storage.BlobStoreDir,
		SpoolDir:                   cfg.Storage.SpoolDir,
		S3Config:                   cfg.Storage.S3,
		QueueDir:                   queueDir,
		DataShards:                 dataShards,
		ParityShards:               parityShards,
		ShardSize:                  shardSize,
		KeepLocalCopy:              cfg.Storage.KeepLocalCopy,
		P2PHost:                    p2pHost,
		ListenAddress:              listenAddr,
		UntrustedPeerUploadLimitMB: cfg.Storage.UntrustedPeerUploadLimitMB,
		Verbose:                    verbose,
		ExtraVerbose:               extraVerbose,
		ChallengesPerPiece:         challengesPerPiece,
		KeepDeletedMinutes:         keepDeletedMinutes,
		KeepMetadataMinutes:        keepMetadataMinutes,
		WasteThreshold:             wasteThreshold,
		GCIntervalMinutes:          gcIntervalMinutes,
		SelfBackupIntervalMinutes:  cfg.Storage.SelfBackupIntervalMinutes,
		PeerEvictionHours:          cfg.Storage.PeerEvictionHours,
		PeerEvictionDuration:       peerEvictionDur,
		PeerGracePeriod:            peerGraceDur,
		BasePieceBuffer:            cfg.Storage.BasePieceBuffer,
		MaxStorageGB:               cfg.Storage.MaxStorageGB,
		MaxUploadKBPS:              cfg.Network.MaxUploadKBPS,
		MaxDownloadKBPS:            cfg.Network.MaxDownloadKBPS,
		MasterKey:                  id.MasterKey,
		PQTLSCert:                  id.PQTLSCert,
		PQKeyFingerprint:           id.PQKeyFingerprint,
		AdminPublicKey:             cfg.AdminPublicKey,
		AdminPQPublicKey:           cfg.AdminPQPublicKey,
		ContactInfo:                cfg.ContactInfo,
		MaxConcurrentStreams:       cfg.Network.MaxConcurrentStreams,
		StandaloneMode:             cfg.Network.StandaloneMode,
		AdoptionEnabled:            cfg.Adoption.Enabled,
		AdoptionPeriodMinutes:      cfg.Adoption.TestPeriodMinutes,
		AdoptionPeriod:             adoptionPeriod,
		AdoptionStages:             cfg.Adoption.Stages,
		AdoptionChallengePieces:    cfg.Adoption.ChallengePieces,
		AdoptionPollInterval:       time.Duration(cfg.Adoption.PollIntervalSeconds) * time.Second,
		TrustTiers:                 customTrustTiers,
		OutboundInterval:           time.Duration(cfg.Workers.OutboundIntervalSeconds) * time.Second,
		ChallengeInterval:          time.Duration(cfg.Workers.ChallengeIntervalSeconds) * time.Second,
		DiscoveryInterval:          time.Duration(cfg.Workers.DiscoveryIntervalSeconds) * time.Second,
		RepairInterval:             time.Duration(cfg.Workers.RepairIntervalSeconds) * time.Second,
		BootstrapPeers:             cfg.Discovery.BootstrapPeers,
		DHTProtocolPrefix:          cfg.Discovery.ProtocolPrefix,
		RequireSubnetDiversity:     cfg.Network.RequireSubnetDiversity,
	})

	if verbose {
		log.Printf("Server engine initialized with identity: %s...", myPubKeyHex[:16])
		log.Printf("Blob storage at: %s", cfg.Storage.BlobStoreDir)
		log.Printf("GC Config: keep_deleted_minutes=%d, waste_threshold=%.2f, gc_interval_minutes=%d", keepDeletedMinutes, wasteThreshold, gcIntervalMinutes)
		if cfg.Network.StandaloneMode {
			log.Println("Running in STANDALONE MODE — no peers, no erasure coding, no challenges")
		}
	}

	// Reconcile hosted_shards against local BlobStore (cleans up wiped peer pieces after DB recovery).
	engine.ReconcileHostedShards(context.Background())

	// Sync pre-authorized allowed_clients from server.yaml into SQLite.
	if err := engine.SyncAllowedClients(context.Background(), cfg.AllowedClients); err != nil {
		log.Printf("Warning: Failed to sync allowed_clients: %v", err)
	}

	peerHandler := server.NewRPCHandler(engine, myPubKeyHex)
	// Create a bootstrap client from the handler that satisfies both interfaces
	engine.LocalPeerNode = internalrpc.PeerNode(capnp.NewClient(peerHandler.NewServer()))

	// Start background workers
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if !cfg.Network.StandaloneMode {
		go engine.StartOutboundWorker(ctx)
		go engine.StartChallengeWorker(ctx)
		go engine.StartSelfBackupWorker(ctx)
		go engine.StartRepairWorker(ctx)
	}
	go engine.StartGCWorker(ctx)

	if cfg.Discovery.Enabled {
		go engine.StartDiscoveryWorker(ctx)
	}

	if cfg.Adoption.Enabled {
		go engine.StartAdoptionWorker(ctx)
	}

	p2pHost.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()

		peerID := s.Conn().RemotePeer()
		pubKeyHex, err := crypto.PubKeyHexForStream(p2pHost, s)
		if err != nil {
			log.Printf("Failed to extract P-384 pubkey from peer %s: %v", peerID, err)
			return
		}

		streamCtx := context.Background()
		pinnedPQ := engine.GetPinnedPQKey(streamCtx, pubKeyHex)
		pqConn, remotePQFP, err := p2p.WrapServerStream(streamCtx, s, id.PQTLSCert, pinnedPQ)
		if err != nil {
			log.Printf("PQ-TLS handshake failed on RPC stream from peer %s: %v", peerID, err)
			return
		}
		defer pqConn.Close()

		if err := engine.VerifyOrBindPQKey(streamCtx, pubKeyHex, remotePQFP); err != nil {
			log.Printf("PQ key binding rejected on RPC stream from peer %s: %v", peerID, err)
			return
		}

		// Apply bandwidth throttling on the PQ-TLS-wrapped connection
		throttledStream := engine.NewThrottledStream(streamCtx, pqConn)
		defer throttledStream.Close()

		// 1. Identify if it's a known client
		status, quota, current, _ := engine.AuthorizeClient(streamCtx, pubKeyHex)

		// 2. Create combined handler that serves both roles
		// Identification is lazy: peer registration happens on Announce or OfferShards
		combinedHandler := server.NewRPCHandler(engine, pubKeyHex)

		// Create a single bootstrap client that implements both via NewServer() helper
		bootstrapClient := capnp.NewClient(combinedHandler.NewServer())

		if verbose {
			log.Printf("Identified %s stream from %s... (client_status=%s, quota=%d/%d MB)",
				s.Protocol(), pubKeyHex[:16], status, current/(1024*1024), quota/(1024*1024))
		}

		if extraVerbose {
			log.Printf("Public Key: %s", pubKeyHex)
		}

		// Bound Cap'n Proto control-plane messages to 8 MiB (bulk transfers use /bdr/stream/2.0.0)
		decoder := capnp.NewDecoder(throttledStream)
		decoder.MaxMessageSize = p2p.MaxRPCMessageSize
		encoder := capnp.NewEncoder(throttledStream)

		codec := &customCodec{
			decoder: decoder,
			encoder: encoder,
			closer:  throttledStream.Close,
		}

		rpcConn := capnprpc.NewConn(transport.New(codec), &capnprpc.Options{
			BootstrapClient: bootstrapClient,
		})

		defer rpcConn.Close()
		<-rpcConn.Done()
	})

	p2pHost.SetStreamHandler(p2p.ProtocolStream, func(s network.Stream) {
		engine.HandleUnifiedStream(s)
	})

	// Wait for termination signal so DHT routing table flushes cleanly to SQLite before host closes.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	log.Printf("Received %v, shutting down server cleanly...", sig)
	cancel()
	if engine.DHT != nil {
		_ = engine.DHT.Close()
	}
	_ = p2pHost.Close()
}

// customCodec wraps a standard Cap'n Proto encoder/decoder pair to allow overriding MaxMessageSize.
type customCodec struct {
	decoder *capnp.Decoder
	encoder *capnp.Encoder
	closer  func() error
}

func (c *customCodec) Encode(m *capnp.Message) error {
	return c.encoder.Encode(m)
}
func (c *customCodec) Decode() (*capnp.Message, error) {
	msg, err := c.decoder.Decode()
	if err != nil {
		return nil, err
	}
	msg.TraverseLimit = p2p.MaxRPCMessageSize // 8 MiB to match MaxMessageSize
	return msg, nil
}
func (c *customCodec) Close() error {
	return c.closer()
}

func runRecover(mnemonic, destDir string, verbose bool) {
	if destDir == "" {
		homeDir, _ := os.UserHomeDir()
		destDir = filepath.Join(homeDir, "recovered")
	}

	id, err := crypto.DeriveIdentity(mnemonic, true)
	if err != nil {
		log.Fatalf("Failed to derive identity: %v", err)
	}

	p2pPrivKey := id.Libp2pPrivKey

	rm, rmErr := p2p.NewServerResourceManager(4)
	if rmErr != nil {
		log.Fatalf("Failed to initialize resource manager: %v", rmErr)
	}

	var recoverHostRef p2p.HostRef
	p2pOpts := []libp2p.Option{
		libp2p.ListenAddrStrings("/ip4/0.0.0.0/tcp/8080", "/ip4/0.0.0.0/udp/8080/quic-v1"),
		libp2p.Identity(p2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(rm),
	}
	p2pOpts = append(p2pOpts, p2p.ServerNATOptions(&recoverHostRef, nil, true)...)

	p2pHost, err := libp2p.New(p2pOpts...)
	if err != nil {
		log.Fatalf("Failed to start libp2p host: %v", err)
	}
	recoverHostRef.Set(p2pHost)

	fmt.Printf("Started recover mode. P2P Host listening on:\n")
	for _, addr := range p2pHost.Addrs() {
		fmt.Printf("  - %s/p2p/%s\n", addr.String(), p2pHost.ID().String())
	}
	fmt.Println("Waiting for a peer to connect to provide the rescue shard...")

	db, _ := server.InitDB(":memory:")
	defer db.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:               db,
		P2PHost:          p2pHost,
		Verbose:          verbose,
		MasterKey:        id.MasterKey,
		PQTLSCert:        id.PQTLSCert,
		PQKeyFingerprint: id.PQKeyFingerprint,
	})

	done := make(chan struct{})
	p2pHost.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		log.Printf("Peer %s connected!", s.Conn().RemotePeer())

		ctx := context.Background()
		pubKeyHex, err := crypto.PubKeyHexForStream(p2pHost, s)
		if err != nil {
			log.Printf("Rejected non-P-384 peer %s during rescue: %v", s.Conn().RemotePeer(), err)
			return
		}
		pqConn, remotePQFP, err := p2p.WrapServerStream(ctx, s, id.PQTLSCert, "")
		if err != nil {
			log.Printf("PQ-TLS handshake failed during rescue from %s: %v", s.Conn().RemotePeer(), err)
			return
		}
		defer pqConn.Close()
		_ = engine.VerifyOrBindPQKey(ctx, pubKeyHex, remotePQFP)

		decoder := capnp.NewDecoder(pqConn)
		decoder.MaxMessageSize = p2p.MaxRPCMessageSize
		encoder := capnp.NewEncoder(pqConn)
		codec := &customCodec{decoder: decoder, encoder: encoder, closer: pqConn.Close}
		rpcConn := capnprpc.NewConn(transport.New(codec), nil)
		peerNode := internalrpc.PeerNode(rpcConn.Bootstrap(ctx))

		err = engine.AttemptRescue(ctx, peerNode, s.Conn().RemotePeer(), destDir)
		if err != nil {
			log.Printf("Rescue from peer failed: %v", err)
			return
		}

		log.Printf("Successfully recovered server state! See %s for details.", destDir)
		close(done)
	})

	<-done
	os.Exit(0)
}
