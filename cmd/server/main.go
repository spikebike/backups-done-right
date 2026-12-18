package main

import (
	"bufio"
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
	"p2p-backup/internal/wizard"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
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

// verbosityDouble implements flag.Value for -vv, setting verbosity to at least 2.
type verbosityDouble struct {
	v *verbosity
}

func (d verbosityDouble) String() string {
	if d.v == nil {
		return "false"
	}
	return fmt.Sprintf("%t", *d.v >= 2)
}

func (d verbosityDouble) Set(s string) error {
	if s == "false" || s == "0" {
		return nil
	}
	if *d.v < 2 {
		*d.v = 2
	}
	return nil
}

func (d verbosityDouble) IsBoolFlag() bool {
	return true
}

func main() {
	configPath := flag.String("config", "server.yaml", "Path to the server configuration file")
	var v verbosity
	flag.Var(&v, "v", "Verbose output: print once-a-minute shard and peer status summary (use -vv or -v -v for detailed worker logging)")
	flag.Var(verbosityDouble{&v}, "vv", "Extra verbose output: detailed per-piece, per-shard, and per-worker logging (same as -v -v)")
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

		case "init":
			runServerInit(flag.Args()[1:], *configPath, v > 0)
			return

		case "recover":
			runServerRecover(flag.Args()[1:], *configPath, v > 0)
			return

		case "help":
			fmt.Println("Usage: server [options] [command]")
			fmt.Println("\nCommands:")
			fmt.Println("  init        Guided setup wizard (or pass -yes for quick defaults, or a 24-word mnemonic to recover from peers)")
			fmt.Println("  recover     Recover server.yaml and server.db from surviving P2P peers (via DHT or -peer)")
			fmt.Println("  keygen      Generate a new 24-word recovery mnemonic and public key")
			fmt.Println("  identity    Show public key derived from mnemonic in config")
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
		if cfg.Storage.KeepLocalCopy {
			challengesPerPiece = 8
		} else {
			challengesPerPiece = 16
		}
	}

	keepDeletedMinutes := cfg.Storage.KeepDeletedMinutes
	if keepDeletedMinutes <= 0 {
		keepDeletedMinutes = 60 * 24 * 30 // 30 days default
	}

	keepMetadataMinutes := cfg.Storage.KeepMetadataMinutes
	if keepMetadataMinutes <= 0 {
		keepMetadataMinutes = 60 * 24 * 30 // 30 days default
	}

	wasteThreshold := cfg.Storage.WasteThreshold
	if wasteThreshold <= 0 {
		wasteThreshold = 0.25 // Repack sealed shards when >= 25% wasted (< 75% live)
	}

	gcIntervalMinutes := cfg.Storage.GCIntervalMinutes
	if gcIntervalMinutes <= 0 {
		gcIntervalMinutes = 60 // 60 minutes default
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

	effectiveMaxStreams := cfg.Network.MaxConcurrentStreams
	if effectiveMaxStreams <= 0 {
		effectiveMaxStreams = p2p.DefaultMaxConcurrentStreams()
	}
	preferredTransport := cfg.EffectivePreferredTransport()

	rm, rmErr := p2p.NewServerResourceManager(effectiveMaxStreams)
	if rmErr != nil {
		log.Fatalf("Failed to initialize resource manager: %v", rmErr)
	}

	var hostRef p2p.HostRef
	p2pOpts := []libp2p.Option{
		libp2p.ListenAddrStrings(listenAddrs...),
		libp2p.Identity(p2pPrivKey),
		p2p.TLSOnlySecurity(), // Enforce TLS 1.3 (Go hybrid ML-KEM) and disable Noise downgrade
		p2p.DialRankerOption(preferredTransport),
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

	fmt.Printf("Server listening on %s (libp2p TCP/QUIC, preferred_transport=%s, max_concurrent_streams=%d)...\n", listenAddr, preferredTransport, effectiveMaxStreams)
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
	var contractInitialDur time.Duration
	if cfg.Contracts.InitialDurationSeconds > 0 {
		contractInitialDur = time.Duration(cfg.Contracts.InitialDurationSeconds) * time.Second
	} else if cfg.Contracts.InitialDurationHours > 0 {
		contractInitialDur = time.Duration(cfg.Contracts.InitialDurationHours) * time.Hour
	}
	var contractMaxDur time.Duration
	if cfg.Contracts.MaxContractSeconds > 0 {
		contractMaxDur = time.Duration(cfg.Contracts.MaxContractSeconds) * time.Second
	} else if cfg.Contracts.MaxContractDays > 0 {
		contractMaxDur = time.Duration(cfg.Contracts.MaxContractDays) * 24 * time.Hour
	}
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
		Verbose:                    extraVerbose,
		ExtraVerbose:               extraVerbose,
		ChallengesPerPiece:         challengesPerPiece,
		KeepDeletedMinutes:         keepDeletedMinutes,
		KeepMetadataMinutes:        keepMetadataMinutes,
		PurgeClientDays:            cfg.Storage.PurgeClientDays,
		DisableClientDelete:        cfg.Storage.DisableClientDelete,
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
		MaxConcurrentStreams:       effectiveMaxStreams,
		PreferredTransport:         preferredTransport,
		StandaloneMode:             cfg.Network.StandaloneMode,
		AdoptionEnabled:            cfg.Adoption.Enabled,
		AdoptionPeriodMinutes:      cfg.Adoption.TestPeriodMinutes,
		AdoptionPeriod:             adoptionPeriod,
		AdoptionStages:             cfg.Adoption.Stages,
		AdoptionChallengePieces:    cfg.Adoption.ChallengePieces,
		AdoptionPollInterval:       time.Duration(cfg.Adoption.PollIntervalSeconds) * time.Second,
		TrustTiers:                 customTrustTiers,
		ContractInitialPieces:      cfg.Contracts.InitialPieces,
		ContractInitialDuration:    contractInitialDur,
		ContractMaxDuration:        contractMaxDur,
		ContractRenewalNotice:      cfg.Contracts.RenewalNoticePct,
		ContractCheckInterval:      time.Duration(cfg.Contracts.CheckIntervalSeconds) * time.Second,
		ContractMinUptimePct:       cfg.Contracts.MinUptimePct,
		ContractMaxCryptoFailPct:   cfg.Contracts.MaxCryptoFailPct,
		ContractDecoyRenewals:      cfg.Contracts.DecoyRenewals,
		OutboundInterval:           time.Duration(cfg.Workers.OutboundIntervalSeconds) * time.Second,
		ChallengeInterval:          time.Duration(cfg.Workers.ChallengeIntervalSeconds) * time.Second,
		ChallengeCooldown:          time.Duration(cfg.EffectiveChallengeCooldownMinutes()) * time.Minute,
		DiscoveryInterval:          time.Duration(cfg.Workers.DiscoveryIntervalSeconds) * time.Second,
		RepairInterval:             time.Duration(cfg.Workers.RepairIntervalSeconds) * time.Second,
		SealIdleDuration:           time.Duration(cfg.EffectiveSealIdleMinutes()) * time.Minute,
		MaxOpenShardDuration:       time.Duration(cfg.EffectiveMaxOpenShardMinutes()) * time.Minute,
		BootstrapPeers:             cfg.Discovery.BootstrapPeers,
		DHTProtocolPrefix:          cfg.Discovery.ProtocolPrefix,
		PeerMinRTTMs:               cfg.EffectivePeerMinRTTMs(),
		PeerPreferLowestRTT:        cfg.EffectivePeerPreferLowestRTT(),
		PeerSubnetIPv4Bits:         cfg.EffectivePeerSubnetIPv4Bits(),
		PeerSubnetIPv6Bits:         cfg.EffectivePeerSubnetIPv6Bits(),
		PeerRequireSubnetDiversity: cfg.Network.PeerRequireSubnetDiversity,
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
		go engine.StartAutoSealWorker(ctx)
		go engine.StartContractWorker(ctx)
	}
	go engine.StartGCWorker(ctx)

	if cfg.Discovery.Enabled {
		go engine.StartDiscoveryWorker(ctx)
	}

	if cfg.Adoption.Enabled {
		go engine.StartAdoptionWorker(ctx)
	}

	if verbose {
		go engine.StartStatusReporter(ctx, time.Minute, nil)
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

		if extraVerbose {
			log.Printf("Identified %s stream from %s... (client_status=%s, quota=%d/%d MB)",
				s.Protocol(), pubKeyHex[:16], status, current/(1024*1024), quota/(1024*1024))
			log.Printf("Public Key: %s", pubKeyHex)
		}

		// Bound Cap'n Proto control-plane messages to 8 MiB (bulk transfers use /tbr/stream/2.0.0)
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

	if cfg.StatusWeb.Enabled {
		sws, err := server.StartStatusWebServer(ctx, engine, server.StatusWebConfig{
			ListenAddress:  cfg.StatusWeb.ListenAddress,
			RefreshSeconds: cfg.StatusWeb.RefreshSeconds,
			AuthToken:      cfg.StatusWeb.AuthToken,
			NodeName:       cfg.ContactInfo,
		})
		if err != nil {
			log.Printf("Warning: failed to start status web dashboard: %v", err)
		} else {
			defer sws.Close()
			fmt.Printf("Status dashboard listening at %s (read-only)\n", sws.URL())
		}
	}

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

func runServerInit(subArgs []string, defaultConfigPath string, topVerbose bool) {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	cfgFlag := fs.String("config", defaultConfigPath, "Output path for server.yaml")
	listenFlag := fs.String("listen", "0.0.0.0:8080", "Listen address (host:port)")
	mnemFlag := fs.String("mnemonic", "", "24-word server recovery phrase (omit to prompt; leave blank to create a new server)")
	bootFlag := fs.String("bootstrap", "", "Comma-separated DHT bootstrap multiaddrs (optional)")
	prefixFlag := fs.String("protocol-prefix", "", "Optional private DHT protocol prefix (e.g. /tbr)")
	peerFlag := fs.String("peer", "", "Optional comma-separated surviving peer multiaddrs to dial immediately during recovery")
	noDHTFlag := fs.Bool("no-dht", false, "Disable DHT join during recovery")
	freshFlag := fs.Bool("fresh", false, "Write a fresh server.yaml even when an existing mnemonic is provided (skip peer recovery)")
	forceFlag := fs.Bool("force", false, "Overwrite an existing server.yaml")
	autoYes := fs.Bool("yes", false, "Non-interactive quick setup using defaults/flags (skip guided wizard prompts)")
	verboseFlag := fs.Bool("v", topVerbose, "Enable verbose logging")
	_, _ = parseSubcommandFlags(fs, subArgs)

	listenExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "listen" {
			listenExplicit = true
		}
	})

	mnemonic := strings.TrimSpace(*mnemFlag)
	bootstrapPeers := splitCSV(*bootFlag)
	directPeers := splitCSV(*peerFlag)

	// Guided interactive onboarding (default when -yes is not passed and we aren't jumping straight into mnemonic recovery).
	if !*autoYes && (mnemonic == "" || *freshFlag) {
		p := wizard.NewPrompter(os.Stdin, os.Stdout)
		out, err := runGuidedServerWizard(p, serverWizardInput{
			ConfigPath:        *cfgFlag,
			ListenAddress:     *listenFlag,
			ListenExplicit:    listenExplicit,
			Mnemonic:          mnemonic,
			NoDHT:             *noDHTFlag,
			BootstrapPeers:    bootstrapPeers,
			DHTProtocolPrefix: *prefixFlag,
			Fresh:             *freshFlag,
			Overwrite:         *forceFlag,
		})
		if err != nil {
			log.Fatalf("Server init failed: %v", err)
		}
		if out.RecoverMnemonic != "" {
			mnemonic = out.RecoverMnemonic
			// Fall through to Path B: Disaster recovery below.
		} else {
			res := out.ServerResult
			fmt.Printf("\nServer configuration written to: %s (mode 0600)\n", res.ConfigPath)
			fmt.Printf("  Server P-384 Public Key: %s\n", res.Identity.PubKeyHex)
			fmt.Printf("  Server ML-DSA-87 PQ Key: %s\n", res.Identity.PQKeyFingerprint)
			if out.ClientResult != nil {
				cRes := out.ClientResult
				fmt.Printf("\nPaired admin client configuration written to: %s (mode 0600)\n", cRes.ConfigPath)
				if cRes.HostName != "" {
					fmt.Printf("  Host Name:               %s (group mode; 24-word phrase NOT stored on disk)\n", cRes.HostName)
				}
				fmt.Printf("  Client P-384 Public Key: %s (pre-authorized as server admin)\n", cRes.ClientIdentity.PubKeyHex)
				fmt.Printf("  Client ML-DSA-87 PQ Key: %s\n", cRes.ClientIdentity.PQKeyFingerprint)
				fmt.Println("\nNext steps:")
				fmt.Printf("  1. Start the server:          ./bin/server -config %s\n", res.ConfigPath)
				if out.StatusWebURL != "" {
					fmt.Printf("     (Live status dashboard:    %s)\n", out.StatusWebURL)
				}
				fmt.Printf("  2. Preview backup & churn:    ./bin/client -config %s backup --dry-run\n", cRes.ConfigPath)
				fmt.Printf("  3. Run your first backup:     ./bin/client -config %s backup --seal\n", cRes.ConfigPath)
				fmt.Printf("  4. Check server/swarm status: ./bin/client -config %s status\n", cRes.ConfigPath)
			} else {
				fmt.Println("\nNext steps:")
				fmt.Printf("  1. Start the server:       ./bin/server -config %s\n", res.ConfigPath)
				if out.StatusWebURL != "" {
					fmt.Printf("     (Live status dashboard: %s)\n", out.StatusWebURL)
				}
				fmt.Println("  2. Initialize your client: ./bin/client init")
				fmt.Printf("  3. Add the client's keys to %s as admin_public_key / admin_pq_public_key and restart.\n", res.ConfigPath)
			}
			return
		}
	}

	// Path A (-yes non-interactive): Fresh server setup.
	if mnemonic == "" || *freshFlag {
		res, err := server.InitNewServer(server.NewServerInitOptions{
			Mnemonic:          mnemonic,
			ConfigPath:        *cfgFlag,
			ListenAddress:     *listenFlag,
			EnableUPnP:        true,
			DiscoveryEnabled:  !*noDHTFlag,
			BootstrapPeers:    bootstrapPeers,
			DHTProtocolPrefix: *prefixFlag,
			AdoptionEnabled:   true,
			Overwrite:         *forceFlag,
		})
		if err != nil {
			log.Fatalf("Server init failed: %v", err)
		}

		if res.GeneratedMnemonic {
			fmt.Println("\n=== NEW 24-WORD SERVER RECOVERY PHRASE GENERATED ===")
			fmt.Printf("Mnemonic: %s\n", res.Mnemonic)
			fmt.Println("====================================================")
			fmt.Println("IMPORTANT: Write this phrase down safely. It is the ONLY way to recover your server after hardware failure.")
		}

		fmt.Printf("\nServer configuration written to: %s (mode 0600)\n", res.ConfigPath)
		fmt.Printf("  Server P-384 Public Key: %s\n", res.Identity.PubKeyHex)
		fmt.Printf("  Server ML-DSA-87 PQ Key: %s\n", res.Identity.PQKeyFingerprint)
		fmt.Println("\nNext steps:")
		fmt.Printf("  1. Start the server:       server -config %s\n", res.ConfigPath)
		fmt.Println("  2. Initialize your client: client init")
		fmt.Printf("  3. Add the client's keys to %s as admin_public_key / admin_pq_public_key and restart.\n", res.ConfigPath)
		return
	}

	// Path B: Disaster recovery using an existing 24-word mnemonic.
	if !*forceFlag {
		if _, err := os.Stat(*cfgFlag); err == nil {
			log.Fatalf("Refusing to overwrite existing %q (pass -force to overwrite during recovery)", *cfgFlag)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	res, err := server.RecoverServer(ctx, server.RecoverServerOptions{
		Mnemonic:          mnemonic,
		ListenAddress:     *listenFlag,
		ConfigPath:        *cfgFlag,
		InstallInPlace:    true,
		EnableDHT:         !*noDHTFlag,
		BootstrapPeers:    bootstrapPeers,
		DHTProtocolPrefix: *prefixFlag,
		DirectPeers:       directPeers,
		EnableUPnP:        true,
		Verbose:           *verboseFlag,
		OnListening:       printRecoveryListeningBanner,
	})
	if err != nil {
		log.Fatalf("Server recovery failed: %v", err)
	}

	fmt.Println("\n=== SERVER RECOVERY COMPLETE ===")
	fmt.Printf("  Recovered From Peer:     %s\n", res.RecoveredFrom.String())
	fmt.Printf("  Server Peer ID:          %s\n", res.PeerID.String())
	fmt.Printf("  Server P-384 Public Key: %s\n", res.Identity.PubKeyHex)
	fmt.Printf("  Server ML-DSA-87 PQ Key: %s\n", res.Identity.PQKeyFingerprint)
	if res.RecoveredConfig {
		fmt.Printf("  Recovered Config:        %s (mode 0600)\n", res.ConfigPath)
	} else {
		fmt.Printf("  Generated Config:        %s (mode 0600; bundle had no server.yaml)\n", res.ConfigPath)
	}
	fmt.Printf("  Recovered Database:      %s (mode 0600)\n", res.DBPath)
	fmt.Println("================================")
	fmt.Println("\nNext step:")
	fmt.Printf("  Start your recovered server: server -config %s\n", res.ConfigPath)
}

func runServerRecover(subArgs []string, defaultConfigPath string, topVerbose bool) {
	fs := flag.NewFlagSet("recover", flag.ExitOnError)
	mnemFlag := fs.String("mnemonic", "", "24-word server recovery phrase (omit to prompt interactively)")
	listenFlag := fs.String("listen", "0.0.0.0:8080", "Listen address (host:port)")
	cfgFlag := fs.String("config", defaultConfigPath, "Target server.yaml path when -in-place is set")
	inPlaceFlag := fs.Bool("in-place", false, "Install recovered server.yaml and server.db directly into their configured paths")
	bootFlag := fs.String("bootstrap", "", "Comma-separated DHT bootstrap multiaddrs (optional)")
	prefixFlag := fs.String("protocol-prefix", "", "Optional private DHT protocol prefix (e.g. /tbr)")
	peerFlag := fs.String("peer", "", "Optional comma-separated surviving peer multiaddrs to dial immediately")
	noDHTFlag := fs.Bool("no-dht", false, "Disable DHT join during recovery")
	verboseFlag := fs.Bool("v", topVerbose, "Enable verbose logging")
	posArgs, _ := parseSubcommandFlags(fs, subArgs)

	mnemonic := strings.TrimSpace(*mnemFlag)
	if mnemonic == "" {
		reader := bufio.NewReader(os.Stdin)
		fmt.Print("Enter your 24-word server recovery phrase: ")
		line, _ := reader.ReadString('\n')
		mnemonic = strings.TrimSpace(line)
	}
	if mnemonic == "" {
		log.Fatal("Recovery phrase is required.")
	}

	destDir := ""
	if len(posArgs) > 0 {
		destDir = posArgs[0]
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	res, err := server.RecoverServer(ctx, server.RecoverServerOptions{
		Mnemonic:          mnemonic,
		ListenAddress:     *listenFlag,
		ConfigPath:        *cfgFlag,
		DestDir:           destDir,
		InstallInPlace:    *inPlaceFlag,
		EnableDHT:         !*noDHTFlag,
		BootstrapPeers:    splitCSV(*bootFlag),
		DHTProtocolPrefix: *prefixFlag,
		DirectPeers:       splitCSV(*peerFlag),
		EnableUPnP:        true,
		Verbose:           *verboseFlag,
		OnListening:       printRecoveryListeningBanner,
	})
	if err != nil {
		log.Fatalf("Server recovery failed: %v", err)
	}

	fmt.Println("\n=== SERVER RECOVERY COMPLETE ===")
	fmt.Printf("  Recovered From Peer: %s\n", res.RecoveredFrom.String())
	if *inPlaceFlag {
		fmt.Printf("  Config Installed:    %s (mode 0600)\n", res.ConfigPath)
		fmt.Printf("  Database Installed:  %s (mode 0600)\n", res.DBPath)
		fmt.Printf("\nStart your recovered server with:\n  server -config %s\n", res.ConfigPath)
	} else {
		fmt.Printf("  Extracted To:        %s\n", res.DestDir)
		if res.ConfigPath != "" {
			fmt.Printf("  Recovered Config:    %s (mode 0600)\n", res.ConfigPath)
		}
		fmt.Printf("  Recovered Database:  %s (mode 0600)\n", res.DBPath)
	}
	fmt.Println("================================")
}

func printRecoveryListeningBanner(h host.Host) {
	fmt.Println("\n=== Server Recovery Mode Active ===")
	fmt.Printf("Peer ID: %s\n", h.ID().String())
	fmt.Println("Listening on:")
	for _, addr := range h.Addrs() {
		fmt.Printf("  - %s/p2p/%s\n", addr.String(), h.ID().String())
	}
	fmt.Println("Joining DHT and waiting for a surviving peer to deliver the rescue shard (Ctrl+C to cancel)...")
}

func splitCSV(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func parseSubcommandFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	var flagArgs, posArgs []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if len(arg) > 1 && arg[0] == '-' {
			flagArgs = append(flagArgs, arg)
			if !strings.Contains(arg, "=") {
				name := strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-")
				if f := fs.Lookup(name); f != nil {
					isBool := false
					if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
						isBool = true
					}
					if !isBool && i+1 < len(args) {
						i++
						flagArgs = append(flagArgs, args[i])
					}
				}
			}
			continue
		}
		posArgs = append(posArgs, arg)
	}
	if err := fs.Parse(flagArgs); err != nil {
		return nil, err
	}
	return append(posArgs, fs.Args()...), nil
}
