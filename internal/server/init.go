package server

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"p2p-backup/internal/config"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
)

// NewServerInitOptions configures fresh server initialization (`server init` with no existing mnemonic or `-fresh`).
type NewServerInitOptions struct {
	Mnemonic          string // Optional: if empty, a new 24-word BIP-39 mnemonic is generated
	ConfigPath        string // Destination path for server.yaml (default: "server.yaml")
	ListenAddress     string // Default: "0.0.0.0:8080"
	AdminPublicKey    string // Optional client ECDSA P-384 public key hex to pre-authorize as admin
	AdminPQPublicKey  string // Optional client ML-DSA-87 fingerprint hex to pre-pin for admin
	BlobStoreDir      string // Default: "server_blobs"
	MaxStorageGB      int    // Optional max total storage in GB (0 = uncapped)
	KeepLocalCopy     bool   // If true, retain full shards locally in addition to off-site P2P pieces
	EnableUPnP        bool
	DiscoveryEnabled  bool
	BootstrapPeers    []string
	DHTProtocolPrefix string
	AdoptionEnabled   bool
	StatusWebEnabled  bool   // If true, enable read-only HTTP status dashboard
	StatusWebListen   string // Default: "127.0.0.1:8081"
	Overwrite         bool   // If false, refuses to overwrite an existing ConfigPath
}

// NewServerInitResult describes a freshly initialized server configuration.
type NewServerInitResult struct {
	Mnemonic          string
	GeneratedMnemonic bool
	Identity          *crypto.DerivedIdentity
	ConfigPath        string
}

// InitNewServer creates a fresh server identity (or uses the provided mnemonic)
// and writes a 0600 starter server.yaml ready for `server -config <path>`.
func InitNewServer(opts NewServerInitOptions) (*NewServerInitResult, error) {
	configPath := opts.ConfigPath
	if configPath == "" {
		configPath = "server.yaml"
	}
	if !opts.Overwrite {
		if _, err := os.Stat(configPath); err == nil {
			return nil, fmt.Errorf("config file %q already exists (pass -force to overwrite)", configPath)
		}
	}

	mnemonic := strings.TrimSpace(opts.Mnemonic)
	generated := false
	if mnemonic == "" {
		var err error
		mnemonic, err = crypto.GenerateMnemonic()
		if err != nil {
			return nil, fmt.Errorf("generate mnemonic: %w", err)
		}
		generated = true
	}

	id, err := crypto.DeriveIdentity(mnemonic, true)
	if err != nil {
		return nil, fmt.Errorf("derive server identity: %w", err)
	}

	listenAddr := strings.TrimSpace(opts.ListenAddress)
	if listenAddr == "" {
		listenAddr = "0.0.0.0:8080"
	}
	opts.ListenAddress = listenAddr

	content := renderStarterServerYAML(mnemonic, opts)
	if dir := filepath.Dir(configPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("create config directory %q: %w", dir, err)
		}
	}
	if err := os.WriteFile(configPath, []byte(content), 0600); err != nil {
		return nil, fmt.Errorf("write %q: %w", configPath, err)
	}

	return &NewServerInitResult{
		Mnemonic:          mnemonic,
		GeneratedMnemonic: generated,
		Identity:          id,
		ConfigPath:        configPath,
	}, nil
}

func renderStarterServerYAML(mnemonic string, opts NewServerInitOptions) string {
	blobDir := strings.TrimSpace(opts.BlobStoreDir)
	if blobDir == "" {
		blobDir = "server_blobs"
	}
	statusListen := strings.TrimSpace(opts.StatusWebListen)
	if statusListen == "" {
		statusListen = "127.0.0.1:8081"
	}

	var b strings.Builder
	b.WriteString("# TBR Zero-Knowledge P2P Backup Server Configuration\n")
	b.WriteString("# Keep this file mode 0600: it contains your 24-word server recovery phrase.\n")
	b.WriteString("# IMPORTANT: Back up your 24-word mnemonic offline (paper/password manager).\n\n")
	fmt.Fprintf(&b, "mnemonic: %q\n\n", mnemonic)

	if strings.TrimSpace(opts.AdminPublicKey) != "" {
		b.WriteString("# Authorized admin client identity (can run status, listpeers, addpeer, updateclient):\n")
		fmt.Fprintf(&b, "admin_public_key: %q\n", strings.TrimSpace(opts.AdminPublicKey))
		if strings.TrimSpace(opts.AdminPQPublicKey) != "" {
			fmt.Fprintf(&b, "admin_pq_public_key: %q\n", strings.TrimSpace(opts.AdminPQPublicKey))
		}
		b.WriteString("\n")
	} else {
		b.WriteString("# Add your admin client's keys after running 'client init':\n")
		b.WriteString("# admin_public_key: \"<Client P-384 Public Key>\"\n")
		b.WriteString("# admin_pq_public_key: \"<Client ML-DSA-87 PQ Key>\"\n\n")
	}

	b.WriteString("network:\n")
	fmt.Fprintf(&b, "  listen_address: %q\n", opts.ListenAddress)
	fmt.Fprintf(&b, "  enable_upnp: %t\n", opts.EnableUPnP)
	b.WriteString("  # Off-site peer diversity for automatic DHT adoption (manual peers bypass all limits).\n")
	b.WriteString("  # Set to 0 to disable and allow peers on the local network.\n")
	fmt.Fprintf(&b, "  peer_min_rtt_ms: %.0f\n", config.DefaultPeerMinRTTMs)
	fmt.Fprintf(&b, "  peer_prefer_lowest_rtt: %t\n", config.DefaultPeerPreferLowestRTT)
	fmt.Fprintf(&b, "  peer_subnet_ipv4_bits: %d\n", config.DefaultPeerSubnetIPv4Bits)
	fmt.Fprintf(&b, "  peer_subnet_ipv6_bits: %d\n\n", config.DefaultPeerSubnetIPv6Bits)

	b.WriteString("storage:\n")
	b.WriteString("  sqlite_path: \"server_state.db\"\n")
	fmt.Fprintf(&b, "  blob_store_dir: %q\n", blobDir)
	b.WriteString("  spool_dir: \"server_spool\"\n")
	b.WriteString("  queue_dir: \"server_queue\"\n")
	if opts.MaxStorageGB > 0 {
		fmt.Fprintf(&b, "  max_storage_gb: %d\n", opts.MaxStorageGB)
	} else {
		b.WriteString("  # max_storage_gb: 500  # Uncomment to cap total local disk space (0 = uncapped)\n")
	}
	fmt.Fprintf(&b, "  keep_local_copy: %t  # true = keep full local shards too; false = rely on off-site peers\n", opts.KeepLocalCopy)
	b.WriteString("  self_backup_interval_minutes: 60\n")
	fmt.Fprintf(&b, "  seal_idle_minutes: %d\n", config.DefaultSealIdleMinutes)
	fmt.Fprintf(&b, "  max_open_shard_minutes: %d\n\n", config.DefaultMaxOpenShardMinutes)

	b.WriteString("discovery:\n")
	b.WriteString("  # Enable DHT peer discovery so your server can find off-site storage peers.\n")
	fmt.Fprintf(&b, "  enabled: %t\n", opts.DiscoveryEnabled)
	if strings.TrimSpace(opts.DHTProtocolPrefix) != "" {
		fmt.Fprintf(&b, "  protocol_prefix: %q\n", strings.TrimSpace(opts.DHTProtocolPrefix))
	}
	if len(opts.BootstrapPeers) > 0 {
		b.WriteString("  bootstrap_peers:\n")
		for _, bp := range opts.BootstrapPeers {
			if trimmed := strings.TrimSpace(bp); trimmed != "" {
				fmt.Fprintf(&b, "    - %q\n", trimmed)
			}
		}
	}

	b.WriteString("\nadoption:\n")
	b.WriteString("  # true = automatically vet & adopt off-site DHT peers; false = manual 'client addpeer' only.\n")
	fmt.Fprintf(&b, "  enabled: %t\n", opts.AdoptionEnabled)
	b.WriteString("  test_period_minutes: 60\n")
	b.WriteString("  challenge_pieces: 1\n")

	b.WriteString("\nstatus_web:\n")
	b.WriteString("  # Optional read-only HTTP dashboard showing shard replication, peers, and partial shard progress.\n")
	fmt.Fprintf(&b, "  enabled: %t\n", opts.StatusWebEnabled)
	fmt.Fprintf(&b, "  listen_address: %q\n", statusListen)
	b.WriteString("  refresh_seconds: 10\n")
	return b.String()
}

// RecoverServerOptions configures bare-metal server recovery from surviving peers.
type RecoverServerOptions struct {
	Mnemonic          string        // Mandatory 24-word server recovery phrase
	ListenAddress     string        // Default: "0.0.0.0:8080"
	ConfigPath        string        // Target server.yaml path when InstallInPlace is true (default: "server.yaml")
	DestDir           string        // Staging directory when InstallInPlace is false (default: "~/recovered")
	InstallInPlace    bool          // If true, installs recovered server.yaml at ConfigPath and server.db at its sqlite_path
	EnableDHT         bool          // If true, joins DHT (public or private) so surviving peers can find a new IP/NAT
	BootstrapPeers    []string      // Optional DHT bootstrap multiaddrs
	DHTProtocolPrefix string        // Optional private DHT protocol prefix (e.g. "/tbr")
	DirectPeers       []string      // Optional surviving peer multiaddrs to dial actively for immediate rescue
	EnableUPnP        bool          // Enable UPnP port mapping during recovery
	DiscoveryInterval time.Duration // Optional override for DHT re-advertise interval (defaults to 5s in recovery)
	Verbose           bool
	OnListening       func(h host.Host) // Optional callback invoked once the recovery host is listening
}

// RecoverServerResult reports the outcome of RecoverServer.
type RecoverServerResult struct {
	Identity        *crypto.DerivedIdentity
	PeerID          peer.ID
	RecoveredFrom   peer.ID
	ConfigPath      string // Path where server.yaml was written (if installed or extracted)
	DBPath          string // Path where server.db / sqlite_path was written
	DestDir         string // Extraction dir (when InstallInPlace is false)
	RecoveredConfig bool   // True if server.yaml was recovered from the rescue bundle (false if synthesized)
}

// BuildListenMultiaddrs converts a "host:port" listen address into libp2p TCP+QUIC multiaddr strings.
func BuildListenMultiaddrs(listenAddr string) ([]string, error) {
	if listenAddr == "" {
		listenAddr = "0.0.0.0:8080"
	}
	hostAddr, portStr, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return nil, fmt.Errorf("invalid listen address %q: %w", listenAddr, err)
	}
	var addrs []string
	switch {
	case hostAddr == "0.0.0.0" || hostAddr == "":
		addrs = append(addrs,
			fmt.Sprintf("/ip4/0.0.0.0/tcp/%s", portStr),
			fmt.Sprintf("/ip4/0.0.0.0/udp/%s/quic-v1", portStr),
			fmt.Sprintf("/ip6/::/tcp/%s", portStr),
			fmt.Sprintf("/ip6/::/udp/%s/quic-v1", portStr),
		)
	case strings.Contains(hostAddr, ":"):
		addrs = append(addrs,
			fmt.Sprintf("/ip6/%s/tcp/%s", hostAddr, portStr),
			fmt.Sprintf("/ip6/%s/udp/%s/quic-v1", hostAddr, portStr),
		)
	default:
		addrs = append(addrs,
			fmt.Sprintf("/ip4/%s/tcp/%s", hostAddr, portStr),
			fmt.Sprintf("/ip4/%s/udp/%s/quic-v1", hostAddr, portStr),
		)
	}
	return addrs, nil
}

// RecoverServer boots a bare recovery host with the server's mnemonic-derived
// identity, joins the DHT (when EnableDHT is true) so surviving peers can locate
// it even on a new IP or behind NAT, optionally dials DirectPeers actively, and
// verifies/decrypts/extracts the newest special recovery shard (`server.db`,
// `server.yaml`, and `peers.json`).
func RecoverServer(ctx context.Context, opts RecoverServerOptions) (*RecoverServerResult, error) {
	mnemonic := strings.TrimSpace(opts.Mnemonic)
	if mnemonic == "" {
		return nil, fmt.Errorf("recovery mnemonic is required")
	}

	id, err := crypto.DeriveIdentity(mnemonic, true)
	if err != nil {
		return nil, fmt.Errorf("derive server identity: %w", err)
	}

	listenAddrs, err := BuildListenMultiaddrs(opts.ListenAddress)
	if err != nil {
		return nil, err
	}

	configPath := opts.ConfigPath
	if configPath == "" {
		configPath = "server.yaml"
	}

	var workDir string
	if opts.InstallInPlace {
		tmpDir, err := os.MkdirTemp("", "tbr-server-rescue-*")
		if err != nil {
			return nil, fmt.Errorf("create temp rescue dir: %w", err)
		}
		defer os.RemoveAll(tmpDir)
		workDir = tmpDir
	} else {
		destDir := opts.DestDir
		if destDir == "" {
			homeDir, _ := os.UserHomeDir()
			destDir = filepath.Join(homeDir, "recovered")
		}
		workDir = destDir
	}

	rm, err := p2p.NewServerResourceManager(16)
	if err != nil {
		return nil, fmt.Errorf("initialize resource manager: %w", err)
	}

	var hostRef p2p.HostRef
	p2pOpts := []libp2p.Option{
		libp2p.ListenAddrStrings(listenAddrs...),
		libp2p.Identity(id.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(rm),
	}
	p2pOpts = append(p2pOpts, p2p.ServerNATOptions(&hostRef, opts.BootstrapPeers, opts.EnableUPnP)...)

	p2pHost, err := libp2p.New(p2pOpts...)
	if err != nil {
		return nil, fmt.Errorf("start libp2p recovery host: %w", err)
	}
	hostRef.Set(p2pHost)
	defer p2pHost.Close()

	memDB, err := InitDB(":memory:")
	if err != nil {
		return nil, fmt.Errorf("init in-memory recovery DB: %w", err)
	}
	defer memDB.Close()

	discInterval := opts.DiscoveryInterval
	if discInterval <= 0 {
		discInterval = 5 * time.Second
	}

	engine := NewEngine(EngineConfig{
		DB:                memDB,
		P2PHost:           p2pHost,
		Verbose:           opts.Verbose,
		MasterKey:         id.MasterKey,
		PQTLSCert:         id.PQTLSCert,
		PQKeyFingerprint:  id.PQKeyFingerprint,
		BootstrapPeers:    opts.BootstrapPeers,
		DHTProtocolPrefix: opts.DHTProtocolPrefix,
		DiscoveryInterval: discInterval,
	})

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var rescueMu sync.Mutex
	var recoveredFrom peer.ID
	rescued := false
	doneCh := make(chan struct{})

	completeRescue := func(remotePID peer.ID, peerNode rpc.PeerNode) bool {
		rescueMu.Lock()
		defer rescueMu.Unlock()
		if rescued {
			return true
		}
		rescueCtx, cancel := context.WithTimeout(runCtx, 2*time.Minute)
		defer cancel()
		if err := engine.AttemptRescue(rescueCtx, peerNode, remotePID, workDir); err != nil {
			log.Printf("Recovery attempt from peer %s failed: %v", remotePID, err)
			return false
		}
		rescued = true
		recoveredFrom = remotePID
		close(doneCh)
		return true
	}

	// Passive rescue handler: surviving peers dial us via last-known IP or DHT.FindPeer.
	p2pHost.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		remotePID := s.Conn().RemotePeer()
		log.Printf("Peer %s connected for recovery...", remotePID)

		pubKeyHex, err := crypto.PubKeyHexForStream(p2pHost, s)
		if err != nil {
			log.Printf("Rejected non-P-384 peer %s during rescue: %v", remotePID, err)
			return
		}
		pqConn, remotePQFP, err := p2p.WrapServerStream(runCtx, s, id.PQTLSCert, "")
		if err != nil {
			log.Printf("PQ-TLS handshake failed during rescue from %s: %v", remotePID, err)
			return
		}
		defer pqConn.Close()
		_ = engine.VerifyOrBindPQKey(runCtx, pubKeyHex, remotePQFP)

		decoder := capnp.NewDecoder(pqConn)
		decoder.MaxMessageSize = p2p.MaxRPCMessageSize
		encoder := capnp.NewEncoder(pqConn)
		codec := &customCodec{decoder: decoder, encoder: encoder, closer: pqConn.Close}
		rpcConn := capnprpc.NewConn(transport.New(codec), nil)
		defer rpcConn.Close()
		peerNode := rpc.PeerNode(rpcConn.Bootstrap(runCtx))

		completeRescue(remotePID, peerNode)
	})

	// Optional DHT join so surviving peers can discover our new IP/port or NAT relay.
	if opts.EnableDHT {
		go engine.StartDiscoveryWorker(runCtx)
	}

	if opts.OnListening != nil {
		opts.OnListening(p2pHost)
	}

	// Optional active dialing of known surviving peers (completes rescue in ~1s if reachable).
	if len(opts.DirectPeers) > 0 {
		go func() {
			tryDialPeer := func(addrStr string) bool {
				maddr, err := multiaddr.NewMultiaddr(strings.TrimSpace(addrStr))
				if err != nil {
					log.Printf("Invalid -peer multiaddr %q: %v", addrStr, err)
					return false
				}
				pi, err := peer.AddrInfoFromP2pAddr(maddr)
				if err != nil {
					log.Printf("Invalid -peer p2p addr %q: %v", addrStr, err)
					return false
				}
				dialCtx, cancel := context.WithTimeout(runCtx, 15*time.Second)
				defer cancel()
				if err := p2pHost.Connect(dialCtx, *pi); err != nil {
					if opts.Verbose {
						log.Printf("Direct dial to peer %s failed: %v", pi.ID, err)
					}
					return false
				}
				s, err := p2pHost.NewStream(dialCtx, pi.ID, p2p.ProtocolRPC)
				if err != nil {
					if opts.Verbose {
						log.Printf("Open RPC stream to peer %s failed: %v", pi.ID, err)
					}
					return false
				}
				defer s.Close()

				pubKeyHex, err := crypto.PubKeyHexForPeer(p2pHost, pi.ID)
				if err != nil {
					return false
				}
				pqConn, remotePQFP, err := p2p.WrapClientStream(dialCtx, s, id.PQTLSCert, "")
				if err != nil {
					if opts.Verbose {
						log.Printf("PQ-TLS handshake to peer %s failed: %v", pi.ID, err)
					}
					return false
				}
				defer pqConn.Close()
				_ = engine.VerifyOrBindPQKey(runCtx, pubKeyHex, remotePQFP)

				decoder := capnp.NewDecoder(pqConn)
				decoder.MaxMessageSize = p2p.MaxRPCMessageSize
				encoder := capnp.NewEncoder(pqConn)
				codec := &customCodec{decoder: decoder, encoder: encoder, closer: pqConn.Close}
				rpcConn := capnprpc.NewConn(transport.New(codec), nil)
				defer rpcConn.Close()
				peerNode := rpc.PeerNode(rpcConn.Bootstrap(runCtx))

				return completeRescue(pi.ID, peerNode)
			}

			for {
				for _, addrStr := range opts.DirectPeers {
					if runCtx.Err() != nil {
						return
					}
					if tryDialPeer(addrStr) {
						return
					}
				}
				select {
				case <-doneCh:
					return
				case <-runCtx.Done():
					return
				case <-time.After(5 * time.Second):
				}
			}
		}()
	}

	select {
	case <-doneCh:
		cancelRun()
		if engine.DHT != nil {
			_ = engine.DHT.Close()
		}
	case <-ctx.Done():
		cancelRun()
		if engine.DHT != nil {
			_ = engine.DHT.Close()
		}
		return nil, ctx.Err()
	}

	res := &RecoverServerResult{
		Identity:      id,
		PeerID:        p2pHost.ID(),
		RecoveredFrom: recoveredFrom,
	}

	if !opts.InstallInPlace {
		res.DestDir = workDir
		res.DBPath = filepath.Join(workDir, "server.db")
		if _, err := os.Stat(filepath.Join(workDir, "server.yaml")); err == nil {
			res.ConfigPath = filepath.Join(workDir, "server.yaml")
			res.RecoveredConfig = true
		}
		return res, nil
	}

	// Install recovered server.yaml and server.db in place so the server is ready to boot immediately.
	extractedYAML := filepath.Join(workDir, "server.yaml")
	extractedDB := filepath.Join(workDir, "server.db")
	extractedPeers := filepath.Join(workDir, "peers.json")

	cfgDir := filepath.Dir(configPath)
	if cfgDir != "" && cfgDir != "." {
		if err := os.MkdirAll(cfgDir, 0755); err != nil {
			return nil, fmt.Errorf("create config dir %q: %w", cfgDir, err)
		}
	}

	if _, err := os.Stat(extractedYAML); err == nil {
		if err := copyFileMode(extractedYAML, configPath, 0600); err != nil {
			return nil, fmt.Errorf("install recovered server.yaml to %q: %w", configPath, err)
		}
		res.RecoveredConfig = true
	} else {
		// Fallback if an older recovery shard omitted server.yaml.
		listenAddr := opts.ListenAddress
		if listenAddr == "" {
			listenAddr = "0.0.0.0:8080"
		}
		fallback := renderStarterServerYAML(mnemonic, NewServerInitOptions{
			ListenAddress:     listenAddr,
			EnableUPnP:        opts.EnableUPnP,
			DiscoveryEnabled:  opts.EnableDHT,
			BootstrapPeers:    opts.BootstrapPeers,
			DHTProtocolPrefix: opts.DHTProtocolPrefix,
			AdoptionEnabled:   true,
		})
		if err := os.WriteFile(configPath, []byte(fallback), 0600); err != nil {
			return nil, fmt.Errorf("write fallback server.yaml to %q: %w", configPath, err)
		}
	}
	res.ConfigPath = configPath

	// Determine target SQLite DB path from the recovered server.yaml.
	targetDBPath := "server_state.db"
	if loadedCfg, err := config.LoadServerConfig(configPath); err == nil && strings.TrimSpace(loadedCfg.Storage.SQLitePath) != "" {
		targetDBPath = loadedCfg.Storage.SQLitePath
	}
	if !filepath.IsAbs(targetDBPath) && cfgDir != "" && cfgDir != "." {
		targetDBPath = filepath.Join(cfgDir, targetDBPath)
	}
	if dbDir := filepath.Dir(targetDBPath); dbDir != "" && dbDir != "." {
		if err := os.MkdirAll(dbDir, 0755); err != nil {
			return nil, fmt.Errorf("create db dir %q: %w", dbDir, err)
		}
	}

	if err := copyFileMode(extractedDB, targetDBPath, 0600); err != nil {
		return nil, fmt.Errorf("install recovered server.db to %q: %w", targetDBPath, err)
	}
	res.DBPath = targetDBPath

	// Also place peers.json alongside server.yaml if present in the bundle (best-effort).
	if _, err := os.Stat(extractedPeers); err == nil {
		peersDest := filepath.Join(cfgDir, "peers.json")
		if cfgDir == "" || cfgDir == "." {
			peersDest = "peers.json"
		}
		_ = copyFileMode(extractedPeers, peersDest, 0600)
	}

	return res, nil
}

func copyFileMode(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
