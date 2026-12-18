package swarmtest

import (
	"bytes"
	"context"
	crypto_rand "crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/protocol"
	"p2p-backup/internal/client"
	"p2p-backup/internal/crypto"
	clientdb "p2p-backup/internal/db"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
	"p2p-backup/internal/server"
)

type boundedCodec struct {
	decoder *capnp.Decoder
	encoder *capnp.Encoder
	closer  func() error
}

func (c *boundedCodec) Encode(m *capnp.Message) error { return c.encoder.Encode(m) }
func (c *boundedCodec) Decode() (*capnp.Message, error) {
	msg, err := c.decoder.Decode()
	if err != nil {
		return nil, err
	}
	msg.TraverseLimit = p2p.MaxRPCMessageSize
	return msg, nil
}
func (c *boundedCodec) Close() error { return c.closer() }

// PeerNode represents one live TBR server + optional paired TBR client in the swarm.
type PeerNode struct {
	Name           string
	Role           string // "trusted" or "untrusted"
	Dir            string
	Mnemonic       string
	Identity       *crypto.DerivedIdentity
	Host           host.Host
	ListenAddr     string // /ip4/127.0.0.1/tcp/<port>/p2p/<peerID>
	DB             *sql.DB
	Engine         *server.Engine
	Cancel         context.CancelFunc
	ClientIdentity *crypto.DerivedIdentity
	ClientHost     host.Host
	ClientDBPath   string
	SourceDir      string
	OriginalFiles  map[string][]byte // relative filename -> original plaintext bytes
	alive          atomic.Bool
}

func (n *PeerNode) IsAlive() bool { return n.alive.Load() }

// Cluster manages 1 private DHT bootstrap node + N live TBR server/client pairs.
type Cluster struct {
	Cfg           *ScenarioConfig
	BaseDir       string
	StartTime     time.Time
	BootstrapHost host.Host
	BootstrapDHT  *dht.IpfsDHT
	BootstrapAddr string
	StatusWebURL  string // Populated when ScenarioConfig.StatusWeb.Enabled is true

	mu    sync.RWMutex
	Nodes []*PeerNode
	out   io.Writer
}

// NewCluster creates a fresh multi-node swarm cluster with a dedicated private DHT bootstrap node.
func NewCluster(ctx context.Context, cfg *ScenarioConfig, baseDir string, out io.Writer) (*Cluster, error) {
	cfg.ApplyDefaults()
	if out == nil {
		out = io.Discard
	}
	if err := os.MkdirAll(baseDir, 0755); err != nil {
		return nil, fmt.Errorf("mkdir baseDir: %w", err)
	}

	mBoot, err := crypto.GenerateMnemonic()
	if err != nil {
		return nil, err
	}
	idBoot, err := crypto.DeriveIdentity(mBoot, true)
	if err != nil {
		return nil, err
	}

	rm, err := p2p.NewServerResourceManager(32)
	if err != nil {
		return nil, err
	}
	bootHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(idBoot.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(rm),
	)
	if err != nil {
		return nil, fmt.Errorf("start bootstrap host: %w", err)
	}

	bootDHT, err := dht.New(bootHost,
		dht.Mode(dht.ModeServer),
		dht.ProtocolPrefix(protocol.ID(cfg.ProtocolPrefix)),
	)
	if err != nil {
		_ = bootHost.Close()
		return nil, fmt.Errorf("start bootstrap DHT: %w", err)
	}
	if err := bootDHT.Bootstrap(ctx); err != nil {
		_ = bootDHT.Close()
		_ = bootHost.Close()
		return nil, fmt.Errorf("bootstrap DHT: %w", err)
	}

	bootAddr := fmt.Sprintf("%s/p2p/%s", bootHost.Addrs()[0].String(), bootHost.ID().String())
	return &Cluster{
		Cfg:           cfg,
		BaseDir:       baseDir,
		StartTime:     time.Now(),
		BootstrapHost: bootHost,
		BootstrapDHT:  bootDHT,
		BootstrapAddr: bootAddr,
		out:           out,
	}, nil
}

// Close shuts down all running peer nodes and the bootstrap node cleanly.
func (c *Cluster) Close() {
	c.mu.RLock()
	nodes := make([]*PeerNode, len(c.Nodes))
	copy(nodes, c.Nodes)
	c.mu.RUnlock()

	for _, n := range nodes {
		c.KillNode(n)
	}
	if c.BootstrapDHT != nil {
		_ = c.BootstrapDHT.Close()
	}
	if c.BootstrapHost != nil {
		_ = c.BootstrapHost.Close()
	}
}

// KillNode abruptly stops a peer's workers, closes its libp2p hosts & DB, and marks it offline.
func (c *Cluster) KillNode(n *PeerNode) {
	if !n.alive.Swap(false) {
		return
	}
	if n.Cancel != nil {
		n.Cancel()
	}
	if n.Engine != nil && n.Engine.DHT != nil {
		_ = n.Engine.DHT.Close()
	}
	if n.Host != nil {
		_ = n.Host.Close()
	}
	if n.ClientHost != nil {
		_ = n.ClientHost.Close()
	}
	if n.DB != nil {
		_ = n.DB.Close()
	}
}

// AddPeerNode launches a real TBR server node (and paired client identity when withClient=true),
// attaches PQ-TLS /tbr/rpc/2.0.0 and /tbr/stream/2.0.0 handlers, and starts all background workers.
func (c *Cluster) AddPeerNode(parentCtx context.Context, name, role string, withClient bool) (*PeerNode, error) {
	nodeDir := filepath.Join(c.BaseDir, name)
	for _, sub := range []string{"blobs", "spool", "queue", "client_src"} {
		if err := os.MkdirAll(filepath.Join(nodeDir, sub), 0755); err != nil {
			return nil, err
		}
	}

	mSrv, err := crypto.GenerateMnemonic()
	if err != nil {
		return nil, err
	}
	idSrv, err := crypto.DeriveIdentity(mSrv, true)
	if err != nil {
		return nil, err
	}

	rm, err := p2p.NewServerResourceManager(16)
	if err != nil {
		return nil, err
	}
	h, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(idSrv.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(rm),
	)
	if err != nil {
		return nil, fmt.Errorf("create libp2p host for %s: %w", name, err)
	}

	dbPath := filepath.Join(nodeDir, "server_state.db")
	db, err := server.InitDB(dbPath)
	if err != nil {
		_ = h.Close()
		return nil, fmt.Errorf("InitDB for %s: %w", name, err)
	}

	listenAddr := fmt.Sprintf("%s/p2p/%s", h.Addrs()[0].String(), h.ID().String())
	c.mu.Lock()
	peerIndex := len(c.Nodes)
	c.mu.Unlock()
	pieceSize := c.Cfg.PieceSizeForPeer(peerIndex)
	shardSize := int64(c.Cfg.ErasureCoding.DataShardsN) * pieceSize

	nodeCtx, nodeCancel := context.WithCancel(parentCtx)

	graceDur := time.Duration(c.Cfg.DisasterRecovery.GracePeriodSeconds) * time.Second
	evictDur := time.Duration(c.Cfg.DisasterRecovery.EvictionSeconds) * time.Second
	engine := server.NewEngine(server.EngineConfig{
		DB:                        db,
		SQLitePath:                dbPath,
		BlobStoreDir:              filepath.Join(nodeDir, "blobs"),
		SpoolDir:                  filepath.Join(nodeDir, "spool"),
		QueueDir:                  filepath.Join(nodeDir, "queue"),
		DataShards:                c.Cfg.ErasureCoding.DataShardsN,
		ParityShards:              c.Cfg.ErasureCoding.ParityShardsK,
		ShardSize:                 shardSize,
		KeepLocalCopy:             c.Cfg.ErasureCoding.KeepLocalCopy,
		P2PHost:                   h,
		ListenAddress:             h.Addrs()[0].String(),
		Verbose:                   c.Cfg.Phases.VerboseNodes,
		ChallengesPerPiece:        c.Cfg.ErasureCoding.ChallengesPerPiece,
		KeepDeletedMinutes:        60,
		KeepMetadataMinutes:       60,
		WasteThreshold:            0.5,
		GCIntervalMinutes:         60,
		SelfBackupIntervalMinutes: 60,
		PeerEvictionHours:         24,
		PeerEvictionDuration:      evictDur,
		PeerGracePeriod:           graceDur,
		MaxConcurrentStreams:      16,
		MasterKey:                 idSrv.MasterKey,
		PQTLSCert:                 idSrv.PQTLSCert,
		PQKeyFingerprint:          idSrv.PQKeyFingerprint,
		AdoptionEnabled:           c.Cfg.Adoption.Enabled,
		AdoptionPeriod:            time.Duration(c.Cfg.Adoption.TestPeriodSeconds) * time.Second,
		AdoptionStages:            c.Cfg.Adoption.Stages,
		AdoptionChallengePieces:   c.Cfg.Adoption.ChallengePieces,
		AdoptionPollInterval:      time.Duration(c.Cfg.Adoption.PollIntervalSeconds) * time.Second,
		TrustTiers:                c.Cfg.TrustTierRules(),
		OutboundInterval:          time.Duration(c.Cfg.Workers.OutboundIntervalSeconds) * time.Second,
		ChallengeInterval:         time.Duration(c.Cfg.Workers.ChallengeIntervalSeconds) * time.Second,
		DiscoveryInterval:         time.Duration(c.Cfg.Workers.DiscoveryIntervalSeconds) * time.Second,
		RepairInterval:            time.Duration(c.Cfg.Workers.RepairIntervalSeconds) * time.Second,
		BootstrapPeers:            []string{c.BootstrapAddr},
		DHTProtocolPrefix:         c.Cfg.ProtocolPrefix,
	})

	peerHandler := server.NewRPCHandler(engine, idSrv.PubKeyHex)
	engine.LocalPeerNode = rpc.PeerNode(capnp.NewClient(peerHandler.NewServer()))

	// Register PQ-TLS /tbr/rpc/2.0.0 and /tbr/stream/2.0.0 handlers (identical to cmd/server/main.go).
	h.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pubKeyHex, err := crypto.PubKeyHexForStream(h, s)
		if err != nil {
			return
		}
		pinnedPQ := engine.GetPinnedPQKey(nodeCtx, pubKeyHex)
		pqConn, remotePQFP, err := p2p.WrapServerStream(nodeCtx, s, idSrv.PQTLSCert, pinnedPQ)
		if err != nil {
			return
		}
		defer pqConn.Close()
		if err := engine.VerifyOrBindPQKey(nodeCtx, pubKeyHex, remotePQFP); err != nil {
			return
		}
		dec := capnp.NewDecoder(pqConn)
		dec.MaxMessageSize = p2p.MaxRPCMessageSize
		enc := capnp.NewEncoder(pqConn)
		codec := &boundedCodec{decoder: dec, encoder: enc, closer: pqConn.Close}
		rpcConn := capnprpc.NewConn(transport.New(codec), &capnprpc.Options{
			BootstrapClient: capnp.NewClient(server.NewRPCHandler(engine, pubKeyHex).NewServer()),
		})
		defer rpcConn.Close()
		select {
		case <-rpcConn.Done():
		case <-nodeCtx.Done():
		}
	})
	h.SetStreamHandler(p2p.ProtocolStream, func(s network.Stream) {
		engine.HandleUnifiedStream(s)
	})

	node := &PeerNode{
		Name:          name,
		Role:          role,
		Dir:           nodeDir,
		Mnemonic:      mSrv,
		Identity:      idSrv,
		Host:          h,
		ListenAddr:    listenAddr,
		DB:            db,
		Engine:        engine,
		Cancel:        nodeCancel,
		SourceDir:     filepath.Join(nodeDir, "client_src"),
		ClientDBPath:  filepath.Join(nodeDir, "client_backup.db"),
		OriginalFiles: make(map[string][]byte),
	}
	node.alive.Store(true)

	if withClient {
		mCli, err := crypto.GenerateMnemonic()
		if err != nil {
			c.KillNode(node)
			return nil, err
		}
		idCli, err := crypto.DeriveIdentity(mCli, true)
		if err != nil {
			c.KillNode(node)
			return nil, err
		}
		cliRM, err := p2p.NewClientResourceManager(4)
		if err != nil {
			c.KillNode(node)
			return nil, err
		}
		cliHost, err := libp2p.New(
			libp2p.NoListenAddrs,
			libp2p.Identity(idCli.Libp2pPrivKey),
			p2p.TLSOnlySecurity(),
			libp2p.ResourceManager(cliRM),
		)
		if err != nil {
			c.KillNode(node)
			return nil, err
		}
		node.ClientIdentity = idCli
		node.ClientHost = cliHost

		// Authorize this server's paired client
		_, err = db.ExecContext(nodeCtx,
			"INSERT INTO clients (public_key, pq_public_key, status, max_storage_size) VALUES (?, ?, 'trusted', ?)",
			idCli.PubKeyHex, idCli.PQKeyFingerprint, int64(10*1024*1024*1024))
		if err != nil {
			c.KillNode(node)
			return nil, err
		}
	}

	// Start background server workers
	go engine.StartOutboundWorker(nodeCtx)
	go engine.StartChallengeWorker(nodeCtx)
	go engine.StartAdoptionWorker(nodeCtx)
	go engine.StartRepairWorker(nodeCtx)
	engine.StartDiscoveryWorker(nodeCtx)

	c.mu.Lock()
	c.Nodes = append(c.Nodes, node)
	c.mu.Unlock()

	return node, nil
}

// ConnectMutuallyTrusted wires every pair in peers as manually trusted peers in each other's SQLite DBs.
func (c *Cluster) ConnectMutuallyTrusted(ctx context.Context, peers []*PeerNode) error {
	for _, a := range peers {
		for _, b := range peers {
			if a == b {
				continue
			}
			_, err := a.DB.ExecContext(ctx, `
				INSERT INTO peers (ip_address, public_key, pq_public_key, status, first_seen, last_seen, is_manual, source, adoption_status)
				VALUES (?, ?, ?, 'trusted', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 1, 'manual', 'completed')
				ON CONFLICT(public_key) DO UPDATE SET
					ip_address = excluded.ip_address,
					status = 'trusted',
					is_manual = 1,
					source = 'manual',
					adoption_status = 'completed'
			`, b.Host.Addrs()[0].String(), b.Identity.PubKeyHex, b.Identity.PQKeyFingerprint)
			if err != nil {
				return fmt.Errorf("trust %s -> %s: %w", a.Name, b.Name, err)
			}
		}
	}
	return nil
}

// GenerateAndBackupFiles creates fileCount unique random files of fileSizeBytes
// for node's paired client and backs them all up through the real client pipeline
// (Crawler -> CryptoPool -> Uploader -> PQ-TLS /tbr/stream/2.0.0 -> Server Engine).
func (c *Cluster) GenerateAndBackupFiles(ctx context.Context, node *PeerNode, fileCount, fileSizeBytes int) error {
	if node.ClientHost == nil || node.ClientIdentity == nil {
		return fmt.Errorf("node %s has no paired client", node.Name)
	}

	// 1. Generate deterministic-yet-incompressible unique files (random bytes so zstd won't collapse shards to 1 KB)
	for i := 0; i < fileCount; i++ {
		relName := fmt.Sprintf("file_%03d.bin", i)
		fullPath := filepath.Join(node.SourceDir, relName)
		buf := make([]byte, fileSizeBytes)
		if _, err := crypto_rand.Read(buf); err != nil {
			return err
		}
		if err := os.WriteFile(fullPath, buf, 0600); err != nil {
			return err
		}
		node.OriginalFiles[relName] = buf
	}

	// 2. Run the real TBR client backup pipeline over PQ-TLS libp2p
	database, err := clientdb.InitClientDB(node.ClientDBPath)
	if err != nil {
		return fmt.Errorf("init client DB for %s: %w", node.Name, err)
	}
	defer database.Close()

	rpcClient, err := client.NewCapnpRPCClient(
		ctx,
		node.ClientHost,
		node.ListenAddr,
		node.Identity.PubKeyHex,
		node.Identity.PQKeyFingerprint,
		node.ClientIdentity.PQTLSCert,
		false,
		false,
	)
	if err != nil {
		return fmt.Errorf("connect client for %s: %w", node.Name, err)
	}
	defer rpcClient.Close()

	jobChan := make(chan client.FileJob, fileCount+16)
	uploadChan := make(chan client.UploadJob, fileCount+16)
	archiveChan := make(chan client.FileArchive, fileCount+16)
	dbJobChan := make(chan clientdb.DBJob, fileCount*4+64)

	dbWriterDone := clientdb.StartDBWriter(database, dbJobChan)

	resChan := make(chan clientdb.DBResult, 1)
	dbJobChan <- clientdb.DBJob{
		Query:      "INSERT INTO backups (start_time, status) VALUES (CURRENT_TIMESTAMP, 'running')",
		ResultChan: resChan,
	}
	res := <-resChan
	if res.Err != nil {
		close(dbJobChan)
		return res.Err
	}
	backupID := res.ID

	crawler := client.NewCrawler(database, dbJobChan, []string{node.SourceDir}, jobChan, 4, false)
	cryptoPool := client.NewCryptoPool(node.ClientIdentity.MasterKey, 4, uploadChan, archiveChan, false, true, nil, 16, 1)
	uploader := client.NewUploader(dbJobChan, uploadChan, rpcClient, 2, 16, false, false, backupID, nil)
	stateManager := client.NewStateManager(database, dbJobChan, archiveChan, false)

	go stateManager.Start()
	uploader.Start()
	cryptoPool.Start(jobChan)
	crawler.Start(backupID)

	cryptoPool.Wait()
	close(uploadChan)
	uploader.Wait()

	close(archiveChan)
	stateManager.Wait()

	_, rbErr := uploader.RollbackFailedUploads()
	failedHashes := uploader.FailedHashes()

	// Mark backup completed
	finalStatus := "completed"
	if uploader.FailedBatches() > 0 || len(failedHashes) > 0 {
		finalStatus = "completed_with_errors"
	}
	finCh := make(chan clientdb.DBResult, 1)
	dbJobChan <- clientdb.DBJob{
		Query:      "UPDATE backups SET status = ?, end_time = CURRENT_TIMESTAMP WHERE id = ?",
		Args:       []any{finalStatus, backupID},
		ResultChan: finCh,
	}
	<-finCh
	close(dbJobChan)
	<-dbWriterDone
	if rbErr != nil {
		return fmt.Errorf("rollback failed uploads on %s: %w", node.Name, rbErr)
	}
	if len(failedHashes) > 0 || uploader.FailedBatches() > 0 {
		return fmt.Errorf("client backup on %s had %d failed batch(es) (%d failed hash(es))", node.Name, uploader.FailedBatches(), len(failedHashes))
	}

	// Optionally seal any partial open shard immediately so sub-shard backups
	// (including mixed 64/128/256 MiB tests) enter RS encoding right away.
	if c.Cfg.Phases.SealAfterBackup {
		if _, err := node.Engine.SealActiveShard(ctx); err != nil {
			return fmt.Errorf("seal active shard on %s: %w", node.Name, err)
		}
	}

	// Wait for any async RS encoding spawned by shard sealing on the server
	node.Engine.Wait()
	return nil
}

// VerifyRestoreAllFiles restores every file backed up by node's paired client
// into a fresh directory over PQ-TLS /tbr/stream/2.0.0 (forcing RS reconstruction
// from remote peers whenever local shard copies were purged) and compares every
// single file byte-for-byte against OriginalFiles.
func (c *Cluster) VerifyRestoreAllFiles(ctx context.Context, node *PeerNode) error {
	database, err := clientdb.InitClientDB(node.ClientDBPath)
	if err != nil {
		return fmt.Errorf("open client DB for %s: %w", node.Name, err)
	}
	defer database.Close()

	rpcClient, err := client.NewCapnpRPCClient(
		ctx,
		node.ClientHost,
		node.ListenAddr,
		node.Identity.PubKeyHex,
		node.Identity.PQKeyFingerprint,
		node.ClientIdentity.PQTLSCert,
		false,
		false,
	)
	if err != nil {
		return fmt.Errorf("connect client for restore on %s: %w", node.Name, err)
	}
	defer rpcClient.Close()

	restoreDir := filepath.Join(node.Dir, "restored")
	_ = os.RemoveAll(restoreDir)
	restorer := client.NewRestorer(database, rpcClient, node.ClientIdentity.MasterKey, restoreDir, false)
	if err := restorer.Restore(ctx, node.SourceDir, 0); err != nil {
		return fmt.Errorf("restore failed for %s: %w", node.Name, err)
	}

	for relName, expectedBytes := range node.OriginalFiles {
		restoredPath := filepath.Join(restoreDir, relName)
		gotBytes, err := os.ReadFile(restoredPath)
		if err != nil {
			return fmt.Errorf("node %s missing restored file %s: %w", node.Name, relName, err)
		}
		if !bytes.Equal(gotBytes, expectedBytes) {
			return fmt.Errorf("node %s file %s mismatch: got hash %s, want %s",
				node.Name, relName,
				hex.EncodeToString(crypto.Hash(gotBytes))[:12],
				hex.EncodeToString(crypto.Hash(expectedBytes))[:12])
		}
	}
	return nil
}

// RunScenario executes the full multi-phase collective behavior scenario:
//   Phase 1 (when TrustedPeers > 0): Spin up TrustedPeers mutually trusted
//            (server+client) pairs, upload FilesPerClient files each, and watch
//            them replicate up to the available remote peer limit.
//   Phase 2 (when UntrustedPeers > 0): Add UntrustedPeers to the private DHT
//            (with paired clients if UntrustedWithClients or TrustedPeers == 0),
//            watch discovery -> 3-stage randomized adoption -> graduated trust
//            tier ramp -> 100% shard replication (and optional MinTrustTier).
//   Phase 3: Kill KillPeersBeforeRestore peers (up to parity_shards_k), then restore
//            and byte-verify EVERY file on every surviving client via RS recovery.
func (c *Cluster) RunScenario(ctx context.Context) error {
	cfg := c.Cfg
	fmt.Fprintf(c.out, "Starting TBR Swarm Scenario %q\n", cfg.Name)
	fmt.Fprintf(c.out, "  Bootstrap: %s (prefix=%s)\n", c.BootstrapAddr, cfg.ProtocolPrefix)
	untrustedDesc := fmt.Sprintf("%d untrusted peers", cfg.UntrustedPeers)
	if cfg.UntrustedWithClients && cfg.UntrustedPeers > 0 {
		untrustedDesc = fmt.Sprintf("%d untrusted pairs (with clients)", cfg.UntrustedPeers)
	}
	tierSuffix := ""
	if cfg.TrustRamp.MinTrustTier > 0 {
		tierSuffix = fmt.Sprintf(" | min_trust_tier=T%d", cfg.TrustRamp.MinTrustTier)
	}
	pieceDesc := fmt.Sprintf("%d KiB/piece", cfg.ErasureCoding.PieceSizeBytes/1024)
	if len(cfg.ErasureCoding.PeerPieceSizesMB) > 0 {
		pieceDesc = fmt.Sprintf("mixed MiB/piece=%v", cfg.ErasureCoding.PeerPieceSizesMB)
	}
	fmt.Fprintf(c.out, "  Topology:  %d trusted pairs + %s | RS=%d+%d (%d pieces/shard, %s)%s\n",
		cfg.TrustedPeers, untrustedDesc,
		cfg.ErasureCoding.DataShardsN, cfg.ErasureCoding.ParityShardsK,
		cfg.TotalPiecesPerShard(), pieceDesc, tierSuffix)

	// --- PHASE 1: Trusted Peer Pairs (optional when testing all-untrusted swarms) ---
	trustedNodes := make([]*PeerNode, 0, cfg.TrustedPeers)
	if cfg.TrustedPeers > 0 {
		for i := 0; i < cfg.TrustedPeers; i++ {
			n, err := c.AddPeerNode(ctx, fmt.Sprintf("p%d", i+1), "trusted", true)
			if err != nil {
				return fmt.Errorf("spawn trusted peer p%d: %w", i+1, err)
			}
			trustedNodes = append(trustedNodes, n)
		}
		if err := c.ConnectMutuallyTrusted(ctx, trustedNodes); err != nil {
			return err
		}

		// Optional live HTTP status dashboard for interactive demos (attached to p1).
		if cfg.StatusWeb.Enabled && len(trustedNodes) > 0 {
			sws, err := server.StartStatusWebServer(ctx, trustedNodes[0].Engine, server.StatusWebConfig{
				ListenAddress:  cfg.StatusWeb.ListenAddress,
				RefreshSeconds: cfg.StatusWeb.RefreshSeconds,
				NodeName:       fmt.Sprintf("%s (%s)", trustedNodes[0].Name, cfg.Name),
			})
			if err != nil {
				return fmt.Errorf("start status web server: %w", err)
			}
			defer sws.Close()
			c.StatusWebURL = sws.URL()

			fmt.Fprintf(c.out, "\n======================================================================\n")
			fmt.Fprintf(c.out, "  Live Status Dashboard (node %s): %s\n", trustedNodes[0].Name, sws.URL())
			if cfg.StatusWeb.StartDelaySeconds > 0 {
				fmt.Fprintf(c.out, "  Open the URL above in your browser — demo starts in %d seconds...\n", cfg.StatusWeb.StartDelaySeconds)
			}
			fmt.Fprintf(c.out, "======================================================================\n")

			if cfg.StatusWeb.StartDelaySeconds > 0 {
				timer := time.NewTimer(time.Duration(cfg.StatusWeb.StartDelaySeconds) * time.Second)
				select {
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				case <-timer.C:
				}
			}
		}

		// Upload FilesPerClient files in parallel across all trusted clients
		fmt.Fprintf(c.out, "\n[Phase 1] Uploading %d files (%d KiB each) on each of %d trusted clients...\n",
			cfg.FilesPerClient, cfg.FileSizeBytes/1024, len(trustedNodes))
		if err := c.backupNodesInParallel(ctx, trustedNodes); err != nil {
			return err
		}

		// Wait for Phase 1 to settle: each trusted peer pushes pieces to all other (TrustedPeers-1) trusted peers
		expectedPhase1PerShard := min(cfg.TotalPiecesPerShard(), cfg.TrustedPeers-1)
		phase1Timeout := time.Duration(cfg.Phases.Phase1SettleTimeoutSeconds) * time.Second
		if err := c.waitWithObserver(ctx, "Phase 1: Trusted Peers Trading Shards", phase1Timeout, func(s SwarmSnapshot) bool {
			for _, ns := range s.Nodes {
				if ns.Role != "trusted" {
					continue
				}
				if ns.SealedShards == 0 {
					return false
				}
				if ns.UploadedPieces < ns.SealedShards*expectedPhase1PerShard {
					return false
				}
			}
			return true
		}); err != nil {
			return fmt.Errorf("Phase 1 did not settle: %w", err)
		}
	}

	// --- PHASE 2: Add Untrusted Peers & Watch Adoption + Trust Ramp ---
	untrustedNodes := make([]*PeerNode, 0, cfg.UntrustedPeers)
	clientNodes := append([]*PeerNode{}, trustedNodes...)
	if cfg.UntrustedPeers > 0 {
		if cfg.UntrustedWithClients {
			fmt.Fprintf(c.out, "\n[Phase 2] Spawning %d untrusted (server + client) pairs on the private DHT (zero pre-trusted peers)...\n", cfg.UntrustedPeers)
		} else {
			fmt.Fprintf(c.out, "\n[Phase 2] Adding %d untrusted peers to the private DHT...\n", cfg.UntrustedPeers)
		}
		for i := 0; i < cfg.UntrustedPeers; i++ {
			name := fmt.Sprintf("u%d", i+1)
			n, err := c.AddPeerNode(ctx, name, "untrusted", cfg.UntrustedWithClients)
			if err != nil {
				return fmt.Errorf("spawn untrusted peer %s: %w", name, err)
			}
			untrustedNodes = append(untrustedNodes, n)
			if cfg.UntrustedWithClients {
				clientNodes = append(clientNodes, n)
			}
		}

		if cfg.UntrustedWithClients {
			fmt.Fprintf(c.out, "[Phase 2] Uploading %d files (%d KiB each) on each of %d untrusted clients...\n",
				cfg.FilesPerClient, cfg.FileSizeBytes/1024, len(untrustedNodes))
			if err := c.backupNodesInParallel(ctx, untrustedNodes); err != nil {
				return err
			}
		}

		clientNodeSet := make(map[string]bool, len(clientNodes))
		for _, cn := range clientNodes {
			clientNodeSet[cn.Name] = true
		}
		totalNodes := cfg.TrustedPeers + cfg.UntrustedPeers
		minTier := cfg.TrustRamp.MinTrustTier

		phaseTitle := "Phase 2: DHT Adoption, Trust Ramp & Full Replication"
		if minTier > 0 {
			phaseTitle = fmt.Sprintf("Phase 2: DHT Adoption, Trust Ramp (>= T%d) & Full Replication", minTier)
		}

		// Wait for all client-owning peers to discover, adopt (3 stages), ramp tiers, and reach 100% shard replication!
		phase2Timeout := time.Duration(cfg.Phases.Phase2ConvergeTimeoutSeconds) * time.Second
		if err := c.waitWithObserver(ctx, phaseTitle, phase2Timeout, func(s SwarmSnapshot) bool {
			for _, ns := range s.Nodes {
				if !clientNodeSet[ns.Name] {
					continue
				}
				if ns.SealedShards == 0 || ns.FullyReplicated < ns.SealedShards {
					return false
				}
				if minTier > 0 {
					if len(ns.Relations) < totalNodes-1 {
						return false
					}
					for _, r := range ns.Relations {
						if r.IsManual {
							continue
						}
						if r.Status != "trusted" || r.TrustTier < minTier {
							return false
						}
					}
				}
			}
			return true
		}); err != nil {
			return fmt.Errorf("Phase 2 did not converge: %w", err)
		}
	}

	// --- PHASE 2.5 (Optional): Catastrophic Hardware Failure & Bare-Metal Mnemonic Recovery ---
	if cfg.DisasterRecovery.Enabled {
		if err := c.runDisasterRecoveryPhase(ctx, trustedNodes, untrustedNodes); err != nil {
			return fmt.Errorf("Disaster Recovery phase failed: %w", err)
		}
	}

	// --- PHASE 3: Peer Death & Reed-Solomon Restore Verification ---
	if cfg.Phases.KillPeersBeforeRestore > 0 {
		killCount := cfg.Phases.KillPeersBeforeRestore
		fmt.Fprintf(c.out, "\n[Phase 3] Killing %d peer(s) and verifying full RS restore across surviving clients...\n", killCount)
		// Kill non-client untrusted peers first, then tail client nodes (keeping at least 1 client node alive to verify!)
		var killOrder []*PeerNode
		if !cfg.UntrustedWithClients {
			killOrder = append(killOrder, untrustedNodes...)
		}
		for i := len(clientNodes) - 1; i >= 1; i-- {
			killOrder = append(killOrder, clientNodes[i])
		}
		killed := 0
		for _, victim := range killOrder {
			if killed >= killCount {
				break
			}
			fmt.Fprintf(c.out, "  Killing peer %s (%s)\n", victim.Name, victim.Role)
			c.KillNode(victim)
			killed++
		}
		c.Snapshot(ctx, "Phase 3: Post-Failure Swarm State").PrintTable(c.out)

		if cfg.Phases.PurgeLocalBeforeRestore {
			fmt.Fprintf(c.out, "  Purging local shard_* files in blobs/ & queue/ on surviving nodes to force 100%% remote RS reconstruction...\n")
			for _, n := range clientNodes {
				if !n.IsAlive() {
					continue
				}
				for _, sub := range []string{"blobs", "queue"} {
					matches, _ := filepath.Glob(filepath.Join(n.Dir, sub, "shard_*"))
					for _, m := range matches {
						_ = os.Remove(m)
					}
				}
			}
		}

		for _, n := range clientNodes {
			if !n.IsAlive() {
				continue
			}
			if err := c.VerifyRestoreAllFiles(ctx, n); err != nil {
				return fmt.Errorf("restore verification failed on %s: %w", n.Name, err)
			}
			fmt.Fprintf(c.out, "  Verified %d/%d restored files byte-for-byte on %s!\n", len(n.OriginalFiles), len(n.OriginalFiles), n.Name)
		}
	}

	fmt.Fprintf(c.out, "\nScenario %q COMPLETED SUCCESSFULLY in %s!\n", cfg.Name, time.Since(c.StartTime).Round(time.Millisecond))
	if cfg.StatusWeb.Enabled && cfg.StatusWeb.EndDelaySeconds > 0 && c.StatusWebURL != "" {
		fmt.Fprintf(c.out, "Keeping status dashboard open at %s for %ds (press Ctrl-C to exit)...\n", c.StatusWebURL, cfg.StatusWeb.EndDelaySeconds)
		timer := time.NewTimer(time.Duration(cfg.StatusWeb.EndDelaySeconds) * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return nil
}

func (c *Cluster) backupNodesInParallel(ctx context.Context, nodes []*PeerNode) error {
	errCh := make(chan error, len(nodes))
	var upWG sync.WaitGroup
	for _, n := range nodes {
		upWG.Add(1)
		go func(node *PeerNode) {
			defer upWG.Done()
			if err := c.GenerateAndBackupFiles(ctx, node, c.Cfg.FilesPerClient, c.Cfg.FileSizeBytes); err != nil {
				errCh <- err
			}
		}(n)
	}
	upWG.Wait()
	close(errCh)
	for err := range errCh {
		return err
	}
	return nil
}

func (c *Cluster) waitWithObserver(ctx context.Context, phase string, timeout time.Duration, done func(SwarmSnapshot) bool) error {
	deadline := time.Now().Add(timeout)
	printEvery := time.Duration(c.Cfg.Phases.StatusIntervalSeconds) * time.Second
	if printEvery <= 0 {
		printEvery = 5 * time.Second
	}
	lastPrint := time.Time{}

	pollTicker := time.NewTicker(500 * time.Millisecond)
	defer pollTicker.Stop()

	for {
		snap := c.Snapshot(ctx, phase)
		isDone := done(snap)
		if isDone || time.Since(lastPrint) >= printEvery {
			snap.PrintTable(c.out)
			lastPrint = time.Now()
		}
		if isDone {
			return nil
		}
		if time.Now().After(deadline) {
			snap.PrintTable(c.out)
			return fmt.Errorf("timed out after %s in %s", timeout, phase)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-pollTicker.C:
		}
	}
}
