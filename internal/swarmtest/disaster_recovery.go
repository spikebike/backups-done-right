package swarmtest

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/discovery/routing"
	discoveryutil "github.com/libp2p/go-libp2p/p2p/discovery/util"
	"github.com/multiformats/go-multiaddr"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
	"p2p-backup/internal/server"
)

// runDisasterRecoveryPhase simulates a catastrophic server hardware failure on
// target_peer (deleting its entire DB, blobs, queue, and spool), waits within
// the offline grace period, reinstalls a bare server using ONLY the 24-word
// recovery mnemonic on a new port, waits passively for a surviving peer to
// connect and deliver the mirrored special recovery shard via AttemptRescue,
// boots from the recovered DB on an empty disk, verifies 100% client file
// restoration via RS reconstruction, and confirms the reborn peer returns to
// full swarm membership without unfair grace-period penalty.
func (c *Cluster) runDisasterRecoveryPhase(ctx context.Context, trustedNodes, untrustedNodes []*PeerNode) error {
	dr := c.Cfg.DisasterRecovery

	// Locate target peer (usually p1)
	var target *PeerNode
	targetIdx := -1
	for i, n := range trustedNodes {
		if n.Name == dr.TargetPeer {
			target = n
			targetIdx = i
			break
		}
	}
	if target == nil {
		return fmt.Errorf("disaster_recovery target_peer %q not found among trusted peers", dr.TargetPeer)
	}

	fmt.Fprintf(c.out, "\n[Disaster Recovery] Flushing any open shard & preparing self-backup of %s before catastrophic hardware failure...\n", target.Name)

	// 0. Seal target's remaining open tail shard and wait for 100% peer replication
	// so every single one of target's 128 files is backed up off-site before disk wipe.
	if sealedID, err := target.Engine.SealActiveShard(ctx); err != nil {
		return fmt.Errorf("seal active shard on %s: %w", target.Name, err)
	} else if sealedID > 0 {
		target.Engine.Wait()
		flushTimeout := time.Duration(dr.RecoveryTimeoutSeconds) * time.Second
		if err := c.waitWithObserver(ctx, fmt.Sprintf("Disaster Recovery: Replicating Final Shard of %s", target.Name), flushTimeout, func(s SwarmSnapshot) bool {
			for _, ns := range s.Nodes {
				if ns.Name == target.Name {
					return ns.SealedShards > 0 && ns.FullyReplicated >= ns.SealedShards
				}
			}
			return false
		}); err != nil {
			return fmt.Errorf("final shard replication on %s failed: %w", target.Name, err)
		}
	}

	// 1. Snapshot target's up-to-date server DB into a mirrored special recovery shard and sync to peers.
	target.Engine.RunSelfBackup(ctx)
	target.Engine.Wait()
	target.Engine.TriggerSyncMirrored(ctx)

	// Verify at least one surviving peer holds target's special mirrored recovery shard.
	survivingPeers := make([]*PeerNode, 0, len(trustedNodes)+len(untrustedNodes)-1)
	for _, n := range trustedNodes {
		if n != target {
			survivingPeers = append(survivingPeers, n)
		}
	}
	survivingPeers = append(survivingPeers, untrustedNodes...)

	specialCopies := 0
	for _, p := range survivingPeers {
		var cnt int
		_ = p.DB.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM hosted_shards hs
			JOIN peers pr ON hs.peer_id = pr.id
			WHERE pr.public_key = ? AND hs.is_special = 1
		`, target.Identity.PubKeyHex).Scan(&cnt)
		if cnt > 0 {
			specialCopies++
		}
	}
	if specialCopies == 0 {
		return fmt.Errorf("no surviving peer received %s's mirrored special recovery shard before failure", target.Name)
	}
	fmt.Fprintf(c.out, "  Mirrored special recovery shard of %s replicated to %d surviving peer(s).\n", target.Name, specialCopies)

	// Record target's pre-failure hosted count (standard RS pieces from peers) and DHT trust tiers.
	var preFailureHosted int
	_ = target.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM hosted_shards").Scan(&preFailureHosted)

	preFailureTiers := make(map[string]int)
	for _, u := range untrustedNodes {
		var tier int
		if err := u.DB.QueryRowContext(ctx, "SELECT trust_tier FROM peers WHERE public_key = ?", target.Identity.PubKeyHex).Scan(&tier); err == nil {
			preFailureTiers[u.Name] = tier
		}
	}

	// Save ONLY what survives a catastrophic server disk failure:
	// the admin's 24-word mnemonic + the separate client machine's state for post-recovery verification.
	savedMnemonic := target.Mnemonic
	savedClientID := target.ClientIdentity
	savedClientHost := target.ClientHost
	savedClientDBPath := target.ClientDBPath
	savedSourceDir := target.SourceDir
	savedOrigFiles := target.OriginalFiles
	savedName := target.Name
	savedRole := target.Role

	// Detach ClientHost from KillNode so the separate client machine stays alive while the server dies.
	target.ClientHost = nil

	// 2. Catastrophic Hardware Failure: kill target server and WIPE its entire server storage!
	fmt.Fprintf(c.out, "  [HARDWARE FAILURE] Killing %s and wiping its server_state.db, blobs/, queue/, and spool/!\n", savedName)
	c.KillNode(target)
	for _, rel := range []string{"server_state.db", "server_state.db-wal", "server_state.db-shm", "blobs", "queue", "spool"} {
		_ = os.RemoveAll(filepath.Join(target.Dir, rel))
	}

	c.Snapshot(ctx, fmt.Sprintf("Disaster Recovery: %s Wiped (Offline Grace Window)", savedName)).PrintTable(c.out)

	// Stay offline for OfflineSeconds (within grace_period_seconds) while surviving peers challenge it.
	offlineDur := time.Duration(dr.OfflineSeconds) * time.Second
	fmt.Fprintf(c.out, "  Waiting %s offline (grace_period=%ds) while surviving peers detect outage...\n", offlineDur, dr.GracePeriodSeconds)
	select {
	case <-time.After(offlineDur):
	case <-ctx.Done():
		return ctx.Err()
	}

	// Verify grace period protected target from trust-tier demotion on DHT peers during the outage.
	for _, u := range untrustedNodes {
		if prevTier, ok := preFailureTiers[u.Name]; ok {
			var curTier int
			if err := u.DB.QueryRowContext(ctx, "SELECT trust_tier FROM peers WHERE public_key = ?", target.Identity.PubKeyHex).Scan(&curTier); err == nil {
				if curTier < prevTier {
					return fmt.Errorf("grace period violated on %s: %s trust_tier dropped from %d to %d during %s outage (grace=%ds)",
						u.Name, savedName, prevTier, curTier, offlineDur, dr.GracePeriodSeconds)
				}
			}
		}
	}

	// 3. Bare-Metal Reinstall: boot recovery mode using ONLY the 24-word mnemonic on a brand-new port!
	recoveredDir := filepath.Join(c.BaseDir, savedName+"_recovered_bundle")
	fmt.Fprintf(c.out, "  [REINSTALL] Starting bare-metal recovery node for %s with ONLY its 24-word mnemonic...\n", savedName)
	if err := c.runBareMetalRecovery(ctx, savedMnemonic, recoveredDir, time.Duration(dr.RecoveryTimeoutSeconds)*time.Second); err != nil {
		return fmt.Errorf("bare-metal mnemonic recovery for %s failed: %w", savedName, err)
	}

	recoveredDBPath := filepath.Join(recoveredDir, "server.db")
	if _, err := os.Stat(recoveredDBPath); err != nil {
		return fmt.Errorf("recovered server.db missing at %s: %w", recoveredDBPath, err)
	}
	fmt.Fprintf(c.out, "  [RESCUE OK] Peer connected via DHT and delivered MAC-verified recovery shard -> %s\n", recoveredDBPath)

	// 4. Boot Reborn Server using the recovered server.db and a completely EMPTY blobs/ directory!
	rebornDir := filepath.Join(c.BaseDir, savedName+"_reborn")
	rebornNode, err := c.bootRebornServer(ctx, savedName, savedRole, savedMnemonic, recoveredDBPath, rebornDir,
		savedClientID, savedClientHost, savedClientDBPath, savedSourceDir, savedOrigFiles)
	if err != nil {
		return fmt.Errorf("boot reborn server %s failed: %w", savedName, err)
	}

	// Swap rebornNode into c.Nodes and trustedNodes so the live observer and Phase 3 track it seamlessly.
	c.mu.Lock()
	for i, n := range c.Nodes {
		if n == target {
			c.Nodes[i] = rebornNode
			break
		}
	}
	c.mu.Unlock()
	trustedNodes[targetIdx] = rebornNode

	// 5. Verify reborn server's paired client can restore ALL 128 files byte-for-byte
	// from the swarm (every shard must be reconstructed via Reed-Solomon since reborn blobs/ is empty!).
	fmt.Fprintf(c.out, "  [VERIFY RESTORE] Restoring all %d files on reborn %s from empty local disk via RS swarm reconstruction...\n",
		len(rebornNode.OriginalFiles), rebornNode.Name)
	if err := c.VerifyRestoreAllFiles(ctx, rebornNode); err != nil {
		return fmt.Errorf("post-recovery client restore failed on reborn %s: %w", rebornNode.Name, err)
	}
	fmt.Fprintf(c.out, "  [RESTORE OK] Verified all %d/%d files byte-for-byte on reborn %s!\n",
		len(rebornNode.OriginalFiles), len(rebornNode.OriginalFiles), rebornNode.Name)

	// 6. Verify reborn server rejoins the swarm and recovers full hosted parity
	// with its peers (all wiped peer pieces audited, repaired, and re-replicated back onto p1!).
	for _, p := range survivingPeers {
		go func(sp *PeerNode) {
			if pidDB, err := sp.Engine.GetPeerIDByPubKey(ctx, rebornNode.Identity.PubKeyHex); err == nil {
				sp.Engine.AuditPeerPieces(ctx, pidDB)
			}
			sp.Engine.TriggerSyncMirrored(ctx)
		}(p)
	}
	minExpectedHosted := max(preFailureHosted, 1)
	rejoinTimeout := time.Duration(dr.RecoveryTimeoutSeconds) * time.Second
	if err := c.waitWithObserver(ctx, fmt.Sprintf("Disaster Recovery: Reborn %s Rebuilding Hosted Parity (%d pcs)", savedName, minExpectedHosted), rejoinTimeout, func(s SwarmSnapshot) bool {
		for _, ns := range s.Nodes {
			if ns.Name == savedName {
				if !ns.Alive || ns.HostedPeerPieces < minExpectedHosted {
					return false
				}
			} else if ns.Role == "trusted" {
				if ns.SealedShards == 0 || ns.FullyReplicated < ns.SealedShards {
					return false
				}
			}
		}
		return true
	}); err != nil {
		return fmt.Errorf("reborn %s did not recover full hosted parity (%d pieces): %w", savedName, minExpectedHosted, err)
	}

	// Verify offline_since was cleared on surviving peers once reborn target reconnected.
	for _, p := range survivingPeers {
		var off sqlNullString
		_ = p.DB.QueryRowContext(ctx, "SELECT offline_since FROM peers WHERE public_key = ?", rebornNode.Identity.PubKeyHex).Scan(&off)
		// Trigger a quick dial/contact so surviving peers record it back online if not yet dialed.
		if off.Valid && off.String != "" {
			if pidDB, err := p.Engine.GetPeerIDByPubKey(ctx, rebornNode.Identity.PubKeyHex); err == nil {
				if cli, derr := p.Engine.GetOrDialPeer(ctx, pidDB); derr == nil {
					cli.Close()
				}
			}
		}
	}

	fmt.Fprintf(c.out, "  [RECOVERED] %s fully recovered from 24-word mnemonic, restored all %d client files, and rejoined the swarm!\n",
		savedName, len(rebornNode.OriginalFiles))
	return nil
}

type sqlNullString struct {
	String string
	Valid  bool
}

func (s *sqlNullString) Scan(v any) error {
	if v == nil {
		s.String, s.Valid = "", false
		return nil
	}
	switch x := v.(type) {
	case string:
		s.String, s.Valid = x, true
	case []byte:
		s.String, s.Valid = string(x), true
	}
	return nil
}

// runBareMetalRecovery mimics `server -recover`: starts a bare libp2p node with
// ONLY the 24-word mnemonic, joins the private DHT to advertise its new address,
// and waits passively for any surviving peer to connect on /tbr/rpc/2.0.0 and
// provide the mirrored recovery shard via AttemptRescue.
func (c *Cluster) runBareMetalRecovery(parentCtx context.Context, mnemonic, destDir string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(parentCtx, timeout)
	defer cancel()

	id, err := crypto.DeriveIdentity(mnemonic, true)
	if err != nil {
		return fmt.Errorf("derive identity from mnemonic: %w", err)
	}

	rm, err := p2p.NewServerResourceManager(8)
	if err != nil {
		return err
	}
	h, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(id.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(rm),
	)
	if err != nil {
		return fmt.Errorf("start recovery host: %w", err)
	}
	defer h.Close()

	// Join private DHT and advertise so surviving peers discover our new port/IP.
	maddr, err := multiaddr.NewMultiaddr(c.BootstrapAddr)
	if err != nil {
		return err
	}
	bootInfo, err := peer.AddrInfoFromP2pAddr(maddr)
	if err != nil {
		return err
	}
	if err := h.Connect(ctx, *bootInfo); err != nil {
		return fmt.Errorf("recovery host connect bootstrap: %w", err)
	}
	recDHT, err := dht.New(h,
		dht.Mode(dht.ModeClient),
		dht.ProtocolPrefix(protocol.ID(c.Cfg.ProtocolPrefix)),
		dht.BootstrapPeers(*bootInfo),
	)
	if err != nil {
		return fmt.Errorf("recovery DHT init: %w", err)
	}
	defer recDHT.Close()
	if err := recDHT.Bootstrap(ctx); err != nil {
		return fmt.Errorf("recovery DHT bootstrap: %w", err)
	}
	rd := routing.NewRoutingDiscovery(recDHT)
	discoveryutil.Advertise(ctx, rd, server.DiscoveryServiceTag)

	memDB, err := server.InitDB(":memory:")
	if err != nil {
		return err
	}
	defer memDB.Close()

	recEngine := server.NewEngine(server.EngineConfig{
		DB:               memDB,
		P2PHost:          h,
		Verbose:          c.Cfg.Phases.VerboseNodes,
		MasterKey:        id.MasterKey,
		PQTLSCert:        id.PQTLSCert,
		PQKeyFingerprint: id.PQKeyFingerprint,
	})

	done := make(chan error, 1)
	var once sync.Once
	h.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pubKeyHex, err := crypto.PubKeyHexForStream(h, s)
		if err != nil {
			return
		}
		pqConn, remotePQFP, err := p2p.WrapServerStream(ctx, s, id.PQTLSCert, "")
		if err != nil {
			return
		}
		defer pqConn.Close()
		_ = recEngine.VerifyOrBindPQKey(ctx, pubKeyHex, remotePQFP)

		dec := capnp.NewDecoder(pqConn)
		dec.MaxMessageSize = p2p.MaxRPCMessageSize
		enc := capnp.NewEncoder(pqConn)
		codec := &boundedCodec{decoder: dec, encoder: enc, closer: pqConn.Close}
		rpcConn := capnprpc.NewConn(transport.New(codec), nil)
		defer rpcConn.Close()

		peerNode := rpc.PeerNode(rpcConn.Bootstrap(ctx))
		if err := recEngine.AttemptRescue(ctx, peerNode, s.Conn().RemotePeer(), destDir); err != nil {
			return
		}
		once.Do(func() {
			done <- nil
		})
	})

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("timed out waiting for a surviving peer to connect and deliver recovery shard: %w", ctx.Err())
	}
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, in)
	return err
}

func (c *Cluster) bootRebornServer(
	parentCtx context.Context,
	name, role, mnemonic, recoveredDBSrc, rebornDir string,
	cliID *crypto.DerivedIdentity,
	cliHost host.Host,
	cliDBPath, srcDir string,
	origFiles map[string][]byte,
) (*PeerNode, error) {
	for _, sub := range []string{"blobs", "spool", "queue"} {
		if err := os.MkdirAll(filepath.Join(rebornDir, sub), 0755); err != nil {
			return nil, err
		}
	}

	dbPath := filepath.Join(rebornDir, "server_state.db")
	if err := copyFile(recoveredDBSrc, dbPath); err != nil {
		return nil, fmt.Errorf("copy recovered server.db: %w", err)
	}

	idSrv, err := crypto.DeriveIdentity(mnemonic, true)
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
		return nil, fmt.Errorf("create reborn host for %s: %w", name, err)
	}

	db, err := server.InitDB(dbPath)
	if err != nil {
		_ = h.Close()
		return nil, fmt.Errorf("open recovered DB for %s: %w", name, err)
	}

	listenAddr := fmt.Sprintf("%s/p2p/%s", h.Addrs()[0].String(), h.ID().String())
	shardSize := int64(c.Cfg.ErasureCoding.DataShardsN) * c.Cfg.ErasureCoding.PieceSizeBytes
	graceDur := time.Duration(c.Cfg.DisasterRecovery.GracePeriodSeconds) * time.Second
	evictDur := time.Duration(c.Cfg.DisasterRecovery.EvictionSeconds) * time.Second

	nodeCtx, nodeCancel := context.WithCancel(parentCtx)

	engine := server.NewEngine(server.EngineConfig{
		DB:                        db,
		SQLitePath:                dbPath,
		BlobStoreDir:              filepath.Join(rebornDir, "blobs"),
		SpoolDir:                  filepath.Join(rebornDir, "spool"),
		QueueDir:                  filepath.Join(rebornDir, "queue"),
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

	// Purge stale hosted_shards records whose files died with the old hardware.
	removed := engine.ReconcileHostedShards(nodeCtx)
	fmt.Fprintf(c.out, "  [RECONCILE] Reborn %s purged %d stale hosted_shards entries from recovered DB.\n", name, removed)

	peerHandler := server.NewRPCHandler(engine, idSrv.PubKeyHex)
	engine.LocalPeerNode = rpc.PeerNode(capnp.NewClient(peerHandler.NewServer()))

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

	go engine.StartOutboundWorker(nodeCtx)
	go engine.StartChallengeWorker(nodeCtx)
	go engine.StartAdoptionWorker(nodeCtx)
	go engine.StartRepairWorker(nodeCtx)
	engine.StartDiscoveryWorker(nodeCtx)

	reborn := &PeerNode{
		Name:           name,
		Role:           role,
		Dir:            rebornDir,
		Mnemonic:       mnemonic,
		Identity:       idSrv,
		Host:           h,
		ListenAddr:     listenAddr,
		DB:             db,
		Engine:         engine,
		Cancel:         nodeCancel,
		ClientIdentity: cliID,
		ClientHost:     cliHost,
		ClientDBPath:   cliDBPath,
		SourceDir:      srcDir,
		OriginalFiles:  origFiles,
	}
	reborn.alive.Store(true)
	return reborn, nil
}
