package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"p2p-backup/internal/config"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
)

func TestInitNewServerGeneratesConfig0600(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "server.yaml")

	res, err := InitNewServer(NewServerInitOptions{
		ConfigPath:        cfgPath,
		ListenAddress:     "0.0.0.0:9090",
		EnableUPnP:        true,
		DiscoveryEnabled:  true,
		DHTProtocolPrefix: "/tbr-test",
		BootstrapPeers:    []string{"/ip4/127.0.0.1/tcp/4001/p2p/QmExample"},
		AdoptionEnabled:   true,
	})
	if err != nil {
		t.Fatalf("InitNewServer failed: %v", err)
	}
	if !res.GeneratedMnemonic || res.Mnemonic == "" {
		t.Fatal("expected generated mnemonic")
	}

	info, err := os.Stat(cfgPath)
	if err != nil {
		t.Fatalf("stat server.yaml: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0600 {
		t.Fatalf("expected server.yaml mode 0600, got %o", perm)
	}

	loaded, err := config.LoadServerConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadServerConfig failed: %v", err)
	}
	if loaded.Mnemonic != res.Mnemonic {
		t.Fatalf("mnemonic mismatch after YAML reload")
	}
	if loaded.Network.ListenAddress != "0.0.0.0:9090" {
		t.Fatalf("expected listen_address 0.0.0.0:9090, got %q", loaded.Network.ListenAddress)
	}
	if loaded.Discovery.ProtocolPrefix != "/tbr-test" || len(loaded.Discovery.BootstrapPeers) != 1 {
		t.Fatalf("unexpected discovery config: %+v", loaded.Discovery)
	}

	// Second call without Overwrite must fail.
	if _, err := InitNewServer(NewServerInitOptions{ConfigPath: cfgPath}); err == nil {
		t.Fatal("expected error when server.yaml already exists without Overwrite")
	}
}

// setupRescuePeerPair creates nodeA (the original server) and nodeB (a surviving peer),
// backs up nodeA's server.yaml + server_state.db into a per-peer encrypted mirrored
// special recovery shard, and replicates it onto nodeB. Then nodeA is shut down and wiped.
func setupRescuePeerPair(t *testing.T) (mnemonicA string, adminKey string, nodeBHost host.Host, nodeBEngine *Engine, nodeBAddr string, cleanup func()) {
	t.Helper()
	ctx := context.Background()

	mnemA, err := crypto.GenerateMnemonic()
	if err != nil {
		t.Fatalf("gen mnemonic A: %v", err)
	}
	idA, err := crypto.DeriveIdentity(mnemA, true)
	if err != nil {
		t.Fatalf("derive id A: %v", err)
	}

	mnemB, err := crypto.GenerateMnemonic()
	if err != nil {
		t.Fatalf("gen mnemonic B: %v", err)
	}
	idB, err := crypto.DeriveIdentity(mnemB, true)
	if err != nil {
		t.Fatalf("derive id B: %v", err)
	}

	hostA, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.Identity(idA.Libp2pPrivKey), p2p.TLSOnlySecurity())
	if err != nil {
		t.Fatalf("hostA: %v", err)
	}
	hostB, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.Identity(idB.Libp2pPrivKey), p2p.TLSOnlySecurity())
	if err != nil {
		hostA.Close()
		t.Fatalf("hostB: %v", err)
	}

	dirA := t.TempDir()
	dirB := t.TempDir()

	adminKey = "deadbeef0123456789abcdef0123456789abcdef0123456789abcdef01234567"
	cfgAPath := filepath.Join(dirA, "server.yaml")
	cfgAYAML := fmt.Sprintf(`mnemonic: %q
admin_public_key: %q
network:
  listen_address: "127.0.0.1:0"
storage:
  sqlite_path: "custom_state.db"
  blob_store_dir: "server_blobs"
  spool_dir: "server_spool"
  queue_dir: "server_queue"
`, mnemA, adminKey)
	if err := os.WriteFile(cfgAPath, []byte(cfgAYAML), 0600); err != nil {
		t.Fatalf("write cfgA: %v", err)
	}

	dbA, err := InitDB(filepath.Join(dirA, "custom_state.db"))
	if err != nil {
		t.Fatalf("init dbA: %v", err)
	}
	dbB, err := InitDB(filepath.Join(dirB, "server_state.db"))
	if err != nil {
		t.Fatalf("init dbB: %v", err)
	}

	engA := NewEngine(EngineConfig{
		DB:               dbA,
		ConfigPath:       cfgAPath,
		SQLitePath:       filepath.Join(dirA, "custom_state.db"),
		BlobStoreDir:     filepath.Join(dirA, "blobs"),
		SpoolDir:         filepath.Join(dirA, "spool"),
		QueueDir:         filepath.Join(dirA, "queue"),
		DataShards:       2,
		ParityShards:     1,
		ShardSize:        2 * 64 * 1024, // 64 KiB piece size for fast test
		P2PHost:          hostA,
		MasterKey:        idA.MasterKey,
		PQTLSCert:        idA.PQTLSCert,
		PQKeyFingerprint: idA.PQKeyFingerprint,
		AdminPublicKey:   adminKey,
	})
	engB := NewEngine(EngineConfig{
		DB:               dbB,
		BlobStoreDir:     filepath.Join(dirB, "blobs"),
		SpoolDir:         filepath.Join(dirB, "spool"),
		QueueDir:         filepath.Join(dirB, "queue"),
		DataShards:       2,
		ParityShards:     1,
		ShardSize:        2 * 64 * 1024,
		P2PHost:          hostB,
		MasterKey:        idB.MasterKey,
		PQTLSCert:        idB.PQTLSCert,
		PQKeyFingerprint: idB.PQKeyFingerprint,
	})

	// Seed a client record in nodeA's DB so we can verify DB recovery after wipe.
	if _, err := dbA.Exec(`INSERT INTO clients (public_key, status, max_storage_size) VALUES (?, 'trusted', 1073741824)`, adminKey); err != nil {
		t.Fatalf("seed client in dbA: %v", err)
	}

	// Register stream handlers on nodeB (both RPC and unified binary stream).
	hostB.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pubHex, err := crypto.PubKeyHexForStream(hostB, s)
		if err != nil {
			return
		}
		pqConn, remoteFP, err := p2p.WrapServerStream(ctx, s, idB.PQTLSCert, engB.GetPinnedPQKey(ctx, pubHex))
		if err != nil {
			return
		}
		defer pqConn.Close()
		_ = engB.VerifyOrBindPQKey(ctx, pubHex, remoteFP)

		handler := NewRPCHandler(engB, pubHex)
		dec := capnp.NewDecoder(pqConn)
		dec.MaxMessageSize = p2p.MaxRPCMessageSize
		enc := capnp.NewEncoder(pqConn)
		codec := &customCodec{decoder: dec, encoder: enc, closer: pqConn.Close}
		conn := capnprpc.NewConn(transport.New(codec), &capnprpc.Options{
			BootstrapClient: capnp.NewClient(handler.NewServer()),
		})
		defer conn.Close()
		<-conn.Done()
	})
	hostB.SetStreamHandler(p2p.ProtocolStream, func(s network.Stream) {
		engB.HandleUnifiedStream(s)
	})

	addrB := fmt.Sprintf("%s/p2p/%s", hostB.Addrs()[0].String(), hostB.ID().String())
	addrA := fmt.Sprintf("%s/p2p/%s", hostA.Addrs()[0].String(), hostA.ID().String())

	// Register nodeA <-> nodeB as trusted manual peers.
	if _, err := dbA.Exec(`INSERT INTO peers (public_key, ip_address, status, source, is_manual, trust_tier) VALUES (?, ?, 'trusted', 'manual', 1, 4)`, idB.PubKeyHex, addrB); err != nil {
		t.Fatalf("insert peer B in A: %v", err)
	}
	if _, err := dbB.Exec(`INSERT INTO peers (public_key, ip_address, status, source, is_manual, trust_tier) VALUES (?, ?, 'trusted', 'manual', 1, 4)`, idA.PubKeyHex, addrA); err != nil {
		t.Fatalf("insert peer A in B: %v", err)
	}

	// Connect A -> B, run self-backup on A, and sync mirrored special recovery shard to B.
	if err := hostA.Connect(ctx, peer.AddrInfo{ID: hostB.ID(), Addrs: hostB.Addrs()}); err != nil {
		t.Fatalf("connect A->B: %v", err)
	}
	engA.RunSelfBackup(ctx)
	engA.Wait()
	engA.TriggerSyncMirrored(ctx)

	var specialCount int
	if err := dbB.QueryRow(`SELECT COUNT(*) FROM hosted_shards WHERE is_special = 1`).Scan(&specialCount); err != nil || specialCount == 0 {
		t.Fatalf("expected nodeB to host nodeA's special rescue shard, got count=%d err=%v", specialCount, err)
	}

	// Simulate catastrophic hardware failure on nodeA: close & wipe everything.
	hostA.Close()
	dbA.Close()

	return mnemA, adminKey, hostB, engB, addrB, func() {
		hostB.Close()
		dbB.Close()
	}
}

func TestRecoverServerInPlaceActiveAndPassive(t *testing.T) {
	mnemA, adminKey, hostB, engB, addrB, cleanup := setupRescuePeerPair(t)
	defer cleanup()

	verifyRecoveredFiles := func(t *testing.T, res *RecoverServerResult, expectedCfgPath, expectedDBPath string) {
		t.Helper()
		if !res.RecoveredConfig {
			t.Fatal("expected server.yaml to be recovered from rescue bundle")
		}
		if res.ConfigPath != expectedCfgPath {
			t.Fatalf("expected ConfigPath %q, got %q", expectedCfgPath, res.ConfigPath)
		}
		if res.DBPath != expectedDBPath {
			t.Fatalf("expected DBPath %q, got %q", expectedDBPath, res.DBPath)
		}
		for _, p := range []string{res.ConfigPath, res.DBPath} {
			info, err := os.Stat(p)
			if err != nil {
				t.Fatalf("stat %s: %v", p, err)
			}
			if perm := info.Mode().Perm(); perm != 0600 {
				t.Fatalf("expected %s mode 0600, got %o", p, perm)
			}
		}
		loadedCfg, err := config.LoadServerConfig(res.ConfigPath)
		if err != nil {
			t.Fatalf("load recovered server.yaml: %v", err)
		}
		if loadedCfg.AdminPublicKey != adminKey {
			t.Fatalf("expected recovered admin_public_key %q, got %q", adminKey, loadedCfg.AdminPublicKey)
		}
		reopenedDB, err := InitDB(res.DBPath)
		if err != nil {
			t.Fatalf("open recovered DB: %v", err)
		}
		defer reopenedDB.Close()
		var status string
		if err := reopenedDB.QueryRow(`SELECT status FROM clients WHERE public_key = ?`, adminKey).Scan(&status); err != nil || status != "trusted" {
			t.Fatalf("expected recovered client row status='trusted', got %q err=%v", status, err)
		}
	}

	t.Run("active direct peer rescue installs server.yaml and sqlite_path in place", func(t *testing.T) {
		recoverDir := t.TempDir()
		cfgOut := filepath.Join(recoverDir, "server.yaml")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		res, err := RecoverServer(ctx, RecoverServerOptions{
			Mnemonic:       mnemA,
			ListenAddress:  "127.0.0.1:0",
			ConfigPath:     cfgOut,
			InstallInPlace: true,
			EnableDHT:      false,
			DirectPeers:    []string{addrB},
			EnableUPnP:     false,
		})
		if err != nil {
			t.Fatalf("RecoverServer active failed: %v", err)
		}
		verifyRecoveredFiles(t, res, cfgOut, filepath.Join(recoverDir, "custom_state.db"))
	})

	t.Run("passive incoming peer rescue installs server.yaml and sqlite_path in place", func(t *testing.T) {
		recoverDir := t.TempDir()
		cfgOut := filepath.Join(recoverDir, "server.yaml")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		listeningCh := make(chan peer.AddrInfo, 1)
		errCh := make(chan error, 1)
		resCh := make(chan *RecoverServerResult, 1)

		go func() {
			res, err := RecoverServer(ctx, RecoverServerOptions{
				Mnemonic:       mnemA,
				ListenAddress:  "127.0.0.1:0",
				ConfigPath:     cfgOut,
				InstallInPlace: true,
				EnableDHT:      false,
				EnableUPnP:     false,
				OnListening: func(h host.Host) {
					listeningCh <- peer.AddrInfo{ID: h.ID(), Addrs: h.Addrs()}
				},
			})
			if err != nil {
				errCh <- err
				return
			}
			resCh <- res
		}()

		rebornInfo := <-listeningCh
		// Update nodeA's new address in nodeB's DB (simulating DHT FindPeer discovery)
		// and reconnect to reborn nodeA via GetOrDialPeer.
		rebornAddr := fmt.Sprintf("%s/p2p/%s", rebornInfo.Addrs[0].String(), rebornInfo.ID.String())
		if _, err := engB.DB.Exec(`UPDATE peers SET ip_address = ?`, rebornAddr); err != nil {
			t.Fatalf("update nodeA addr in nodeB DB: %v", err)
		}
		var peerRowID int64
		if err := engB.DB.QueryRow(`SELECT id FROM peers LIMIT 1`).Scan(&peerRowID); err != nil {
			t.Fatalf("query nodeA row id in nodeB DB: %v", err)
		}
		if err := hostB.Connect(ctx, rebornInfo); err != nil {
			t.Fatalf("nodeB connect to reborn nodeA: %v", err)
		}
		cli, err := engB.GetOrDialPeer(ctx, peerRowID)
		if err != nil {
			t.Fatalf("nodeB GetOrDialPeer reborn nodeA: %v", err)
		}
		defer cli.Close()

		select {
		case err := <-errCh:
			t.Fatalf("RecoverServer passive failed: %v", err)
		case res := <-resCh:
			verifyRecoveredFiles(t, res, cfgOut, filepath.Join(recoverDir, "custom_state.db"))
		case <-ctx.Done():
			t.Fatal("timed out waiting for passive rescue")
		}
	})
}
