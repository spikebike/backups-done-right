package tests

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/klauspost/compress/zstd"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"p2p-backup/internal/client"
	"p2p-backup/internal/config"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
	"p2p-backup/internal/server"
)

func TestClientInitPendingTrustedDHTAndAutoRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Start a private DHT bootstrap node + a real BDR server on loopback TCP.
	const dhtPrefix = "/bdr-init-test/kad/1.0.0"

	mBoot, _ := crypto.GenerateMnemonic()
	idBoot, _ := crypto.DeriveIdentity(mBoot, true)
	bootRM, _ := p2p.NewServerResourceManager(8)
	bootHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(idBoot.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(bootRM),
	)
	if err != nil {
		t.Fatalf("bootHost: %v", err)
	}
	defer bootHost.Close()
	bootDHT, err := dht.New(bootHost, dht.Mode(dht.ModeServer), dht.ProtocolPrefix(protocol.ID(dhtPrefix)))
	if err != nil {
		t.Fatalf("bootDHT: %v", err)
	}
	defer bootDHT.Close()
	_ = bootDHT.Bootstrap(ctx)
	bootAddr := fmt.Sprintf("%s/p2p/%s", bootHost.Addrs()[0].String(), bootHost.ID().String())

	mSrv, _ := crypto.GenerateMnemonic()
	mAdmin, _ := crypto.GenerateMnemonic()
	idSrv, _ := crypto.DeriveIdentity(mSrv, true)
	idAdmin, _ := crypto.DeriveIdentity(mAdmin, true)

	tmpDir := t.TempDir()
	db, err := server.InitDB(filepath.Join(tmpDir, "srv.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	srvRM, _ := p2p.NewServerResourceManager(8)
	srvHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(idSrv.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(srvRM),
	)
	if err != nil {
		t.Fatalf("srvHost: %v", err)
	}
	defer srvHost.Close()

	// Connect server to the private DHT so bare-PeerID resolution works!
	bootInfo := peer.AddrInfo{ID: bootHost.ID(), Addrs: bootHost.Addrs()}
	_ = srvHost.Connect(ctx, bootInfo)
	srvDHT, err := dht.New(srvHost, dht.Mode(dht.ModeServer), dht.ProtocolPrefix(protocol.ID(dhtPrefix)), dht.BootstrapPeers(bootInfo))
	if err != nil {
		t.Fatalf("srvDHT: %v", err)
	}
	defer srvDHT.Close()
	_ = srvDHT.Bootstrap(ctx)
	<-srvDHT.RefreshRoutingTable()

	engine := server.NewEngine(server.EngineConfig{
		DB:               db,
		BlobStoreDir:     filepath.Join(tmpDir, "blobs"),
		SpoolDir:         filepath.Join(tmpDir, "spool"),
		QueueDir:         filepath.Join(tmpDir, "queue"),
		DataShards:       2,
		ParityShards:     1,
		ShardSize:        8 * 1024 * 1024,
		KeepLocalCopy:    true,
		P2PHost:          srvHost,
		StandaloneMode:   true,
		MasterKey:        idSrv.MasterKey,
		PQTLSCert:        idSrv.PQTLSCert,
		PQKeyFingerprint: idSrv.PQKeyFingerprint,
		AdminPublicKey:   idAdmin.PubKeyHex,
		AdminPQPublicKey: idAdmin.PQKeyFingerprint,
	})

	// Register RPC and Unified Stream handlers on server (mirroring cmd/server/main.go).
	srvHost.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pubKeyHex, err := crypto.PubKeyHexForStream(srvHost, s)
		if err != nil {
			return
		}
		pqConn, remotePQFP, err := p2p.WrapServerStream(ctx, s, idSrv.PQTLSCert, engine.GetPinnedPQKey(ctx, pubKeyHex))
		if err != nil {
			return
		}
		defer pqConn.Close()
		if err := engine.VerifyOrBindPQKey(ctx, pubKeyHex, remotePQFP); err != nil {
			return
		}
		_, _, _, _ = engine.AuthorizeClient(ctx, pubKeyHex)

		dec := capnp.NewDecoder(pqConn)
		dec.MaxMessageSize = p2p.MaxRPCMessageSize
		enc := capnp.NewEncoder(pqConn)
		codec := &testBoundedCodec{decoder: dec, encoder: enc, closer: pqConn.Close}
		rpcConn := capnprpc.NewConn(transport.New(codec), &capnprpc.Options{
			BootstrapClient: capnp.NewClient(server.NewRPCHandler(engine, pubKeyHex).NewServer()),
		})
		defer rpcConn.Close()
		<-rpcConn.Done()
	})
	srvHost.SetStreamHandler(p2p.ProtocolStream, func(s network.Stream) {
		engine.HandleUnifiedStream(s)
	})

	// Extract plain host:port ("127.0.0.1:<port>") from srvHost's TCP listen addr
	tcpPort, err := srvHost.Addrs()[0].ValueForProtocol(6) // P_TCP = 6
	if err != nil {
		t.Fatalf("extract TCP port: %v", err)
	}
	srvHostPort := "127.0.0.1:" + tcpPort

	// --- FLOW 1: Brand-new unknown client initializes with ONLY plain host:port ---
	cliDir1 := filepath.Join(tmpDir, "cli1")
	cfgPath1 := filepath.Join(cliDir1, "client.yaml")
	dbPath1 := filepath.Join(cliDir1, "backup.db")

	var confirmedProbe *client.ServerProbeResult
	res1, err := client.InitClient(ctx, client.InitOptions{
		ServerTarget: srvHostPort,
		ConfigPath:   cfgPath1,
		DBPath:       dbPath1,
		ConfirmTrust: func(p *client.ServerProbeResult) bool {
			confirmedProbe = p
			return true
		},
	})
	if err != nil {
		t.Fatalf("Flow 1 InitClient (host:port, new client): %v", err)
	}
	if !res1.GeneratedMnemonic {
		t.Fatalf("expected new mnemonic to be generated")
	}
	if res1.Status != client.InitStatusPendingApproval {
		t.Fatalf("expected pending status for new unknown client, got %q", res1.Status)
	}
	if confirmedProbe == nil || confirmedProbe.PubKeyHex != idSrv.PubKeyHex || confirmedProbe.PQKeyFingerprint != idSrv.PQKeyFingerprint {
		t.Fatalf("server probe mismatch: got %+v", confirmedProbe)
	}

	// Verify server recorded the client as 'pending' in SQLite!
	var dbStatus string
	var cliID uint64
	if err := db.QueryRowContext(ctx, "SELECT id, status FROM clients WHERE public_key = ?", res1.ClientIdentity.PubKeyHex).Scan(&cliID, &dbStatus); err != nil {
		t.Fatalf("client not registered in server DB: %v", err)
	}
	if dbStatus != "pending" {
		t.Fatalf("expected server DB status='pending', got %q", dbStatus)
	}

	// Verify written client.yaml has mode 0600 and pinned server keys.
	st, err := os.Stat(cfgPath1)
	if err != nil {
		t.Fatalf("stat client.yaml: %v", err)
	}
	if st.Mode().Perm() != 0600 {
		t.Fatalf("expected client.yaml permissions 0600, got %o", st.Mode().Perm())
	}
	loadedCfg1, err := config.LoadClientConfig(cfgPath1)
	if err != nil {
		t.Fatalf("load written client.yaml: %v", err)
	}
	if loadedCfg1.Server.ExpectedServerKey != idSrv.PubKeyHex || loadedCfg1.Server.ExpectedServerPQKey != idSrv.PQKeyFingerprint {
		t.Fatalf("pinned server keys mismatch in written client.yaml")
	}

	// --- FLOW 2: Admin approves client -> re-init via BARE libp2p PeerID over private DHT ---
	if err := engine.UpdateClient(ctx, idAdmin.PubKeyHex, cliID, "trusted", 0); err != nil {
		t.Fatalf("admin approve client: %v", err)
	}

	cliDir2 := filepath.Join(tmpDir, "cli2")
	res2, err := client.InitClient(ctx, client.InitOptions{
		Mnemonic:          res1.Mnemonic,
		ServerTarget:      srvHost.ID().String(), // Bare PeerID resolved via DHT!
		ExpectedPQKey:     idSrv.PQKeyFingerprint,
		BootstrapPeers:    []string{bootAddr},
		DHTProtocolPrefix: dhtPrefix,
		ConfigPath:        filepath.Join(cliDir2, "client.yaml"),
		DBPath:            filepath.Join(cliDir2, "backup.db"),
	})
	if err != nil {
		t.Fatalf("Flow 2 InitClient (bare PeerID via DHT, approved client): %v", err)
	}
	if res2.Status != client.InitStatusAuthorized {
		t.Fatalf("expected authorized status after admin approval, got %q", res2.Status)
	}

	// --- FLOW 3: Returning client with a prior special recovery blob auto-recovers backup.db + client.yaml ---
	fakeOldDB := []byte("SQLite-mock-manifest-bytes-for-auto-recovery-verification")
	oldYAML := "backup_directories:\n  - path: \"/home/alice/important\"\ncrypto:\n  shared_key: \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\"\n"

	var tarBuf bytes.Buffer
	zw, _ := zstd.NewWriter(&tarBuf)
	tw := tar.NewWriter(zw)
	for name, content := range map[string][]byte{"backup.db": fakeOldDB, "client.yaml": []byte(oldYAML)} {
		_ = tw.WriteHeader(&tar.Header{Name: name, Size: int64(len(content)), Mode: 0600})
		_, _ = tw.Write(content)
	}
	_ = tw.Close()
	_ = zw.Close()

	ct, err := crypto.Encrypt(res1.ClientIdentity.MasterKey, tarBuf.Bytes())
	if err != nil {
		t.Fatalf("encrypt special bundle: %v", err)
	}
	mac := crypto.SignRecoveryShard(res1.ClientIdentity.MasterKey, ct)
	bundle := append(mac, ct...)
	bundleHash := hex.EncodeToString(crypto.Hash(bundle))

	specialMeta := rpc.Metadata{
		Hash:      bundleHash,
		Size:      int64(len(bundle)),
		IsSpecial: true,
	}
	if _, err := engine.OfferItems(ctx, res1.ClientIdentity.PubKeyHex, []rpc.Metadata{specialMeta}); err != nil {
		t.Fatalf("OfferItems special blob: %v", err)
	}
	if err := engine.UploadItems(ctx, res1.ClientIdentity.PubKeyHex, []rpc.ItemData{
		{
			Meta: specialMeta,
			Data: bundle,
		},
	}); err != nil {
		t.Fatalf("seed special recovery blob on server: %v", err)
	}

	cliDir3 := filepath.Join(tmpDir, "cli3_fresh_laptop")
	cfgPath3 := filepath.Join(cliDir3, "client.yaml")
	dbPath3 := filepath.Join(cliDir3, "backup.db")
	res3, err := client.InitClient(ctx, client.InitOptions{
		Mnemonic:     res1.Mnemonic,
		ServerTarget: srvHostPort,
		ConfigPath:   cfgPath3,
		DBPath:       dbPath3,
	})
	if err != nil {
		t.Fatalf("Flow 3 InitClient (auto-recovery): %v", err)
	}
	if res3.Status != client.InitStatusRecovered {
		t.Fatalf("expected InitStatusRecovered, got %q", res3.Status)
	}
	gotDB, err := os.ReadFile(dbPath3)
	if err != nil {
		t.Fatalf("read auto-recovered backup.db: %v", err)
	}
	if !bytes.Equal(gotDB, fakeOldDB) {
		t.Fatalf("auto-recovered backup.db mismatch: got %q", string(gotDB))
	}
	recoveredCfg, err := config.LoadClientConfig(cfgPath3)
	if err != nil {
		t.Fatalf("load merged client.yaml: %v", err)
	}
	if len(recoveredCfg.BackupDirectories) != 1 || recoveredCfg.BackupDirectories[0].Path != "/home/alice/important" {
		t.Fatalf("expected recovered backup_directories to be merged, got %+v", recoveredCfg.BackupDirectories)
	}
	if recoveredCfg.Crypto.SharedKey == "" {
		t.Fatalf("expected recovered shared_key to be preserved in merged client.yaml")
	}

	// --- FLOW 4: Reject wrong PQ fingerprint without writing client.yaml ---
	badCfgPath := filepath.Join(tmpDir, "rejected", "client.yaml")
	_, err = client.InitClient(ctx, client.InitOptions{
		Mnemonic:      res1.Mnemonic,
		ServerTarget:  srvHostPort,
		ExpectedPQKey: strings.Repeat("00", 32),
		ConfigPath:    badCfgPath,
		DBPath:        filepath.Join(tmpDir, "rejected", "backup.db"),
	})
	if err == nil {
		t.Fatalf("expected InitClient to reject mismatched ExpectedPQKey")
	}
	if _, statErr := os.Stat(badCfgPath); statErr == nil {
		t.Fatalf("client.yaml must not be written when server verification fails")
	}
}
