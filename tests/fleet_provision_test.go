package tests

import (
	"archive/tar"
	"bytes"
	"context"
	"database/sql"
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
	"github.com/libp2p/go-libp2p/core/network"
	"p2p-backup/internal/client"
	"p2p-backup/internal/config"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
	"p2p-backup/internal/server"
)

type fleetTestServer struct {
	id           *crypto.DerivedIdentity
	db           *sql.DB
	engine       *server.Engine
	tcpAddr      string
	tcpMultiaddr string
	cleanup      func()
}

func startFleetTestServer(t *testing.T) *fleetTestServer {
	t.Helper()
	mSrv, _ := crypto.GenerateMnemonic()
	idSrv, _ := crypto.DeriveIdentity(mSrv, true)

	tmpDir := t.TempDir()
	srvDB, err := server.InitDB(filepath.Join(tmpDir, "srv.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}

	srvRM, _ := p2p.NewServerResourceManager(16)
	srvHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(idSrv.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(srvRM),
	)
	if err != nil {
		srvDB.Close()
		t.Fatalf("srvHost: %v", err)
	}

	eng := server.NewEngine(server.EngineConfig{
		DB:               srvDB,
		BlobStoreDir:     filepath.Join(tmpDir, "blobs"),
		SpoolDir:         filepath.Join(tmpDir, "spool"),
		QueueDir:         filepath.Join(tmpDir, "queue"),
		DataShards:       2,
		ParityShards:     1,
		ShardSize:        1024 * 1024,
		StandaloneMode:   true,
		P2PHost:          srvHost,
		MasterKey:        idSrv.MasterKey,
		PQTLSCert:        idSrv.PQTLSCert,
		PQKeyFingerprint: idSrv.PQKeyFingerprint,
	})

	srvHost.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pubHex, err := crypto.PubKeyHexForStream(srvHost, s)
		if err != nil {
			return
		}
		streamCtx := context.Background()
		pqConn, remoteFP, err := p2p.WrapServerStream(streamCtx, s, idSrv.PQTLSCert, eng.GetPinnedPQKey(streamCtx, pubHex))
		if err != nil {
			return
		}
		defer pqConn.Close()
		if err := eng.VerifyOrBindPQKey(streamCtx, pubHex, remoteFP); err != nil {
			return
		}
		_, _, _, _ = eng.AuthorizeClient(streamCtx, pubHex)
		handler := server.NewRPCHandler(eng, pubHex)
		conn := capnprpc.NewConn(transport.NewStream(pqConn), &capnprpc.Options{
			BootstrapClient: capnp.NewClient(handler.NewServer()),
		})
		defer conn.Close()
		<-conn.Done()
	})
	srvHost.SetStreamHandler(p2p.ProtocolStream, func(s network.Stream) {
		eng.HandleUnifiedStream(s)
	})

	var tcpHostPort string
	for _, a := range srvHost.Addrs() {
		ip, err1 := a.ValueForProtocol(4) // P_IP4
		port, err2 := a.ValueForProtocol(6) // P_TCP
		if err1 == nil && err2 == nil {
			tcpHostPort = fmt.Sprintf("%s:%s", ip, port)
			break
		}
	}

	return &fleetTestServer{
		id:           idSrv,
		db:           srvDB,
		engine:       eng,
		tcpAddr:      tcpHostPort,
		tcpMultiaddr: fmt.Sprintf("%s/p2p/%s", srvHost.Addrs()[0].String(), srvHost.ID().String()),
		cleanup: func() {
			eng.Wait()
			srvHost.Close()
			srvDB.Close()
		},
	}
}

func TestFleetHierarchicalProvisionDedupIsolationRevocationAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	srv := startFleetTestServer(t)
	defer srv.cleanup()

	groupMnemonic, err := crypto.GenerateMnemonic()
	if err != nil {
		t.Fatalf("generate group mnemonic: %v", err)
	}

	tmp := t.TempDir()
	webCfgPath := filepath.Join(tmp, "web-01.yaml")
	dbCfgPath := filepath.Join(tmp, "db-01.yaml")

	// 1. Provision two managed hosts under ONE Group Root Mnemonic.
	webProv, err := client.ProvisionHost(client.ProvisionHostOptions{
		GroupMnemonic:       groupMnemonic,
		HostName:            "web-01",
		ServerAddress:       srv.tcpMultiaddr,
		ExpectedServerKey:   srv.id.PubKeyHex,
		ExpectedServerPQKey: srv.id.PQKeyFingerprint,
		OutConfigPath:       webCfgPath,
	})
	if err != nil {
		t.Fatalf("ProvisionHost web-01: %v", err)
	}
	dbProv, err := client.ProvisionHost(client.ProvisionHostOptions{
		GroupMnemonic:       groupMnemonic,
		HostName:            "db-01",
		ServerAddress:       srv.tcpMultiaddr,
		ExpectedServerKey:   srv.id.PubKeyHex,
		ExpectedServerPQKey: srv.id.PQKeyFingerprint,
		OutConfigPath:       dbCfgPath,
	})
	if err != nil {
		t.Fatalf("ProvisionHost db-01: %v", err)
	}

	// Verify neither host config contains the 24-word group mnemonic.
	for _, p := range []string{webCfgPath, dbCfgPath} {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		if strings.Contains(string(raw), groupMnemonic) {
			t.Fatalf("security violation: group mnemonic leaked into managed host config %s", p)
		}
	}

	// Authorize both hosts on the server.
	for _, pk := range []string{webProv.Credentials.Identity.PubKeyHex, dbProv.Credentials.Identity.PubKeyHex} {
		if _, err := srv.db.Exec(`INSERT INTO clients (public_key, status, max_storage_size) VALUES (?, 'trusted', 0)`, pk); err != nil {
			t.Fatalf("authorize host: %v", err)
		}
	}

	// Helper to connect a provisioned host using ONLY its client.yaml (host_key + shared_key).
	connectFromConfig := func(cfgPath string) (client.RPCClient, *crypto.DerivedIdentity, []byte, func()) {
		cfg, err := config.LoadClientConfig(cfgPath)
		if err != nil {
			t.Fatalf("load %s: %v", cfgPath, err)
		}
		id, dataKey, err := client.ResolveClientIdentity(cfg)
		if err != nil {
			t.Fatalf("ResolveClientIdentity %s: %v", cfgPath, err)
		}
		h, err := libp2p.New(libp2p.Identity(id.Libp2pPrivKey), libp2p.NoListenAddrs, p2p.TLSOnlySecurity())
		if err != nil {
			t.Fatalf("libp2p client: %v", err)
		}
		rc, err := client.NewCapnpRPCClient(ctx, h, cfg.Server.Address, cfg.Server.ExpectedServerKey, cfg.Server.ExpectedServerPQKey, id.PQTLSCert, false, false)
		if err != nil {
			h.Close()
			t.Fatalf("connect %s: %v", cfgPath, err)
		}
		return rc, id, dataKey, func() {
			rc.Close()
			h.Close()
		}
	}

	webRPC, webID, webDataKey, closeWeb := connectFromConfig(webCfgPath)
	defer closeWeb()
	dbRPC, _, dbDataKey, closeDB := connectFromConfig(dbCfgPath)
	defer closeDB()

	// 2. web-01 uploads a shared chunk, a private chunk, and its own special backup.db bundle.
	sharedPlain := []byte("shared OS library chunk across all 100 fleet hosts")
	webSecretPlain := []byte("web-01 private secret file content")

	sharedCT, _ := crypto.Encrypt(webDataKey, sharedPlain)
	sharedHash := hex.EncodeToString(crypto.Hash(sharedCT))
	webSecretCT, _ := crypto.Encrypt(webDataKey, webSecretPlain)
	webSecretHash := hex.EncodeToString(crypto.Hash(webSecretCT))

	uploadBlob := func(rc client.RPCClient, hash string, data []byte, special bool) {
		plan, err := rc.OfferItems(ctx, []rpc.Metadata{{Hash: hash, Size: int64(len(data)), IsSpecial: special}})
		if err != nil {
			t.Fatalf("OfferItems: %v", err)
		}
		if len(plan.NeededIndices) == 0 {
			return
		}
		hb, _ := hex.DecodeString(hash)
		si := rpc.StreamItem{
			Header: rpc.StreamItemHeader{OpCode: rpc.OpCodePush, Flags: rpc.FlagTypeClientBlob, Size: uint64(len(data))},
			Data:   bytes.NewReader(data),
		}
		copy(si.Header.Hash[:], hb)
		if err := rc.UploadItemsStreamed(ctx, []rpc.StreamItem{si}); err != nil {
			t.Fatalf("UploadItemsStreamed: %v", err)
		}
	}

	uploadBlob(webRPC, sharedHash, sharedCT, false)
	uploadBlob(webRPC, webSecretHash, webSecretCT, false)

	// Upload web-01's special backup.db recovery bundle encrypted with web-01's unique MasterKey.
	var bundleBuf bytes.Buffer
	zenc, _ := zstd.NewWriter(&bundleBuf)
	tw := tar.NewWriter(zenc)
	fakeDB := []byte("SQLITE-WEB01-MANIFEST-DATA")
	_ = tw.WriteHeader(&tar.Header{Name: "backup.db", Mode: 0600, Size: int64(len(fakeDB))})
	_, _ = tw.Write(fakeDB)
	tw.Close()
	zenc.Close()
	bundleCT, _ := crypto.Encrypt(webID.MasterKey, bundleBuf.Bytes())
	bundleMAC := crypto.SignRecoveryShard(webID.MasterKey, bundleCT)
	authBundle := append(bundleMAC, bundleCT...)
	bundleHash := hex.EncodeToString(crypto.Hash(authBundle))
	uploadBlob(webRPC, bundleHash, authBundle, true)

	// 3. Cross-host deduplication: db-01 encrypts the identical sharedPlain with its dataKey -> same hash -> 0 uploads needed!
	dbSharedCT, _ := crypto.Encrypt(dbDataKey, sharedPlain)
	dbSharedHash := hex.EncodeToString(crypto.Hash(dbSharedCT))
	if dbSharedHash != sharedHash {
		t.Fatalf("expected identical convergent ciphertext hash for shared chunk across fleet hosts")
	}
	planDB, err := dbRPC.OfferItems(ctx, []rpc.Metadata{{Hash: dbSharedHash, Size: int64(len(dbSharedCT))}})
	if err != nil {
		t.Fatalf("db-01 OfferItems shared: %v", err)
	}
	if len(planDB.NeededIndices) != 0 {
		t.Fatalf("expected cross-host dedup hit (NeededIndices=0), got %v", planDB.NeededIndices)
	}

	// 4. Isolation: db-01 CANNOT download web-01's private blob OR see web-01's special backup.db bundle!
	found, missing, err := dbRPC.DownloadItems(ctx, []string{webSecretHash})
	if err != nil {
		t.Fatalf("db-01 DownloadItems: %v", err)
	}
	if len(found) != 0 || len(missing) != 1 || missing[0] != webSecretHash {
		t.Fatalf("security violation: db-01 must NOT be able to download web-01's private blob (found=%d missing=%v)", len(found), missing)
	}
	dbSpecials, err := dbRPC.ListSpecialItems(ctx)
	if err != nil {
		t.Fatalf("db-01 ListSpecialItems: %v", err)
	}
	if len(dbSpecials) != 0 {
		t.Fatalf("security violation: db-01 must NOT see web-01's special recovery bundle, got %+v", dbSpecials)
	}

	// 5. Revocation: blocking web-01 on the server blocks web-01 while db-01 continues working!
	if _, err := srv.db.Exec(`UPDATE clients SET status = 'blocked' WHERE public_key = ?`, webID.PubKeyHex); err != nil {
		t.Fatalf("block web-01: %v", err)
	}
	if _, err := webRPC.ListAllItems(ctx); err == nil {
		t.Fatal("expected blocked web-01 to be rejected by server")
	}
	if _, err := dbRPC.ListAllItems(ctx); err != nil {
		t.Fatalf("expected unblocked db-01 to remain unaffected, got error: %v", err)
	}

	// 6. Disaster recovery / cross-host restore of web-01 using ONLY (groupMnemonic, "web-01")!
	// Re-enable web-01 (representing replacement hardware after disk loss).
	if _, err := srv.db.Exec(`UPDATE clients SET status = 'trusted' WHERE public_key = ?`, webID.PubKeyHex); err != nil {
		t.Fatalf("re-trust web-01: %v", err)
	}
	recDir := t.TempDir()
	recCfg := filepath.Join(recDir, "client.yaml")
	recDB := filepath.Join(recDir, "backup.db")

	initRes, err := client.InitClient(ctx, client.InitOptions{
		Mnemonic:      groupMnemonic,
		HostName:      "web-01",
		ServerTarget:  srv.tcpAddr,
		ExpectedPQKey: srv.id.PQKeyFingerprint,
		ConfigPath:    recCfg,
		DBPath:        recDB,
	})
	if err != nil {
		t.Fatalf("InitClient disaster recovery for web-01 failed: %v", err)
	}
	if initRes.Status != client.InitStatusRecovered {
		t.Fatalf("expected InitStatusRecovered, got %q", initRes.Status)
	}
	gotDB, err := os.ReadFile(recDB)
	if err != nil || !bytes.Equal(gotDB, fakeDB) {
		t.Fatalf("recovered backup.db mismatch: got %q err=%v", string(gotDB), err)
	}
	// Recovered client.yaml must store host_key + shared_key and NEVER the group mnemonic!
	recYAMLBytes, _ := os.ReadFile(recCfg)
	if strings.Contains(string(recYAMLBytes), groupMnemonic) {
		t.Fatal("security violation: group mnemonic leaked into recovered client.yaml")
	}
	// Verify the recovered config can download & decrypt web-01's private file!
	recRPC, _, recDataKey, closeRec := connectFromConfig(recCfg)
	defer closeRec()
	recFound, recMissing, err := recRPC.DownloadItems(ctx, []string{webSecretHash})
	if err != nil || len(recMissing) != 0 || len(recFound) != 1 {
		t.Fatalf("recovered web-01 download failed: found=%d missing=%v err=%v", len(recFound), recMissing, err)
	}
	plainOut, err := crypto.Decrypt(recDataKey, recFound[0].Data)
	if err != nil || !bytes.Equal(plainOut, webSecretPlain) {
		t.Fatalf("recovered web-01 decrypt mismatch: got %q err=%v", string(plainOut), err)
	}
}
