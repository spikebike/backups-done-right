package tests

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"p2p-backup/internal/client"
	"p2p-backup/internal/crypto"
	clientdb "p2p-backup/internal/db"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
	"p2p-backup/internal/server"
)

type testBoundedCodec struct {
	decoder *capnp.Decoder
	encoder *capnp.Encoder
	closer  func() error
}

func (c *testBoundedCodec) Encode(m *capnp.Message) error { return c.encoder.Encode(m) }
func (c *testBoundedCodec) Decode() (*capnp.Message, error) {
	msg, err := c.decoder.Decode()
	if err != nil {
		return nil, err
	}
	msg.TraverseLimit = p2p.MaxRPCMessageSize
	return msg, nil
}
func (c *testBoundedCodec) Close() error { return c.closer() }

func TestClientStreamDownloadAndOversizedCapnpRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Create deterministic P-384 + ML-DSA-87 identities for server, trusted client, and untrusted client.
	mSrv, _ := crypto.GenerateMnemonic()
	mCli, _ := crypto.GenerateMnemonic()
	mBad, _ := crypto.GenerateMnemonic()
	idSrv, _ := crypto.DeriveIdentity(mSrv, true)
	idCli, _ := crypto.DeriveIdentity(mCli, true)
	idBad, _ := crypto.DeriveIdentity(mBad, true)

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

	engine := server.NewEngine(server.EngineConfig{
		DB:               db,
		BlobStoreDir:     filepath.Join(tmpDir, "blobs"),
		SpoolDir:         filepath.Join(tmpDir, "spool"),
		QueueDir:         filepath.Join(tmpDir, "queue"),
		DataShards:       2,
		ParityShards:     1,
		ShardSize:        32 * 1024 * 1024,
		KeepLocalCopy:    true,
		P2PHost:          srvHost,
		StandaloneMode:   true,
		MasterKey:        idSrv.MasterKey,
		PQTLSCert:        idSrv.PQTLSCert,
		PQKeyFingerprint: idSrv.PQKeyFingerprint,
	})

	// Authorize idCli as a trusted client; leave idBad untrusted.
	_, err = db.ExecContext(ctx,
		"INSERT INTO clients (public_key, pq_public_key, status, max_storage_size) VALUES (?, ?, 'trusted', ?)",
		idCli.PubKeyHex, idCli.PQKeyFingerprint, int64(512*1024*1024))
	if err != nil {
		t.Fatalf("insert trusted client: %v", err)
	}

	// Register RPC (8 MiB cap) and Unified Stream handlers on srvHost.
	srvHost.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pubKeyHex, err := crypto.PubKeyHexForStream(srvHost, s)
		if err != nil {
			return
		}
		pqConn, _, err := p2p.WrapServerStream(ctx, s, idSrv.PQTLSCert, engine.GetPinnedPQKey(ctx, pubKeyHex))
		if err != nil {
			return
		}
		defer pqConn.Close()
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

	srvAddr := fmt.Sprintf("%s/p2p/%s", srvHost.Addrs()[0].String(), srvHost.ID().String())

	// 2. Connect trusted client and upload two blobs: one small + one 10 MiB (> 8 MiB Cap'n Proto cap!)
	cliRM, _ := p2p.NewClientResourceManager(4)
	cliHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Identity(idCli.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(cliRM),
	)
	if err != nil {
		t.Fatalf("cliHost: %v", err)
	}
	defer cliHost.Close()

	rpcClient, err := client.NewCapnpRPCClient(ctx, cliHost, srvAddr, idSrv.PubKeyHex, idSrv.PQKeyFingerprint, idCli.PQTLSCert, false, false)
	if err != nil {
		t.Fatalf("NewCapnpRPCClient: %v", err)
	}
	defer rpcClient.Close()

	smallBlob := []byte("hello streamed restore over /tbr/stream/2.0.0!")
	bigBlob := make([]byte, 10*1024*1024) // 10 MiB > 8 MiB Cap'n Proto MaxMessageSize!
	for i := range bigBlob {
		bigBlob[i] = byte((i*17 + 3) & 0xff)
	}
	smallHash := crypto.Hash(smallBlob)
	bigHash := crypto.Hash(bigBlob)
	smallHex := hex.EncodeToString(smallHash)
	bigHex := hex.EncodeToString(bigHash)
	missingHex := hex.EncodeToString(crypto.Hash([]byte("non-existent-blob")))

	makeItem := func(data, h []byte) rpc.StreamItem {
		it := rpc.StreamItem{
			Header: rpc.StreamItemHeader{
				OpCode: rpc.OpCodePush,
				Flags:  rpc.FlagTypeClientBlob,
				Size:   uint64(len(data)),
			},
			Data: bytes.NewReader(data),
		}
		copy(it.Header.Hash[:], h)
		return it
	}

	if err := rpcClient.UploadItemsStreamed(ctx, []rpc.StreamItem{
		makeItem(smallBlob, smallHash),
		makeItem(bigBlob, bigHash),
	}); err != nil {
		t.Fatalf("UploadItemsStreamed: %v", err)
	}

	// 3. Download both blobs + 1 missing hash over /tbr/stream/2.0.0!
	found, missing, err := rpcClient.DownloadItems(ctx, []string{smallHex, missingHex, bigHex})
	if err != nil {
		t.Fatalf("DownloadItems over /tbr/stream/2.0.0 failed: %v", err)
	}
	if len(missing) != 1 || missing[0] != missingHex {
		t.Fatalf("expected missing=[%s], got %v", missingHex, missing)
	}
	if len(found) != 2 {
		t.Fatalf("expected 2 found blobs, got %d", len(found))
	}
	byHash := map[string][]byte{}
	for _, f := range found {
		byHash[f.Meta.Hash] = f.Data
	}
	if !bytes.Equal(byHash[smallHex], smallBlob) {
		t.Fatalf("smallBlob content mismatch")
	}
	if !bytes.Equal(byHash[bigHex], bigBlob) {
		t.Fatalf("10 MiB bigBlob content mismatch")
	}

	// 4. Verify an untrusted client is rejected when attempting a client pull on /tbr/stream/2.0.0.
	badRM, _ := p2p.NewClientResourceManager(2)
	badHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Identity(idBad.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(badRM),
	)
	if err != nil {
		t.Fatalf("badHost: %v", err)
	}
	defer badHost.Close()

	badClient, err := client.NewCapnpRPCClient(ctx, badHost, srvAddr, idSrv.PubKeyHex, idSrv.PQKeyFingerprint, idBad.PQTLSCert, false, false)
	if err != nil {
		t.Fatalf("bad NewCapnpRPCClient: %v", err)
	}
	defer badClient.Close()

	if _, _, err := badClient.DownloadItems(ctx, []string{smallHex}); err == nil {
		t.Fatalf("expected untrusted client DownloadItems over /tbr/stream/2.0.0 to be rejected")
	}

	// 5. Verify Cap'n Proto decoder strictly rejects messages exceeding 8 MiB (p2p.MaxRPCMessageSize).
	oversizedMsg, seg, err := capnp.NewMessage(capnp.SingleSegment(nil))
	if err != nil {
		t.Fatalf("NewMessage: %v", err)
	}
	td, err := rpc.NewTransferData(seg)
	if err != nil {
		t.Fatalf("NewTransferData: %v", err)
	}
	if err := td.SetData(make([]byte, p2p.MaxRPCMessageSize+1024)); err != nil {
		t.Fatalf("SetData: %v", err)
	}
	_ = oversizedMsg.SetRoot(td.ToPtr())
	var wire bytes.Buffer
	if err := capnp.NewEncoder(&wire).Encode(oversizedMsg); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	boundedDec := capnp.NewDecoder(&wire)
	boundedDec.MaxMessageSize = p2p.MaxRPCMessageSize
	if _, err := boundedDec.Decode(); err == nil {
		t.Fatalf("expected Cap'n Proto decoder with MaxMessageSize=%d to reject %d-byte message", p2p.MaxRPCMessageSize, wire.Len())
	}
}

func TestPersistentUploadStreamReuseAndStaleRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	mSrv, _ := crypto.GenerateMnemonic()
	mCli, _ := crypto.GenerateMnemonic()
	idSrv, _ := crypto.DeriveIdentity(mSrv, true)
	idCli, _ := crypto.DeriveIdentity(mCli, true)

	tmpDir := t.TempDir()
	db, err := server.InitDB(filepath.Join(tmpDir, "srv.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	srvRM, _ := p2p.NewServerResourceManager(16)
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

	engine := server.NewEngine(server.EngineConfig{
		DB:               db,
		BlobStoreDir:     filepath.Join(tmpDir, "blobs"),
		SpoolDir:         filepath.Join(tmpDir, "spool"),
		QueueDir:         filepath.Join(tmpDir, "queue"),
		DataShards:       2,
		ParityShards:     1,
		ShardSize:        16 * 1024 * 1024,
		KeepLocalCopy:    true,
		P2PHost:          srvHost,
		StandaloneMode:   true,
		MasterKey:        idSrv.MasterKey,
		PQTLSCert:        idSrv.PQTLSCert,
		PQKeyFingerprint: idSrv.PQKeyFingerprint,
	})
	defer engine.Wait()

	_, err = db.ExecContext(ctx,
		"INSERT INTO clients (public_key, pq_public_key, status, max_storage_size) VALUES (?, ?, 'trusted', ?)",
		idCli.PubKeyHex, idCli.PQKeyFingerprint, int64(512*1024*1024))
	if err != nil {
		t.Fatalf("insert trusted client: %v", err)
	}

	srvHost.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pubKeyHex, err := crypto.PubKeyHexForStream(srvHost, s)
		if err != nil {
			return
		}
		pqConn, _, err := p2p.WrapServerStream(ctx, s, idSrv.PQTLSCert, engine.GetPinnedPQKey(ctx, pubKeyHex))
		if err != nil {
			return
		}
		defer pqConn.Close()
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

	srvAddr := fmt.Sprintf("%s/p2p/%s", srvHost.Addrs()[0].String(), srvHost.ID().String())

	cliRM, _ := p2p.NewClientResourceManager(8)
	cliHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Identity(idCli.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		p2p.DialRankerOption(p2p.TransportTCP),
		libp2p.ResourceManager(cliRM),
	)
	if err != nil {
		t.Fatalf("cliHost: %v", err)
	}
	defer cliHost.Close()

	rpcClient, err := client.NewCapnpRPCClient(ctx, cliHost, srvAddr, idSrv.PubKeyHex, idSrv.PQKeyFingerprint, idCli.PQTLSCert, false, false)
	if err != nil {
		t.Fatalf("NewCapnpRPCClient: %v", err)
	}
	defer rpcClient.Close()

	makeBlob := func(label string, size int) ([]byte, string, rpc.StreamItem) {
		data := bytes.Repeat([]byte(label), size/len(label)+1)[:size]
		h := crypto.Hash(data)
		it := rpc.StreamItem{
			Header: rpc.StreamItemHeader{
				OpCode: rpc.OpCodePush,
				Flags:  rpc.FlagTypeClientBlob,
				Size:   uint64(len(data)),
			},
			Data: bytes.NewReader(data),
		}
		copy(it.Header.Hash[:], h)
		return data, hex.EncodeToString(h), it
	}

	// 1. Upload 12 sequential batches — MUST reuse 1 single PQ-TLS handshake!
	expected := make(map[string][]byte)
	for i := 0; i < 12; i++ {
		data, hHex, item := makeBlob(fmt.Sprintf("seq-batch-%02d-", i), 64*1024)
		expected[hHex] = data
		if err := rpcClient.UploadItemsStreamed(ctx, []rpc.StreamItem{item}); err != nil {
			t.Fatalf("sequential batch %d failed: %v", i, err)
		}
	}
	if hs := rpcClient.UploadHandshakes(); hs != 1 {
		t.Fatalf("expected 1 PQ-TLS handshake across 12 sequential batches, got %d", hs)
	}

	// 2. Upload 16 batches concurrently across 4 workers — MUST pool <= 4 PQ-TLS handshakes!
	var wg sync.WaitGroup
	var mu sync.Mutex
	errCh := make(chan error, 16)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 4; j++ {
				data, hHex, item := makeBlob(fmt.Sprintf("conc-w%d-b%d-", worker, j), 32*1024)
				if err := rpcClient.UploadItemsStreamed(ctx, []rpc.StreamItem{item}); err != nil {
					errCh <- fmt.Errorf("worker %d batch %d: %w", worker, j, err)
					return
				}
				mu.Lock()
				expected[hHex] = data
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent upload failed: %v", e)
	}
	afterConcHS := rpcClient.UploadHandshakes()
	if afterConcHS > 4 {
		t.Fatalf("expected <= 4 PQ-TLS handshakes across 4 concurrent workers (28 total batches), got %d", afterConcHS)
	}

	// 3. Stale stream recovery: shorten server idle timeout on a fresh client, let the
	// pooled stream expire on the server, and verify transparent rewind + retry succeeds.
	engine.StreamIdleTimeout = 60 * time.Millisecond
	staleClient, err := client.NewCapnpRPCClient(ctx, cliHost, srvAddr, idSrv.PubKeyHex, idSrv.PQKeyFingerprint, idCli.PQTLSCert, false, false)
	if err != nil {
		t.Fatalf("staleClient: %v", err)
	}
	defer staleClient.Close()

	_, h1, item1 := makeBlob("stale-before-", 16*1024)
	if err := staleClient.UploadItemsStreamed(ctx, []rpc.StreamItem{item1}); err != nil {
		t.Fatalf("first upload on staleClient: %v", err)
	}
	if hs := staleClient.UploadHandshakes(); hs != 1 {
		t.Fatalf("expected 1 handshake before idle expiry, got %d", hs)
	}

	// Wait longer than engine.StreamIdleTimeout so the server closes the idle stream.
	time.Sleep(180 * time.Millisecond)

	data2, h2, item2 := makeBlob("stale-after-recovery-", 16*1024)
	if err := staleClient.UploadItemsStreamed(ctx, []rpc.StreamItem{item2}); err != nil {
		t.Fatalf("expected transparent retry after idle server close, got error: %v", err)
	}
	if hs := staleClient.UploadHandshakes(); hs != 2 {
		t.Fatalf("expected 2nd handshake after stale stream recovery, got %d", hs)
	}

	// Verify blobs uploaded before and after recovery download byte-for-byte.
	hashes := []string{h1, h2}
	for k := range expected {
		hashes = append(hashes, k)
	}
	found, missing, err := rpcClient.DownloadItems(ctx, hashes)
	if err != nil {
		t.Fatalf("DownloadItems: %v", err)
	}
	if len(missing) != 0 {
		t.Fatalf("unexpected missing blobs: %v", missing)
	}
	foundMap := make(map[string][]byte, len(found))
	for _, f := range found {
		foundMap[f.Meta.Hash] = f.Data
	}
	if !bytes.Equal(foundMap[h2], data2) {
		t.Fatalf("recovered blob content mismatch")
	}
	for k, want := range expected {
		if !bytes.Equal(foundMap[k], want) {
			t.Fatalf("blob %s content mismatch", k[:16])
		}
	}
}

func TestPersistentDownloadStreamReuseStaleRecoveryAndConcurrentRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	mSrv, _ := crypto.GenerateMnemonic()
	mCli, _ := crypto.GenerateMnemonic()
	idSrv, _ := crypto.DeriveIdentity(mSrv, true)
	idCli, _ := crypto.DeriveIdentity(mCli, true)

	tmpDir := t.TempDir()
	srvDB, err := server.InitDB(filepath.Join(tmpDir, "srv.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer srvDB.Close()

	srvRM, _ := p2p.NewServerResourceManager(16)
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

	engine := server.NewEngine(server.EngineConfig{
		DB:               srvDB,
		BlobStoreDir:     filepath.Join(tmpDir, "blobs"),
		SpoolDir:         filepath.Join(tmpDir, "spool"),
		QueueDir:         filepath.Join(tmpDir, "queue"),
		DataShards:       2,
		ParityShards:     1,
		ShardSize:        16 * 1024 * 1024,
		KeepLocalCopy:    true,
		P2PHost:          srvHost,
		StandaloneMode:   true,
		MasterKey:        idSrv.MasterKey,
		PQTLSCert:        idSrv.PQTLSCert,
		PQKeyFingerprint: idSrv.PQKeyFingerprint,
	})
	defer engine.Wait()

	_, err = srvDB.ExecContext(ctx,
		"INSERT INTO clients (public_key, pq_public_key, status, max_storage_size) VALUES (?, ?, 'trusted', ?)",
		idCli.PubKeyHex, idCli.PQKeyFingerprint, int64(512*1024*1024))
	if err != nil {
		t.Fatalf("insert trusted client: %v", err)
	}

	srvHost.SetStreamHandler(p2p.ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pubKeyHex, err := crypto.PubKeyHexForStream(srvHost, s)
		if err != nil {
			return
		}
		pqConn, _, err := p2p.WrapServerStream(ctx, s, idSrv.PQTLSCert, engine.GetPinnedPQKey(ctx, pubKeyHex))
		if err != nil {
			return
		}
		defer pqConn.Close()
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

	srvAddr := fmt.Sprintf("%s/p2p/%s", srvHost.Addrs()[0].String(), srvHost.ID().String())

	cliRM, _ := p2p.NewClientResourceManager(16)
	cliHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Identity(idCli.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		p2p.DialRankerOption(p2p.TransportTCP),
		libp2p.ResourceManager(cliRM),
	)
	if err != nil {
		t.Fatalf("cliHost: %v", err)
	}
	defer cliHost.Close()

	// 1. Run a real multi-file backup using a dedicated upload client.
	uploadClient, err := client.NewCapnpRPCClient(ctx, cliHost, srvAddr, idSrv.PubKeyHex, idSrv.PQKeyFingerprint, idCli.PQTLSCert, false, false)
	if err != nil {
		t.Fatalf("uploadClient: %v", err)
	}
	defer uploadClient.Close()

	srcDir := filepath.Join(tmpDir, "src")
	if err := os.MkdirAll(srcDir, 0755); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}
	for i := 0; i < 8; i++ {
		// Each file spans multiple 64 KiB chunks.
		payload := bytes.Repeat([]byte(fmt.Sprintf("restore-stream-file-%02d-", i)), 10*1024)
		if err := os.WriteFile(filepath.Join(srcDir, fmt.Sprintf("f_%02d.bin", i)), payload, 0644); err != nil {
			t.Fatalf("write file %d: %v", i, err)
		}
	}

	cliDB, err := clientdb.InitClientDB(filepath.Join(tmpDir, "backup.db"))
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer cliDB.Close()

	dbJobChan := make(chan clientdb.DBJob, 512)
	dbDone := clientdb.StartDBWriter(cliDB, dbJobChan)
	resCh := make(chan clientdb.DBResult, 1)
	dbJobChan <- clientdb.DBJob{
		Query:      "INSERT INTO backups (id, start_time, status) VALUES (1, CURRENT_TIMESTAMP, 'running')",
		ResultChan: resCh,
	}
	if r := <-resCh; r.Err != nil {
		t.Fatalf("insert backup: %v", r.Err)
	}

	jobChan := make(chan client.FileJob, 32)
	uploadChan := make(chan client.UploadJob, 128)
	archiveChan := make(chan client.FileArchive, 32)
	stats := client.NewBackupStats()

	crawler := client.NewCrawler(cliDB, dbJobChan, []string{srcDir}, jobChan, 2, false)
	uploader := client.NewUploader(dbJobChan, uploadChan, uploadClient, 2, 10, false, false, 1, stats)
	stateManager := client.NewStateManager(cliDB, dbJobChan, archiveChan, false)
	cryptoPool := client.NewCryptoPool(idCli.MasterKey, 2, uploadChan, archiveChan, false, true, stats, 10, 2)
	cryptoPool.SetBlockSize(64 * 1024)

	go stateManager.Start()
	uploader.Start()
	cryptoPool.Start(jobChan)
	crawler.Start(1)
	cryptoPool.Wait()
	close(uploadChan)
	close(archiveChan)
	uploader.Wait()
	stateManager.Wait()
	close(dbJobChan)
	<-dbDone

	// Collect uploaded blob hashes for direct DownloadItemsStreamed reuse checks.
	allHashes, err := uploadClient.ListAllItems(ctx)
	if err != nil || len(allHashes) < 12 {
		t.Fatalf("expected >= 12 uploaded blobs, got %d (err=%v)", len(allHashes), err)
	}

	// 2. Fresh download client: 12 sequential DownloadItemsStreamed batches MUST reuse 1 PQ-TLS handshake!
	dlClient, err := client.NewCapnpRPCClient(ctx, cliHost, srvAddr, idSrv.PubKeyHex, idSrv.PQKeyFingerprint, idCli.PQTLSCert, false, false)
	if err != nil {
		t.Fatalf("dlClient: %v", err)
	}
	defer dlClient.Close()

	for i := 0; i < 12; i++ {
		h := allHashes[i]
		gotCount := 0
		missing, err := dlClient.DownloadItemsStreamed(ctx, []string{h}, func(hash string, data []byte) error {
			if hash != h || len(data) == 0 {
				return fmt.Errorf("unexpected blob %s len=%d", hash, len(data))
			}
			gotCount++
			return nil
		})
		if err != nil || len(missing) != 0 || gotCount != 1 {
			t.Fatalf("sequential download %d failed: err=%v missing=%v got=%d", i, err, missing, gotCount)
		}
	}
	if hs := dlClient.StreamHandshakes(); hs != 1 {
		t.Fatalf("expected 1 PQ-TLS handshake across 12 sequential downloads, got %d", hs)
	}

	// 3. Full concurrent Restorer (4 workers) over dlClient MUST reuse pooled streams (<= 4 handshakes)
	// and restore all 8 multi-chunk files byte-for-byte!
	restoreDir := filepath.Join(tmpDir, "restored")
	restorer := client.NewRestorer(cliDB, dlClient, idCli.MasterKey, restoreDir, false)
	restorer.SetWorkers(4)
	if err := restorer.Restore(ctx, srcDir, 0); err != nil {
		t.Fatalf("concurrent Restore failed: %v", err)
	}
	if hs := dlClient.StreamHandshakes(); hs > 4 {
		t.Fatalf("expected <= 4 PQ-TLS handshakes for 4-worker concurrent restore, got %d", hs)
	}
	rep, err := client.VerifyBackupAgainstDir(ctx, cliDB, client.VerifyOptions{
		BackupRoot: srcDir,
		LocalDir:   restoreDir,
	})
	if err != nil {
		t.Fatalf("VerifyBackupAgainstDir: %v", err)
	}
	if rep.IdenticalCount != 8 || rep.ChangedCount != 0 || rep.MissingCount != 0 {
		t.Fatalf("expected 8 identical restored files, got %+v", rep)
	}

	// 4. Stale download stream recovery: expire pooled stream via StreamIdleTimeout
	// and verify DownloadItemsStreamed transparently reconnects on a fresh stream.
	engine.StreamIdleTimeout = 60 * time.Millisecond
	staleDLClient, err := client.NewCapnpRPCClient(ctx, cliHost, srvAddr, idSrv.PubKeyHex, idSrv.PQKeyFingerprint, idCli.PQTLSCert, false, false)
	if err != nil {
		t.Fatalf("staleDLClient: %v", err)
	}
	defer staleDLClient.Close()

	if missing, err := staleDLClient.DownloadItemsStreamed(ctx, []string{allHashes[0]}, func(string, []byte) error { return nil }); err != nil || len(missing) != 0 {
		t.Fatalf("initial download on staleDLClient failed: err=%v missing=%v", err, missing)
	}
	if hs := staleDLClient.StreamHandshakes(); hs != 1 {
		t.Fatalf("expected 1 handshake before idle expiry, got %d", hs)
	}

	time.Sleep(180 * time.Millisecond)

	gotAfterRecovery := false
	if missing, err := staleDLClient.DownloadItemsStreamed(ctx, []string{allHashes[1]}, func(hash string, data []byte) error {
		if hash == allHashes[1] && len(data) > 0 {
			gotAfterRecovery = true
		}
		return nil
	}); err != nil || len(missing) != 0 || !gotAfterRecovery {
		t.Fatalf("expected transparent retry after idle server close: err=%v missing=%v got=%v", err, missing, gotAfterRecovery)
	}
	if hs := staleDLClient.StreamHandshakes(); hs != 2 {
		t.Fatalf("expected 2nd handshake after stale download stream recovery, got %d", hs)
	}
}
