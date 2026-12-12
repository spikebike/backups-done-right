package tests

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"p2p-backup/internal/client"
	"p2p-backup/internal/crypto"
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

	smallBlob := []byte("hello streamed restore over /bdr/stream/2.0.0!")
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

	// 3. Download both blobs + 1 missing hash over /bdr/stream/2.0.0!
	found, missing, err := rpcClient.DownloadItems(ctx, []string{smallHex, missingHex, bigHex})
	if err != nil {
		t.Fatalf("DownloadItems over /bdr/stream/2.0.0 failed: %v", err)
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

	// 4. Verify an untrusted client is rejected when attempting a client pull on /bdr/stream/2.0.0.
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
		t.Fatalf("expected untrusted client DownloadItems over /bdr/stream/2.0.0 to be rejected")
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
