package tests

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"p2p-backup/internal/client"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/rpc"
	"p2p-backup/internal/server"
)

func TestRansomwareMetadataProtectionAndVersionedRecover(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	srvDB, err := server.InitDB(filepath.Join(tmp, "server.db"))
	if err != nil {
		t.Fatalf("server.InitDB: %v", err)
	}
	defer srvDB.Close()

	eng := server.NewEngine(server.EngineConfig{
		DB:             srvDB,
		BlobStoreDir:   filepath.Join(tmp, "blobs"),
		SpoolDir:       filepath.Join(tmp, "spool"),
		QueueDir:       filepath.Join(tmp, "queue"),
		DataShards:     2,
		ParityShards:   1,
		ShardSize:      4 * 1024 * 1024,
		StandaloneMode: true,
	})
	defer eng.Wait()

	if eng.KeepMetadataMinutes != 60*24*30 {
		t.Fatalf("expected default KeepMetadataMinutes = 43200 (30 days), got %d", eng.KeepMetadataMinutes)
	}

	masterKey := crypto.Hash([]byte("ransomware-recovery-test-master-key"))
	rpcClient := client.NewMockRPCClient(eng)

	uploadSpecialBundle := func(dbPayload []byte, modTime time.Time) string {
		var buf bytes.Buffer
		zenc, _ := zstd.NewWriter(&buf)
		tw := tar.NewWriter(zenc)
		_ = tw.WriteHeader(&tar.Header{
			Name:    "backup.db",
			Mode:    0600,
			Size:    int64(len(dbPayload)),
			ModTime: modTime,
		})
		_, _ = tw.Write(dbPayload)
		tw.Close()
		zenc.Close()

		ct, err := crypto.Encrypt(masterKey, buf.Bytes())
		if err != nil {
			t.Fatalf("encrypt bundle: %v", err)
		}
		mac := crypto.SignRecoveryShard(masterKey, ct)
		auth := append(mac, ct...)
		h := hex.EncodeToString(crypto.Hash(auth))

		plan, err := rpcClient.OfferItems(ctx, []rpc.Metadata{{Hash: h, Size: int64(len(auth)), IsSpecial: true}})
		if err != nil {
			t.Fatalf("OfferItems special: %v", err)
		}
		if len(plan.NeededIndices) > 0 {
			hb, _ := hex.DecodeString(h)
			si := rpc.StreamItem{
				Header: rpc.StreamItemHeader{OpCode: rpc.OpCodePush, Flags: rpc.FlagTypeClientBlob, Size: uint64(len(auth))},
				Data:   bytes.NewReader(auth),
			}
			copy(si.Header.Hash[:], hb)
			if err := rpcClient.UploadItemsStreamed(ctx, []rpc.StreamItem{si}); err != nil {
				t.Fatalf("UploadItemsStreamed special: %v", err)
			}
		}
		return h
	}

	// 1. Clean pre-ransomware backup.db bundle uploaded earlier.
	cleanDB := bytes.Repeat([]byte("CLEAN-PRE-RANSOMWARE-SQLITE-DATA-"), 200)
	tClean := time.Date(2026, 12, 11, 3, 0, 0, 0, time.UTC)
	cleanHash := uploadSpecialBundle(cleanDB, tClean)

	// 2. Ransomware compromises the desktop, uploads a wiped/empty backup.db as the newest bundle,
	//    AND attempts to DeleteItems on BOTH special recovery bundles!
	wipedDB := []byte("WIPED-EMPTY-DB")
	tWiped := time.Date(2026, 12, 12, 17, 45, 0, 0, time.UTC)
	wipedHash := uploadSpecialBundle(wipedDB, tWiped)

	if err := rpcClient.DeleteItems(ctx, []string{cleanHash, wipedHash}); err != nil {
		t.Fatalf("DeleteItems call failed unexpectedly: %v", err)
	}

	// 3. ListClientRecoveryBundles must still see BOTH versions (newest first),
	//    making the wiped DB immediately obvious by its tiny DBSize!
	bundles, err := client.ListClientRecoveryBundles(ctx, rpcClient, masterKey, false)
	if err != nil {
		t.Fatalf("ListClientRecoveryBundles: %v", err)
	}
	if len(bundles) != 2 {
		t.Fatalf("expected 2 intact recovery bundles (special=1 must resist DeleteItems), got %d", len(bundles))
	}
	if bundles[0].Version != 1 || bundles[0].Hash != wipedHash || bundles[0].DBSize != int64(len(wipedDB)) {
		t.Fatalf("unexpected version 1 bundle: %+v", bundles[0])
	}
	if bundles[1].Version != 2 || bundles[1].Hash != cleanHash || bundles[1].DBSize != int64(len(cleanDB)) {
		t.Fatalf("unexpected version 2 bundle: %+v", bundles[1])
	}

	// 4. Admin recovers version 2 (the clean pre-ransomware backup.db) by --version!
	destV2 := filepath.Join(tmp, "rec_v2")
	dbPath, _, ok, err := client.RecoverClientBundleVersion(ctx, rpcClient, masterKey, destV2, 2, "", false)
	if err != nil || !ok {
		t.Fatalf("RecoverClientBundleVersion(v=2) failed: ok=%v err=%v", ok, err)
	}
	gotV2, err := os.ReadFile(dbPath)
	if err != nil || !bytes.Equal(gotV2, cleanDB) {
		t.Fatalf("recovered version 2 DB mismatch")
	}

	// 5. Admin can also recover by --hash prefix!
	destHash := filepath.Join(tmp, "rec_hash")
	dbPathH, _, ok, err := client.RecoverClientBundleVersion(ctx, rpcClient, masterKey, destHash, 1, cleanHash[:12], false)
	if err != nil || !ok {
		t.Fatalf("RecoverClientBundleVersion(hash) failed: ok=%v err=%v", ok, err)
	}
	gotH, err := os.ReadFile(dbPathH)
	if err != nil || !bytes.Equal(gotH, cleanDB) {
		t.Fatalf("recovered hash-selected DB mismatch")
	}
}
