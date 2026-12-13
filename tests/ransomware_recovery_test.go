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

func TestAppendOnlyModeAndAdminUndelete(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	srvDB, err := server.InitDB(filepath.Join(tmp, "server.db"))
	if err != nil {
		t.Fatalf("server.InitDB: %v", err)
	}
	defer srvDB.Close()

	adminPK := "0000000000000000000000000000000000000000000000000000000000000001"
	desktopAPK := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	desktopBPK := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	eng := server.NewEngine(server.EngineConfig{
		DB:                  srvDB,
		BlobStoreDir:        filepath.Join(tmp, "blobs"),
		SpoolDir:            filepath.Join(tmp, "spool"),
		QueueDir:            filepath.Join(tmp, "queue"),
		DataShards:          2,
		ParityShards:        1,
		ShardSize:           4 * 1024 * 1024,
		StandaloneMode:      true,
		AdminPublicKey:      adminPK,
		DisableClientDelete: true, // Append-only mode enabled initially
	})
	defer eng.Wait()

	for _, pk := range []string{adminPK, desktopAPK, desktopBPK} {
		if _, err := srvDB.Exec(`INSERT INTO clients (public_key, status, max_storage_size) VALUES (?, 'trusted', 0)`, pk); err != nil {
			t.Fatalf("seed client: %v", err)
		}
	}
	var desktopAID uint64
	if err := srvDB.QueryRow(`SELECT id FROM clients WHERE public_key = ?`, desktopAPK).Scan(&desktopAID); err != nil {
		t.Fatalf("get desktopA id: %v", err)
	}

	makeItem := func(payload string) rpc.ItemData {
		b := []byte(payload)
		return rpc.ItemData{
			Meta: rpc.Metadata{Hash: hex.EncodeToString(crypto.Hash(b)), Size: int64(len(b))},
			Data: b,
		}
	}
	onlyA := makeItem("desktop-A-unique-document")
	oldDeletedA := makeItem("desktop-A-deleted-10-days-ago")
	sharedAB := makeItem("shared-group-library-chunk")

	for _, it := range []rpc.ItemData{onlyA, oldDeletedA, sharedAB} {
		if _, err := eng.OfferItems(ctx, desktopAPK, []rpc.Metadata{it.Meta}); err != nil {
			t.Fatalf("OfferItems A: %v", err)
		}
		if err := eng.IngestItems(ctx, desktopAPK, []rpc.ItemData{it}, false); err != nil {
			t.Fatalf("IngestItems A: %v", err)
		}
	}
	// Desktop B deduplicates sharedAB.
	if _, err := eng.OfferItems(ctx, desktopBPK, []rpc.Metadata{sharedAB.Meta}); err != nil {
		t.Fatalf("OfferItems B shared: %v", err)
	}

	// 1. Append-only mode: non-admin Desktop A cannot delete blobs at all!
	if err := eng.DeleteItems(ctx, desktopAPK, []string{onlyA.Meta.Hash, sharedAB.Meta.Hash}); err == nil {
		t.Fatal("expected append-only mode (DisableClientDelete=true) to reject DeleteItems from non-admin client")
	}

	// 2. Disable append-only mode to test ransomware prune + admin undelete rollback.
	eng.DisableClientDelete = false
	if err := eng.DeleteItems(ctx, desktopAPK, []string{onlyA.Meta.Hash, oldDeletedA.Meta.Hash, sharedAB.Meta.Hash}); err != nil {
		t.Fatalf("DeleteItems A: %v", err)
	}
	// Backdate oldDeletedA's soft-delete by 10 days to test --since filtering.
	if _, err := srvDB.Exec(`UPDATE blob_owners SET deleted_at = datetime('now', '-10 days') WHERE blob_hash = ? AND client_public_key = ?`, oldDeletedA.Meta.Hash, desktopAPK); err != nil {
		t.Fatalf("backdate oldDeletedA: %v", err)
	}

	// Verify Desktop B still cannot read Desktop A's soft-deleted private blob!
	foundB, missingB, err := eng.GetItemsForClient(ctx, desktopBPK, []string{onlyA.Meta.Hash, sharedAB.Meta.Hash})
	if err != nil {
		t.Fatalf("GetItemsForClient B: %v", err)
	}
	if len(foundB) != 1 || foundB[0].Meta.Hash != sharedAB.Meta.Hash || len(missingB) != 1 || missingB[0] != onlyA.Meta.Hash {
		t.Fatalf("Desktop B must not read Desktop A's soft-deleted blob: found=%d missing=%v", len(foundB), missingB)
	}

	// Non-admin cannot call UndeleteClientBlobs.
	if _, err := eng.UndeleteClientBlobs(ctx, desktopAPK, desktopAID, 0); err == nil {
		t.Fatal("expected non-admin UndeleteClientBlobs to be rejected")
	}

	// Admin blocks compromised Desktop A, then runs undelete with --since 2d (172800s):
	// should restore onlyA + sharedAB (2 blobs) while leaving oldDeletedA (10 days old) deleted,
	// and keeping Desktop A's status = 'blocked'.
	if err := eng.UpdateClient(ctx, adminPK, desktopAID, "blocked", 0); err != nil {
		t.Fatalf("block desktopA: %v", err)
	}
	restoredRecent, err := eng.UndeleteClientBlobs(ctx, adminPK, desktopAID, 2*24*3600)
	if err != nil {
		t.Fatalf("UndeleteClientBlobs(2d): %v", err)
	}
	if restoredRecent != 2 {
		t.Fatalf("expected 2 recently deleted blobs restored (onlyA + sharedAB), got %d", restoredRecent)
	}

	var statusA string
	_ = srvDB.QueryRow(`SELECT status FROM clients WHERE id = ?`, desktopAID).Scan(&statusA)
	if statusA != "blocked" {
		t.Fatalf("expected desktopA to remain 'blocked' after undelete, got %q", statusA)
	}

	var rcOnlyA, rcShared int
	_ = srvDB.QueryRow(`SELECT ref_count FROM blobs WHERE hash = ?`, onlyA.Meta.Hash).Scan(&rcOnlyA)
	_ = srvDB.QueryRow(`SELECT ref_count FROM blobs WHERE hash = ?`, sharedAB.Meta.Hash).Scan(&rcShared)
	if rcOnlyA != 1 || rcShared != 2 {
		t.Fatalf("expected ref_counts onlyA=1, sharedAB=2 after undelete; got %d, %d", rcOnlyA, rcShared)
	}

	// Restoring all retained blobs (sinceSeconds=0) restores the 10-day-old blob too.
	restoredRemaining, err := eng.UndeleteClientBlobs(ctx, adminPK, desktopAID, 0)
	if err != nil {
		t.Fatalf("UndeleteClientBlobs(all): %v", err)
	}
	if restoredRemaining != 1 {
		t.Fatalf("expected 1 remaining old blob restored, got %d", restoredRemaining)
	}

	// Desktop A can read all 3 blobs again cleanly.
	foundA, missingA, err := eng.GetItemsForClient(ctx, desktopAPK, []string{onlyA.Meta.Hash, oldDeletedA.Meta.Hash, sharedAB.Meta.Hash})
	if err != nil || len(missingA) != 0 || len(foundA) != 3 {
		t.Fatalf("expected Desktop A to read all 3 restored blobs, got found=%d missing=%v err=%v", len(foundA), missingA, err)
	}
}
