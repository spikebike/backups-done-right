package server

import (
	"context"
	"database/sql"
	"encoding/hex"
	"path/filepath"
	"sort"
	"testing"

	"p2p-backup/internal/crypto"
	"p2p-backup/internal/rpc"
)

func TestMultiClientListAllItemsAndRefcountedDelete(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	db, err := InitDB(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{
		DB:             db,
		BlobStoreDir:   filepath.Join(dir, "blobs"),
		SpoolDir:       filepath.Join(dir, "spool"),
		QueueDir:       filepath.Join(dir, "queue"),
		DataShards:     2,
		ParityShards:   1,
		ShardSize:      1024 * 1024,
		StandaloneMode: true,
	})
	defer eng.Wait()

	clientA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	clientB := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	for _, pk := range []string{clientA, clientB} {
		if _, err := db.Exec(`INSERT INTO clients (public_key, status, max_storage_size) VALUES (?, 'trusted', 0)`, pk); err != nil {
			t.Fatalf("seed client %s: %v", pk[:8], err)
		}
	}

	makeItem := func(payload string, special bool) rpc.ItemData {
		data := []byte(payload)
		h := hex.EncodeToString(crypto.Hash(data))
		return rpc.ItemData{
			Meta: rpc.Metadata{Hash: h, Size: int64(len(data)), IsSpecial: special},
			Data: data,
		}
	}

	blobOnlyA := makeItem("private-blob-A", false)
	blobOnlyB := makeItem("private-blob-B", false)
	blobShared := makeItem("shared-dedup-blob", false)
	specialA := makeItem("metadata-bundle-A", true)

	// Client A uploads blobOnlyA, blobShared, and specialA.
	for _, it := range []rpc.ItemData{blobOnlyA, blobShared, specialA} {
		if _, err := eng.OfferItems(ctx, clientA, []rpc.Metadata{it.Meta}); err != nil {
			t.Fatalf("OfferItems A: %v", err)
		}
		if err := eng.IngestItems(ctx, clientA, []rpc.ItemData{it}, false); err != nil {
			t.Fatalf("IngestItems A: %v", err)
		}
	}

	// Client B uploads blobOnlyB and offers blobShared (deduplicated!).
	if _, err := eng.OfferItems(ctx, clientB, []rpc.Metadata{blobOnlyB.Meta}); err != nil {
		t.Fatalf("OfferItems B private: %v", err)
	}
	if err := eng.IngestItems(ctx, clientB, []rpc.ItemData{blobOnlyB}, false); err != nil {
		t.Fatalf("IngestItems B private: %v", err)
	}
	planB, err := eng.OfferItems(ctx, clientB, []rpc.Metadata{blobShared.Meta})
	if err != nil {
		t.Fatalf("OfferItems B shared: %v", err)
	}
	if len(planB.NeededIndices) != 0 {
		t.Fatalf("expected blobShared to deduplicate for client B, got NeededIndices=%v", planB.NeededIndices)
	}

	// Re-offering by the same client (e.g. after `client reset`) must NOT inflate ref_count.
	if _, err := eng.OfferItems(ctx, clientA, []rpc.Metadata{blobOnlyA.Meta, blobShared.Meta}); err != nil {
		t.Fatalf("re-offer A: %v", err)
	}

	getBlobState := func(hash string) (refCount int, deleted bool) {
		var delAt sql.NullString
		if err := db.QueryRow(`SELECT ref_count, deleted_at FROM blobs WHERE hash = ?`, hash).Scan(&refCount, &delAt); err != nil {
			t.Fatalf("query blob %s: %v", hash, err)
		}
		return refCount, delAt.Valid
	}

	if rc, del := getBlobState(blobOnlyA.Meta.Hash); rc != 1 || del {
		t.Fatalf("expected blobOnlyA ref_count=1 deleted=false, got rc=%d del=%v", rc, del)
	}
	if rc, del := getBlobState(blobShared.Meta.Hash); rc != 2 || del {
		t.Fatalf("expected blobShared ref_count=2 deleted=false, got rc=%d del=%v", rc, del)
	}

	// 1. ListAllItems must isolate clients AND exclude special recovery blobs.
	listA, err := eng.ListAllItems(ctx, clientA)
	if err != nil {
		t.Fatalf("ListAllItems A: %v", err)
	}
	sort.Strings(listA)
	wantA := []string{blobOnlyA.Meta.Hash, blobShared.Meta.Hash}
	sort.Strings(wantA)
	if len(listA) != len(wantA) || listA[0] != wantA[0] || listA[1] != wantA[1] {
		t.Fatalf("ListAllItems(A) = %v, want %v (must exclude client B and special blobs)", listA, wantA)
	}

	listB, err := eng.ListAllItems(ctx, clientB)
	if err != nil {
		t.Fatalf("ListAllItems B: %v", err)
	}
	sort.Strings(listB)
	wantB := []string{blobOnlyB.Meta.Hash, blobShared.Meta.Hash}
	sort.Strings(wantB)
	if len(listB) != len(wantB) || listB[0] != wantB[0] || listB[1] != wantB[1] {
		t.Fatalf("ListAllItems(B) = %v, want %v", listB, wantB)
	}

	// 2. Client A attempting to delete Client B's private blob must be a no-op.
	if err := eng.DeleteItems(ctx, clientA, []string{blobOnlyB.Meta.Hash}); err != nil {
		t.Fatalf("DeleteItems A on B's blob: %v", err)
	}
	if rc, del := getBlobState(blobOnlyB.Meta.Hash); rc != 1 || del {
		t.Fatalf("client A must not be able to delete client B's blob: rc=%d del=%v", rc, del)
	}

	// 3. Client A deleting blobShared decrements ref_count from 2 -> 1 without marking deleted.
	if err := eng.DeleteItems(ctx, clientA, []string{blobShared.Meta.Hash}); err != nil {
		t.Fatalf("DeleteItems A on shared: %v", err)
	}
	if rc, del := getBlobState(blobShared.Meta.Hash); rc != 1 || del {
		t.Fatalf("expected blobShared to remain live for client B (rc=1, del=false), got rc=%d del=%v", rc, del)
	}
	// Client A no longer sees blobShared; Client B still does.
	listA, _ = eng.ListAllItems(ctx, clientA)
	if len(listA) != 1 || listA[0] != blobOnlyA.Meta.Hash {
		t.Fatalf("expected ListAllItems(A) to only contain blobOnlyA, got %v", listA)
	}
	listB, _ = eng.ListAllItems(ctx, clientB)
	if len(listB) != 2 {
		t.Fatalf("expected ListAllItems(B) to still contain 2 blobs, got %v", listB)
	}

	// 4. Client B deleting blobShared drops ref_count to 0 and sets deleted_at (ready for GC).
	if err := eng.DeleteItems(ctx, clientB, []string{blobShared.Meta.Hash}); err != nil {
		t.Fatalf("DeleteItems B on shared: %v", err)
	}
	if rc, del := getBlobState(blobShared.Meta.Hash); rc != 0 || !del {
		t.Fatalf("expected blobShared to be marked deleted (rc=0, del=true), got rc=%d del=%v", rc, del)
	}

	// 5. Re-offering a soft-deleted blob resurrects it cleanly.
	if _, err := eng.OfferItems(ctx, clientA, []rpc.Metadata{blobShared.Meta}); err != nil {
		t.Fatalf("resurrect offer A: %v", err)
	}
	if rc, del := getBlobState(blobShared.Meta.Hash); rc != 1 || del {
		t.Fatalf("expected resurrected blobShared to have rc=1, del=false, got rc=%d del=%v", rc, del)
	}

	// 6. GetItemsForClient prevents client B from reading client A's private or special blobs,
	//    while allowing client A to read its own and both to read shared blobs.
	foundB, missingB, err := eng.GetItemsForClient(ctx, clientB, []string{blobOnlyA.Meta.Hash, specialA.Meta.Hash, blobOnlyB.Meta.Hash})
	if err != nil {
		t.Fatalf("GetItemsForClient B: %v", err)
	}
	if len(foundB) != 1 || foundB[0].Meta.Hash != blobOnlyB.Meta.Hash || len(missingB) != 2 {
		t.Fatalf("expected client B to only read blobOnlyB (2 denied), got found=%d missing=%v", len(foundB), missingB)
	}

	// 7. ListSpecialItems isolates per-client special recovery bundles.
	specA, err := eng.ListSpecialItems(ctx, clientA)
	if err != nil {
		t.Fatalf("ListSpecialItems A: %v", err)
	}
	if len(specA) != 1 || specA[0].Hash != specialA.Meta.Hash {
		t.Fatalf("expected client A to see only specialA, got %+v", specA)
	}
	specB, err := eng.ListSpecialItems(ctx, clientB)
	if err != nil {
		t.Fatalf("ListSpecialItems B: %v", err)
	}
	if len(specB) != 0 {
		t.Fatalf("expected client B to see 0 special blobs, got %+v", specB)
	}

	// 8. Ransomware protection: even the owning client cannot delete special=1 recovery blobs via DeleteItems.
	if err := eng.DeleteItems(ctx, clientA, []string{specialA.Meta.Hash}); err != nil {
		t.Fatalf("DeleteItems A on specialA: %v", err)
	}
	if rc, del := getBlobState(specialA.Meta.Hash); rc != 1 || del {
		t.Fatalf("client must NOT be able to delete special=1 recovery blob: rc=%d del=%v", rc, del)
	}
	if eng.KeepMetadataMinutes != 60*24*30 {
		t.Fatalf("expected default KeepMetadataMinutes = 43200 (30 days), got %d", eng.KeepMetadataMinutes)
	}
}
