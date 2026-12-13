package tests

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"p2p-backup/internal/client"
	"p2p-backup/internal/config"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/db"
	"p2p-backup/internal/server"
)

func TestBackupDryRunMetricsAndZeroServerSideEffects(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "src")
	if err := os.MkdirAll(srcDir, 0755); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}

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

	clientDBPath := filepath.Join(tmp, "backup.db")
	clientDB, err := db.InitClientDB(clientDBPath)
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer clientDB.Close()

	key := crypto.Hash([]byte("dry-run-test-key"))
	rpcClient := client.NewMockRPCClient(eng)

	unchangedData := []byte("unchanged file content — stays identical on disk")
	origChangeData := []byte("original version of file that will change")
	deletedData := []byte("this file will be deleted before dry-run")

	writeWithTime := func(name string, data []byte, mod time.Time) {
		p := filepath.Join(srcDir, name)
		if err := os.WriteFile(p, data, 0644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		if err := os.Chtimes(p, mod, mod); err != nil {
			t.Fatalf("chtimes %s: %v", name, err)
		}
	}

	t1 := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	writeWithTime("unchanged.txt", unchangedData, t1)
	writeWithTime("to_change.txt", origChangeData, t1)
	writeWithTime("to_delete.txt", deletedData, t1)

	// Run real Backup #1.
	dbJobChan := make(chan db.DBJob, 100)
	dbDone := db.StartDBWriter(clientDB, dbJobChan)
	resCh := make(chan db.DBResult, 1)
	dbJobChan <- db.DBJob{Query: "INSERT INTO backups (start_time, status) VALUES (CURRENT_TIMESTAMP, 'running')", ResultChan: resCh}
	backupID := (<-resCh).ID

	jobChan := make(chan client.FileJob, 100)
	uploadChan := make(chan client.UploadJob, 100)
	archiveChan := make(chan client.FileArchive, 100)
	crawler := client.NewCrawler(clientDB, dbJobChan, []string{srcDir}, jobChan, 2, false)
	cryptoPool := client.NewCryptoPool(key, 2, uploadChan, archiveChan, false, true, nil, 10, 1)
	uploader := client.NewUploader(dbJobChan, uploadChan, rpcClient, 1, 10, false, false, backupID, nil)
	stateMgr := client.NewStateManager(clientDB, dbJobChan, archiveChan, false)

	go stateMgr.Start()
	uploader.Start()
	cryptoPool.Start(jobChan)
	crawler.Start(backupID)
	cryptoPool.Wait()
	close(uploadChan)
	close(archiveChan)
	uploader.Wait()
	stateMgr.Wait()
	finCh := make(chan db.DBResult, 1)
	dbJobChan <- db.DBJob{Query: "UPDATE backups SET end_time = CURRENT_TIMESTAMP, status = 'completed' WHERE id = ?", Args: []any{backupID}, ResultChan: finCh}
	<-finCh
	close(dbJobChan)
	<-dbDone

	// Snapshot pre-dry-run server and client DB counts.
	var preBlobs, preOwners, preBackups int
	_ = srvDB.QueryRow(`SELECT COUNT(*) FROM blobs`).Scan(&preBlobs)
	_ = srvDB.QueryRow(`SELECT COUNT(*) FROM blob_owners`).Scan(&preOwners)
	_ = clientDB.QueryRow(`SELECT COUNT(*) FROM backups`).Scan(&preBackups)

	// Mutate srcDir before dry-run:
	// - unchanged.txt: untouched
	// - to_change.txt: updated content + newer mtime
	// - to_delete.txt: deleted
	// - brand_new.txt: brand-new unique file
	// - dup_of_unchanged.txt: brand-new file with identical content to unchanged.txt (should dedup on server!)
	t2 := time.Now().Truncate(time.Second)
	newChangeData := []byte("updated version of file with brand-new bytes for upload")
	brandNewData := []byte("brand new unique file that server does not have yet")
	writeWithTime("to_change.txt", newChangeData, t2)
	if err := os.Remove(filepath.Join(srcDir, "to_delete.txt")); err != nil {
		t.Fatalf("remove to_delete.txt: %v", err)
	}
	writeWithTime("brand_new.txt", brandNewData, t2)
	writeWithTime("dup_of_unchanged.txt", unchangedData, t2)

	// Run Dry-Run!
	rep, err := client.RunBackupDryRun(ctx, client.DryRunOptions{
		DB:                clientDB,
		RPCClient:         rpcClient,
		DataKey:           key,
		Sources:           []config.BackupSource{{Path: srcDir}},
		ExcludeSQLiteDB:   clientDBPath,
		ScanThreads:       2,
		CryptoThreads:     2,
		OfferThreads:      1,
		BatchSize:         10,
		EnableCompression: true,
	})
	if err != nil {
		t.Fatalf("RunBackupDryRun failed: %v", err)
	}

	var out bytes.Buffer
	rep.PrintSummary(&out)

	// Verify exact crawl counts & sizes.
	wantTotalBytes := int64(len(unchangedData) + len(newChangeData) + len(brandNewData) + len(unchangedData))
	if rep.Crawl.TotalFiles() != 4 || rep.Crawl.TotalBytes() != wantTotalBytes {
		t.Fatalf("Total mismatch: got %d files (%d B), want 4 (%d B)\n%s", rep.Crawl.TotalFiles(), rep.Crawl.TotalBytes(), wantTotalBytes, out.String())
	}
	if rep.Crawl.UnchangedFiles != 1 || rep.Crawl.UnchangedBytes != int64(len(unchangedData)) {
		t.Fatalf("Unchanged mismatch: got %d (%d B)", rep.Crawl.UnchangedFiles, rep.Crawl.UnchangedBytes)
	}
	if rep.Crawl.ChangedFiles != 1 || rep.Crawl.ChangedBytes != int64(len(newChangeData)) {
		t.Fatalf("Changed mismatch: got %d (%d B)", rep.Crawl.ChangedFiles, rep.Crawl.ChangedBytes)
	}
	if rep.Crawl.NewFiles != 2 || rep.Crawl.NewBytes != int64(len(brandNewData)+len(unchangedData)) {
		t.Fatalf("New mismatch: got %d (%d B)", rep.Crawl.NewFiles, rep.Crawl.NewBytes)
	}
	if rep.Crawl.DeletedFiles != 1 || rep.Crawl.DeletedBytes != int64(len(deletedData)) {
		t.Fatalf("Deleted mismatch: got %d (%d B), want 1 (%d B)", rep.Crawl.DeletedFiles, rep.Crawl.DeletedBytes, len(deletedData))
	}

	// Verify exact server dedup & upload counts:
	// 3 chunks offered (to_change, brand_new, dup_of_unchanged);
	// 1 deduped (dup_of_unchanged); 2 needing upload (to_change + brand_new).
	if rep.ChunksOffered != 3 || rep.ChunksDeduped != 1 || rep.ChunksToUpload != 2 {
		t.Fatalf("Chunk counts mismatch: offered=%d deduped=%d toUpload=%d\n%s", rep.ChunksOffered, rep.ChunksDeduped, rep.ChunksToUpload, out.String())
	}
	wantUploadRaw := int64(len(newChangeData) + len(brandNewData))
	if rep.FilesToUpload != 2 || rep.FilesToUploadRawBytes != wantUploadRaw || rep.UploadEncryptedBytes <= 0 {
		t.Fatalf("FilesToUpload mismatch: files=%d raw=%d enc=%d\n%s", rep.FilesToUpload, rep.FilesToUploadRawBytes, rep.UploadEncryptedBytes, out.String())
	}

	// Verify ZERO mutations on both server and client DB.
	var postBlobs, postOwners, postBackups, deletedRows int
	_ = srvDB.QueryRow(`SELECT COUNT(*) FROM blobs`).Scan(&postBlobs)
	_ = srvDB.QueryRow(`SELECT COUNT(*) FROM blob_owners`).Scan(&postOwners)
	_ = clientDB.QueryRow(`SELECT COUNT(*) FROM backups`).Scan(&postBackups)
	_ = clientDB.QueryRow(`SELECT COUNT(*) FROM files WHERE deleted = 1`).Scan(&deletedRows)

	if postBlobs != preBlobs || postOwners != preOwners {
		t.Fatalf("server DB mutated during dry-run: blobs %d->%d, owners %d->%d", preBlobs, postBlobs, preOwners, postOwners)
	}
	if postBackups != preBackups || deletedRows != 0 {
		t.Fatalf("client backup.db mutated during dry-run: backups %d->%d, deletedRows=%d", preBackups, postBackups, deletedRows)
	}
}
