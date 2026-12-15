package db

import (
	"path/filepath"
	"testing"
)

func TestStartDBWriterFlushesAllBufferedWritesOnClose(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	database, err := InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("InitClientDB failed: %v", err)
	}

	jobChan := make(chan DBJob, 64)
	done := StartDBWriter(database, jobChan)

	resCh := make(chan DBResult, 1)
	jobChan <- DBJob{
		Query:      "INSERT INTO backups (start_time, status) VALUES (CURRENT_TIMESTAMP, 'running')",
		ResultChan: resCh,
	}
	res := <-resCh
	if res.Err != nil {
		t.Fatalf("insert backup failed: %v", res.Err)
	}
	backupID := res.ID

	// Queue 12 fire-and-forget updates (below flushSize=100) and close immediately
	// without waiting for the 50ms flush ticker.
	for i := 0; i < 12; i++ {
		jobChan <- DBJob{
			Query: "UPDATE backups SET uploaded_files = uploaded_files + 1 WHERE id = ?",
			Args:  []interface{}{backupID},
		}
	}
	jobChan <- DBJob{
		Query: "UPDATE backups SET end_time = CURRENT_TIMESTAMP, status = 'completed' WHERE id = ?",
		Args:  []interface{}{backupID},
	}

	close(jobChan)
	<-done

	_, _ = database.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	if err := database.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	// Re-open and verify every buffered write was durably committed.
	reopened, err := InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer reopened.Close()

	var status string
	var endTime string
	var uploaded int
	if err := reopened.QueryRow("SELECT status, COALESCE(end_time, ''), uploaded_files FROM backups WHERE id = ?", backupID).Scan(&status, &endTime, &uploaded); err != nil {
		t.Fatalf("query backup row: %v", err)
	}
	if status != "completed" || endTime == "" || uploaded != 12 {
		t.Fatalf("unexpected backup row: status=%q end_time=%q uploaded=%d (want completed, non-empty, 12)", status, endTime, uploaded)
	}
}

func TestInitClientDBDropsRedundantUniqueIndexes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "indexes.db")
	database, err := InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}

	// Simulate an existing DB that still has the two redundant secondary indexes.
	if _, err := database.Exec("CREATE INDEX idx_directories_path ON directories(full_path)"); err != nil {
		t.Fatalf("create redundant dir index: %v", err)
	}
	if _, err := database.Exec("CREATE INDEX idx_local_blobs_hash_encrypted ON local_blobs(hash_encrypted)"); err != nil {
		t.Fatalf("create redundant blob index: %v", err)
	}
	_ = database.Close()

	reopened, err := InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("reopen InitClientDB: %v", err)
	}
	defer reopened.Close()

	var redundantCount int
	if err := reopened.QueryRow(`
		SELECT COUNT(*) FROM sqlite_master
		WHERE type = 'index' AND name IN ('idx_directories_path', 'idx_local_blobs_hash_encrypted')
	`).Scan(&redundantCount); err != nil {
		t.Fatalf("query sqlite_master: %v", err)
	}
	if redundantCount != 0 {
		t.Fatalf("expected 0 redundant indexes after InitClientDB, got %d", redundantCount)
	}
}
