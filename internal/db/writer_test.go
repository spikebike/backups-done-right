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
