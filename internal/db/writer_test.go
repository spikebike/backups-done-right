package db

import (
	"database/sql"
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

	// Simulate an existing DB that still has the redundant secondary directory index.
	if _, err := database.Exec("CREATE INDEX idx_directories_path ON directories(full_path)"); err != nil {
		t.Fatalf("create redundant dir index: %v", err)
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
		WHERE type = 'index' AND name = 'idx_directories_path'
	`).Scan(&redundantCount); err != nil {
		t.Fatalf("query sqlite_master: %v", err)
	}
	if redundantCount != 0 {
		t.Fatalf("expected 0 redundant indexes after InitClientDB, got %d", redundantCount)
	}
}

func TestInitClientDBDropsLegacyLocalBlobsTable(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy_local_blobs.db")
	database, err := InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	if _, err := database.Exec(`CREATE TABLE local_blobs (hash_plain TEXT PRIMARY KEY, hash_encrypted TEXT UNIQUE NOT NULL, size INTEGER NOT NULL)`); err != nil {
		t.Fatalf("create legacy local_blobs: %v", err)
	}
	_ = database.Close()

	reopened, err := InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("reopen InitClientDB: %v", err)
	}
	defer reopened.Close()

	var n int
	if err := reopened.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE name = 'local_blobs'").Scan(&n); err != nil {
		t.Fatalf("query sqlite_master: %v", err)
	}
	if n != 0 {
		t.Fatalf("expected legacy local_blobs table to be dropped, still present")
	}
}

func TestInitClientDBMigratesFileBlobsCompressedDefault(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")

	// Create a pre-migration database whose file_blobs table lacks the compressed column.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open legacy db: %v", err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE backups (id INTEGER PRIMARY KEY AUTOINCREMENT, start_time DATETIME NOT NULL, end_time DATETIME, status TEXT NOT NULL, offered_files INTEGER DEFAULT 0, uploaded_files INTEGER DEFAULT 0);
		CREATE TABLE directories (id INTEGER PRIMARY KEY AUTOINCREMENT, full_path TEXT UNIQUE NOT NULL, first_seen DATETIME NOT NULL, last_seen DATETIME NOT NULL);
		CREATE TABLE files (id INTEGER PRIMARY KEY AUTOINCREMENT, dir_id INTEGER NOT NULL, filename TEXT NOT NULL, first_seen DATETIME DEFAULT CURRENT_TIMESTAMP, last_seen DATETIME DEFAULT CURRENT_TIMESTAMP, deleted BOOLEAN DEFAULT 0, UNIQUE(dir_id, filename));
		CREATE TABLE file_versions (id INTEGER PRIMARY KEY AUTOINCREMENT, file_id INTEGER NOT NULL, backup_id INTEGER NOT NULL, mtime INTEGER NOT NULL, size INTEGER NOT NULL, hash_plain TEXT NOT NULL);
		CREATE TABLE file_blobs (version_id INTEGER NOT NULL, hash_encrypted TEXT NOT NULL, size INTEGER NOT NULL, sequence INTEGER NOT NULL, PRIMARY KEY(version_id, sequence));
		INSERT INTO backups (id, start_time, status) VALUES (1, CURRENT_TIMESTAMP, 'completed');
		INSERT INTO directories (id, full_path, first_seen, last_seen) VALUES (1, '/data', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);
		INSERT INTO files (id, dir_id, filename, deleted) VALUES (1, 1, 'old.bin', 0);
		INSERT INTO file_versions (id, file_id, backup_id, mtime, size, hash_plain) VALUES (1, 1, 1, 1700000000, 128, 'plainhash');
		INSERT INTO file_blobs (version_id, hash_encrypted, size, sequence) VALUES (1, 'enchash-legacy', 168, 0);
	`)
	if err != nil {
		rawDB.Close()
		t.Fatalf("seed legacy db: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close legacy db: %v", err)
	}

	migrated, err := InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("InitClientDB migration failed: %v", err)
	}
	defer migrated.Close()

	var compressed int
	if err := migrated.QueryRow("SELECT compressed FROM file_blobs WHERE version_id = 1 AND sequence = 0").Scan(&compressed); err != nil {
		t.Fatalf("query migrated compressed column: %v", err)
	}
	if compressed != 1 {
		t.Fatalf("expected legacy file_blobs row to default compressed=1, got %d", compressed)
	}

	var mtimeNs int64
	if err := migrated.QueryRow("SELECT mtime_ns FROM file_versions WHERE id = 1").Scan(&mtimeNs); err != nil {
		t.Fatalf("query migrated mtime_ns column: %v", err)
	}
	if mtimeNs != -1 {
		t.Fatalf("expected legacy file_versions row to default mtime_ns=-1, got %d", mtimeNs)
	}
}
