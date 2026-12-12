package client

import (
	"os"
	"path/filepath"
	"testing"

	"p2p-backup/internal/db"
)

func TestCrawlerExcludeSQLiteDB(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "backup.db")

	database, err := db.InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("InitClientDB failed: %v", err)
	}
	defer database.Close()

	// Create a normal file plus a -journal file alongside the live WAL-mode backup.db
	// (backup.db, backup.db-wal, and backup.db-shm already exist in dir from InitClientDB).
	for _, name := range []string{"keep.txt", "backup.db-journal"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("data"), 0644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	jobChan := make(chan FileJob, 16)
	dbJobChan := make(chan db.DBJob, 16)
	crawler := NewCrawler(database, dbJobChan, []string{dir}, jobChan, 1, false)
	crawler.ExcludeSQLiteDB(dbPath)

	crawler.Start(1)

	var seen []string
	for job := range jobChan {
		seen = append(seen, job.FileName)
	}
	if len(seen) != 1 || seen[0] != "keep.txt" {
		t.Fatalf("expected only [keep.txt] to be crawled, got %v", seen)
	}
}
