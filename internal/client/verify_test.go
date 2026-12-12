package client

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"lukechampine.com/blake3"
	"p2p-backup/internal/db"
)

func blake3Hex(data []byte) string {
	sum := blake3.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestVerifyBackupAgainstDir(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "src")
	subDir := filepath.Join(srcDir, "sub")
	siblingDir := filepath.Join(tmp, "src_other") // tests prefix/underscore isolation
	restoreDir := filepath.Join(tmp, "restored")

	for _, d := range []string{srcDir, subDir, siblingDir, filepath.Join(restoreDir, "sub")} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	dbPath := filepath.Join(srcDir, "backup.db")
	database, err := db.InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("InitClientDB failed: %v", err)
	}
	defer database.Close()

	// Seed 2 backups in backup.db.
	_, err = database.Exec(`
		INSERT INTO backups (id, start_time, end_time, status) VALUES
			(1, '2026-12-01 00:00:00', '2026-12-01 00:01:00', 'completed'),
			(2, '2026-12-02 00:00:00', '2026-12-02 00:01:00', 'completed');
	`)
	if err != nil {
		t.Fatalf("seed backups: %v", err)
	}

	// Directories
	insertDir := func(p string) int64 {
		var id int64
		if err := database.QueryRow(`INSERT INTO directories (full_path, first_seen, last_seen) VALUES (?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) RETURNING id`, p).Scan(&id); err != nil {
			t.Fatalf("insert dir %s: %v", p, err)
		}
		return id
	}
	srcDirID := insertDir(srcDir)
	subDirID := insertDir(subDir)
	sibDirID := insertDir(siblingDir)

	insertFileVer := func(dirID int64, name string, backupID int64, content []byte) int64 {
		var fileID int64
		if err := database.QueryRow(`
			INSERT INTO files (dir_id, filename, deleted) VALUES (?, ?, 0)
			ON CONFLICT(dir_id, filename) DO UPDATE SET deleted = 0
			RETURNING id
		`, dirID, name).Scan(&fileID); err != nil {
			t.Fatalf("insert file %s: %v", name, err)
		}
		_, err := database.Exec(`
			INSERT INTO file_versions (file_id, backup_id, mtime, size, hash_plain)
			VALUES (?, ?, 1700000000, ?, ?)
		`, fileID, backupID, len(content), blake3Hex(content))
		if err != nil {
			t.Fatalf("insert version %s: %v", name, err)
		}
		return fileID
	}

	// Backup #1: a.txt ("hello-v1"), sub/b.txt ("nested"), empty.txt (""), sibling file (must not match srcDir!)
	insertFileVer(srcDirID, "a.txt", 1, []byte("hello-v1"))
	insertFileVer(subDirID, "b.txt", 1, []byte("nested"))
	insertFileVer(srcDirID, "empty.txt", 1, []byte(""))
	insertFileVer(sibDirID, "ignore_me.txt", 1, []byte("other"))

	// Backup #2: a.txt updated to "hello-v2" (same 8-byte length!), c.txt added ("newfile")
	insertFileVer(srcDirID, "a.txt", 2, []byte("hello-v2"))
	insertFileVer(srcDirID, "c.txt", 2, []byte("newfile"))

	// Write matching Backup #2 files on disk in srcDir.
	writeFile := func(path string, data []byte) {
		if err := os.WriteFile(path, data, 0644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	writeFile(filepath.Join(srcDir, "a.txt"), []byte("hello-v2"))
	writeFile(filepath.Join(subDir, "b.txt"), []byte("nested"))
	writeFile(filepath.Join(srcDir, "empty.txt"), []byte(""))
	writeFile(filepath.Join(srcDir, "c.txt"), []byte("newfile"))

	// 1. Latest backup matches srcDir perfectly (and excludes backup.db + WAL/SHM).
	rep, err := VerifyBackupAgainstDir(ctx, database, VerifyOptions{
		BackupID:        0,
		LocalDir:        srcDir,
		ExcludeSQLiteDB: dbPath,
	})
	if err != nil {
		t.Fatalf("VerifyBackupAgainstDir latest failed: %v", err)
	}
	if rep.BackupID != 2 || rep.IdenticalCount != 4 || rep.MissingCount != 0 || rep.ChangedCount != 0 || rep.ExtraCount != 0 {
		t.Fatalf("expected 4 identical / 0 diffs for backup #2, got %+v", rep)
	}

	// 2. Compare against Backup #1: a.txt changed (same size, different hash!), c.txt is extra, b.txt & empty.txt identical.
	rep1, err := VerifyBackupAgainstDir(ctx, database, VerifyOptions{
		BackupID:        1,
		LocalDir:        srcDir,
		ExcludeSQLiteDB: dbPath,
	})
	if err != nil {
		t.Fatalf("VerifyBackupAgainstDir backup #1 failed: %v", err)
	}
	if rep1.IdenticalCount != 2 || rep1.ChangedCount != 1 || rep1.MissingCount != 0 || rep1.ExtraCount != 1 {
		t.Fatalf("expected 2 identical, 1 changed, 0 missing, 1 extra for backup #1; got %+v", rep1)
	}

	// 3. Compare Backup #2 against a separate restored dir with 1 identical, 1 missing, 1 size-changed, 1 hash-changed, 1 extra.
	writeFile(filepath.Join(restoreDir, "a.txt"), []byte("hello-XX")) // same size (8), different content -> changed
	writeFile(filepath.Join(restoreDir, "sub", "b.txt"), []byte("nested"))
	writeFile(filepath.Join(restoreDir, "empty.txt"), []byte("not-empty")) // size mismatch -> changed
	// c.txt intentionally omitted -> missing
	writeFile(filepath.Join(restoreDir, "extra.txt"), []byte("bonus")) // extra

	repRestore, err := VerifyBackupAgainstDir(ctx, database, VerifyOptions{
		BackupID:   2,
		BackupRoot: srcDir,
		LocalDir:   restoreDir,
	})
	if err != nil {
		t.Fatalf("VerifyBackupAgainstDir restoreDir failed: %v", err)
	}
	if repRestore.IdenticalCount != 1 || repRestore.MissingCount != 1 || repRestore.ChangedCount != 2 || repRestore.ExtraCount != 1 {
		t.Fatalf("expected 1 identical, 1 missing, 2 changed, 1 extra; got %+v", repRestore)
	}

	// 4. Non-existent backup ID returns an error.
	if _, err := VerifyBackupAgainstDir(ctx, database, VerifyOptions{BackupID: 99, LocalDir: srcDir}); err == nil {
		t.Fatal("expected error for non-existent backup ID 99, got nil")
	}
}
