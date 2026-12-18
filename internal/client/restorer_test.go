package client

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	clientdb "p2p-backup/internal/db"
)

func TestResolveRestorePath(t *testing.T) {
	outDir := filepath.Join(t.TempDir(), "restore-root")

	goodCases := []struct {
		rel  string
		base string
		want string
	}{
		{"/home/alice/docs/report.pdf", "/home/alice", filepath.Join(outDir, "docs", "report.pdf")},
		{"/home/alice/docs/report.pdf", "/home/alice/docs/report.pdf", filepath.Join(outDir, "report.pdf")},
		{"/etc/hosts", "", filepath.Join(outDir, "etc", "hosts")},
		{"subdir/file.txt", "", filepath.Join(outDir, "subdir", "file.txt")},
		{`C:\Users\Alice\notes.txt`, "", filepath.Join(outDir, "Users", "Alice", "notes.txt")},
	}

	for _, tc := range goodCases {
		got, err := ResolveRestorePath(outDir, tc.rel, tc.base)
		if err != nil {
			t.Fatalf("ResolveRestorePath(%q, %q) unexpected error: %v", tc.rel, tc.base, err)
		}
		if got != tc.want {
			t.Fatalf("ResolveRestorePath(%q, %q) = %q, want %q", tc.rel, tc.base, got, tc.want)
		}
	}

	badCases := []struct {
		rel  string
		base string
	}{
		{"../../etc/passwd", ""},
		{"/home/alice/../../../etc/passwd", "/home/alice"},
		{"subdir/../../escape.txt", ""},
		{`..\..\Windows\System32\evil.dll`, ""},
		{"foo\x00bar", ""},
		{"", ""},
		{".", ""},
		{"..", ""},
		{"/", ""},
	}

	for _, tc := range badCases {
		if got, err := ResolveRestorePath(outDir, tc.rel, tc.base); err == nil {
			t.Fatalf("ResolveRestorePath(%q, %q) succeeded with %q, expected traversal/invalid path rejection", tc.rel, tc.base, got)
		}
	}
}

func FuzzResolveRestorePath(f *testing.F) {
	f.Add("/home/user/file.txt", "/home/user")
	f.Add("../../etc/passwd", "")
	f.Add(`..\..\etc\shadow`, "")
	f.Add("/a/b/../../../c", "/a")
	f.Add("dir/./sub/../file", "")
	f.Add("C:\\Users\\..\\..\\pwn", "")
	f.Add("\x00/etc/passwd", "")

	outDir := filepath.Join(f.TempDir(), "out")
	absRoot, err := filepath.Abs(outDir)
	if err != nil {
		f.Fatal(err)
	}

	f.Fuzz(func(t *testing.T, rel, base string) {
		got, err := ResolveRestorePath(outDir, rel, base)
		if err != nil {
			return
		}
		absGot, err := filepath.Abs(got)
		if err != nil {
			t.Fatalf("filepath.Abs(%q): %v", got, err)
		}
		r, err := filepath.Rel(absRoot, absGot)
		if err != nil {
			t.Fatalf("filepath.Rel(%q, %q): %v", absRoot, absGot, err)
		}
		if r == "." || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) || filepath.IsAbs(r) {
			t.Fatalf("ResolveRestorePath escaped root! rel=%q base=%q -> %q (rel=%q)", rel, base, absGot, r)
		}
	})
}

func TestListBackedUpFiles(t *testing.T) {
	ctx := context.Background()
	database, err := clientdb.InitClientDB(filepath.Join(t.TempDir(), "client.db"))
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer database.Close()

	// Seed 2 backups, 2 directories, 3 files (one updated in backup #2, one deleted in backup #2)
	_, err = database.Exec(`
		INSERT INTO backups (id, start_time, status) VALUES
		  (1, '2026-12-01 10:00:00', 'completed'),
		  (2, '2026-12-02 10:00:00', 'completed');
		INSERT INTO directories (id, full_path, first_seen, last_seen) VALUES
		  (1, '/home/alice/docs',   '2026-12-01 10:00:00', '2026-12-02 10:00:00'),
		  (2, '/home/alice/photos', '2026-12-02 10:00:00', '2026-12-02 10:00:00');
		INSERT INTO files (id, dir_id, filename, deleted) VALUES
		  (1, 1, 'notes.txt', 0),
		  (2, 1, 'old.txt', 1),
		  (3, 2, 'cat.jpg', 0);
		INSERT INTO file_versions (id, file_id, backup_id, mtime, size, hash_plain) VALUES
		  (1, 1, 1, 1700000100, 100, 'h1'),
		  (2, 1, 2, 1700000200, 250, 'h2'),
		  (3, 2, 1, 1700000100, 50,  'h3'),
		  (4, 3, 2, 1700000200, 999, 'h4');
	`)
	if err != nil {
		t.Fatalf("seed db: %v", err)
	}

	// 1. Latest active files (excludes deleted old.txt)
	latest, err := ListBackedUpFiles(database, ctx, "", 0, false)
	if err != nil {
		t.Fatalf("ListBackedUpFiles latest: %v", err)
	}
	if len(latest) != 2 {
		t.Fatalf("expected 2 active files, got %d: %+v", len(latest), latest)
	}
	if latest[0].FullPath != "/home/alice/docs/notes.txt" || latest[0].Size != 250 || latest[0].VersionCount != 2 || latest[0].BackupID != 2 {
		t.Fatalf("unexpected notes.txt entry: %+v", latest[0])
	}
	if latest[1].FullPath != "/home/alice/photos/cat.jpg" || latest[1].Size != 999 || latest[1].VersionCount != 1 {
		t.Fatalf("unexpected cat.jpg entry: %+v", latest[1])
	}

	// 2. Include deleted (-a)
	withDel, err := ListBackedUpFiles(database, ctx, "", 0, true)
	if err != nil {
		t.Fatalf("ListBackedUpFiles includeDeleted: %v", err)
	}
	if len(withDel) != 3 {
		t.Fatalf("expected 3 files with includeDeleted=true, got %d", len(withDel))
	}

	// 3. Point-in-time Backup #1 (-b 1): notes.txt at v1 (size 100), old.txt present, cat.jpg absent
	b1, err := ListBackedUpFiles(database, ctx, "", 1, false)
	if err != nil {
		t.Fatalf("ListBackedUpFiles backup 1: %v", err)
	}
	if len(b1) != 2 {
		t.Fatalf("expected 2 files as of backup #1, got %d: %+v", len(b1), b1)
	}
	if b1[0].FullPath != "/home/alice/docs/notes.txt" || b1[0].Size != 100 || b1[0].VersionCount != 1 || b1[0].BackupID != 1 {
		t.Fatalf("unexpected backup #1 notes.txt entry: %+v", b1[0])
	}
	if b1[1].FullPath != "/home/alice/docs/old.txt" {
		t.Fatalf("expected old.txt in backup #1, got %+v", b1[1])
	}

	// 4. Path prefix filter
	filtered, err := ListBackedUpFiles(database, ctx, "/home/alice/photos", 0, false)
	if err != nil {
		t.Fatalf("ListBackedUpFiles prefix: %v", err)
	}
	if len(filtered) != 1 || filtered[0].FullPath != "/home/alice/photos/cat.jpg" {
		t.Fatalf("unexpected prefix result: %+v", filtered)
	}
}

func TestFindRestorablePathsExactBoundaryAndBackupID(t *testing.T) {
	ctx := context.Background()
	database, err := clientdb.InitClientDB(":memory:")
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer database.Close()

	_, err = database.Exec(`
		INSERT INTO backups (id, start_time, status) VALUES
		  (1, '2026-12-01 10:00:00', 'completed'),
		  (2, '2026-12-02 10:00:00', 'completed');
		INSERT INTO directories (id, full_path, first_seen, last_seen) VALUES
		  (1, '/data/photos',          '2026-12-01 10:00:00', '2026-12-02 10:00:00'),
		  (2, '/data/photos/2026',     '2026-12-01 10:00:00', '2026-12-02 10:00:00'),
		  (3, '/data/photos_old',      '2026-12-01 10:00:00', '2026-12-02 10:00:00'),
		  (4, '/mnt/data/photos',      '2026-12-01 10:00:00', '2026-12-02 10:00:00');
		INSERT INTO files (id, dir_id, filename, deleted) VALUES
		  (1, 1, 'a.jpg', 0),
		  (2, 2, 'b.jpg', 0),
		  (3, 2, 'later.jpg', 0),
		  (4, 3, 'sibling.jpg', 0),
		  (5, 4, 'other_mount.jpg', 0);
		INSERT INTO file_versions (id, file_id, backup_id, mtime, size, hash_plain) VALUES
		  (1, 1, 1, 100, 10, 'h1'),
		  (2, 2, 1, 100, 10, 'h2'),
		  (3, 3, 2, 200, 10, 'h3'),
		  (4, 4, 1, 100, 10, 'h4'),
		  (5, 5, 1, 100, 10, 'h5');
	`)
	if err != nil {
		t.Fatalf("seed db: %v", err)
	}

	// Latest restore of /data/photos must NOT include /data/photos_old or /mnt/data/photos.
	gotLatest, err := FindRestorablePaths(database, ctx, "/data/photos", 0)
	if err != nil {
		t.Fatalf("FindRestorablePaths latest: %v", err)
	}
	wantLatest := []string{"/data/photos/a.jpg", "/data/photos/2026/b.jpg", "/data/photos/2026/later.jpg"}
	if len(gotLatest) != len(wantLatest) {
		t.Fatalf("latest paths = %v, want %v", gotLatest, wantLatest)
	}
	for i := range wantLatest {
		if gotLatest[i] != wantLatest[i] {
			t.Fatalf("latest[%d] = %q, want %q", i, gotLatest[i], wantLatest[i])
		}
	}

	// Point-in-time restore (-b 1) must also exclude later.jpg (created only in backup #2).
	gotB1, err := FindRestorablePaths(database, ctx, "/data/photos", 1)
	if err != nil {
		t.Fatalf("FindRestorablePaths b1: %v", err)
	}
	wantB1 := []string{"/data/photos/a.jpg", "/data/photos/2026/b.jpg"}
	if len(gotB1) != len(wantB1) || gotB1[0] != wantB1[0] || gotB1[1] != wantB1[1] {
		t.Fatalf("backup #1 paths = %v, want %v", gotB1, wantB1)
	}

	// CheckRestorableFile respects exact dir path and targetBackupID.
	if cnt, _ := CheckRestorableFile(database, ctx, "/data/photos/2026", "later.jpg", 1); cnt != 0 {
		t.Fatalf("expected later.jpg not restorable at backup #1, got count=%d", cnt)
	}
	if cnt, _ := CheckRestorableFile(database, ctx, "/data/photos/2026", "later.jpg", 2); cnt != 1 {
		t.Fatalf("expected later.jpg restorable at backup #2, got count=%d", cnt)
	}
	if cnt, _ := CheckRestorableFile(database, ctx, "/data/photos", "other_mount.jpg", 0); cnt != 0 {
		t.Fatalf("expected exact dir check not to match /mnt/data/photos, got count=%d", cnt)
	}
}

func runTestBackupCycle(t *testing.T, database *sql.DB, rpcMock RPCClient, key []byte, srcDir string, blockSize int, backupID int64, compress bool) {
	t.Helper()
	dbJobChan := make(chan clientdb.DBJob, 512)
	dbDone := clientdb.StartDBWriter(database, dbJobChan)

	resCh := make(chan clientdb.DBResult, 1)
	dbJobChan <- clientdb.DBJob{
		Query:      "INSERT INTO backups (id, start_time, status) VALUES (?, CURRENT_TIMESTAMP, 'running')",
		Args:       []interface{}{backupID},
		ResultChan: resCh,
	}
	if r := <-resCh; r.Err != nil {
		t.Fatalf("insert backup %d: %v", backupID, r.Err)
	}

	jobChan := make(chan FileJob, 32)
	uploadChan := make(chan UploadJob, 256)
	archiveChan := make(chan FileArchive, 32)
	stats := NewBackupStats()

	crawler := NewCrawler(database, dbJobChan, []string{srcDir}, jobChan, 1, false)
	uploader := NewUploader(dbJobChan, uploadChan, rpcMock, 1, 20, false, false, backupID, stats)
	stateManager := NewStateManager(database, dbJobChan, archiveChan, false)
	cryptoPool := NewCryptoPool(key, 2, uploadChan, archiveChan, false, compress, stats, 20, 1)
	cryptoPool.SetBlockSize(blockSize)

	go stateManager.Start()
	uploader.Start()
	cryptoPool.Start(jobChan)
	crawler.Start(backupID)
	cryptoPool.Wait()
	close(uploadChan)
	close(archiveChan)
	uploader.Wait()
	stateManager.Wait()
	if _, err := uploader.RollbackFailedUploads(); err != nil {
		t.Fatalf("RollbackFailedUploads backup %d: %v", backupID, err)
	}

	finCh := make(chan clientdb.DBResult, 1)
	dbJobChan <- clientdb.DBJob{
		Query:      "UPDATE backups SET end_time = CURRENT_TIMESTAMP, status = 'completed' WHERE id = ?",
		Args:       []interface{}{backupID},
		ResultChan: finCh,
	}
	if r := <-finCh; r.Err != nil {
		t.Fatalf("complete backup %d: %v", backupID, r.Err)
	}
	close(dbJobChan)
	<-dbDone
}

func TestBackupAndRestoreUncompressedAndMixedCompression(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 * 1024
	key := bytes.Repeat([]byte{0x42}, 32)

	makeZstBytes := func(t *testing.T, payload []byte) []byte {
		t.Helper()
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			t.Fatalf("zstd.NewWriter: %v", err)
		}
		defer enc.Close()
		out := enc.EncodeAll(payload, nil)
		zstdMagic := []byte{0x28, 0xB5, 0x2F, 0xFD}
		if !bytes.HasPrefix(out, zstdMagic) {
			t.Fatalf("expected zstd magic prefix %x, got %x", zstdMagic, out[:min(4, len(out))])
		}
		return out
	}

	t.Run("uncompressed_backup_and_restore_including_zst_and_sparse", func(t *testing.T) {
		tmpDir := t.TempDir()
		srcDir := filepath.Join(tmpDir, "src")
		if err := os.MkdirAll(srcDir, 0755); err != nil {
			t.Fatalf("mkdir src: %v", err)
		}

		// 1. Multi-chunk incompressible binary file (4 chunks)
		binData := make([]byte, 3*blockSize+137)
		var state uint64 = 0x9e3779b97f4a7c15
		for i := range binData {
			state ^= state >> 12
			state ^= state << 25
			state ^= state >> 27
			binData[i] = byte((state * 0x2545f4914f6cdd1d) >> 56)
		}
		if err := os.WriteFile(filepath.Join(srcDir, "random.bin"), binData, 0644); err != nil {
			t.Fatalf("write random.bin: %v", err)
		}

		// 2. Small text file
		textData := []byte("plain uncompressed text content\n")
		if err := os.WriteFile(filepath.Join(srcDir, "notes.txt"), textData, 0644); err != nil {
			t.Fatalf("write notes.txt: %v", err)
		}

		// 3. Sparse file with interior and trailing zero holes
		sparsePath := filepath.Join(srcDir, "sparse.raw")
		sf, err := os.Create(sparsePath)
		if err != nil {
			t.Fatalf("create sparse.raw: %v", err)
		}
		if _, err := sf.WriteAt(bytes.Repeat([]byte{0xAB}, 1024), 0); err != nil {
			t.Fatalf("write sparse header: %v", err)
		}
		if _, err := sf.WriteAt(bytes.Repeat([]byte{0xCD}, 1024), 4*blockSize); err != nil {
			t.Fatalf("write sparse middle: %v", err)
		}
		if err := sf.Truncate(8 * blockSize); err != nil {
			t.Fatalf("truncate sparse.raw: %v", err)
		}
		if err := sf.Close(); err != nil {
			t.Fatalf("close sparse.raw: %v", err)
		}
		sparseExpected, err := os.ReadFile(sparsePath)
		if err != nil {
			t.Fatalf("read sparse.raw: %v", err)
		}

		// 4. Genuine .zst archive file (must NOT be decompressed on restore!)
		zstArchiveData := makeZstBytes(t, bytes.Repeat([]byte("keep this .zst archive compressed on disk! "), 64))
		if err := os.WriteFile(filepath.Join(srcDir, "archive.zst"), zstArchiveData, 0644); err != nil {
			t.Fatalf("write archive.zst: %v", err)
		}

		database, err := clientdb.InitClientDB(filepath.Join(tmpDir, "backup.db"))
		if err != nil {
			t.Fatalf("InitClientDB: %v", err)
		}
		defer database.Close()

		rpcMock := newMemBlobRPC()
		runTestBackupCycle(t, database, rpcMock, key, srcDir, blockSize, 1, false)

		var compressedRows int
		if err := database.QueryRow("SELECT COUNT(*) FROM file_blobs WHERE compressed != 0").Scan(&compressedRows); err != nil {
			t.Fatalf("query file_blobs compressed count: %v", err)
		}
		if compressedRows != 0 {
			t.Fatalf("expected all file_blobs rows to have compressed=0, found %d with compressed!=0", compressedRows)
		}

		restoreDir := filepath.Join(tmpDir, "restored")
		restorer := NewRestorer(database, rpcMock, key, restoreDir, false)
		if err := restorer.Restore(ctx, srcDir, 0); err != nil {
			t.Fatalf("Restore (compress=false) failed: %v", err)
		}

		expectedFiles := map[string][]byte{
			"random.bin":  binData,
			"notes.txt":   textData,
			"sparse.raw":  sparseExpected,
			"archive.zst": zstArchiveData,
		}
		for name, want := range expectedFiles {
			got, err := os.ReadFile(filepath.Join(restoreDir, name))
			if err != nil {
				t.Fatalf("read restored %s: %v", name, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("restored %s content mismatch (got %d bytes, want %d bytes)", name, len(got), len(want))
			}
		}

		rep, err := VerifyBackupAgainstDir(ctx, database, VerifyOptions{
			BackupRoot: srcDir,
			LocalDir:   restoreDir,
		})
		if err != nil {
			t.Fatalf("VerifyBackupAgainstDir: %v", err)
		}
		if rep.IdenticalCount != 4 || rep.ChangedCount != 0 || rep.MissingCount != 0 || rep.ExtraCount != 0 {
			t.Fatalf("unexpected verify report: %+v", rep)
		}
	})

	t.Run("mixed_compression_across_backups", func(t *testing.T) {
		tmpDir := t.TempDir()
		srcDir := filepath.Join(tmpDir, "src")
		if err := os.MkdirAll(srcDir, 0755); err != nil {
			t.Fatalf("mkdir src: %v", err)
		}

		unchangedData := bytes.Repeat([]byte("compressed-in-backup-1-only-"), 3000)
		evolvingV1 := bytes.Repeat([]byte("version-one-compressed-"), 4000)
		if err := os.WriteFile(filepath.Join(srcDir, "unchanged.txt"), unchangedData, 0644); err != nil {
			t.Fatalf("write unchanged.txt: %v", err)
		}
		evolvingPath := filepath.Join(srcDir, "evolving.bin")
		if err := os.WriteFile(evolvingPath, evolvingV1, 0644); err != nil {
			t.Fatalf("write evolving.bin v1: %v", err)
		}

		database, err := clientdb.InitClientDB(filepath.Join(tmpDir, "backup.db"))
		if err != nil {
			t.Fatalf("InitClientDB: %v", err)
		}
		defer database.Close()

		rpcMock := newMemBlobRPC()

		// Backup #1: enable_compression = true
		runTestBackupCycle(t, database, rpcMock, key, srcDir, blockSize, 1, true)

		// Modify evolving.bin with a strictly newer mtime and add a raw .zst archive.
		evolvingV2 := bytes.Repeat([]byte("version-two-uncompressed-payload!"), 3500)
		if err := os.WriteFile(evolvingPath, evolvingV2, 0644); err != nil {
			t.Fatalf("write evolving.bin v2: %v", err)
		}
		futureTime := time.Now().Add(5 * time.Second)
		if err := os.Chtimes(evolvingPath, futureTime, futureTime); err != nil {
			t.Fatalf("chtimes evolving.bin: %v", err)
		}

		addedZst := makeZstBytes(t, []byte("nested zstd payload added in backup #2 with compress=false"))
		if err := os.WriteFile(filepath.Join(srcDir, "added.zst"), addedZst, 0644); err != nil {
			t.Fatalf("write added.zst: %v", err)
		}

		// Backup #2: enable_compression = false on the same backup.db & server
		runTestBackupCycle(t, database, rpcMock, key, srcDir, blockSize, 2, false)

		// Restore snapshot #1 (all compressed)
		restoreB1 := filepath.Join(tmpDir, "restore_b1")
		if err := NewRestorer(database, rpcMock, key, restoreB1, false).Restore(ctx, srcDir, 1); err != nil {
			t.Fatalf("Restore backup #1 failed: %v", err)
		}
		for name, want := range map[string][]byte{
			"unchanged.txt": unchangedData,
			"evolving.bin":  evolvingV1,
		} {
			got, err := os.ReadFile(filepath.Join(restoreB1, name))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("backup #1 %s mismatch: err=%v len=%d want=%d", name, err, len(got), len(want))
			}
		}
		if _, err := os.Stat(filepath.Join(restoreB1, "added.zst")); !os.IsNotExist(err) {
			t.Fatalf("expected added.zst absent in backup #1 restore, stat err=%v", err)
		}

		// Restore latest snapshot (unchanged.txt compressed from #1 + evolving.bin & added.zst uncompressed from #2)
		restoreLatest := filepath.Join(tmpDir, "restore_latest")
		if err := NewRestorer(database, rpcMock, key, restoreLatest, false).Restore(ctx, srcDir, 0); err != nil {
			t.Fatalf("Restore latest (mixed compression) failed: %v", err)
		}
		for name, want := range map[string][]byte{
			"unchanged.txt": unchangedData,
			"evolving.bin":  evolvingV2,
			"added.zst":     addedZst,
		} {
			got, err := os.ReadFile(filepath.Join(restoreLatest, name))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("latest %s mismatch: err=%v len=%d want=%d", name, err, len(got), len(want))
			}
		}

		rep, err := VerifyBackupAgainstDir(ctx, database, VerifyOptions{
			BackupRoot: srcDir,
			LocalDir:   restoreLatest,
		})
		if err != nil {
			t.Fatalf("VerifyBackupAgainstDir latest: %v", err)
		}
		if rep.IdenticalCount != 3 || rep.ChangedCount != 0 || rep.MissingCount != 0 || rep.ExtraCount != 0 {
			t.Fatalf("unexpected mixed-compression verify report: %+v", rep)
		}
	})
}

func TestRestoreVerifiesWholeFilePlainHashAndSize(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 * 1024
	key := bytes.Repeat([]byte{0x5A}, 32)

	lookupVersionID := func(t *testing.T, database *sql.DB, dirPath, fileName string) int64 {
		t.Helper()
		fileID, err := GetFileIDByPathAndName(database, ctx, dirPath, fileName)
		if err != nil {
			t.Fatalf("GetFileIDByPathAndName(%s/%s): %v", dirPath, fileName, err)
		}
		meta, err := GetFileVersionMeta(database, ctx, fileID, 0)
		if err != nil {
			t.Fatalf("GetFileVersionMeta(%s/%s): %v", dirPath, fileName, err)
		}
		return meta.VersionID
	}

	t.Run("rejects_swapped_chunks_with_identical_total_size", func(t *testing.T) {
		tmpDir := t.TempDir()
		srcDir := filepath.Join(tmpDir, "src")
		if err := os.MkdirAll(srcDir, 0755); err != nil {
			t.Fatalf("mkdir src: %v", err)
		}

		// Two distinct full-size chunks so swapping them preserves exact OriginalSize (128 KiB)
		// while every individual chunk still passes Stage 4 (AEAD) and Stage 5 (hash_encrypted).
		twoChunks := append(bytes.Repeat([]byte{'A'}, blockSize), bytes.Repeat([]byte{'B'}, blockSize)...)
		if err := os.WriteFile(filepath.Join(srcDir, "two.bin"), twoChunks, 0644); err != nil {
			t.Fatalf("write two.bin: %v", err)
		}

		database, err := clientdb.InitClientDB(filepath.Join(tmpDir, "backup.db"))
		if err != nil {
			t.Fatalf("InitClientDB: %v", err)
		}
		defer database.Close()

		rpcMock := newMemBlobRPC()
		runTestBackupCycle(t, database, rpcMock, key, srcDir, blockSize, 1, true)

		verID := lookupVersionID(t, database, srcDir, "two.bin")
		// Swap sequence 0 and sequence 1 in file_blobs via temporary sequence -1.
		for _, q := range []string{
			"UPDATE file_blobs SET sequence = -1 WHERE version_id = ? AND sequence = 0",
			"UPDATE file_blobs SET sequence = 0 WHERE version_id = ? AND sequence = 1",
			"UPDATE file_blobs SET sequence = 1 WHERE version_id = ? AND sequence = -1",
		} {
			if _, err := database.Exec(q, verID); err != nil {
				t.Fatalf("swap chunk sequence (%s): %v", q, err)
			}
		}

		restoreDir := filepath.Join(tmpDir, "restored")
		err = NewRestorer(database, rpcMock, key, restoreDir, false).Restore(ctx, srcDir, 0)
		if err == nil {
			t.Fatal("expected Restore to fail on swapped chunk sequence, got nil")
		}
		if !strings.Contains(err.Error(), "plaintext checksum") {
			t.Fatalf("expected plaintext checksum verification error, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(restoreDir, "two.bin")); !os.IsNotExist(statErr) {
			t.Fatalf("expected corrupt restored file to be removed, statErr=%v", statErr)
		}
	})

	t.Run("rejects_truncated_file_blobs_missing_final_chunk", func(t *testing.T) {
		tmpDir := t.TempDir()
		srcDir := filepath.Join(tmpDir, "src")
		if err := os.MkdirAll(srcDir, 0755); err != nil {
			t.Fatalf("mkdir src: %v", err)
		}

		threeChunks := bytes.Repeat([]byte("chunk-data-"), 15000) // ~150 KiB = 3 chunks at 64 KiB
		if err := os.WriteFile(filepath.Join(srcDir, "three.bin"), threeChunks, 0644); err != nil {
			t.Fatalf("write three.bin: %v", err)
		}

		database, err := clientdb.InitClientDB(filepath.Join(tmpDir, "backup.db"))
		if err != nil {
			t.Fatalf("InitClientDB: %v", err)
		}
		defer database.Close()

		rpcMock := newMemBlobRPC()
		runTestBackupCycle(t, database, rpcMock, key, srcDir, blockSize, 1, true)

		verID := lookupVersionID(t, database, srcDir, "three.bin")
		if _, err := database.Exec("DELETE FROM file_blobs WHERE version_id = ? AND sequence = 2", verID); err != nil {
			t.Fatalf("delete final chunk row: %v", err)
		}

		restoreDir := filepath.Join(tmpDir, "restored")
		err = NewRestorer(database, rpcMock, key, restoreDir, false).Restore(ctx, srcDir, 0)
		if err == nil {
			t.Fatal("expected Restore to fail on truncated file_blobs, got nil")
		}
		if !strings.Contains(err.Error(), "size mismatch") {
			t.Fatalf("expected size mismatch error, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(restoreDir, "three.bin")); !os.IsNotExist(statErr) {
			t.Fatalf("expected truncated restored file to be removed, statErr=%v", statErr)
		}
	})

	t.Run("rejects_missing_all_file_blobs_for_non_empty_file", func(t *testing.T) {
		tmpDir := t.TempDir()
		srcDir := filepath.Join(tmpDir, "src")
		if err := os.MkdirAll(srcDir, 0755); err != nil {
			t.Fatalf("mkdir src: %v", err)
		}

		if err := os.WriteFile(filepath.Join(srcDir, "nonempty.txt"), []byte("must have at least one chunk"), 0644); err != nil {
			t.Fatalf("write nonempty.txt: %v", err)
		}

		database, err := clientdb.InitClientDB(filepath.Join(tmpDir, "backup.db"))
		if err != nil {
			t.Fatalf("InitClientDB: %v", err)
		}
		defer database.Close()

		rpcMock := newMemBlobRPC()
		runTestBackupCycle(t, database, rpcMock, key, srcDir, blockSize, 1, true)

		verID := lookupVersionID(t, database, srcDir, "nonempty.txt")
		if _, err := database.Exec("DELETE FROM file_blobs WHERE version_id = ?", verID); err != nil {
			t.Fatalf("delete all file_blobs: %v", err)
		}

		restoreDir := filepath.Join(tmpDir, "restored")
		err = NewRestorer(database, rpcMock, key, restoreDir, false).Restore(ctx, srcDir, 0)
		if err == nil {
			t.Fatal("expected Restore to fail when all file_blobs are missing, got nil")
		}
		if !strings.Contains(err.Error(), "size mismatch") {
			t.Fatalf("expected size mismatch error, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(restoreDir, "nonempty.txt")); !os.IsNotExist(statErr) {
			t.Fatalf("expected no 0-byte file on disk when chunks missing, statErr=%v", statErr)
		}
	})

	t.Run("verifies_empty_and_sparse_files_and_rejects_tampered_hash_plain", func(t *testing.T) {
		tmpDir := t.TempDir()
		srcDir := filepath.Join(tmpDir, "src")
		if err := os.MkdirAll(srcDir, 0755); err != nil {
			t.Fatalf("mkdir src: %v", err)
		}

		if err := os.WriteFile(filepath.Join(srcDir, "empty.txt"), nil, 0644); err != nil {
			t.Fatalf("write empty.txt: %v", err)
		}
		sparsePath := filepath.Join(srcDir, "sparse.raw")
		sf, err := os.Create(sparsePath)
		if err != nil {
			t.Fatalf("create sparse.raw: %v", err)
		}
		if _, err := sf.WriteAt(bytes.Repeat([]byte{0x11}, 512), 0); err != nil {
			t.Fatalf("write sparse header: %v", err)
		}
		if _, err := sf.WriteAt(bytes.Repeat([]byte{0x22}, 512), 4*blockSize); err != nil {
			t.Fatalf("write sparse middle: %v", err)
		}
		if err := sf.Truncate(8 * blockSize); err != nil {
			t.Fatalf("truncate sparse.raw: %v", err)
		}
		if err := sf.Close(); err != nil {
			t.Fatalf("close sparse.raw: %v", err)
		}

		database, err := clientdb.InitClientDB(filepath.Join(tmpDir, "backup.db"))
		if err != nil {
			t.Fatalf("InitClientDB: %v", err)
		}
		defer database.Close()

		rpcMock := newMemBlobRPC()
		runTestBackupCycle(t, database, rpcMock, key, srcDir, blockSize, 1, true)

		// 1. Intact restore of both empty.txt and multi-hole sparse.raw succeeds.
		okDir := filepath.Join(tmpDir, "restored_ok")
		if err := NewRestorer(database, rpcMock, key, okDir, false).Restore(ctx, srcDir, 0); err != nil {
			t.Fatalf("intact Restore of empty + sparse failed: %v", err)
		}

		// 2. Tamper hash_plain on empty.txt -> rejected before creating file.
		emptyVerID := lookupVersionID(t, database, srcDir, "empty.txt")
		if _, err := database.Exec("UPDATE file_versions SET hash_plain = 'deadbeef' WHERE id = ?", emptyVerID); err != nil {
			t.Fatalf("tamper empty.txt hash_plain: %v", err)
		}
		badEmptyDir := filepath.Join(tmpDir, "restored_bad_empty")
		err = NewRestorer(database, rpcMock, key, badEmptyDir, false).RestoreFile(ctx, filepath.Join(srcDir, "empty.txt"), 0, srcDir)
		if err == nil || !strings.Contains(err.Error(), "plaintext checksum") {
			t.Fatalf("expected plaintext checksum error for tampered empty.txt, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(badEmptyDir, "empty.txt")); !os.IsNotExist(statErr) {
			t.Fatalf("expected tampered empty.txt not to exist on disk, statErr=%v", statErr)
		}

		// 3. Tamper hash_plain on sparse.raw -> rejected and partial file deleted.
		sparseVerID := lookupVersionID(t, database, srcDir, "sparse.raw")
		if _, err := database.Exec("UPDATE file_versions SET hash_plain = 'cafebabe' WHERE id = ?", sparseVerID); err != nil {
			t.Fatalf("tamper sparse.raw hash_plain: %v", err)
		}
		badSparseDir := filepath.Join(tmpDir, "restored_bad_sparse")
		err = NewRestorer(database, rpcMock, key, badSparseDir, false).RestoreFile(ctx, filepath.Join(srcDir, "sparse.raw"), 0, srcDir)
		if err == nil || !strings.Contains(err.Error(), "plaintext checksum") {
			t.Fatalf("expected plaintext checksum error for tampered sparse.raw, got: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(badSparseDir, "sparse.raw")); !os.IsNotExist(statErr) {
			t.Fatalf("expected tampered sparse.raw to be removed from disk, statErr=%v", statErr)
		}
	})
}

// streamingMemRPC wraps memBlobRPC and implements StreamingDownloader using a
// single reusable buffer per call that is poisoned with 0xFF immediately after
// onBlob returns, proving Restorer never retains a borrowed buffer slice.
type streamingMemRPC struct {
	*memBlobRPC
	reverseOrder bool
	streamCalls  atomic.Int64
	activeCalls  atomic.Int64
	maxParallel  atomic.Int64
}

func (s *streamingMemRPC) DownloadItemsStreamed(ctx context.Context, hashes []string, onBlob func(hash string, data []byte) error) ([]string, error) {
	s.streamCalls.Add(1)
	cur := s.activeCalls.Add(1)
	for {
		prev := s.maxParallel.Load()
		if cur <= prev || s.maxParallel.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer s.activeCalls.Add(-1)

	type kv struct {
		hash string
		data []byte
	}
	s.mu.Lock()
	var found []kv
	var missing []string
	for _, h := range hashes {
		if b, ok := s.blobs[h]; ok {
			found = append(found, kv{hash: h, data: b})
		} else {
			missing = append(missing, h)
		}
	}
	s.mu.Unlock()

	if s.reverseOrder {
		for i, j := 0, len(found)-1; i < j; i, j = i+1, j-1 {
			found[i], found[j] = found[j], found[i]
		}
	}

	var reusedBuf []byte
	for _, item := range found {
		if cap(reusedBuf) < len(item.data) {
			reusedBuf = make([]byte, len(item.data))
		}
		buf := reusedBuf[:len(item.data)]
		copy(buf, item.data)
		if err := onBlob(item.hash, buf); err != nil {
			return nil, err
		}
		// Poison the shared buffer right after onBlob returns to catch aliasing bugs.
		for k := range buf {
			buf[k] = 0xFF
		}
	}
	return missing, nil
}

func TestRestorerConcurrentMultiFileAndStreamingEdgeCases(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	srcDir := filepath.Join(tmpDir, "src")
	if err := os.MkdirAll(filepath.Join(srcDir, "sub"), 0755); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}

	const blockSize = 64 * 1024
	key := bytes.Repeat([]byte{0x4B}, 32)

	// Create 12 multi-chunk files (mix of nested, compressed, empty, symlink, and
	// a file with >4 distinct repeated non-zero chunks in the same batch so chunkCache fills up).
	var repeatedFile bytes.Buffer
	distinctBlocks := make([][]byte, 6)
	for i := range distinctBlocks {
		b := make([]byte, blockSize)
		for j := range b {
			b[j] = byte((i*37 + j*13 + 7) & 0xff)
		}
		distinctBlocks[i] = b
	}
	// Batch 0 has 10 chunks: [B0, B1, B2, B3, B4, B5, B5, B4, B0, B1] -> B4/B5 exceed maxNonZeroCached=4!
	for _, idx := range []int{0, 1, 2, 3, 4, 5, 5, 4, 0, 1, 2, 3, 4, 5} {
		repeatedFile.Write(distinctBlocks[idx])
	}
	if err := os.WriteFile(filepath.Join(srcDir, "repeated_full_cache.bin"), repeatedFile.Bytes(), 0644); err != nil {
		t.Fatalf("write repeated_full_cache.bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "empty.txt"), nil, 0644); err != nil {
		t.Fatalf("write empty.txt: %v", err)
	}
	if err := os.Symlink("empty.txt", filepath.Join(srcDir, "link_empty")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	for i := 0; i < 10; i++ {
		sub := srcDir
		if i%2 == 0 {
			sub = filepath.Join(srcDir, "sub")
		}
		payload := bytes.Repeat([]byte(fmt.Sprintf("file-%02d-content-block-", i)), 12*1024)
		if err := os.WriteFile(filepath.Join(sub, fmt.Sprintf("file_%02d.dat", i)), payload, 0644); err != nil {
			t.Fatalf("write file_%02d: %v", i, err)
		}
	}

	database, err := clientdb.InitClientDB(filepath.Join(tmpDir, "backup.db"))
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer database.Close()

	baseRPC := newMemBlobRPC()
	// Backup 1: compressed=true; Backup 2: add an uncompressed file too (mixed mode).
	runTestBackupCycle(t, database, baseRPC, key, srcDir, blockSize, 1, true)
	rawPayload := bytes.Repeat([]byte("UNCOMPRESSED-MULTI-CHUNK-"), 15*1024)
	if err := os.WriteFile(filepath.Join(srcDir, "raw_uncompressed.bin"), rawPayload, 0644); err != nil {
		t.Fatalf("write raw_uncompressed.bin: %v", err)
	}
	runTestBackupCycle(t, database, baseRPC, key, srcDir, blockSize, 2, false)

	for _, reverse := range []bool{false, true} {
		name := "in_order"
		if reverse {
			name = "out_of_order"
		}
		t.Run(name, func(t *testing.T) {
			streamRPC := &streamingMemRPC{memBlobRPC: baseRPC, reverseOrder: reverse}
			restoreDir := filepath.Join(tmpDir, "restored_"+name)
			restorer := NewRestorer(database, streamRPC, key, restoreDir, false)
			restorer.SetWorkers(4)
			if err := restorer.Restore(ctx, srcDir, 0); err != nil {
				t.Fatalf("Restore (%s): %v", name, err)
			}
			if streamRPC.streamCalls.Load() == 0 {
				t.Fatalf("expected Restorer to use StreamingDownloader fast path")
			}

			rep, err := VerifyBackupAgainstDir(ctx, database, VerifyOptions{
				BackupRoot: srcDir,
				LocalDir:   restoreDir,
			})
			if err != nil {
				t.Fatalf("VerifyBackupAgainstDir (%s): %v", name, err)
			}
			if rep.ChangedCount != 0 || rep.MissingCount != 0 || rep.ExtraCount != 0 || rep.IdenticalCount != 14 {
				t.Fatalf("expected 14 identical restored entries (%s), got %+v", name, rep)
			}
		})
	}
}
