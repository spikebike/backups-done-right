package client

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"p2p-backup/internal/config"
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

func TestMatchExcludePattern(t *testing.T) {
	cases := []struct {
		path    string
		pattern string
		want    bool
	}{
		// Literal directory & descendant matching without sibling prefix bug
		{"/home/bill/models", "/home/bill/models", true},
		{"/home/bill/models/llama.gguf", "/home/bill/models", true},
		{"/home/bill/models_backup/a.txt", "/home/bill/models", false},

		// Basename globs
		{"/home/bill/docs/file.tmp", "*.tmp", true},
		{"/home/bill/docs/file.txt", "*.tmp", false},

		// Recursive ** patterns (matching real desktop browser caches)
		{"/home/bill/.cache/google-chrome/Default/Cache", "**/.cache", true},
		{"/home/bill/snap/firefox/common/.cache", "**/.cache", true},
		{"/home/bill/.config/google-chrome/Default/Service Worker/CacheStorage/foo", "**/CacheStorage", true},
		{"/home/bill/.cache/google-chrome/Default/Code Cache/js/abc", "**/Code Cache", true},
		{"/home/bill/snap/firefox/common/.mozilla/firefox/prof/storage/default/https+++teams.cloud.microsoft/cache", "**/storage/default/*/cache", true},
		{"/home/bill/snap/firefox/common/.mozilla/firefox/prof/storage/default/https+++teams.cloud.microsoft/cache/morgue/1", "**/storage/default/*/cache", true},
		// Should NOT match unrelated developer "cache" directories
		{"/home/bill/code/myproj/cache/main.go", "**/storage/default/*/cache", false},
		{"/home/bill/code/myproj/cache/main.go", "**/Cache", false},

		// Anchored glob with wildcard segment
		{"/home/bill/projects/app1/tmp/out.log", "/home/bill/projects/*/tmp", true},
		{"/home/bill/other/app1/tmp/out.log", "/home/bill/projects/*/tmp", false},
	}

	for _, tc := range cases {
		if got := MatchExcludePattern(tc.path, tc.pattern); got != tc.want {
			t.Errorf("MatchExcludePattern(%q, %q) = %v, want %v", tc.path, tc.pattern, got, tc.want)
		}
	}
}

func TestCrawlerCacheTagsGlobsAndChurn(t *testing.T) {
	root := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "backup.db")

	database, err := db.InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("InitClientDB failed: %v", err)
	}
	defer database.Close()

	mustWrite := func(rel string, data string) {
		t.Helper()
		full := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0755); err != nil {
			t.Fatalf("mkdir %s: %v", full, err)
		}
		if err := os.WriteFile(full, []byte(data), 0644); err != nil {
			t.Fatalf("write %s: %v", full, err)
		}
	}

	// Normal directories (one with many small files, one with one big file)
	mustWrite("docs/a.txt", "a")
	mustWrite("docs/b.txt", "b")
	mustWrite("docs/c.txt", "c")
	mustWrite("media/big.bin", string(make([]byte, 4096)))

	// Valid CACHEDIR.TAG directory -> should be skipped when ExcludeCaches=true
	mustWrite("valid_cache/CACHEDIR.TAG", "Signature: 8a477f597d28d172789f06886806bc55\n# created by app\n")
	mustWrite("valid_cache/junk.dat", "ignored")

	// Invalid CACHEDIR.TAG directory -> must NOT be skipped
	mustWrite("bogus_tag/CACHEDIR.TAG", "not a valid signature")
	mustWrite("bogus_tag/real.txt", "keepme")

	// .nobackup marker directory -> should be skipped when ExcludeCaches=true
	mustWrite("scratch/.nobackup", "")
	mustWrite("scratch/temp.dat", "ignored")

	// Browser cache matching DefaultDesktopCacheExcludes
	mustWrite("snap/firefox/common/.mozilla/firefox/abc/storage/default/https+++teams.cloud.microsoft/cache/blob1", "junk")
	mustWrite(".config/google-chrome/Default/Service Worker/CacheStorage/item1", "junk")
	mustWrite("docs/ignore.tmp", "tmpfile")

	runCrawl := func(excludeCaches bool) ([]string, CrawlMetrics, []DirChurnStat, []DirChurnStat) {
		jobChan := make(chan FileJob, 64)
		dbJobChan := make(chan db.DBJob, 64)
		done := db.StartDBWriter(database, dbJobChan)

		c := NewCrawler(database, dbJobChan, []string{root}, jobChan, 1, false)
		c.ExcludeCaches = excludeCaches
		c.AddGlobalExcludes(config.DefaultDesktopCacheExcludes())
		c.AddGlobalExcludes([]string{"*.tmp"})
		c.Start(1)

		var rels []string
		for job := range jobChan {
			rel, _ := filepath.Rel(root, filepath.Join(job.DirPath, job.FileName))
			rels = append(rels, filepath.ToSlash(rel))
		}
		close(dbJobChan)
		<-done
		sort.Strings(rels)
		byFiles, byBytes := c.TopChurnDirs(5)
		return rels, c.Metrics(), byFiles, byBytes
	}

	got, metrics, byFiles, byBytes := runCrawl(true)
	want := []string{
		"bogus_tag/CACHEDIR.TAG",
		"bogus_tag/real.txt",
		"docs/a.txt",
		"docs/b.txt",
		"docs/c.txt",
		"media/big.bin",
	}
	if len(got) != len(want) {
		t.Fatalf("crawled files = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("crawled[%d] = %q, want %q (all=%v)", i, got[i], want[i], got)
		}
	}
	if metrics.SkippedCacheDirs != 2 {
		t.Fatalf("expected SkippedCacheDirs=2 (valid_cache + scratch), got %d", metrics.SkippedCacheDirs)
	}
	if len(byFiles) == 0 || byFiles[0].Dir != filepath.Join(root, "docs") || byFiles[0].Files != 3 {
		t.Fatalf("expected top churn dir by files to be docs (3 files), got %+v", byFiles)
	}
	if len(byBytes) == 0 || byBytes[0].Dir != filepath.Join(root, "media") || byBytes[0].Bytes != 4096 {
		t.Fatalf("expected top churn dir by bytes to be media (4096 bytes), got %+v", byBytes)
	}

	// Disabling ExcludeCaches should crawl valid_cache and scratch too.
	gotAll, metricsNoCache, _, _ := runCrawl(false)
	if metricsNoCache.SkippedCacheDirs != 0 {
		t.Fatalf("expected SkippedCacheDirs=0 when ExcludeCaches=false, got %d", metricsNoCache.SkippedCacheDirs)
	}
	foundJunk := false
	foundScratch := false
	for _, r := range gotAll {
		if r == "valid_cache/junk.dat" {
			foundJunk = true
		}
		if r == "scratch/temp.dat" {
			foundScratch = true
		}
	}
	if !foundJunk || !foundScratch {
		t.Fatalf("expected cache-tagged dirs to be crawled when ExcludeCaches=false, got %v", gotAll)
	}
}

func TestQueryHistoricalChurn(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "backup.db")
	database, err := db.InitClientDB(dbPath)
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer database.Close()

	// Seed 2 recent backups and 1 old backup (60 days ago).
	_, err = database.Exec(`
		INSERT INTO backups (id, start_time, status) VALUES
			(1, datetime('now', '-60 days'), 'completed'),
			(2, datetime('now', '-2 days'), 'completed'),
			(3, datetime('now', '-1 days'), 'completed');
		INSERT INTO directories (id, full_path, first_seen, last_seen) VALUES
			(1, '/home/alice/.cache/noisy', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
			(2, '/home/alice/videos', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
			(3, '/home/alice/archive', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);
		INSERT INTO files (id, dir_id, filename) VALUES
			(1, 1, 'f1'), (2, 1, 'f2'), (3, 1, 'f3'),
			(4, 2, 'movie.mp4'),
			(5, 3, 'old.tar');
		INSERT INTO file_versions (file_id, backup_id, mtime, size, hash_plain) VALUES
			(1, 2, 1, 100, 'h1'), (1, 3, 2, 100, 'h2'),
			(2, 2, 1, 100, 'h3'), (2, 3, 2, 100, 'h4'),
			(3, 3, 2, 100, 'h5'),
			(4, 3, 2, 500000, 'h6'),
			(5, 1, 1, 900000, 'h7');
	`)
	if err != nil {
		t.Fatalf("seed db: %v", err)
	}

	ctx := context.Background()
	byVer, byBytes, err := QueryHistoricalChurn(database, ctx, "/home/alice", 30, 10)
	if err != nil {
		t.Fatalf("QueryHistoricalChurn(30d): %v", err)
	}
	if len(byVer) != 2 {
		t.Fatalf("expected 2 dirs within 30 days (old excluded), got %+v", byVer)
	}
	if byVer[0].Dir != "/home/alice/.cache/noisy" || byVer[0].Versions != 5 || byVer[0].UniqueFiles != 3 {
		t.Fatalf("unexpected top by versions: %+v", byVer[0])
	}
	if byBytes[0].Dir != "/home/alice/videos" || byBytes[0].TotalBytes != 500000 {
		t.Fatalf("unexpected top by bytes: %+v", byBytes[0])
	}

	// days=0 should include the 60-day-old archive directory.
	_, byBytesAll, err := QueryHistoricalChurn(database, ctx, "", 0, 10)
	if err != nil {
		t.Fatalf("QueryHistoricalChurn(all): %v", err)
	}
	if len(byBytesAll) != 3 || byBytesAll[0].Dir != "/home/alice/archive" {
		t.Fatalf("expected /home/alice/archive at top with days=0, got %+v", byBytesAll)
	}
}

func TestCrawlerDetectsSizeOlderMtimeSubSecondAndTypeChanges(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	srcDir := filepath.Join(tmpDir, "src")
	if err := os.MkdirAll(srcDir, 0755); err != nil {
		t.Fatalf("mkdir src: %v", err)
	}

	writeWithTime := func(name string, data []byte, mod time.Time) {
		t.Helper()
		p := filepath.Join(srcDir, name)
		if err := os.WriteFile(p, data, 0644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		if err := os.Chtimes(p, mod, mod); err != nil {
			t.Fatalf("chtimes %s: %v", name, err)
		}
	}

	tBase := time.Unix(1700003600, 0)
	tExact := time.Unix(1700000400, 250_000_000)
	tSubsec1 := time.Unix(1700000500, 100_000_000)
	tSubsec2 := time.Unix(1700000500, 750_000_000)
	tLegacy := time.Unix(1700000600, 456_789_000)

	writeWithTime("unchanged.txt", []byte("stay-same"), tExact)
	writeWithTime("older_mtime.txt", []byte("AAAA"), tBase)
	writeWithTime("size_only.txt", []byte("1234"), tExact)
	writeWithTime("subsec_same_size.txt", []byte("aaaa"), tSubsec1)
	writeWithTime("file_to_link.txt", []byte("regular"), tExact)
	writeWithTime("legacy_migrated.txt", []byte("legacy"), tLegacy)

	database, err := db.InitClientDB(filepath.Join(tmpDir, "backup.db"))
	if err != nil {
		t.Fatalf("InitClientDB: %v", err)
	}
	defer database.Close()

	key := bytes.Repeat([]byte{0x61}, 32)
	rpcMock := newMemBlobRPC()

	// Backup #1: capture baseline snapshot.
	runTestBackupCycle(t, database, rpcMock, key, srcDir, 64*1024, 1, true)

	// Simulate a pre-migration file_versions row (mtime_ns = -1) for legacy_migrated.txt
	// while leaving the file on disk untouched with non-zero nanoseconds.
	if _, err := database.Exec(`
		UPDATE file_versions SET mtime_ns = -1
		WHERE file_id = (SELECT id FROM files WHERE filename = 'legacy_migrated.txt')
	`); err != nil {
		t.Fatalf("simulate legacy mtime_ns=-1: %v", err)
	}

	// Mutate 4 files in distinct edge cases while leaving unchanged.txt & legacy_migrated.txt intact:
	// 1. Same size, OLDER mtime (e.g. tar -xf / cp -p / git checkout)
	writeWithTime("older_mtime.txt", []byte("BBBB"), tBase.Add(-time.Hour))
	// 2. Different size, IDENTICAL mtime + mtime_ns
	writeWithTime("size_only.txt", []byte("12345678"), tExact)
	// 3. Same size, SAME Unix second, different nanosecond
	writeWithTime("subsec_same_size.txt", []byte("bbbb"), tSubsec2)
	// 4. Regular file replaced with a symlink
	linkPath := filepath.Join(srcDir, "file_to_link.txt")
	if err := os.Remove(linkPath); err != nil {
		t.Fatalf("remove file_to_link.txt: %v", err)
	}
	if err := os.Symlink("unchanged.txt", linkPath); err != nil {
		t.Fatalf("symlink file_to_link.txt: %v", err)
	}

	// Run Backup #2 and inspect exact Crawler metrics.
	dbJobChan := make(chan db.DBJob, 512)
	dbDone := db.StartDBWriter(database, dbJobChan)
	resCh := make(chan db.DBResult, 1)
	dbJobChan <- db.DBJob{
		Query:      "INSERT INTO backups (id, start_time, status) VALUES (2, CURRENT_TIMESTAMP, 'running')",
		ResultChan: resCh,
	}
	if r := <-resCh; r.Err != nil {
		t.Fatalf("insert backup 2: %v", r.Err)
	}

	jobChan := make(chan FileJob, 32)
	uploadChan := make(chan UploadJob, 64)
	archiveChan := make(chan FileArchive, 32)
	stats := NewBackupStats()

	crawler := NewCrawler(database, dbJobChan, []string{srcDir}, jobChan, 1, false)
	uploader := NewUploader(dbJobChan, uploadChan, rpcMock, 1, 10, false, false, 2, stats)
	stateManager := NewStateManager(database, dbJobChan, archiveChan, false)
	cryptoPool := NewCryptoPool(key, 2, uploadChan, archiveChan, false, true, stats, 10, 1)
	cryptoPool.SetBlockSize(64 * 1024)

	go stateManager.Start()
	uploader.Start()
	cryptoPool.Start(jobChan)
	crawler.Start(2)
	cryptoPool.Wait()
	close(uploadChan)
	close(archiveChan)
	uploader.Wait()
	stateManager.Wait()
	if _, err := uploader.RollbackFailedUploads(); err != nil {
		t.Fatalf("RollbackFailedUploads: %v", err)
	}
	finCh := make(chan db.DBResult, 1)
	dbJobChan <- db.DBJob{
		Query:      "UPDATE backups SET end_time = CURRENT_TIMESTAMP, status = 'completed' WHERE id = 2",
		ResultChan: finCh,
	}
	if r := <-finCh; r.Err != nil {
		t.Fatalf("complete backup 2: %v", r.Err)
	}
	close(dbJobChan)
	<-dbDone

	m := crawler.Metrics()
	if m.UnchangedFiles != 2 || m.ChangedFiles != 4 || m.NewFiles != 0 || m.DeletedFiles != 0 {
		t.Fatalf("unexpected crawl metrics: unchanged=%d (want 2), changed=%d (want 4), new=%d (want 0), deleted=%d (want 0)",
			m.UnchangedFiles, m.ChangedFiles, m.NewFiles, m.DeletedFiles)
	}

	// Restore Backup #2 and confirm all 6 entries match disk and sub-second mtime is preserved.
	restoreDir := filepath.Join(tmpDir, "restored")
	if err := NewRestorer(database, rpcMock, key, restoreDir, false).Restore(ctx, srcDir, 0); err != nil {
		t.Fatalf("Restore backup #2 failed: %v", err)
	}

	rep, err := VerifyBackupAgainstDir(ctx, database, VerifyOptions{
		BackupRoot: srcDir,
		LocalDir:   restoreDir,
	})
	if err != nil {
		t.Fatalf("VerifyBackupAgainstDir: %v", err)
	}
	if rep.IdenticalCount != 6 || rep.ChangedCount != 0 || rep.MissingCount != 0 || rep.ExtraCount != 0 {
		t.Fatalf("expected all 6 restored entries identical, got %+v", rep)
	}

	st, err := os.Stat(filepath.Join(restoreDir, "subsec_same_size.txt"))
	if err != nil {
		t.Fatalf("stat restored subsec_same_size.txt: %v", err)
	}
	if st.ModTime().Unix() != tSubsec2.Unix() || st.ModTime().Nanosecond() != tSubsec2.Nanosecond() {
		t.Fatalf("restored sub-second mtime = %v, want %v", st.ModTime(), tSubsec2)
	}
}
