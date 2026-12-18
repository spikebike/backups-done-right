package client

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"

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
