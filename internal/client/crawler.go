package client

import (
	"database/sql"
	"fmt"
	"io"
	"log"
	"os"
	"p2p-backup/internal/db"
	stdpath "path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// cacheDirTagSignature is the standard 43-byte header defined by the
// Cache Directory Tagging Specification (https://bford.info/cachedir/).
const cacheDirTagSignature = "Signature: 8a477f597d28d172789f06886806bc55"

// DirChurnStat summarizes new/changed file churn observed in a single directory.
type DirChurnStat struct {
	Dir   string
	Files int64
	Bytes int64
}

// CrawlMetrics tracks file/byte counts classified during a directory crawl.
type CrawlMetrics struct {
	DirsWalked       int64
	SkippedCacheDirs int64
	UnchangedFiles   int64
	UnchangedBytes   int64
	NewFiles         int64
	NewBytes         int64
	ChangedFiles     int64
	ChangedBytes     int64
	DeletedFiles     int64
	DeletedBytes     int64
}

// TotalFiles returns all live files found on disk (unchanged + new + changed).
func (m CrawlMetrics) TotalFiles() int64 {
	return m.UnchangedFiles + m.NewFiles + m.ChangedFiles
}

// TotalBytes returns the total size of all live files found on disk.
func (m CrawlMetrics) TotalBytes() int64 {
	return m.UnchangedBytes + m.NewBytes + m.ChangedBytes
}

// FileJob represents a file that needs to be processed (either backed up or marked deleted).
type FileJob struct {
	DirPath  string
	FileName string
	BackupID int64
	Deleted  bool
}

// Crawler is responsible for walking the filesystem and finding files to backup.
type Crawler struct {
	DB              *sql.DB
	DBJobChan       chan<- db.DBJob
	BackupDirs      []string
	Excludes        map[string][]string // rootDir -> patterns
	GlobalExcludes  []string            // paths or glob patterns excluded across all roots
	ExcludeCaches   bool                // Skip directories containing valid CACHEDIR.TAG or .nobackup (default true)
	ScanThreads     int
	JobChan         chan<- FileJob
	CurrentBackupID int64
	Verbose         bool

	dirsWalked       atomic.Int64
	skippedCacheDirs atomic.Int64
	unchangedFiles   atomic.Int64
	unchangedBytes   atomic.Int64
	newFiles         atomic.Int64
	newBytes         atomic.Int64
	changedFiles     atomic.Int64
	changedBytes     atomic.Int64
	deletedFiles     atomic.Int64
	deletedBytes     atomic.Int64

	churnMu  sync.Mutex
	dirChurn map[string]DirChurnStat
}

// Metrics returns a snapshot of the files and bytes classified by the crawler.
func (c *Crawler) Metrics() CrawlMetrics {
	return CrawlMetrics{
		DirsWalked:       c.dirsWalked.Load(),
		SkippedCacheDirs: c.skippedCacheDirs.Load(),
		UnchangedFiles:   c.unchangedFiles.Load(),
		UnchangedBytes:   c.unchangedBytes.Load(),
		NewFiles:         c.newFiles.Load(),
		NewBytes:         c.newBytes.Load(),
		ChangedFiles:     c.changedFiles.Load(),
		ChangedBytes:     c.changedBytes.Load(),
		DeletedFiles:     c.deletedFiles.Load(),
		DeletedBytes:     c.deletedBytes.Load(),
	}
}

// TopChurnDirs returns the top directories by new+changed file count and by
// new+changed bytes observed during this crawl.
func (c *Crawler) TopChurnDirs(limit int) (byFiles []DirChurnStat, byBytes []DirChurnStat) {
	if limit <= 0 {
		limit = 10
	}
	c.churnMu.Lock()
	all := make([]DirChurnStat, 0, len(c.dirChurn))
	for _, st := range c.dirChurn {
		if st.Files > 0 {
			all = append(all, st)
		}
	}
	c.churnMu.Unlock()

	if len(all) == 0 {
		return nil, nil
	}

	byFiles = append([]DirChurnStat(nil), all...)
	sort.Slice(byFiles, func(i, j int) bool {
		if byFiles[i].Files != byFiles[j].Files {
			return byFiles[i].Files > byFiles[j].Files
		}
		if byFiles[i].Bytes != byFiles[j].Bytes {
			return byFiles[i].Bytes > byFiles[j].Bytes
		}
		return byFiles[i].Dir < byFiles[j].Dir
	})
	if len(byFiles) > limit {
		byFiles = byFiles[:limit]
	}

	byBytes = append([]DirChurnStat(nil), all...)
	sort.Slice(byBytes, func(i, j int) bool {
		if byBytes[i].Bytes != byBytes[j].Bytes {
			return byBytes[i].Bytes > byBytes[j].Bytes
		}
		if byBytes[i].Files != byBytes[j].Files {
			return byBytes[i].Files > byBytes[j].Files
		}
		return byBytes[i].Dir < byBytes[j].Dir
	})
	if len(byBytes) > limit {
		byBytes = byBytes[:limit]
	}

	return byFiles, byBytes
}

// PrintTopChurnDirs writes a concise summary of the highest-churn directories
// (by changed file count and by bytes) to w.
func PrintTopChurnDirs(w io.Writer, byFiles, byBytes []DirChurnStat) {
	if len(byFiles) == 0 && len(byBytes) == 0 {
		return
	}
	if len(byFiles) > 0 {
		fmt.Fprintln(w, "Top Churn Directories (by new/changed files):")
		for _, st := range byFiles {
			fmt.Fprintf(w, "  %8d files (%10s)  %s\n", st.Files, formatBytes(st.Bytes), st.Dir)
		}
	}
	if len(byBytes) > 0 {
		fmt.Fprintln(w, "Top Churn Directories (by new/changed bytes):")
		for _, st := range byBytes {
			fmt.Fprintf(w, "  %10s (%8d files)  %s\n", formatBytes(st.Bytes), st.Files, st.Dir)
		}
	}
}

// NewCrawler creates a new Crawler instance.
func NewCrawler(db *sql.DB, dbJobChan chan<- db.DBJob, backupDirs []string, jobChan chan<- FileJob, scanThreads int, verbose bool) *Crawler {
	if scanThreads <= 0 {
		scanThreads = 4
	}
	return &Crawler{
		DB:            db,
		DBJobChan:     dbJobChan,
		BackupDirs:    backupDirs,
		Excludes:      make(map[string][]string),
		ExcludeCaches: true,
		ScanThreads:   scanThreads,
		JobChan:       jobChan,
		Verbose:       verbose,
		dirChurn:      make(map[string]DirChurnStat),
	}
}

// AddGlobalExcludes appends global exclude paths or glob patterns (e.g. "**/.cache").
func (c *Crawler) AddGlobalExcludes(patterns []string) {
	for _, p := range patterns {
		if strings.TrimSpace(p) != "" {
			c.GlobalExcludes = append(c.GlobalExcludes, p)
		}
	}
}

// SetExcludes sets the exclusion patterns for a specific root directory.
func (c *Crawler) SetExcludes(rootDir string, patterns []string) {
	c.Excludes[rootDir] = patterns
}

// ExcludeSQLiteDB excludes a SQLite database file and its WAL/SHM/journal sidecar
// files from crawling across all roots (prevents a client from backing up its own
// actively-written backup.db during a crawl; a clean checkpointed copy is uploaded
// separately at the end of the backup as a special recovery blob).
func (c *Crawler) ExcludeSQLiteDB(dbPath string) {
	if dbPath == "" || dbPath == ":memory:" {
		return
	}
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		absPath = filepath.Clean(dbPath)
	}
	c.GlobalExcludes = append(c.GlobalExcludes,
		absPath,
		absPath+"-wal",
		absPath+"-shm",
		absPath+"-journal",
	)
}

// HasGlobMeta reports whether pattern contains wildcard glob metacharacters.
func HasGlobMeta(pattern string) bool {
	return strings.ContainsAny(pattern, "*?[")
}

// MatchExcludePattern checks whether fullPath matches an exclude rule.
// Supports:
//   - Literal paths (exact match or descendant directory prefix)
//   - Basename globs without path separators (e.g. "*.tmp", "*.swp")
//   - Multi-segment / recursive "**" globs (e.g. "**/.cache", "**/Code Cache",
//     "**/storage/default/*/cache")
func MatchExcludePattern(fullPath, pattern string) bool {
	if pattern == "" {
		return false
	}
	normPath := filepath.ToSlash(filepath.Clean(fullPath))
	normPat := filepath.ToSlash(pattern)
	if len(normPat) > 1 {
		normPat = strings.TrimRight(normPat, "/")
	}

	if !HasGlobMeta(normPat) {
		return normPath == normPat || strings.HasPrefix(normPath, normPat+"/")
	}

	if !strings.Contains(normPat, "/") {
		ok, err := stdpath.Match(normPat, stdpath.Base(normPath))
		return err == nil && ok
	}

	pathSegs := splitSlashSegments(normPath)
	patSegs := splitSlashSegments(normPat)
	return matchPathSegments(pathSegs, patSegs)
}

func splitSlashSegments(p string) []string {
	raw := strings.Split(strings.Trim(p, "/"), "/")
	out := make([]string, 0, len(raw))
	for _, s := range raw {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func matchPathSegments(pathSegs, patSegs []string) bool {
	if len(patSegs) == 0 {
		return true // Matched path itself or an ancestor directory
	}
	if patSegs[0] == "**" {
		for len(patSegs) > 1 && patSegs[1] == "**" {
			patSegs = patSegs[1:]
		}
		if len(patSegs) == 1 {
			return true
		}
		for i := 0; i <= len(pathSegs); i++ {
			if matchPathSegments(pathSegs[i:], patSegs[1:]) {
				return true
			}
		}
		return false
	}
	if len(pathSegs) == 0 {
		return false
	}
	ok, err := stdpath.Match(patSegs[0], pathSegs[0])
	if err != nil || !ok {
		return false
	}
	return matchPathSegments(pathSegs[1:], patSegs[1:])
}

// isCacheTaggedDir checks whether entries contains a ".nobackup" marker or a
// valid Cache Directory Tagging Spec "CACHEDIR.TAG" file.
func isCacheTaggedDir(dirPath string, entries []os.DirEntry) (bool, string) {
	for _, entry := range entries {
		name := entry.Name()
		if name == ".nobackup" {
			return true, ".nobackup"
		}
		if name == "CACHEDIR.TAG" && !entry.IsDir() {
			f, err := os.Open(filepath.Join(dirPath, name))
			if err != nil {
				continue
			}
			var buf [len(cacheDirTagSignature)]byte
			n, _ := io.ReadFull(f, buf[:])
			_ = f.Close()
			if n == len(cacheDirTagSignature) && string(buf[:]) == cacheDirTagSignature {
				return true, "CACHEDIR.TAG"
			}
		}
	}
	return false, ""
}

// isExcluded checks if a path matches any global or root-scoped exclusion patterns.
func (c *Crawler) isExcluded(path string) bool {
	for _, p := range c.GlobalExcludes {
		if MatchExcludePattern(path, p) {
			return true
		}
	}
	sep := string(os.PathSeparator)
	for root, patterns := range c.Excludes {
		if path == root || strings.HasPrefix(path, root+sep) || root == sep {
			for _, p := range patterns {
				if MatchExcludePattern(path, p) {
					return true
				}
			}
		}
	}
	return false
}

// Start begins the crawling process across all configured directories.
func (c *Crawler) Start(backupID int64) {
	if c.Verbose {
		log.Printf("Crawler launching %d parallel scanner threads", c.ScanThreads)
	}

	c.CurrentBackupID = backupID
	log.Printf("Started backup job #%d", c.CurrentBackupID)

	dirQueue := make(chan string, 10000)
	var wg sync.WaitGroup

	// Spawn scanner workers
	for i := 0; i < c.ScanThreads; i++ {
		go c.crawlerWorker(dirQueue, &wg)
	}

	for _, dir := range c.BackupDirs {
		if c.isExcluded(dir) {
			if c.Verbose {
				log.Printf("Skipping excluded root directory: %s", dir)
			}
			continue
		}
		log.Printf("Syncing directory root: %s", dir)
		wg.Add(1)
		dirQueue <- dir
	}

	wg.Wait()
	close(dirQueue)

	// Close the channel to signal workers that scanning is complete
	close(c.JobChan)
	log.Printf("Crawler backup indexing complete. Job channel closed.")
}

func (c *Crawler) crawlerWorker(dirQueue chan string, wg *sync.WaitGroup) {
	for dirPath := range dirQueue {
		subDirs := c.syncDirectory(dirPath)
		for _, sd := range subDirs {
			wg.Add(1)
			go func(d string) {
				dirQueue <- d
			}(sd)
		}
		wg.Done()
	}
}

// syncDirectory compares the filesystem state with the database state for a single directory.
// Returns a slice of found subdirectories to be enqueued.
func (c *Crawler) syncDirectory(dirPath string) []string {
	c.dirsWalked.Add(1)
	var subDirs []string

	// 1. Fetch DB state for this directory by joining on full_path (100% read-only)
	dbFiles, err := getDirectoryFileStates(c.DB, dirPath)
	if err != nil {
		log.Printf("DB query error for %s: %v", dirPath, err)
		return nil
	}

	// 2. Read filesystem state
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		log.Printf("Failed to read dir %s: %v", dirPath, err)
		return nil
	}

	// Honor CACHEDIR.TAG (Cache Directory Tagging Spec) and .nobackup markers.
	if c.ExcludeCaches {
		if tagged, marker := isCacheTaggedDir(dirPath, entries); tagged {
			c.skippedCacheDirs.Add(1)
			if c.Verbose {
				log.Printf("Skipping cache/excluded directory (%s): %s", marker, dirPath)
			}
			return nil
		}
	}

	fsFiles := make(map[string]os.DirEntry)
	for _, entry := range entries {
		fullPath := filepath.Join(dirPath, entry.Name())
		if c.isExcluded(fullPath) {
			continue
		}

		if entry.IsDir() {
			subDirs = append(subDirs, fullPath)
		} else {
			typ := entry.Type()
			// Only back up regular files and symbolic links; skip FIFOs/named pipes,
			// Unix sockets, and device nodes so os.Open never hangs or errors on them.
			if typ.IsRegular() || typ&os.ModeSymlink != 0 {
				fsFiles[entry.Name()] = entry
			}
		}
	}

	// 3. Compare FS vs DB (Find new, changed, or unchanged files)
	var dirNewChangedFiles int64
	var dirNewChangedBytes int64
	for name, entry := range fsFiles {
		info, err := entry.Info()
		if err != nil {
			continue // Skip files we can't stat
		}

		dbState, exists := dbFiles[name]
		fsMtime := info.ModTime().Unix()
		fsMtimeNs := int64(info.ModTime().Nanosecond())
		fsSize := info.Size()
		isSymlink := info.Mode()&os.ModeSymlink != 0

		changed := false
		if exists {
			wasSymlink := dbState.SymlinkTarget != ""
			if isSymlink != wasSymlink {
				// Replaced a symlink with a regular file or vice versa
				changed = true
			} else if fsMtime != dbState.Mtime || (dbState.MtimeNs >= 0 && fsMtimeNs != dbState.MtimeNs) {
				// Newer or older mtime (e.g. tar/cp -p/git checkout) or sub-second modification
				changed = true
			} else if isSymlink {
				if target, rlErr := os.Readlink(filepath.Join(dirPath, name)); rlErr == nil && target != dbState.SymlinkTarget {
					changed = true
				}
			} else if fsSize != dbState.Size {
				// Size changed even with identical mtime
				changed = true
			}
		}

		if !exists {
			c.newFiles.Add(1)
			c.newBytes.Add(fsSize)
			dirNewChangedFiles++
			dirNewChangedBytes += fsSize
			c.JobChan <- FileJob{
				DirPath:  dirPath,
				FileName: name,
				BackupID: c.CurrentBackupID,
				Deleted:  false,
			}
		} else if changed {
			c.changedFiles.Add(1)
			c.changedBytes.Add(fsSize)
			dirNewChangedFiles++
			dirNewChangedBytes += fsSize
			c.JobChan <- FileJob{
				DirPath:  dirPath,
				FileName: name,
				BackupID: c.CurrentBackupID,
				Deleted:  false,
			}
		} else {
			c.unchangedFiles.Add(1)
			c.unchangedBytes.Add(fsSize)
		}
	}

	if dirNewChangedFiles > 0 {
		c.churnMu.Lock()
		c.dirChurn[dirPath] = DirChurnStat{
			Dir:   dirPath,
			Files: dirNewChangedFiles,
			Bytes: dirNewChangedBytes,
		}
		c.churnMu.Unlock()
	}

	// 4. Compare DB vs FS (Find deleted files)
	for name, dbState := range dbFiles {
		if _, exists := fsFiles[name]; !exists {
			c.deletedFiles.Add(1)
			c.deletedBytes.Add(dbState.Size)
			// Mark as deleted in state manager later
			c.JobChan <- FileJob{
				DirPath:  dirPath,
				FileName: name,
				BackupID: c.CurrentBackupID,
				Deleted:  true,
			}
		}
	}

	return subDirs
}
