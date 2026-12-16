package client

import (
	"database/sql"
	"log"
	"os"
	"p2p-backup/internal/db"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

// CrawlMetrics tracks file/byte counts classified during a directory crawl.
type CrawlMetrics struct {
	DirsWalked     int64
	UnchangedFiles int64
	UnchangedBytes int64
	NewFiles       int64
	NewBytes       int64
	ChangedFiles   int64
	ChangedBytes   int64
	DeletedFiles   int64
	DeletedBytes   int64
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
	GlobalExcludes  []string            // exact file/dir paths excluded across all roots
	ScanThreads     int
	JobChan         chan<- FileJob
	CurrentBackupID int64
	Verbose         bool

	dirsWalked     atomic.Int64
	unchangedFiles atomic.Int64
	unchangedBytes atomic.Int64
	newFiles       atomic.Int64
	newBytes       atomic.Int64
	changedFiles   atomic.Int64
	changedBytes   atomic.Int64
	deletedFiles   atomic.Int64
	deletedBytes   atomic.Int64
}

// Metrics returns a snapshot of the files and bytes classified by the crawler.
func (c *Crawler) Metrics() CrawlMetrics {
	return CrawlMetrics{
		DirsWalked:     c.dirsWalked.Load(),
		UnchangedFiles: c.unchangedFiles.Load(),
		UnchangedBytes: c.unchangedBytes.Load(),
		NewFiles:       c.newFiles.Load(),
		NewBytes:       c.newBytes.Load(),
		ChangedFiles:   c.changedFiles.Load(),
		ChangedBytes:   c.changedBytes.Load(),
		DeletedFiles:   c.deletedFiles.Load(),
		DeletedBytes:   c.deletedBytes.Load(),
	}
}

// NewCrawler creates a new Crawler instance.
func NewCrawler(db *sql.DB, dbJobChan chan<- db.DBJob, backupDirs []string, jobChan chan<- FileJob, scanThreads int, verbose bool) *Crawler {
	if scanThreads <= 0 {
		scanThreads = 4
	}
	return &Crawler{
		DB:          db,
		DBJobChan:   dbJobChan,
		BackupDirs:  backupDirs,
		Excludes:    make(map[string][]string),
		ScanThreads: scanThreads,
		JobChan:     jobChan,
		Verbose:     verbose,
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

// isExcluded checks if a path matches any global or root-scoped exclusion patterns.
func (c *Crawler) isExcluded(path string) bool {
	for _, p := range c.GlobalExcludes {
		if path == p || strings.HasPrefix(path, p+string(os.PathSeparator)) {
			return true
		}
	}
	for root, patterns := range c.Excludes {
		if strings.HasPrefix(path, root) {
			for _, p := range patterns {
				// Simple prefix or exact match for now
				if path == p || strings.HasPrefix(path, p+string(os.PathSeparator)) {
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
	for name, entry := range fsFiles {
		info, err := entry.Info()
		if err != nil {
			continue // Skip files we can't stat
		}

		dbState, exists := dbFiles[name]
		fsMtime := info.ModTime().Unix()
		fsSize := info.Size()

		changed := false
		if exists {
			if fsMtime > dbState.Mtime {
				changed = true
			} else if info.Mode()&os.ModeSymlink != 0 {
				if target, rlErr := os.Readlink(filepath.Join(dirPath, name)); rlErr == nil && target != dbState.SymlinkTarget {
					changed = true
				}
			} else if dbState.SymlinkTarget != "" {
				// Replaced a symlink with a regular file (even within the same second)
				changed = true
			}
		}

		if !exists {
			c.newFiles.Add(1)
			c.newBytes.Add(fsSize)
			c.JobChan <- FileJob{
				DirPath:  dirPath,
				FileName: name,
				BackupID: c.CurrentBackupID,
				Deleted:  false,
			}
		} else if changed {
			c.changedFiles.Add(1)
			c.changedBytes.Add(fsSize)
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
