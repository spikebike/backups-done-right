package client

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"lukechampine.com/blake3"
)

// VerifyDiffKind classifies a discrepancy between a backup snapshot and a local directory.
type VerifyDiffKind string

const (
	VerifyMissing VerifyDiffKind = "missing"
	VerifyChanged VerifyDiffKind = "changed"
	VerifyExtra   VerifyDiffKind = "extra"
)

// VerifyDiff describes one file that differs between the backup snapshot and disk.
type VerifyDiff struct {
	RelPath    string
	Kind       VerifyDiffKind
	Reason     string
	BackupSize int64
	LocalSize  int64
}

// VerifyReport summarizes the comparison of a backup snapshot against a directory on disk.
type VerifyReport struct {
	BackupID       int64
	BackupRoot     string
	LocalDir       string
	IdenticalCount int
	MissingCount   int
	ChangedCount   int
	ExtraCount     int
	Diffs          []VerifyDiff
}

// VerifyOptions configures VerifyBackupAgainstDir.
type VerifyOptions struct {
	BackupID        int64  // 0 = latest backup in database
	BackupRoot      string // Directory path as stored in backup.db (defaults to LocalDir)
	LocalDir        string // Directory on disk to compare against
	ExcludeSQLiteDB string // Optional client backup.db path (and WAL/SHM/journal sidecars) to ignore
}

type expectedBackupFile struct {
	RelPath       string
	FullPath      string
	Size          int64
	PlainHash     string
	SymlinkTarget string
}

// VerifyBackupAgainstDir compares files recorded in backup.db (as of opts.BackupID,
// or the latest backup when 0) under opts.BackupRoot against the files currently on
// disk under opts.LocalDir using full-file BLAKE3 content checksums.
func VerifyBackupAgainstDir(ctx context.Context, database *sql.DB, opts VerifyOptions) (*VerifyReport, error) {
	if opts.LocalDir == "" {
		return nil, fmt.Errorf("local directory path is required")
	}

	absLocalDir, err := filepath.Abs(opts.LocalDir)
	if err != nil {
		return nil, fmt.Errorf("resolve local directory %q: %w", opts.LocalDir, err)
	}
	absLocalDir = filepath.Clean(absLocalDir)

	localInfo, err := os.Stat(absLocalDir)
	if err != nil {
		return nil, fmt.Errorf("access local directory %q: %w", absLocalDir, err)
	}
	if !localInfo.IsDir() {
		return nil, fmt.Errorf("%q is not a directory", absLocalDir)
	}

	backupRoot := opts.BackupRoot
	if backupRoot == "" {
		backupRoot = absLocalDir
	} else {
		backupRoot, err = filepath.Abs(backupRoot)
		if err != nil {
			return nil, fmt.Errorf("resolve backup root %q: %w", opts.BackupRoot, err)
		}
		backupRoot = filepath.Clean(backupRoot)
	}

	// Validate or resolve backup ID.
	resolvedBackupID := opts.BackupID
	if resolvedBackupID > 0 {
		var exists int
		if err := database.QueryRowContext(ctx, "SELECT COUNT(*) FROM backups WHERE id = ?", resolvedBackupID).Scan(&exists); err != nil {
			return nil, fmt.Errorf("query backup #%d: %w", resolvedBackupID, err)
		}
		if exists == 0 {
			return nil, fmt.Errorf("backup #%d not found in local database (run 'client backup --list' to see available backups)", resolvedBackupID)
		}
	} else {
		if err := database.QueryRowContext(ctx, "SELECT COALESCE(MAX(id), 0) FROM backups").Scan(&resolvedBackupID); err != nil {
			return nil, fmt.Errorf("query latest backup: %w", err)
		}
		if resolvedBackupID == 0 {
			return nil, fmt.Errorf("no backups found in local database")
		}
	}

	// Fetch expected files under backupRoot as of the requested backup.
	expectedFiles, err := queryBackupTreeFiles(ctx, database, backupRoot, opts.BackupID)
	if err != nil {
		return nil, err
	}
	if len(expectedFiles) == 0 {
		return nil, fmt.Errorf("no backed-up files found under %q for backup #%d (hint: run 'client ls' to inspect paths, or pass '<backed_up_dir> <local_dir>' when comparing a restored folder)", backupRoot, resolvedBackupID)
	}

	// Build lookup map keyed by normalized relative path.
	expectedMap := make(map[string]expectedBackupFile, len(expectedFiles))
	expectedOrder := make([]string, 0, len(expectedFiles))
	for _, ef := range expectedFiles {
		rel, err := filepath.Rel(backupRoot, ef.FullPath)
		if err != nil || rel == "." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || rel == ".." {
			continue
		}
		ef.RelPath = filepath.ToSlash(rel)
		expectedMap[ef.RelPath] = ef
		expectedOrder = append(expectedOrder, ef.RelPath)
	}
	sort.Strings(expectedOrder)

	// Build excluded SQLite paths set so backup.db sidecars aren't reported as extra files.
	excludedSet := make(map[string]struct{})
	if opts.ExcludeSQLiteDB != "" && opts.ExcludeSQLiteDB != ":memory:" {
		absDB, err := filepath.Abs(opts.ExcludeSQLiteDB)
		if err != nil {
			absDB = filepath.Clean(opts.ExcludeSQLiteDB)
		}
		for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
			excludedSet[absDB+suffix] = struct{}{}
		}
	}

	report := &VerifyReport{
		BackupID:   resolvedBackupID,
		BackupRoot: backupRoot,
		LocalDir:   absLocalDir,
	}

	// Walk local directory to identify extra (untracked) files on disk.
	err = filepath.WalkDir(absLocalDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() {
			return nil
		}
		if typ := d.Type(); !typ.IsRegular() && typ&os.ModeSymlink == 0 {
			return nil // Skip FIFOs, sockets, and device nodes
		}
		if _, skip := excludedSet[path]; skip {
			return nil
		}
		rel, err := filepath.Rel(absLocalDir, path)
		if err != nil {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if _, ok := expectedMap[relSlash]; !ok {
			var size int64
			if info, statErr := d.Info(); statErr == nil {
				size = info.Size()
			}
			report.ExtraCount++
			report.Diffs = append(report.Diffs, VerifyDiff{
				RelPath:   relSlash,
				Kind:      VerifyExtra,
				Reason:    "present locally, not in backup",
				LocalSize: size,
			})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk local directory %q: %w", absLocalDir, err)
	}

	// Compare every backed-up file against disk (size check + full-file BLAKE3).
	emptyHash := hex.EncodeToString(blake3.New(32, nil).Sum(nil))
	copyBuf := make([]byte, 128*1024)

	for _, relSlash := range expectedOrder {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		exp := expectedMap[relSlash]
		localPath := filepath.Join(absLocalDir, filepath.FromSlash(relSlash))

		info, err := os.Lstat(localPath)
		if err != nil {
			if os.IsNotExist(err) {
				report.MissingCount++
				report.Diffs = append(report.Diffs, VerifyDiff{
					RelPath:    relSlash,
					Kind:       VerifyMissing,
					Reason:     "missing on disk",
					BackupSize: exp.Size,
				})
			} else {
				report.ChangedCount++
				report.Diffs = append(report.Diffs, VerifyDiff{
					RelPath:    relSlash,
					Kind:       VerifyChanged,
					Reason:     fmt.Sprintf("cannot lstat: %v", err),
					BackupSize: exp.Size,
				})
			}
			continue
		}

		isSymlink := info.Mode()&os.ModeSymlink != 0
		if exp.SymlinkTarget != "" {
			if !isSymlink {
				report.ChangedCount++
				report.Diffs = append(report.Diffs, VerifyDiff{
					RelPath:    relSlash,
					Kind:       VerifyChanged,
					Reason:     "expected symlink, found non-symlink",
					BackupSize: exp.Size,
					LocalSize:  info.Size(),
				})
				continue
			}
			actualTarget, rlErr := os.Readlink(localPath)
			if rlErr != nil {
				report.ChangedCount++
				report.Diffs = append(report.Diffs, VerifyDiff{
					RelPath:    relSlash,
					Kind:       VerifyChanged,
					Reason:     fmt.Sprintf("readlink error: %v", rlErr),
					BackupSize: exp.Size,
				})
				continue
			}
			if actualTarget == exp.SymlinkTarget {
				report.IdenticalCount++
			} else {
				report.ChangedCount++
				report.Diffs = append(report.Diffs, VerifyDiff{
					RelPath:    relSlash,
					Kind:       VerifyChanged,
					Reason:     fmt.Sprintf("symlink target mismatch (backup=%q, local=%q)", exp.SymlinkTarget, actualTarget),
					BackupSize: exp.Size,
					LocalSize:  int64(len(actualTarget)),
				})
			}
			continue
		}

		if isSymlink {
			report.ChangedCount++
			report.Diffs = append(report.Diffs, VerifyDiff{
				RelPath:    relSlash,
				Kind:       VerifyChanged,
				Reason:     "expected regular file, found symlink",
				BackupSize: exp.Size,
				LocalSize:  info.Size(),
			})
			continue
		}

		if info.IsDir() {
			report.ChangedCount++
			report.Diffs = append(report.Diffs, VerifyDiff{
				RelPath:    relSlash,
				Kind:       VerifyChanged,
				Reason:     "expected file, found directory",
				BackupSize: exp.Size,
			})
			continue
		}

		if info.Size() != exp.Size {
			report.ChangedCount++
			report.Diffs = append(report.Diffs, VerifyDiff{
				RelPath:    relSlash,
				Kind:       VerifyChanged,
				Reason:     fmt.Sprintf("size mismatch (backup=%d, local=%d)", exp.Size, info.Size()),
				BackupSize: exp.Size,
				LocalSize:  info.Size(),
			})
			continue
		}

		actualHash, err := hashFileBLAKE3(localPath, copyBuf)
		if err != nil {
			report.ChangedCount++
			report.Diffs = append(report.Diffs, VerifyDiff{
				RelPath:    relSlash,
				Kind:       VerifyChanged,
				Reason:     fmt.Sprintf("read error: %v", err),
				BackupSize: exp.Size,
				LocalSize:  info.Size(),
			})
			continue
		}

		expectedHash := exp.PlainHash
		if expectedHash == "" && exp.Size == 0 {
			expectedHash = emptyHash
		}

		if actualHash == expectedHash {
			report.IdenticalCount++
		} else {
			report.ChangedCount++
			report.Diffs = append(report.Diffs, VerifyDiff{
				RelPath:    relSlash,
				Kind:       VerifyChanged,
				Reason:     "content hash mismatch",
				BackupSize: exp.Size,
				LocalSize:  info.Size(),
			})
		}
	}

	kindOrder := map[VerifyDiffKind]int{
		VerifyMissing: 0,
		VerifyChanged: 1,
		VerifyExtra:   2,
	}
	sort.Slice(report.Diffs, func(i, j int) bool {
		if kindOrder[report.Diffs[i].Kind] != kindOrder[report.Diffs[j].Kind] {
			return kindOrder[report.Diffs[i].Kind] < kindOrder[report.Diffs[j].Kind]
		}
		return report.Diffs[i].RelPath < report.Diffs[j].RelPath
	})

	return report, nil
}

func queryBackupTreeFiles(ctx context.Context, database *sql.DB, backupRoot string, targetBackupID int64) ([]expectedBackupFile, error) {
	var query string
	var args []any

	if targetBackupID > 0 {
		query = `
			SELECT d.full_path, f.filename, v.size, v.hash_plain, COALESCE(v.symlink_target, '')
			FROM files f
			JOIN directories d ON f.dir_id = d.id
			JOIN file_versions v ON v.id = (
				SELECT v2.id FROM file_versions v2
				WHERE v2.file_id = f.id AND v2.backup_id <= ?
				ORDER BY v2.id DESC
				LIMIT 1
			)
			WHERE 1=1
		`
		args = append(args, targetBackupID)
	} else {
		query = `
			SELECT d.full_path, f.filename, v.size, v.hash_plain, COALESCE(v.symlink_target, '')
			FROM files f
			JOIN directories d ON f.dir_id = d.id
			JOIN file_versions v ON v.id = (
				SELECT v2.id FROM file_versions v2
				WHERE v2.file_id = f.id
				ORDER BY v2.id DESC
				LIMIT 1
			)
			WHERE f.deleted = 0
		`
	}

	sep := string(filepath.Separator)
	if backupRoot != sep {
		query += " AND (d.full_path = ? OR substr(d.full_path, 1, length(?) + 1) = (? || ?))"
		args = append(args, backupRoot, backupRoot, backupRoot, sep)
	}

	rows, err := database.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query backed-up files under %q: %w", backupRoot, err)
	}
	defer rows.Close()

	var files []expectedBackupFile
	for rows.Next() {
		var dPath, fName string
		var ef expectedBackupFile
		if err := rows.Scan(&dPath, &fName, &ef.Size, &ef.PlainHash, &ef.SymlinkTarget); err != nil {
			return nil, err
		}
		ef.FullPath = filepath.Join(dPath, fName)
		files = append(files, ef)
	}
	return files, rows.Err()
}

func hashFileBLAKE3(path string, buf []byte) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := blake3.New(32, nil)
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
