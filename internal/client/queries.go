package client

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"p2p-backup/internal/db"
)

// --- Crawler Queries ---

type dirFileState struct {
	Mtime         int64
	MtimeNs       int64
	Size          int64
	SymlinkTarget string
}

// getDirectoryFileStates fetches the latest modification time (including sub-second
// nanoseconds), size, and symlink target for each active file in dirPath.
func getDirectoryFileStates(database *sql.DB, dirPath string) (map[string]dirFileState, error) {
	query := `
		SELECT f.filename, v.mtime, COALESCE(v.mtime_ns, -1), v.size, COALESCE(v.symlink_target, '')
		FROM files f
		JOIN file_versions v ON v.file_id = f.id
		JOIN directories d ON d.id = f.dir_id
		WHERE d.full_path = ? AND f.deleted = 0
		  AND v.id = (SELECT MAX(id) FROM file_versions WHERE file_id = f.id)
	`
	rows, err := database.Query(query, dirPath)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	dbFiles := make(map[string]dirFileState)
	for rows.Next() {
		var name string
		var st dirFileState
		if err := rows.Scan(&name, &st.Mtime, &st.MtimeNs, &st.Size, &st.SymlinkTarget); err == nil {
			dbFiles[name] = st
		}
	}
	return dbFiles, nil
}

// --- Uploader Queries ---

// updateBackupOfferedCount increments the offered files count for a backup.
func updateBackupOfferedCount(dbJobChan chan<- db.DBJob, backupID int64, count int) {
	dbJobChan <- db.DBJob{
		Query:      "UPDATE backups SET offered_files = offered_files + ? WHERE id = ?",
		Args:       []interface{}{count, backupID},
		ResultChan: make(chan db.DBResult, 1),
	}
}

// updateBackupUploadedCount increments the uploaded files count for a backup.
func updateBackupUploadedCount(dbJobChan chan<- db.DBJob, backupID int64, count int) {
	dbJobChan <- db.DBJob{
		Query:      "UPDATE backups SET uploaded_files = uploaded_files + ? WHERE id = ?",
		Args:       []interface{}{count, backupID},
		ResultChan: make(chan db.DBResult, 1),
	}
}

// rollbackFailedUploadVersions deletes any file_versions rows created in backupID
// whose file_blobs reference any hash in failedHashes (cascading file_blobs via
// ON DELETE CASCADE), removes brand-new files rows left with zero versions, and
// cleans up unreferenced local_blobs entries. All SQL executes sequentially via
// DBWriter so pending StateManager inserts are flushed first without lock contention.
func rollbackFailedUploadVersions(dbJobChan chan<- db.DBJob, backupID int64, failedHashes []string) (int64, error) {
	if dbJobChan == nil || len(failedHashes) == 0 {
		return 0, nil
	}

	const chunkSize = 400
	var totalRolledBack int64
	var pendingRes []chan db.DBResult

	for start := 0; start < len(failedHashes); start += chunkSize {
		end := min(start+chunkSize, len(failedHashes))
		slice := failedHashes[start:end]
		placeholders := strings.TrimRight(strings.Repeat("?,", len(slice)), ",")

		// Args for queries taking (backupID, hash1, hash2, ...).
		backupAndHashes := make([]any, 0, len(slice)+1)
		backupAndHashes = append(backupAndHashes, backupID)
		hashArgs := make([]any, 0, len(slice))
		for _, h := range slice {
			backupAndHashes = append(backupAndHashes, h)
			hashArgs = append(hashArgs, h)
		}

		// 1. Synchronous Scan barrier flushes prior DBWriter batches (including StateManager
		//    insertFileBlob rows) and counts exact versions rolled back in this slice.
		countCh := make(chan db.DBResult, 1)
		var sliceCount int64
		dbJobChan <- db.DBJob{
			Query: `
				SELECT COUNT(DISTINCT v.id)
				FROM file_versions v
				JOIN file_blobs fb ON fb.version_id = v.id
				WHERE v.backup_id = ?
				  AND fb.hash_encrypted IN (` + placeholders + `)
			`,
			Args:       backupAndHashes,
			ResultChan: countCh,
			Scan: func(row *sql.Row) error {
				return row.Scan(&sliceCount)
			},
		}
		if res := <-countCh; res.Err != nil {
			return totalRolledBack, fmt.Errorf("count failed upload versions: %w", res.Err)
		}
		totalRolledBack += sliceCount

		// 2. Delete incomplete file_versions rows (ON DELETE CASCADE removes file_blobs).
		delVerCh := make(chan db.DBResult, 1)
		dbJobChan <- db.DBJob{
			Query: `
				DELETE FROM file_versions
				WHERE backup_id = ?
				  AND id IN (
					SELECT version_id FROM file_blobs
					WHERE hash_encrypted IN (` + placeholders + `)
				  )
			`,
			Args:       backupAndHashes,
			ResultChan: delVerCh,
		}
		pendingRes = append(pendingRes, delVerCh)

		// 3. Clean up unreferenced local_blobs entries for failed hashes.
		delLocalCh := make(chan db.DBResult, 1)
		dbJobChan <- db.DBJob{
			Query: `
				DELETE FROM local_blobs
				WHERE hash_encrypted IN (` + placeholders + `)
				  AND NOT EXISTS (
					SELECT 1 FROM file_blobs fb WHERE fb.hash_encrypted = local_blobs.hash_encrypted
				  )
			`,
			Args:       hashArgs,
			ResultChan: delLocalCh,
		}
		pendingRes = append(pendingRes, delLocalCh)
	}

	// 4. Remove brand-new files rows whose sole version was rolled back.
	delFilesCh := make(chan db.DBResult, 1)
	dbJobChan <- db.DBJob{
		Query: `
			DELETE FROM files
			WHERE NOT EXISTS (
				SELECT 1 FROM file_versions v WHERE v.file_id = files.id
			)
		`,
		ResultChan: delFilesCh,
	}
	pendingRes = append(pendingRes, delFilesCh)

	// 5. Synchronous Scan barrier forces DBWriter to commit the DELETE batch immediately.
	syncCh := make(chan db.DBResult, 1)
	dbJobChan <- db.DBJob{
		Query:      "SELECT 1",
		ResultChan: syncCh,
		Scan: func(row *sql.Row) error {
			var one int
			return row.Scan(&one)
		},
	}
	if res := <-syncCh; res.Err != nil {
		return totalRolledBack, fmt.Errorf("flush rollback transaction: %w", res.Err)
	}

	var firstErr error
	for _, ch := range pendingRes {
		if res := <-ch; res.Err != nil && firstErr == nil {
			firstErr = res.Err
		}
	}
	return totalRolledBack, firstErr
}

// --- State Manager Queries ---

// fetchDirID syncronously queries for a dir_id.
func fetchDirID(database *sql.DB, dirPath string) (int64, error) {
	var dirID int64
	err := database.QueryRow("SELECT id FROM directories WHERE full_path = ?", dirPath).Scan(&dirID)
	return dirID, err
}

// insertDirID syncronously inserts or updates a directory and returns its ID.
func insertDirID(dbJobChan chan<- db.DBJob, dirPath string) (int64, error) {
	resChan := make(chan db.DBResult)
	var dirID int64
	dbJobChan <- db.DBJob{
		Query: `
			INSERT INTO directories (full_path, first_seen, last_seen)
			VALUES (?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
			ON CONFLICT(full_path) DO UPDATE SET last_seen = CURRENT_TIMESTAMP
			RETURNING id;
		`,
		Args:       []interface{}{dirPath},
		ResultChan: resChan,
		Scan: func(row *sql.Row) error {
			return row.Scan(&dirID)
		},
	}
	res := <-resChan
	return dirID, res.Err
}

// markFileDeleted asynchronously marks a file as deleted.
func markFileDeleted(dbJobChan chan<- db.DBJob, dirID int64, fileName string) {
	dbJobChan <- db.DBJob{
		Query: `
			UPDATE files SET deleted = 1 
			WHERE dir_id = ? AND filename = ?
		`,
		Args:       []interface{}{dirID, fileName},
		ResultChan: make(chan db.DBResult, 1),
	}
}

// insertFile syncronously inserts or updates a file and returns its ID.
func insertFile(dbJobChan chan<- db.DBJob, dirID int64, fileName string) (int64, error) {
	resChan := make(chan db.DBResult)
	var fileID int64
	dbJobChan <- db.DBJob{
		Query: `
			INSERT INTO files (dir_id, filename, first_seen, last_seen, deleted)
			VALUES (?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 0)
			ON CONFLICT(dir_id, filename) DO UPDATE SET
				last_seen = CURRENT_TIMESTAMP,
				deleted = 0
			RETURNING id
		`,
		Args:       []interface{}{dirID, fileName},
		ResultChan: resChan,
		Scan: func(row *sql.Row) error {
			return row.Scan(&fileID)
		},
	}
	res := <-resChan
	return fileID, res.Err
}

// insertFileVersion synchronously inserts a file version and returns its ID.
func insertFileVersion(dbJobChan chan<- db.DBJob, fileID, backupID int64, mtime, mtimeNs, size int64, plainHash string, uid, gid uint32, mode uint32, symlinkTarget string) (int64, error) {
	resChan := make(chan db.DBResult)
	var versionID int64
	dbJobChan <- db.DBJob{
		Query: `
			INSERT INTO file_versions (file_id, backup_id, mtime, mtime_ns, size, hash_plain, uid, gid, mode, symlink_target)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			RETURNING id
		`,
		Args:       []interface{}{fileID, backupID, mtime, mtimeNs, size, plainHash, uid, gid, mode, symlinkTarget},
		ResultChan: resChan,
		Scan: func(row *sql.Row) error {
			return row.Scan(&versionID)
		},
	}
	res := <-resChan
	return versionID, res.Err
}

// insertLocalBlob asynchronously inserts a local blob mapping.
func insertLocalBlob(dbJobChan chan<- db.DBJob, plainHash, encHash string, size int) {
	dbJobChan <- db.DBJob{
		Query:      "INSERT OR IGNORE INTO local_blobs (hash_plain, hash_encrypted, size) VALUES (?, ?, ?)",
		Args:       []interface{}{plainHash, encHash, size},
		ResultChan: make(chan db.DBResult, 1),
	}
}

// insertFileBlob asynchronously links a chunk to a file version.
func insertFileBlob(dbJobChan chan<- db.DBJob, versionID int64, encHash string, size int, sequence int, compressed bool) {
	compressedInt := 0
	if compressed {
		compressedInt = 1
	}
	dbJobChan <- db.DBJob{
		Query:      "INSERT INTO file_blobs (version_id, hash_encrypted, size, sequence, compressed) VALUES (?, ?, ?, ?, ?)",
		Args:       []interface{}{versionID, encHash, size, sequence, compressedInt},
		ResultChan: make(chan db.DBResult, 1),
	}
}

// markDirectoryBackedUp asynchronously records a directory backup for a job.
func markDirectoryBackedUp(dbJobChan chan<- db.DBJob, backupID, dirID int64) {
	dbJobChan <- db.DBJob{
		Query:      "INSERT INTO directory_backups (backup_id, dir_id, completed_at) VALUES (?, ?, CURRENT_TIMESTAMP)",
		Args:       []interface{}{backupID, dirID},
		ResultChan: make(chan db.DBResult, 1),
	}
}

// --- Restorer Queries ---

// CheckRestorableFile checks if a specific file exists to be restored.
// CheckRestorableFile checks if a specific file exists at dirPath/fileName
// (as of targetBackupID when > 0, or currently active when 0).
func CheckRestorableFile(db *sql.DB, ctx context.Context, dirPath, fileName string, targetBackupID int64) (int, error) {
	dirPath = filepath.Clean(dirPath)
	var count int
	var err error
	if targetBackupID > 0 {
		err = db.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM files f
			JOIN directories d ON f.dir_id = d.id
			WHERE d.full_path = ? AND f.filename = ?
			  AND EXISTS (SELECT 1 FROM file_versions v WHERE v.file_id = f.id AND v.backup_id <= ?)
		`, dirPath, fileName, targetBackupID).Scan(&count)
	} else {
		err = db.QueryRowContext(ctx, `
			SELECT COUNT(*)
			FROM files f
			JOIN directories d ON f.dir_id = d.id
			WHERE d.full_path = ? AND f.filename = ? AND f.deleted = 0
		`, dirPath, fileName).Scan(&count)
	}
	return count, err
}

// FindRestorablePaths finds all files inside targetPath or its strict child
// subdirectories (avoiding sibling prefix collisions like /data/photos matching
// /data/photos_old, and respecting targetBackupID so files created in later
// backups are excluded).
func FindRestorablePaths(db *sql.DB, ctx context.Context, targetPath string, targetBackupID int64) ([]string, error) {
	targetPath = filepath.Clean(targetPath)
	sep := string(os.PathSeparator)

	var wherePath string
	var args []any
	if strings.HasSuffix(targetPath, sep) {
		// Filesystem root such as "/" or "C:\"
		wherePath = "d.full_path LIKE ?"
		args = append(args, targetPath+"%")
	} else {
		prefix := targetPath + sep
		upper := targetPath + string(sep[0]+1)
		wherePath = "(d.full_path = ? OR (d.full_path >= ? AND d.full_path < ?))"
		args = append(args, targetPath, prefix, upper)
	}

	var query string
	if targetBackupID > 0 {
		query = `
			SELECT d.full_path, f.filename
			FROM files f
			JOIN directories d ON f.dir_id = d.id
			WHERE ` + wherePath + `
			  AND EXISTS (SELECT 1 FROM file_versions v WHERE v.file_id = f.id AND v.backup_id <= ?)
			ORDER BY d.full_path ASC, f.filename ASC
		`
		args = append(args, targetBackupID)
	} else {
		query = `
			SELECT d.full_path, f.filename
			FROM files f
			JOIN directories d ON f.dir_id = d.id
			WHERE ` + wherePath + ` AND f.deleted = 0
			ORDER BY d.full_path ASC, f.filename ASC
		`
	}

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var files []string
	for rows.Next() {
		var dPath, fName string
		if err := rows.Scan(&dPath, &fName); err != nil {
			return nil, err
		}
		files = append(files, filepath.Join(dPath, fName))
	}
	return files, rows.Err()
}

// GetFileIDByPathAndName fetches the file ID for exact dirPath + fileName.
func GetFileIDByPathAndName(db *sql.DB, ctx context.Context, dirPath, fileName string) (int64, error) {
	dirPath = filepath.Clean(dirPath)
	var fileID int64
	err := db.QueryRowContext(ctx, `
		SELECT f.id
		FROM files f
		JOIN directories d ON f.dir_id = d.id
		WHERE d.full_path = ? AND f.filename = ?
		LIMIT 1
	`, dirPath, fileName).Scan(&fileID)
	return fileID, err
}

// FileVersionMeta holds file metadata from database.
type FileVersionMeta struct {
	VersionID     int64
	OriginalSize  int64
	PlainHash     string
	Mtime         int64
	MtimeNs       int64
	UID           int
	GID           int
	Mode          uint32
	SymlinkTarget string
}

// GetFileVersionMeta fetches the requested version.
func GetFileVersionMeta(db *sql.DB, ctx context.Context, fileID, targetBackupID int64) (FileVersionMeta, error) {
	var meta FileVersionMeta
	var err error
	if targetBackupID > 0 {
		err = db.QueryRowContext(ctx, `
			SELECT id, size, COALESCE(hash_plain, ''), mtime, COALESCE(mtime_ns, -1), uid, gid, mode, COALESCE(symlink_target, '')
			FROM file_versions 
			WHERE file_id = ? AND backup_id <= ?
			ORDER BY id DESC 
			LIMIT 1
		`, fileID, targetBackupID).Scan(&meta.VersionID, &meta.OriginalSize, &meta.PlainHash, &meta.Mtime, &meta.MtimeNs, &meta.UID, &meta.GID, &meta.Mode, &meta.SymlinkTarget)
	} else {
		err = db.QueryRowContext(ctx, `
			SELECT id, size, COALESCE(hash_plain, ''), mtime, COALESCE(mtime_ns, -1), uid, gid, mode, COALESCE(symlink_target, '')
			FROM file_versions 
			WHERE file_id = ? 
			ORDER BY id DESC 
			LIMIT 1
		`, fileID).Scan(&meta.VersionID, &meta.OriginalSize, &meta.PlainHash, &meta.Mtime, &meta.MtimeNs, &meta.UID, &meta.GID, &meta.Mode, &meta.SymlinkTarget)
	}
	return meta, err
}

// FileChunkRef identifies an ordered encrypted chunk belonging to a file version
// and whether its decrypted payload is zstd-compressed.
type FileChunkRef struct {
	Hash       string
	Compressed bool
}

// GetFileChunks retrieves all ordered chunk references (hash + compression flag)
// for a file version.
func GetFileChunks(db *sql.DB, ctx context.Context, versionID int64) ([]FileChunkRef, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT hash_encrypted, COALESCE(compressed, 1)
		FROM file_blobs
		WHERE version_id = ?
		ORDER BY sequence ASC
	`, versionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var chunks []FileChunkRef
	for rows.Next() {
		var hash string
		var compInt int
		if err := rows.Scan(&hash, &compInt); err != nil {
			return nil, err
		}
		chunks = append(chunks, FileChunkRef{
			Hash:       hash,
			Compressed: compInt != 0,
		})
	}
	return chunks, rows.Err()
}

// GetFileChunkHashes retrieves all chunk hashes for a file version.
func GetFileChunkHashes(db *sql.DB, ctx context.Context, versionID int64) ([]string, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT hash_encrypted 
		FROM file_blobs 
		WHERE version_id = ? 
		ORDER BY sequence ASC
	`, versionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var chunkHashes []string
	for rows.Next() {
		var hash string
		if err := rows.Scan(&hash); err != nil {
			return nil, err
		}
		chunkHashes = append(chunkHashes, hash)
	}
	return chunkHashes, nil
}

// VersionHistoryRow holds data for a file version.
type VersionHistoryRow struct {
	VersionID int64
	BackupID  int64
	Date      string
	Size      int64
	Hash      string
}

// GetFileVersionHistory fetches all versions of a file.
func GetFileVersionHistory(db *sql.DB, ctx context.Context, fileID int64) ([]VersionHistoryRow, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT v.id, v.backup_id, b.start_time, v.size, v.hash_plain
		FROM file_versions v
		JOIN backups b ON v.backup_id = b.id
		WHERE v.file_id = ?
		ORDER BY v.id DESC
	`, fileID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var history []VersionHistoryRow
	for rows.Next() {
		var row VersionHistoryRow
		if err := rows.Scan(&row.VersionID, &row.BackupID, &row.Date, &row.Size, &row.Hash); err == nil {
			history = append(history, row)
		}
	}
	return history, nil
}

// BackedUpFileEntry represents one file snapshot returned by `client ls`.
type BackedUpFileEntry struct {
	FullPath     string
	BackupID     int64
	Size         int64
	Mtime        int64
	Deleted       bool
	VersionCount  int
	SymlinkTarget string
}

// ListBackedUpFiles lists files present in the client SQLite manifest, filtered
// optionally by pathPrefix and point-in-time targetBackupID (0 = latest).
func ListBackedUpFiles(db *sql.DB, ctx context.Context, pathPrefix string, targetBackupID int64, includeDeleted bool) ([]BackedUpFileEntry, error) {
	var query string
	var args []any

	if targetBackupID > 0 {
		query = `
			SELECT d.full_path, f.filename, v.backup_id, v.size, v.mtime, f.deleted,
			       (SELECT COUNT(*) FROM file_versions vc WHERE vc.file_id = f.id AND vc.backup_id <= ?) AS ver_cnt,
			       COALESCE(v.symlink_target, '')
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
		args = append(args, targetBackupID, targetBackupID)
	} else {
		query = `
			SELECT d.full_path, f.filename, v.backup_id, v.size, v.mtime, f.deleted,
			       (SELECT COUNT(*) FROM file_versions vc WHERE vc.file_id = f.id) AS ver_cnt,
			       COALESCE(v.symlink_target, '')
			FROM files f
			JOIN directories d ON f.dir_id = d.id
			JOIN file_versions v ON v.id = (
				SELECT v2.id FROM file_versions v2
				WHERE v2.file_id = f.id
				ORDER BY v2.id DESC
				LIMIT 1
			)
			WHERE 1=1
		`
		if !includeDeleted {
			query += " AND f.deleted = 0"
		}
	}

	if pathPrefix != "" {
		query += " AND (d.full_path LIKE ? OR (d.full_path || '/' || f.filename) LIKE ?)"
		likePat := "%" + pathPrefix + "%"
		args = append(args, likePat, likePat)
	}

	query += " ORDER BY d.full_path ASC, f.filename ASC"

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []BackedUpFileEntry
	for rows.Next() {
		var dPath, fName string
		var e BackedUpFileEntry
		var delInt int
		if err := rows.Scan(&dPath, &fName, &e.BackupID, &e.Size, &e.Mtime, &delInt, &e.VersionCount, &e.SymlinkTarget); err != nil {
			return nil, err
		}
		e.Deleted = delInt != 0
		if dPath == "/" {
			e.FullPath = "/" + fName
		} else {
			e.FullPath = dPath + "/" + fName
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// HistoricalChurnStat summarizes historical backup churn for a single directory
// recorded in backup.db.
type HistoricalChurnStat struct {
	Dir         string
	Versions    int64
	UniqueFiles int64
	TotalBytes  int64
}

// QueryHistoricalChurn inspects file_versions in backup.db and returns the top
// directories ranked by number of recorded file versions and by total versioned
// bytes. When days > 0, only backups started within the last N days are counted.
func QueryHistoricalChurn(db *sql.DB, ctx context.Context, pathPrefix string, days int, limit int) (byVersions []HistoricalChurnStat, byBytes []HistoricalChurnStat, err error) {
	if limit <= 0 {
		limit = 15
	}

	var whereClauses []string
	var baseArgs []any

	if days > 0 {
		whereClauses = append(whereClauses, "b.start_time >= datetime('now', ?)")
		baseArgs = append(baseArgs, fmt.Sprintf("-%d days", days))
	}

	if trimmed := strings.TrimSpace(pathPrefix); trimmed != "" {
		clean := filepath.Clean(trimmed)
		sep := string(filepath.Separator)
		if filepath.IsAbs(clean) {
			if clean == sep {
				// Root matches everything; no filter needed.
			} else {
				whereClauses = append(whereClauses, "(d.full_path = ? OR d.full_path LIKE ?)")
				baseArgs = append(baseArgs, clean, clean+sep+"%")
			}
		} else {
			whereClauses = append(whereClauses, "d.full_path LIKE ?")
			baseArgs = append(baseArgs, "%"+trimmed+"%")
		}
	}

	whereSQL := ""
	if len(whereClauses) > 0 {
		whereSQL = " WHERE " + strings.Join(whereClauses, " AND ")
	}

	runQuery := func(orderBy string) ([]HistoricalChurnStat, error) {
		q := `
			SELECT d.full_path, COUNT(v.id) AS versions, COUNT(DISTINCT f.id) AS unique_files, COALESCE(SUM(v.size), 0) AS total_bytes
			FROM file_versions v
			JOIN files f ON v.file_id = f.id
			JOIN directories d ON f.dir_id = d.id
			JOIN backups b ON v.backup_id = b.id
		` + whereSQL + `
			GROUP BY d.full_path
			ORDER BY ` + orderBy + `
			LIMIT ?
		`
		args := append(append([]any(nil), baseArgs...), limit)
		rows, err := db.QueryContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var out []HistoricalChurnStat
		for rows.Next() {
			var st HistoricalChurnStat
			if err := rows.Scan(&st.Dir, &st.Versions, &st.UniqueFiles, &st.TotalBytes); err != nil {
				return nil, err
			}
			out = append(out, st)
		}
		return out, rows.Err()
	}

	byVersions, err = runQuery("versions DESC, total_bytes DESC, d.full_path ASC")
	if err != nil {
		return nil, nil, err
	}
	byBytes, err = runQuery("total_bytes DESC, versions DESC, d.full_path ASC")
	if err != nil {
		return nil, nil, err
	}
	return byVersions, byBytes, nil
}
