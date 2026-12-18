package client

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
	"lukechampine.com/blake3"
	"p2p-backup/internal/crypto"
)

// writeZerosToHasher feeds n zero bytes into w using a stack buffer so sparse
// file holes contribute accurately to the full-file BLAKE3 verification hash
// without heap allocations.
func writeZerosToHasher(w io.Writer, n int) {
	var zeroBuf [32 * 1024]byte
	for n > 0 {
		step := min(n, len(zeroBuf))
		_, _ = w.Write(zeroBuf[:step])
		n -= step
	}
}

// Restorer handles downloading and decrypting files from the backup server.
type Restorer struct {
	DB        *sql.DB
	RPCClient RPCClient
	Key       []byte
	OutputDir string
	Verbose   bool
}

// ResolveRestorePath normalizes a manifest restore path and verifies that the
// resulting destination stays strictly inside outputDir, preventing path
// traversal attacks (e.g. "../../etc/cron.d/pwn") from a compromised manifest.
func ResolveRestorePath(outputDir, relativePath, baseTargetPath string) (string, error) {
	if outputDir == "" {
		return "", fmt.Errorf("empty output directory")
	}
	if relativePath == "" || strings.ContainsRune(relativePath, '\x00') || strings.ContainsRune(baseTargetPath, '\x00') {
		return "", fmt.Errorf("invalid path containing empty value or NUL byte")
	}

	// Normalize backslashes on all platforms so Windows-style traversal sequences
	// cannot bypass POSIX filepath.Clean.
	normRel := strings.ReplaceAll(relativePath, "\\", "/")
	normBase := strings.ReplaceAll(baseTargetPath, "\\", "/")

	safePath := normRel
	if normBase != "" && strings.HasPrefix(normRel, normBase) {
		rel, err := filepath.Rel(filepath.FromSlash(normBase), filepath.FromSlash(normRel))
		if err == nil && rel != "" && rel != "." {
			safePath = rel
		} else if rel == "." {
			safePath = filepath.Base(filepath.FromSlash(normRel))
		}
	} else {
		// Strip Windows drive letters (e.g. "C:") and leading slashes so absolute
		// backup paths are anchored cleanly under outputDir.
		if len(safePath) >= 2 && safePath[1] == ':' && ((safePath[0] >= 'A' && safePath[0] <= 'Z') || (safePath[0] >= 'a' && safePath[0] <= 'z')) {
			safePath = safePath[2:]
		}
		safePath = strings.TrimLeft(safePath, "/")
		safePath = filepath.FromSlash(safePath)
	}

	cleanedRel := filepath.Clean(safePath)
	if cleanedRel == "" || cleanedRel == "." || cleanedRel == ".." ||
		strings.HasPrefix(cleanedRel, ".."+string(filepath.Separator)) ||
		filepath.IsAbs(cleanedRel) {
		return "", fmt.Errorf("path %q escapes restore root", relativePath)
	}

	absRoot, err := filepath.Abs(filepath.Clean(outputDir))
	if err != nil {
		return "", fmt.Errorf("resolve output dir: %w", err)
	}
	candidate := filepath.Join(absRoot, cleanedRel)
	relCheck, err := filepath.Rel(absRoot, candidate)
	if err != nil || relCheck == "." || relCheck == ".." ||
		strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) ||
		filepath.IsAbs(relCheck) {
		return "", fmt.Errorf("resolved path %q escapes output directory %q", candidate, absRoot)
	}

	return filepath.Join(outputDir, cleanedRel), nil
}

// ensureNoSymlinkParent verifies that no existing intermediate directory component
// between outputDir and outPath is a symbolic link, preventing symlink-traversal
// writes outside outputDir when restoring directories containing symlinks.
func ensureNoSymlinkParent(outputDir, outPath string) error {
	absRoot, err := filepath.Abs(filepath.Clean(outputDir))
	if err != nil {
		return err
	}
	absOut, err := filepath.Abs(filepath.Clean(outPath))
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(absRoot, filepath.Dir(absOut))
	if err != nil || rel == "." {
		return nil
	}
	cur := absRoot
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				break // Remaining parent dirs don't exist yet and will be created by MkdirAll
			}
			return err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to traverse symlinked parent directory %q", cur)
		}
	}
	return nil
}

// NewRestorer creates a new Restorer.
func NewRestorer(db *sql.DB, rpcClient RPCClient, key []byte, outputDir string, verbose bool) *Restorer {
	return &Restorer{
		DB:        db,
		RPCClient: rpcClient,
		Key:       key,
		OutputDir: outputDir,
		Verbose:   verbose,
	}
}

// Restore intelligently determines if the target is a file or a directory pattern
// and restores all matching files.
func (r *Restorer) Restore(ctx context.Context, targetPath string, targetBackupID int64) error {
	dirPath := filepath.Dir(targetPath)
	fileName := filepath.Base(targetPath)

	var count int
	var err error

	count, err = CheckRestorableFile(r.DB, ctx, dirPath, fileName, targetBackupID)

	if err == nil && count > 0 {
		return r.RestoreFile(ctx, targetPath, targetBackupID, targetPath)
	}

	// Try as a directory prefix
	filesToRestore, err := FindRestorablePaths(r.DB, ctx, targetPath, targetBackupID)

	if len(filesToRestore) == 0 {
		return fmt.Errorf("no files found matching %s", targetPath)
	}

	var failedCount int
	var lastErr error
	for _, f := range filesToRestore {
		if err := r.RestoreFile(ctx, f, targetBackupID, targetPath); err != nil {
			log.Printf("Failed to restore %s: %v", f, err)
			failedCount++
			lastErr = err
		}
	}
	if failedCount > 0 {
		return fmt.Errorf("failed to restore %d of %d file(s) (last error: %w)", failedCount, len(filesToRestore), lastErr)
	}

	return nil
}

// RestoreFile queries the local database for a file's chunks, downloads them,
// decrypts them, and reassembles the file into the output directory.
func (r *Restorer) RestoreFile(ctx context.Context, relativePath string, targetBackupID int64, baseTargetPath string) error {
	// 1. Look up the file and its directory in the database
	dirPath := filepath.Dir(relativePath)
	fileName := filepath.Base(relativePath)

	fileID, err := GetFileIDByPathAndName(r.DB, ctx, dirPath, fileName)

	if err == sql.ErrNoRows {
		return fmt.Errorf("file not found in backup database: %s", relativePath)
	} else if err != nil {
		return fmt.Errorf("database error looking up file: %w", err)
	}

	// Fetch the specific or latest version of this file
	meta, err := GetFileVersionMeta(r.DB, ctx, fileID, targetBackupID)
	versionID := meta.VersionID
	originalSize := meta.OriginalSize
	fileMtime := meta.Mtime
	fileUID := meta.UID
	fileGID := meta.GID
	fileMode := meta.Mode

	if err == sql.ErrNoRows {
		return fmt.Errorf("no versions found for file %s (up to backup %d)", relativePath, targetBackupID)
	} else if err != nil {
		return fmt.Errorf("database error looking up file version: %w", err)
	}

	// 3. Prepare the output path (strictly confined inside r.OutputDir to prevent path traversal)
	outPath, err := ResolveRestorePath(r.OutputDir, relativePath, baseTargetPath)
	if err != nil {
		return fmt.Errorf("unsafe restore path %q: %w", relativePath, err)
	}

	// Handle symbolic links directly from backup.db metadata (0 blobs needed).
	if meta.SymlinkTarget != "" {
		if int64(len(meta.SymlinkTarget)) != originalSize {
			return fmt.Errorf("restored symlink %s size mismatch: got %d bytes, expected %d bytes", relativePath, len(meta.SymlinkTarget), originalSize)
		}
		if meta.PlainHash != "" {
			actualTargetHash := hex.EncodeToString(crypto.Hash([]byte(meta.SymlinkTarget)))
			if actualTargetHash != meta.PlainHash {
				return fmt.Errorf("restored symlink %s failed target checksum verification: got %s, expected %s", relativePath, actualTargetHash, meta.PlainHash)
			}
		}
		if err := ensureNoSymlinkParent(r.OutputDir, outPath); err != nil {
			return fmt.Errorf("unsafe restore path %q: %w", relativePath, err)
		}
		if err := os.MkdirAll(filepath.Dir(outPath), 0755); err != nil {
			return fmt.Errorf("failed to create output directory: %w", err)
		}
		_ = os.Remove(outPath) // Replace any existing file or symlink cleanly
		if err := os.Symlink(meta.SymlinkTarget, outPath); err != nil {
			return fmt.Errorf("failed to create symlink %s -> %s: %w", outPath, meta.SymlinkTarget, err)
		}
		if fileUID != 0 || fileGID != 0 {
			_ = os.Lchown(outPath, fileUID, fileGID)
		}
		if r.Verbose {
			log.Printf("Restored symlink %s -> %s", relativePath, meta.SymlinkTarget)
		}
		return nil
	}

	if err := ensureNoSymlinkParent(r.OutputDir, outPath); err != nil {
		return fmt.Errorf("unsafe restore path %q: %w", relativePath, err)
	}

	// 2. Get the list of encrypted chunks (and compression flags) for this file, in order
	chunks, err := GetFileChunks(r.DB, ctx, versionID)
	if err != nil {
		return fmt.Errorf("database error looking up file chunks: %w", err)
	}

	if len(chunks) == 0 && originalSize == 0 {
		// Empty file
		emptyHash := hex.EncodeToString(blake3.New(32, nil).Sum(nil))
		expectedPlainHash := meta.PlainHash
		if expectedPlainHash == "" {
			expectedPlainHash = emptyHash
		}
		if expectedPlainHash != emptyHash {
			return fmt.Errorf("restored file %s failed plaintext checksum verification: got %s, expected %s", relativePath, emptyHash, expectedPlainHash)
		}
		if err := r.writeEmptyFile(outPath); err != nil {
			return err
		}
		r.applyMetadata(outPath, fileMtime, meta.MtimeNs, fileUID, fileGID, fileMode)
		return nil
	}
	if len(chunks) == 0 && originalSize != 0 {
		return fmt.Errorf("restored file %s size mismatch: got 0 bytes (0 chunks), expected %d bytes", relativePath, originalSize)
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0755); err != nil {
		return fmt.Errorf("failed to create output directory: %w", err)
	}

	outFile, err := os.Create(outPath)
	if err != nil {
		return fmt.Errorf("failed to create output file: %w", err)
	}
	removeOnErr := true
	defer func() {
		_ = outFile.Close()
		if removeOnErr {
			_ = os.Remove(outPath)
		}
	}()

	// 4. Download, decrypt, and write chunks in batches of 10.
	//    - Deduplicate repeated chunk hashes (e.g. thousands of sparse zero chunks)
	//      so identical blobs are downloaded/decrypted once instead of every batch.
	//    - Preserve sparse holes by seeking past all-zero chunks and truncating
	//      at the final size if the file ends with a hole.
	var bytesRestored int64
	endedWithHole := false
	batchSize := 10
	plainHasher := blake3.New(32, nil)

	var zstdDecoder *zstd.Decoder
	for _, c := range chunks {
		if c.Compressed {
			zstdDecoder, err = zstd.NewReader(nil)
			if err != nil {
				return fmt.Errorf("failed to initialize zstd decoder: %w", err)
			}
			defer zstdDecoder.Close()
			break
		}
	}

	type cachedRestoredChunk struct {
		isZero bool
		size   int
		data   []byte // nil when isZero == true (zero RAM)
	}
	remainingUses := make(map[FileChunkRef]int, len(chunks))
	for _, c := range chunks {
		remainingUses[c]++
	}
	chunkCache := make(map[FileChunkRef]cachedRestoredChunk)
	nonZeroCached := 0
	const maxNonZeroCached = 4

	for i := 0; i < len(chunks); i += batchSize {
		end := i + batchSize
		if end > len(chunks) {
			end = len(chunks)
		}
		batchChunks := chunks[i:end]

		// Fetch only unique blob hashes in this batch whose chunk reference is not already cached.
		var toFetch []string
		seenInBatch := make(map[string]struct{}, len(batchChunks))
		for _, c := range batchChunks {
			if _, cached := chunkCache[c]; cached {
				continue
			}
			if _, seen := seenInBatch[c.Hash]; seen {
				continue
			}
			seenInBatch[c.Hash] = struct{}{}
			toFetch = append(toFetch, c.Hash)
		}

		chunkDataMap := make(map[string][]byte, len(toFetch))
		if len(toFetch) > 0 {
			foundBlobs, missingHashes, err := r.RPCClient.DownloadItems(ctx, toFetch)
			if err != nil {
				return fmt.Errorf("failed to download items from server: %w", err)
			}
			if len(missingHashes) > 0 {
				return fmt.Errorf("server is missing %d required chunks for this file (e.g., %s)", len(missingHashes), missingHashes[0])
			}
			for _, b := range foundBlobs {
				chunkDataMap[b.Meta.Hash] = b.Data
			}
		}

		for j, chunkRef := range batchChunks {
			remainingUses[chunkRef]--
			usesLeft := remainingUses[chunkRef]

			if entry, ok := chunkCache[chunkRef]; ok {
				if usesLeft <= 0 {
					if !entry.isZero {
						nonZeroCached--
					}
					delete(chunkCache, chunkRef)
				}
				if entry.isZero {
					if _, err := outFile.Seek(int64(entry.size), io.SeekCurrent); err != nil {
						return fmt.Errorf("failed to seek sparse hole on disk: %w", err)
					}
					writeZerosToHasher(plainHasher, entry.size)
					bytesRestored += int64(entry.size)
					endedWithHole = true
				} else {
					n, err := outFile.Write(entry.data)
					if err != nil {
						return fmt.Errorf("failed to write cached chunk to disk: %w", err)
					}
					_, _ = plainHasher.Write(entry.data)
					bytesRestored += int64(n)
					endedWithHole = false
				}
				continue
			}

			ciphertext, ok := chunkDataMap[chunkRef.Hash]
			if !ok {
				return fmt.Errorf("critical error: server said it found blob %s but didn't return data", chunkRef.Hash)
			}

			decrypted, err := crypto.Decrypt(r.Key, ciphertext)
			if err != nil {
				return fmt.Errorf("failed to decrypt chunk %d (%s): %w", i+j, chunkRef.Hash, err)
			}

			var plaintext []byte
			if chunkRef.Compressed {
				plaintext, err = zstdDecoder.DecodeAll(decrypted, nil)
				if err != nil {
					return fmt.Errorf("failed to decompress chunk %d (%s): %w", i+j, chunkRef.Hash, err)
				}
			} else {
				plaintext = decrypted
			}

			_, _ = plainHasher.Write(plaintext)

			if isAllZeros(plaintext) {
				if usesLeft > 0 {
					chunkCache[chunkRef] = cachedRestoredChunk{isZero: true, size: len(plaintext)}
				}
				if _, err := outFile.Seek(int64(len(plaintext)), io.SeekCurrent); err != nil {
					return fmt.Errorf("failed to seek sparse hole on disk: %w", err)
				}
				bytesRestored += int64(len(plaintext))
				endedWithHole = true
			} else {
				if usesLeft > 0 && nonZeroCached < maxNonZeroCached {
					chunkCache[chunkRef] = cachedRestoredChunk{
						size: len(plaintext),
						data: append([]byte(nil), plaintext...),
					}
					nonZeroCached++
				}
				n, err := outFile.Write(plaintext)
				if err != nil {
					return fmt.Errorf("failed to write decrypted chunk to disk: %w", err)
				}
				bytesRestored += int64(n)
				endedWithHole = false
			}
		}
	}

	// If the file ended with a sparse zero hole, Truncate sets the exact logical
	// length without materializing disk blocks for the trailing hole.
	if endedWithHole {
		if err := outFile.Truncate(bytesRestored); err != nil {
			return fmt.Errorf("failed to set sparse file size %d: %w", bytesRestored, err)
		}
	}

	if bytesRestored != originalSize {
		return fmt.Errorf("restored file %s size mismatch: got %d bytes, expected %d bytes", relativePath, bytesRestored, originalSize)
	}
	actualPlainHash := hex.EncodeToString(plainHasher.Sum(nil))
	if actualPlainHash != meta.PlainHash {
		return fmt.Errorf("restored file %s failed plaintext checksum verification: got %s, expected %s", relativePath, actualPlainHash, meta.PlainHash)
	}

	if r.Verbose {
		log.Printf("Successfully restored %s (%d bytes)", relativePath, bytesRestored)
	}

	if err := outFile.Close(); err != nil {
		return fmt.Errorf("failed to finalize restored file %s: %w", outPath, err)
	}
	removeOnErr = false

	// Apply original file metadata
	r.applyMetadata(outPath, fileMtime, meta.MtimeNs, fileUID, fileGID, fileMode)

	return nil
}

// PrintHistory prints all tracked versions of a specified file.
func (r *Restorer) PrintHistory(ctx context.Context, relativePath string) error {
	dirPath := filepath.Dir(relativePath)
	fileName := filepath.Base(relativePath)

	fileID, err := GetFileIDByPathAndName(r.DB, ctx, dirPath, fileName)

	if err == sql.ErrNoRows {
		return fmt.Errorf("file not found in backup database: %s", relativePath)
	} else if err != nil {
		return fmt.Errorf("database error looking up file: %w", err)
	}

	history, err := GetFileVersionHistory(r.DB, ctx, fileID)
	if err != nil {
		return fmt.Errorf("database error querying history: %w", err)
	}

	fmt.Printf("\n=== Version History for %s ===\n", fileName)
	fmt.Printf("%-10s | %-10s | %-20s | %-12s | %-32s\n", "Version ID", "Backup ID", "Date", "Size (bytes)", "Checksum (Truncated)")
	fmt.Println(strings.Repeat("-", 90))

	var count int
	for _, row := range history {

		displayHash := row.Hash
		if len(row.Hash) > 32 {
			displayHash = row.Hash[:32] + "..."
		} else if row.Hash == "" {
			displayHash = "(empty file)"
		}

		fmt.Printf("%-10d | %-10d | %-20s | %-12d | %-32s\n", row.VersionID, row.BackupID, row.Date, row.Size, displayHash)
		count++
	}

	if count == 0 {
		fmt.Println("No versions found.")
	}
	fmt.Println("========================================")
	return nil
}

func (r *Restorer) writeEmptyFile(outPath string) error {
	if err := os.MkdirAll(filepath.Dir(outPath), 0755); err != nil {
		return err
	}
	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	f.Close()
	return nil
}

// applyMetadata restores the original file permissions, ownership, and modification time.
func (r *Restorer) applyMetadata(path string, mtime int64, mtimeNs int64, uid, gid int, mode uint32) {
	if mode != 0 {
		if err := os.Chmod(path, os.FileMode(mode)); err != nil {
			log.Printf("Warning: failed to set permissions on %s: %v", path, err)
		}
	}

	if uid != 0 || gid != 0 {
		if err := os.Chown(path, uid, gid); err != nil {
			log.Printf("Warning: failed to set ownership on %s: %v", path, err)
		}
	}

	if mtime != 0 {
		var ns int64
		if mtimeNs > 0 {
			ns = mtimeNs
		}
		t := time.Unix(mtime, ns)
		if err := os.Chtimes(path, t, t); err != nil {
			log.Printf("Warning: failed to set mtime on %s: %v", path, err)
		}
	}
}
