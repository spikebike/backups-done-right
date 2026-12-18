package client

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"p2p-backup/internal/crypto"
)

func runPoolOnFiles(t *testing.T, dir string, fileNames []string, key []byte, numWorkers int, compress bool) (map[string]FileArchive, map[string][]byte) {
	t.Helper()
	jobChan := make(chan FileJob, len(fileNames))
	uploadChan := make(chan UploadJob, 64)
	archiveChan := make(chan FileArchive, len(fileNames))

	pool := NewCryptoPool(key, numWorkers, uploadChan, archiveChan, false, compress, nil, 10, 2)
	pool.Start(jobChan)

	uploaded := make(map[string][]byte)
	var upWG sync.WaitGroup
	upWG.Add(1)
	go func() {
		defer upWG.Done()
		for job := range uploadChan {
			cp := make([]byte, len(job.Data))
			copy(cp, job.Data)
			uploaded[job.Hash] = cp
			if job.Release != nil {
				job.Release()
			}
		}
	}()

	archives := make(map[string]FileArchive)
	var arWG sync.WaitGroup
	arWG.Add(1)
	go func() {
		defer arWG.Done()
		for a := range archiveChan {
			archives[a.FileName] = a
		}
	}()

	for _, name := range fileNames {
		jobChan <- FileJob{DirPath: dir, FileName: name, BackupID: 1}
	}
	close(jobChan)

	pool.Wait()
	close(uploadChan)
	close(archiveChan)
	upWG.Wait()
	arWG.Wait()
	return archives, uploaded
}

func TestCryptoPoolLargeFileParallelMatchesSerial(t *testing.T) {
	dir := t.TempDir()
	key := crypto.Hash([]byte("large-file-parallel-test-key"))

	// Build a 25 MiB file (6 full 4 MiB chunks + 1 MiB tail), with chunks 1 and 4
	// identical so concurrent intra-file session deduplication is also exercised.
	const fileSize = 25*1024*1024 + 12345
	buf := make([]byte, fileSize)
	for i := range buf {
		buf[i] = byte((i*31 + (i >> 12) + (i>>22)*97) & 0xff)
	}
	copy(buf[4*defaultBlockSize:5*defaultBlockSize], buf[1*defaultBlockSize:2*defaultBlockSize])

	largeName := "huge.bin"
	if err := os.WriteFile(filepath.Join(dir, largeName), buf, 0644); err != nil {
		t.Fatalf("write large file: %v", err)
	}

	for _, compress := range []bool{true, false} {
		t.Run(fmt.Sprintf("compress=%v", compress), func(t *testing.T) {
			serialArchives, serialBlobs := runPoolOnFiles(t, dir, []string{largeName}, key, 1, compress)
			parallelArchives, parallelBlobs := runPoolOnFiles(t, dir, []string{largeName}, key, 4, compress)

			sa := serialArchives[largeName]
			pa := parallelArchives[largeName]

			if sa.PlainHash == "" || sa.PlainHash != pa.PlainHash {
				t.Fatalf("PlainHash mismatch: serial=%s parallel=%s", sa.PlainHash, pa.PlainHash)
			}
			if len(sa.Chunks) != 7 || len(pa.Chunks) != len(sa.Chunks) {
				t.Fatalf("chunk count mismatch: serial=%d parallel=%d (want 7)", len(sa.Chunks), len(pa.Chunks))
			}
			for i := range sa.Chunks {
				if pa.Chunks[i] != sa.Chunks[i] {
					t.Fatalf("chunk %d mismatch:\n  serial:   %+v\n  parallel: %+v", i, sa.Chunks[i], pa.Chunks[i])
				}
			}
			// Duplicate chunk 4 must share the exact same EncHash as chunk 1, so only 6 unique blobs are uploaded.
			if pa.Chunks[1].EncHash != pa.Chunks[4].EncHash {
				t.Fatalf("expected duplicate chunks 1 and 4 to deduplicate to identical EncHash")
			}
			if len(serialBlobs) != 6 || len(parallelBlobs) != 6 {
				t.Fatalf("expected 6 unique uploaded blobs, got serial=%d parallel=%d", len(serialBlobs), len(parallelBlobs))
			}
			for h, want := range serialBlobs {
				if !bytes.Equal(parallelBlobs[h], want) {
					t.Fatalf("uploaded ciphertext mismatch for hash %s", h)
				}
			}
		})
	}
}

func TestCryptoPoolMixedLargeAndSmallFilesConcurrent(t *testing.T) {
	dir := t.TempDir()
	key := crypto.Hash([]byte("mixed-workload-test-key"))

	var names []string
	// 2 large files (> 16 MiB) + 12 small files processed concurrently across 8 workers.
	for i := 0; i < 2; i++ {
		name := fmt.Sprintf("large_%d.bin", i)
		data := bytes.Repeat([]byte{byte(0x10 + i), byte(0x20 + i), byte(0x30 + i)}, 7*1024*1024)
		if err := os.WriteFile(filepath.Join(dir, name), data, 0644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		names = append(names, name)
	}
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("small_%d.txt", i)
		data := bytes.Repeat([]byte(fmt.Sprintf("small-file-%02d-", i)), 4096)
		if err := os.WriteFile(filepath.Join(dir, name), data, 0644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		names = append(names, name)
	}

	archives, blobs := runPoolOnFiles(t, dir, names, key, 8, true)
	if len(archives) != len(names) {
		t.Fatalf("expected %d archived files, got %d", len(names), len(archives))
	}
	if len(blobs) == 0 {
		t.Fatalf("expected uploaded blobs > 0")
	}
	for _, name := range names {
		a := archives[name]
		if a.PlainHash == "" || len(a.Chunks) == 0 {
			t.Fatalf("file %s missing hash or chunks: %+v", name, a)
		}
		for idx, ch := range a.Chunks {
			if ch.Sequence != idx {
				t.Fatalf("file %s chunk %d out of order: Sequence=%d", name, idx, ch.Sequence)
			}
		}
	}
}

func TestCryptoPoolLazyCipherBufsBoundedCacheAndCustomBlockSize(t *testing.T) {
	dir := t.TempDir()
	key := crypto.Hash([]byte("lazy-pool-bounded-cache-test-key"))

	// 1. NewCryptoPool must allocate 0 ciphertext buffers upfront (no 400+ MiB startup spike).
	uploadChan := make(chan UploadJob, 128)
	archiveChan := make(chan FileArchive, 16)
	jobChan := make(chan FileJob, 16)
	pool := NewCryptoPool(key, 8, uploadChan, archiveChan, false, false, nil, 100, 4)
	if alloc := pool.cipherAllocated.Load(); alloc != 0 {
		t.Fatalf("expected 0 upfront ciphertext buffer allocations, got %d", alloc)
	}

	// 2. Custom block_size_bytes (256 KiB) + bounded session cache (max 4 entries).
	const customBlockSize = 256 * 1024
	pool.SetBlockSize(customBlockSize)
	pool.SetMaxSessionCache(4)

	// Write a 2.5 MiB file (10 full 256 KiB chunks, all unique) so it exceeds
	// both LargeFileThreshold (1 MiB) and maxSessionCache (4).
	const fileSize = 10 * customBlockSize
	data := make([]byte, fileSize)
	for i := range data {
		data[i] = byte((i*17 + (i>>18)*53) & 0xff)
	}
	if err := os.WriteFile(filepath.Join(dir, "custom.bin"), data, 0644); err != nil {
		t.Fatalf("write custom.bin: %v", err)
	}

	pool.Start(jobChan)
	var upWG sync.WaitGroup
	uploadedCount := 0
	upWG.Add(1)
	go func() {
		defer upWG.Done()
		for job := range uploadChan {
			uploadedCount++
			if job.Release != nil {
				job.Release()
			}
		}
	}()

	var gotArchive FileArchive
	var arWG sync.WaitGroup
	arWG.Add(1)
	go func() {
		defer arWG.Done()
		for a := range archiveChan {
			gotArchive = a
		}
	}()

	jobChan <- FileJob{DirPath: dir, FileName: "custom.bin", BackupID: 1}
	close(jobChan)
	pool.Wait()
	close(uploadChan)
	close(archiveChan)
	upWG.Wait()
	arWG.Wait()

	if len(gotArchive.Chunks) != 10 {
		t.Fatalf("expected 10 chunks at 256 KiB block_size_bytes, got %d", len(gotArchive.Chunks))
	}
	if uploadedCount != 10 {
		t.Fatalf("expected 10 uploaded chunks, got %d", uploadedCount)
	}
	// Session cache must stay strictly bounded at <= 4 entries.
	if n := pool.sessionCache.len(); n > 4 {
		t.Fatalf("expected bounded sessionCache <= 4 entries, got %d", n)
	}
	// Lazy allocation must only allocate what was actually needed (<= 10, nowhere near poolSize ~554!).
	if alloc := pool.cipherAllocated.Load(); alloc == 0 || alloc > 10 {
		t.Fatalf("expected lazy cipherBuf allocation in [1, 10], got %d", alloc)
	}

	// 3. Direct cache check: an in-flight entry must NEVER be evicted by completed entries.
	cache := newSessionDedupCache(2)
	var inFlightKey chunkKey
	copy(inFlightKey[:], "in-flight-key")
	inFlight, loaded := cache.lookupOrClaim(inFlightKey)
	if loaded {
		t.Fatal("expected fresh claim for in-flight-key")
	}
	for i := 0; i < 6; i++ {
		var k chunkKey
		k[0] = byte(i + 1)
		e, _ := cache.lookupOrClaim(k)
		cache.complete(k, e, fmt.Sprintf("enc-done-%d", i))
	}
	got, stillPresent := cache.lookupOrClaim(inFlightKey)
	if !stillPresent || got != inFlight {
		t.Fatalf("in-flight entry was evicted before completion!")
	}
	cache.complete(inFlightKey, inFlight, "enc-in-flight")
}

func TestCryptoPoolLazyZstdEncoderPool(t *testing.T) {
	key := crypto.Hash([]byte("lazy-zstd-pool-test-key"))

	// Helper to run a CryptoPool on explicit FileJobs and return zstdAllocated.
	runJobs := func(numWorkers int, compress bool, blockSize int, jobs []FileJob) (int64, int) {
		jobChan := make(chan FileJob, len(jobs)+1)
		uploadChan := make(chan UploadJob, 64)
		archiveChan := make(chan FileArchive, len(jobs)+1)
		pool := NewCryptoPool(key, numWorkers, uploadChan, archiveChan, false, compress, nil, 10, 2)
		if blockSize > 0 {
			pool.SetBlockSize(blockSize)
		}
		if alloc := pool.zstdAllocated.Load(); alloc != 0 {
			t.Fatalf("expected 0 zstd encoders before Start, got %d", alloc)
		}

		pool.Start(jobChan)
		var upWG, arWG sync.WaitGroup
		upWG.Add(1)
		go func() {
			defer upWG.Done()
			for j := range uploadChan {
				if j.Release != nil {
					j.Release()
				}
			}
		}()
		archived := 0
		arWG.Add(1)
		go func() {
			defer arWG.Done()
			for range archiveChan {
				archived++
			}
		}()

		for _, j := range jobs {
			jobChan <- j
		}
		close(jobChan)
		pool.Wait()
		close(uploadChan)
		close(archiveChan)
		upWG.Wait()
		arWG.Wait()
		return pool.zstdAllocated.Load(), archived
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "empty.txt"), nil, 0644); err != nil {
		t.Fatalf("write empty.txt: %v", err)
	}
	if err := os.Symlink("empty.txt", filepath.Join(dir, "link.txt")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	// 1. 0 changed files, deletes, symlinks, and empty files with 16 workers must allocate 0 Zstd encoders.
	zAlloc, archived := runJobs(16, true, 0, []FileJob{
		{DirPath: dir, FileName: "deleted.txt", BackupID: 1, Deleted: true},
		{DirPath: dir, FileName: "empty.txt", BackupID: 1},
		{DirPath: dir, FileName: "link.txt", BackupID: 1},
	})
	if archived != 3 {
		t.Fatalf("expected 3 archives, got %d", archived)
	}
	if zAlloc != 0 {
		t.Fatalf("expected 0 zstd encoders for 0-chunk workload with 16 workers, got %d", zAlloc)
	}

	// 2. Single small file with 16 workers must allocate strictly 1 Zstd encoder.
	if err := os.WriteFile(filepath.Join(dir, "one.txt"), bytes.Repeat([]byte("hello "), 100), 0644); err != nil {
		t.Fatalf("write one.txt: %v", err)
	}
	zAlloc, archived = runJobs(16, true, 0, []FileJob{
		{DirPath: dir, FileName: "one.txt", BackupID: 1},
	})
	if archived != 1 {
		t.Fatalf("expected 1 archive, got %d", archived)
	}
	if zAlloc != 1 {
		t.Fatalf("expected strictly 1 zstd encoder for 1 small file with 16 workers, got %d", zAlloc)
	}

	// 3. Mixed large (> LargeFileThreshold) and small files with 4 file workers + 4 chunk workers (8 goroutines)
	// must NEVER exceed NumWorkers (4) allocated Zstd encoders.
	const smallBlock = 64 * 1024
	var mixedJobs []FileJob
	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("big_%d.bin", i)
		payload := bytes.Repeat([]byte(fmt.Sprintf("big-file-%d-chunk-", i)), 32*1024)
		if err := os.WriteFile(filepath.Join(dir, name), payload, 0644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		mixedJobs = append(mixedJobs, FileJob{DirPath: dir, FileName: name, BackupID: 1})
	}
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("small_%d.txt", i)
		payload := bytes.Repeat([]byte(fmt.Sprintf("small-%02d-", i)), 2048)
		if err := os.WriteFile(filepath.Join(dir, name), payload, 0644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		mixedJobs = append(mixedJobs, FileJob{DirPath: dir, FileName: name, BackupID: 1})
	}
	zAlloc, archived = runJobs(4, true, smallBlock, mixedJobs)
	if archived != len(mixedJobs) {
		t.Fatalf("expected %d archives, got %d", len(mixedJobs), archived)
	}
	if zAlloc < 1 || zAlloc > 4 {
		t.Fatalf("expected zstd encoder count in [1, 4] across 8 goroutines, got %d", zAlloc)
	}
}
