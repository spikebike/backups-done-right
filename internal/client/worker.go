package client

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"
	"lukechampine.com/blake3"
	"p2p-backup/internal/crypto"
)

const (
	// defaultBlockSize is the default 4MB chunk size for file splitting.
	defaultBlockSize = 4 * 1024 * 1024
	// defaultLargeFileChunks is the chunk count threshold (4 chunks = 16 MiB at 4 MiB blocks)
	// above which CryptoPool fans chunks out across its shared chunk worker pool
	// instead of processing the file serially on a single core.
	defaultLargeFileChunks = 4
	// defaultMaxSessionCache caps completed chunk entries kept in memory for
	// intra-session deduplication (131,072 entries ≈ 16 MiB RAM, covering 512 GiB
	// of unique 4 MiB chunks while keeping memory flat on petabyte-scale backups).
	defaultMaxSessionCache = 131072
	// cipherOverhead is the nonce (24 bytes) + Poly1305 tag (16 bytes).
	cipherOverhead = crypto.NonceSizeX + 16
)

// UploadJob represents an encrypted chunk that is ready to be uploaded.
type UploadJob struct {
	Hash        string // Blob hash
	Size        int64  // Blob size
	Data        []byte // Encrypted data in memory
	IsSpecial   bool
	Release     func()             // Returns the Data buffer to the pool (nil if not pooled)
	OnFail      func()             // Optional callback invoked when offering/uploading this chunk fails
	FileTracker *FileUploadTracker // Optional per-file upload progress tracker
}

// FileArchive represents a completed file ready to be saved to local state.
type FileArchive struct {
	DirPath       string
	FileName      string
	BackupID      int64
	Deleted       bool
	Mtime         int64
	MtimeNs       int64
	Size          int64
	UID           uint32
	GID           uint32
	Mode          uint32
	PlainHash     string
	SymlinkTarget string
	Chunks        []ChunkArchive
}

type ChunkArchive struct {
	Sequence   int
	EncHash    string
	Size       int
	Compressed bool
}

type sessionHashEntry struct {
	encHashHex string
	err        error
	done       chan struct{}
}

// chunkKey is the 32-byte keyed (or fallback unkeyed) BLAKE3 hash of a chunk's
// post-compression plaintext, used as the in-session dedup key without hex encoding.
type chunkKey [32]byte

func (k chunkKey) String() string { return hex.EncodeToString(k[:]) }

// sessionDedupCache provides concurrency-safe in-flight and recent-chunk session
// deduplication with a strict O(1) FIFO eviction cap on completed entries.
// In-flight entries are never evicted until they complete or fail.
type sessionDedupCache struct {
	mu         sync.Mutex
	entries    map[chunkKey]*sessionHashEntry
	ring       []chunkKey
	ringUsed   []bool
	pos        int
	maxEntries int
}

func newSessionDedupCache(maxEntries int) *sessionDedupCache {
	if maxEntries <= 0 {
		maxEntries = defaultMaxSessionCache
	}
	return &sessionDedupCache{
		entries:    make(map[chunkKey]*sessionHashEntry),
		ring:       make([]chunkKey, maxEntries),
		ringUsed:   make([]bool, maxEntries),
		maxEntries: maxEntries,
	}
}

func (c *sessionDedupCache) lookupOrClaim(key chunkKey) (*sessionHashEntry, bool) {
	c.mu.Lock()
	if existing, ok := c.entries[key]; ok {
		c.mu.Unlock()
		return existing, true
	}
	entry := &sessionHashEntry{done: make(chan struct{})}
	c.entries[key] = entry
	c.mu.Unlock()
	return entry, false
}

func (c *sessionDedupCache) complete(key chunkKey, entry *sessionHashEntry, encHashHex string) {
	entry.encHashHex = encHashHex
	close(entry.done)

	c.mu.Lock()
	if c.ringUsed[c.pos] && c.ring[c.pos] != key {
		oldKey := c.ring[c.pos]
		if oldEntry, ok := c.entries[oldKey]; ok {
			// Only evict completed entries; never evict an in-flight entry.
			select {
			case <-oldEntry.done:
				delete(c.entries, oldKey)
			default:
			}
		}
	}
	c.ring[c.pos] = key
	c.ringUsed[c.pos] = true
	c.pos = (c.pos + 1) % c.maxEntries
	c.mu.Unlock()
}

func (c *sessionDedupCache) fail(key chunkKey, entry *sessionHashEntry, err error) {
	entry.err = err
	close(entry.done)

	c.mu.Lock()
	if c.entries[key] == entry {
		delete(c.entries, key)
	}
	c.mu.Unlock()
}

func (c *sessionDedupCache) evict(key chunkKey) {
	c.mu.Lock()
	if existing, ok := c.entries[key]; ok {
		// Only evict completed entries; never evict a newer in-flight entry.
		select {
		case <-existing.done:
			delete(c.entries, key)
		default:
		}
	}
	c.mu.Unlock()
}

func (c *sessionDedupCache) len() int {
	c.mu.Lock()
	n := len(c.entries)
	c.mu.Unlock()
	return n
}

type chunkWorkItem struct {
	seq     int
	buf     []byte
	rawLen  int
	state   *largeFileState
	sem     chan struct{}
	fileWG  *sync.WaitGroup
	tracker *FileUploadTracker
}

type largeFileState struct {
	mu       sync.Mutex
	chunks   []ChunkArchive
	firstErr error
	aborted  atomic.Bool
}

func (s *largeFileState) recordChunk(ca ChunkArchive) {
	s.mu.Lock()
	if ca.Sequence >= len(s.chunks) {
		grown := make([]ChunkArchive, ca.Sequence+1)
		copy(grown, s.chunks)
		s.chunks = grown
	}
	s.chunks[ca.Sequence] = ca
	s.mu.Unlock()
}

func (s *largeFileState) recordError(err error) {
	if err == nil {
		return
	}
	s.aborted.Store(true)
	s.mu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.mu.Unlock()
}

type CryptoPool struct {
	Key                []byte
	NumWorkers         int
	BlockSize          int   // Chunk size in bytes (defaults to 4 MiB; configured via SetBlockSize)
	LargeFileThreshold int64 // Files strictly larger than this fan chunks across chunk workers (default 4 * BlockSize)
	UploadChan         chan<- UploadJob
	ArchiveChan        chan<- FileArchive
	Verbose            bool
	Compress           bool
	Stats              *BackupStats
	wg                 sync.WaitGroup
	chunkWG            sync.WaitGroup
	chunkJobChan       chan chunkWorkItem
	encryptor          *crypto.ChunkEncryptor
	sessionCache       *sessionDedupCache
	cipherSem          chan struct{} // Caps total in-flight ciphertext buffers without upfront allocation
	cipherFree         chan []byte   // Lazy reusable free-list of ciphertext buffers
	cipherBufCap       int
	cipherAllocated    atomic.Int64 // Count of lazily allocated ciphertext buffers (observability/tests)
	zstdSem            chan struct{}
	zstdFree           chan *zstdScratch
	zstdAllocated      atomic.Int64 // Count of lazily allocated Zstd encoders/buffers (observability/tests)
	rawChunkPool       sync.Pool    // Reusable raw chunk read buffers
	zeroChunk          atomic.Pointer[cachedZeroChunk]
}

type zstdScratch struct {
	encoder *zstd.Encoder
	buf     []byte
}

type cachedZeroChunk struct {
	rawLen     int
	encHash    string
	size       int
	compressed bool
}

// isAllZeros reports whether b consists entirely of zero bytes using a fast
// 8-byte word scan (exits on the first non-zero word for normal data).
func isAllZeros(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

func NewCryptoPool(key []byte, numWorkers int, uploadChan chan<- UploadJob, archiveChan chan<- FileArchive, verbose bool, compress bool, stats *BackupStats, batchSize int, numUploaders int) *CryptoPool {
	if numWorkers <= 0 {
		numWorkers = 1
	}
	// Pool capacity must accommodate:
	// 1. Chunks buffered in UploadChan (cap(uploadChan))
	// 2. Chunks concurrently encrypted by file workers + chunk workers (numWorkers * 2)
	// 3. Chunks held in uploader batches (numUploaders * batchSize)
	// Buffers are allocated LAZILY on demand, so idle or small incremental backups
	// allocate 0 MiB upfront instead of hundreds of MiB.
	poolSize := cap(uploadChan) + (numWorkers * 2) + (numUploaders * batchSize) + 10
	if poolSize < 16 {
		poolSize = 16
	}
	enc, _ := crypto.NewChunkEncryptor(key)

	p := &CryptoPool{
		Key:          key,
		NumWorkers:   numWorkers,
		UploadChan:   uploadChan,
		ArchiveChan:  archiveChan,
		Verbose:      verbose,
		Compress:     compress,
		Stats:        stats,
		encryptor:    enc,
		sessionCache: newSessionDedupCache(defaultMaxSessionCache),
		cipherSem:    make(chan struct{}, poolSize),
		cipherFree:   make(chan []byte, poolSize),
		zstdSem:      make(chan struct{}, numWorkers),
		zstdFree:     make(chan *zstdScratch, numWorkers),
	}
	p.SetBlockSize(defaultBlockSize)
	return p
}

// SetBlockSize configures the chunk size used for file splitting and buffer sizing.
// Must be called before Start(). Non-positive values fall back to defaultBlockSize (4 MiB).
func (p *CryptoPool) SetBlockSize(blockSize int) {
	if blockSize <= 0 {
		blockSize = defaultBlockSize
	}
	p.BlockSize = blockSize
	p.LargeFileThreshold = int64(defaultLargeFileChunks) * int64(blockSize)
	p.cipherBufCap = blockSize + cipherOverhead + 1024
	bs := blockSize
	p.rawChunkPool = sync.Pool{
		New: func() any {
			return make([]byte, bs)
		},
	}
}

// SetMaxSessionCache caps the number of completed chunk hashes retained in
// memory for intra-session deduplication. Must be called before Start().
func (p *CryptoPool) SetMaxSessionCache(maxEntries int) {
	p.sessionCache = newSessionDedupCache(maxEntries)
}

func (p *CryptoPool) acquireCipherBuf() []byte {
	p.cipherSem <- struct{}{}
	select {
	case buf := <-p.cipherFree:
		return buf[:0]
	default:
		p.cipherAllocated.Add(1)
		return make([]byte, 0, p.cipherBufCap)
	}
}

func (p *CryptoPool) releaseCipherBuf(buf []byte) {
	if buf != nil && cap(buf) <= p.cipherBufCap*2 {
		select {
		case p.cipherFree <- buf[:0]:
		default:
		}
	}
	<-p.cipherSem
}

func (p *CryptoPool) acquireZstdScratch() (*zstdScratch, error) {
	p.zstdSem <- struct{}{}
	select {
	case zs := <-p.zstdFree:
		return zs, nil
	default:
		enc, err := newChunkZstdEncoder()
		if err != nil {
			<-p.zstdSem
			return nil, fmt.Errorf("failed to initialize zstd encoder: %w", err)
		}
		p.zstdAllocated.Add(1)
		return &zstdScratch{
			encoder: enc,
			buf:     make([]byte, 0, p.BlockSize),
		}, nil
	}
}

func (p *CryptoPool) releaseZstdScratch(zs *zstdScratch) {
	if zs == nil {
		return
	}
	if cap(zs.buf) > p.BlockSize*2 {
		zs.buf = make([]byte, 0, p.BlockSize)
	} else {
		zs.buf = zs.buf[:0]
	}
	select {
	case p.zstdFree <- zs:
	default:
		zs.encoder.Close()
	}
	<-p.zstdSem
}

func (p *CryptoPool) closeZstdPool() {
	for {
		select {
		case zs := <-p.zstdFree:
			if zs != nil && zs.encoder != nil {
				zs.encoder.Close()
			}
		default:
			return
		}
	}
}

func (p *CryptoPool) invalidateCachedChunk(key chunkKey, encHashHex string) {
	if p.sessionCache != nil {
		p.sessionCache.evict(key)
	}
	if z := p.zeroChunk.Load(); z != nil && z.encHash == encHashHex {
		p.zeroChunk.CompareAndSwap(z, nil)
	}
}

// Start launches the worker goroutines (plus shared chunk-crypto workers for
// parallelizing large files when NumWorkers > 1).
func (p *CryptoPool) Start(jobChan <-chan FileJob) {
	if p.NumWorkers > 1 {
		p.chunkJobChan = make(chan chunkWorkItem, p.NumWorkers*2)
		for i := 0; i < p.NumWorkers; i++ {
			p.chunkWG.Add(1)
			go p.chunkWorker(i + 1)
		}
	}

	// Launch file workers
	for i := 0; i < p.NumWorkers; i++ {
		p.wg.Add(1)
		if p.Verbose {
			log.Printf("Checksum/Encryption thread %d of %d launched", i+1, p.NumWorkers)
		}
		go p.worker(jobChan, &p.wg, i+1)
	}
}

// Wait blocks until all file and chunk workers finish processing jobs.
func (p *CryptoPool) Wait() {
	p.wg.Wait()
	if p.chunkJobChan != nil {
		close(p.chunkJobChan)
		p.chunkWG.Wait()
	}
	p.closeZstdPool()
	log.Println("Crypto pool finished processing all jobs.")
}

// newChunkZstdEncoder creates a per-worker Zstandard encoder tuned for
// high-throughput parallel chunk pipelines: single-threaded internally
// (CryptoPool already runs one encoder per worker goroutine) and SpeedFastest
// (level 1) for high throughput with strong compression on 4 MiB chunks.
func newChunkZstdEncoder() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1),
	)
}

func (p *CryptoPool) worker(jobChan <-chan FileJob, wg *sync.WaitGroup, workerID int) {
	defer wg.Done()

	for job := range jobChan {
		err := p.processFile(job)
		if err != nil {
			log.Printf("[Worker %d] Error processing %s/%s: %v", workerID, job.DirPath, job.FileName, err)
		} else {
			if p.Verbose {
				log.Printf("[Worker %d] Successfully processed %s/%s", workerID, job.DirPath, job.FileName)
			}
		}
	}
}

func (p *CryptoPool) chunkWorker(workerID int) {
	defer p.chunkWG.Done()

	for item := range p.chunkJobChan {
		if !item.state.aborted.Load() {
			ca, err := p.processChunk(item.seq, item.buf[:item.rawLen], item.tracker)
			if err != nil {
				item.state.recordError(err)
			} else {
				item.state.recordChunk(ca)
			}
		}
		p.rawChunkPool.Put(item.buf)
		<-item.sem
		item.fileWG.Done()
	}
}

func (p *CryptoPool) processChunk(sequence int, rawChunk []byte, tracker *FileUploadTracker) (ChunkArchive, error) {
	// Fast path for sparse-file holes / repeated full-size all-zero chunks:
	// skip redundant Zstd compression, keyed BLAKE3, and session cache lookups
	// after the first full-size all-zero chunk has been processed & queued.
	isFullZero := len(rawChunk) > 0 && len(rawChunk) == p.BlockSize && isAllZeros(rawChunk)
	if isFullZero {
		if z := p.zeroChunk.Load(); z != nil && z.rawLen == len(rawChunk) && z.compressed == p.Compress {
			return ChunkArchive{
				Sequence:   sequence,
				EncHash:    z.encHash,
				Size:       z.size,
				Compressed: z.compressed,
			}, nil
		}
	}

	// Compress with zstd (reusing lazily pooled encoder + buffer, capped at
	// NumWorkers total across file and chunk workers) if enabled.
	var zs *zstdScratch
	releaseZstd := func() {
		if zs != nil {
			p.releaseZstdScratch(zs)
			zs = nil
		}
	}
	defer releaseZstd()

	var chunk []byte
	if p.Compress {
		var err error
		zs, err = p.acquireZstdScratch()
		if err != nil {
			return ChunkArchive{}, err
		}
		zs.buf = zs.encoder.EncodeAll(rawChunk, zs.buf[:0])
		chunk = zs.buf
	} else {
		chunk = rawChunk
	}

	// Compute one 32-byte keyed BLAKE3 hash per chunk: all 32 bytes serve
	// as the local dedup key, and the first 24 bytes are the convergent
	// XChaCha20-Poly1305 nonce (eliminating a redundant 4 MiB BLAKE3 pass).
	var keyedHash [32]byte
	var plainKey chunkKey
	if p.encryptor != nil {
		keyedHash = p.encryptor.KeyedChunkHash(chunk)
		plainKey = chunkKey(keyedHash)
	} else {
		copy(plainKey[:], crypto.Hash(chunk))
	}

	// Check bounded session deduplication cache (prevents duplicate concurrent
	// encryption while capping RAM flat even on petabyte-scale backups).
	var encHashHex string
	ciphertextSize := len(chunk) + cipherOverhead

	entry, loaded := p.sessionCache.lookupOrClaim(plainKey)
	if loaded {
		// Release the Zstd encoder/buffer before waiting on another worker.
		releaseZstd()
		// Another worker is processing (or recently finished) this hash
		select {
		case <-entry.done:
			if entry.err != nil {
				return ChunkArchive{}, entry.err
			}
			encHashHex = entry.encHashHex
		case <-time.After(5 * time.Minute):
			return ChunkArchive{}, fmt.Errorf("timeout waiting for concurrent worker to process hash %s", plainKey)
		}
	} else {
		// We own this hash for this session — encrypt it using the pre-computed keyed nonce
		cipherBuf := p.acquireCipherBuf()
		var ciphertext []byte
		var encErr error
		if p.encryptor != nil {
			ciphertext, encErr = p.encryptor.EncryptWithNonce(chunk, keyedHash[:crypto.NonceSizeX], cipherBuf)
		} else {
			ciphertext, encErr = crypto.EncryptTo(p.Key, chunk, cipherBuf)
		}
		// Done reading compressed plaintext; return Zstd encoder/buffer before hashing/uploading.
		releaseZstd()
		if encErr != nil {
			err := fmt.Errorf("encryption error: %w", encErr)
			p.releaseCipherBuf(cipherBuf)
			p.sessionCache.fail(plainKey, entry, err)
			return ChunkArchive{}, err
		}

		// Hash ciphertext chunk
		encHash := crypto.Hash(ciphertext)
		encHashHex = hex.EncodeToString(encHash)

		// Publish result to waiters and record in bounded eviction ring
		p.sessionCache.complete(plainKey, entry, encHashHex)

		// Queue for upload (In-Memory) — uploader calls Release to return buffer
		tracker.AddChunk()
		pool := p
		pKey := plainKey
		eHash := encHashHex
		p.UploadChan <- UploadJob{
			Hash:      encHashHex,
			Size:      int64(ciphertextSize),
			Data:      ciphertext,
			IsSpecial: false,
			Release: func() {
				pool.releaseCipherBuf(ciphertext)
			},
			OnFail: func() {
				pool.invalidateCachedChunk(pKey, eHash)
			},
			FileTracker: tracker,
		}
	}

	if isFullZero {
		p.zeroChunk.Store(&cachedZeroChunk{
			rawLen:     len(rawChunk),
			encHash:    encHashHex,
			size:       ciphertextSize,
			compressed: p.Compress,
		})
	}

	return ChunkArchive{
		Sequence:   sequence,
		EncHash:    encHashHex,
		Size:       ciphertextSize,
		Compressed: p.Compress,
	}, nil
}

func (p *CryptoPool) processFile(job FileJob) error {
	fullPath := filepath.Join(job.DirPath, job.FileName)

	if job.Deleted {
		p.ArchiveChan <- FileArchive{
			DirPath:  job.DirPath,
			FileName: job.FileName,
			BackupID: job.BackupID,
			Deleted:  true,
		}
		return nil
	}

	// 1. Read file stats (Lstat to avoid following symlinks)
	info, err := os.Lstat(fullPath)
	if err != nil {
		return err
	}

	// Extract UID, GID, and permissions
	var fileUID, fileGID uint32
	var fileMode os.FileMode
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		fileUID = stat.Uid
		fileGID = stat.Gid
	}
	fileMode = info.Mode().Perm()

	// Handle symbolic links without following them (handles file symlinks,
	// directory symlinks, relative links, and dangling links safely with 0 blobs).
	if info.Mode()&os.ModeSymlink != 0 {
		target, err := os.Readlink(fullPath)
		if err != nil {
			return fmt.Errorf("readlink error: %w", err)
		}
		targetSize := int64(len(target))
		p.ArchiveChan <- FileArchive{
			DirPath:       job.DirPath,
			FileName:      job.FileName,
			BackupID:      job.BackupID,
			Deleted:       false,
			Mtime:         info.ModTime().Unix(),
			MtimeNs:       int64(info.ModTime().Nanosecond()),
			Size:          targetSize,
			UID:           fileUID,
			GID:           fileGID,
			Mode:          uint32(fileMode),
			PlainHash:     hex.EncodeToString(crypto.Hash([]byte(target))),
			SymlinkTarget: target,
		}
		if p.Stats != nil {
			p.Stats.AddFileRead(targetSize)
		}
		return nil
	}

	// Skip non-regular special files (FIFOs/named pipes, sockets, device nodes)
	// so os.Open can never hang or error on them.
	if !info.Mode().IsRegular() {
		if p.Verbose {
			log.Printf("Skipping non-regular file: %s (mode=%v)", fullPath, info.Mode())
		}
		return nil
	}

	// 2. Open file for streaming
	inFile, err := os.Open(fullPath)
	if err != nil {
		return err
	}
	defer inFile.Close()

	// We'll compute the full file hash as we read it
	fullPlainHasher := blake3.New(32, nil)

	archive := FileArchive{
		DirPath:  job.DirPath,
		FileName: job.FileName,
		BackupID: job.BackupID,
		Deleted:  false,
		Mtime:    info.ModTime().Unix(),
		MtimeNs:  int64(info.ModTime().Nanosecond()),
		Size:     info.Size(),
		UID:      fileUID,
		GID:      fileGID,
		Mode:     uint32(fileMode),
		Chunks:   []ChunkArchive{},
	}

	threshold := p.LargeFileThreshold
	if threshold <= 0 {
		threshold = int64(defaultLargeFileChunks) * int64(p.BlockSize)
	}

	// 4. Process in 4MB blocks:
	//    - Large files fan out chunk compression/hashing/encryption across all
	//      shared chunk workers so a single giant file saturates multiple cores.
	//    - Small/medium files run inline with zero extra channel overhead.
	tracker := NewFileUploadTracker(p.Stats)
	defer tracker.FinishReading()

	var totalRead int64
	if p.chunkJobChan != nil && info.Size() > threshold {
		var err error
		totalRead, err = p.processLargeFileChunks(inFile, info.Size(), fullPlainHasher, &archive, tracker)
		if err != nil {
			return err
		}
	} else {
		chunkBuf := p.rawChunkPool.Get().([]byte)
		defer p.rawChunkPool.Put(chunkBuf)
		sequence := 0

		for {
			n, err := io.ReadFull(inFile, chunkBuf)
			if n > 0 {
				totalRead += int64(n)
				rawChunk := chunkBuf[:n]
				fullPlainHasher.Write(rawChunk) // Full file hash uses raw data

				ca, procErr := p.processChunk(sequence, rawChunk, tracker)
				if procErr != nil {
					return procErr
				}
				archive.Chunks = append(archive.Chunks, ca)
				sequence++
			}
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			if err != nil {
				return fmt.Errorf("file read error: %w", err)
			}
		}
	}

	// 5. Finalize full file metadata and send to StateManager
	archive.Size = totalRead
	archive.PlainHash = hex.EncodeToString(fullPlainHasher.Sum(nil))
	p.ArchiveChan <- archive

	if p.Stats != nil {
		p.Stats.AddFileRead(totalRead)
	}

	return nil
}

func (p *CryptoPool) processLargeFileChunks(inFile *os.File, fileSize int64, fullPlainHasher *blake3.Hasher, archive *FileArchive, tracker *FileUploadTracker) (int64, error) {
	blockSize := int64(p.BlockSize)
	if blockSize <= 0 {
		blockSize = defaultBlockSize
	}
	estChunks := int((fileSize + blockSize - 1) / blockSize)
	if estChunks < 0 {
		estChunks = 0
	}
	state := &largeFileState{
		chunks: make([]ChunkArchive, estChunks),
	}
	// Cap in-flight raw read buffers per large file to bound RAM on multi-TB files.
	inFlightSem := make(chan struct{}, p.NumWorkers*2)
	var fileWG sync.WaitGroup
	sequence := 0
	var totalRead int64
	var readErr error

	for {
		if state.aborted.Load() {
			break
		}
		inFlightSem <- struct{}{}
		buf := p.rawChunkPool.Get().([]byte)
		n, err := io.ReadFull(inFile, buf)
		if n > 0 {
			totalRead += int64(n)
			fullPlainHasher.Write(buf[:n])
			fileWG.Add(1)
			p.chunkJobChan <- chunkWorkItem{
				seq:     sequence,
				buf:     buf,
				rawLen:  n,
				state:   state,
				sem:     inFlightSem,
				fileWG:  &fileWG,
				tracker: tracker,
			}
			sequence++
		} else {
			p.rawChunkPool.Put(buf)
			<-inFlightSem
		}

		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			readErr = fmt.Errorf("file read error: %w", err)
			state.recordError(readErr)
			break
		}
	}

	fileWG.Wait()
	if readErr != nil {
		return totalRead, readErr
	}
	if state.firstErr != nil {
		return totalRead, state.firstErr
	}
	archive.Chunks = state.chunks[:sequence]
	return totalRead, nil
}
