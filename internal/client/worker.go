package client

import (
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
	// defaultLargeFileThreshold is the minimum file size (16 MiB = 4 chunks)
	// above which CryptoPool fans chunks out across its shared chunk worker pool
	// instead of processing the file serially on a single core.
	defaultLargeFileThreshold = 4 * defaultBlockSize
	// cipherOverhead is the nonce (24 bytes) + Poly1305 tag (16 bytes).
	cipherOverhead = crypto.NonceSizeX + 16
)

// UploadJob represents a blob that is ready to be uploaded.
type UploadJob struct {
	Hash      string // Blob hash
	Size      int64  // Blob size
	Data      []byte // Encrypted data in memory
	IsSpecial bool
	Release   func() // Returns the Data buffer to the pool (nil if not pooled)
}

// FileArchive represents a completed file ready to be saved to local state.
type FileArchive struct {
	DirPath   string
	FileName  string
	BackupID  int64
	Deleted   bool
	Mtime     int64
	Size      int64
	UID       uint32
	GID       uint32
	Mode      uint32
	PlainHash string
	Chunks    []ChunkArchive
}

type ChunkArchive struct {
	Sequence  int
	PlainHash string
	EncHash   string
	Size      int
}

type sessionHashEntry struct {
	encHashHex string
	err        error
	done       chan struct{}
}

type chunkWorkItem struct {
	seq      int
	buf      []byte
	rawLen   int
	state    *largeFileState
	sem      chan struct{}
	fileWG   *sync.WaitGroup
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
	LargeFileThreshold int64 // Files strictly larger than this fan chunks across chunk workers (default 16 MiB)
	UploadChan         chan<- UploadJob
	ArchiveChan        chan<- FileArchive
	Verbose            bool
	Compress           bool
	Stats              *BackupStats
	wg                 sync.WaitGroup
	chunkWG            sync.WaitGroup
	chunkJobChan       chan chunkWorkItem
	encryptor          *crypto.ChunkEncryptor
	sessionUploads     sync.Map    // Track hashes already queued in this session (keyedChunkHashHex -> encHashHex)
	cipherBufs         chan []byte // Pre-allocated free-list of reusable ciphertext buffers
	rawChunkPool       sync.Pool   // Reusable raw chunk read buffers
}

func NewCryptoPool(key []byte, numWorkers int, uploadChan chan<- UploadJob, archiveChan chan<- FileArchive, verbose bool, compress bool, stats *BackupStats, batchSize int, numUploaders int) *CryptoPool {
	if numWorkers <= 0 {
		numWorkers = 1
	}
	// Pool size must be large enough to handle:
	// 1. Chunks in the upload pipeline (chan cap)
	// 2. Chunks being processed concurrently by file workers + chunk workers (numWorkers * 2)
	// 3. Chunks being hoarded in uploader batches (numUploaders * batchSize)
	poolSize := cap(uploadChan) + (numWorkers * 2) + (numUploaders * batchSize) + 10
	if poolSize < 100 {
		poolSize = 100
	}
	cipherBufs := make(chan []byte, poolSize)
	for i := 0; i < poolSize; i++ {
		cipherBufs <- make([]byte, 0, defaultBlockSize+cipherOverhead+1024)
	}
	enc, _ := crypto.NewChunkEncryptor(key)

	return &CryptoPool{
		Key:                key,
		NumWorkers:         numWorkers,
		LargeFileThreshold: defaultLargeFileThreshold,
		UploadChan:         uploadChan,
		ArchiveChan:        archiveChan,
		Verbose:            verbose,
		Compress:           compress,
		Stats:              stats,
		encryptor:          enc,
		cipherBufs:         cipherBufs,
		rawChunkPool: sync.Pool{
			New: func() any {
				return make([]byte, defaultBlockSize)
			},
		},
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

	var zstdEncoder *zstd.Encoder
	var compressBuf []byte
	if p.Compress {
		var err error
		zstdEncoder, err = newChunkZstdEncoder()
		if err != nil {
			log.Printf("[Worker %d] Critical Error: Failed to initialize Zstd encoder: %v", workerID, err)
			return
		}
		defer zstdEncoder.Close()
		// Worker-local compression buffer, reused across all chunks/files.
		compressBuf = make([]byte, 0, defaultBlockSize)
	}

	for job := range jobChan {
		err := p.processFile(job, zstdEncoder, &compressBuf)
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

	var zstdEncoder *zstd.Encoder
	var compressBuf []byte
	if p.Compress {
		var err error
		zstdEncoder, err = newChunkZstdEncoder()
		if err != nil {
			log.Printf("[ChunkWorker %d] Critical Error: Failed to initialize Zstd encoder: %v", workerID, err)
			return
		}
		defer zstdEncoder.Close()
		compressBuf = make([]byte, 0, defaultBlockSize)
	}

	for item := range p.chunkJobChan {
		if !item.state.aborted.Load() {
			ca, err := p.processChunk(item.seq, item.buf[:item.rawLen], zstdEncoder, &compressBuf)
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

func (p *CryptoPool) processChunk(sequence int, rawChunk []byte, zstdEncoder *zstd.Encoder, compressBuf *[]byte) (ChunkArchive, error) {
	// Compress with zstd (reuses worker-local buffer) if enabled
	var chunk []byte
	if p.Compress {
		*compressBuf = zstdEncoder.EncodeAll(rawChunk, (*compressBuf)[:0])
		chunk = *compressBuf
	} else {
		chunk = rawChunk
	}

	// Compute one 32-byte keyed BLAKE3 hash per chunk: all 32 bytes serve
	// as the local dedup key, and the first 24 bytes are the convergent
	// XChaCha20-Poly1305 nonce (eliminating a redundant 4 MiB BLAKE3 pass).
	var keyedHash [32]byte
	var plainHashHex string
	if p.encryptor != nil {
		keyedHash = p.encryptor.KeyedChunkHash(chunk)
		plainHashHex = hex.EncodeToString(keyedHash[:])
	} else {
		plainHashHex = hex.EncodeToString(crypto.Hash(chunk))
	}

	// Check session deduplication — fast in-memory cache to prevent concurrent processing of the same chunk
	var encHashHex string
	ciphertextSize := len(chunk) + cipherOverhead

	entry := &sessionHashEntry{done: make(chan struct{})}
	actualEntry, loaded := p.sessionUploads.LoadOrStore(plainHashHex, entry)
	if loaded {
		// Another worker is processing this hash — wait for it to finish encrypting
		e := actualEntry.(*sessionHashEntry)
		select {
		case <-e.done:
			if e.err != nil {
				return ChunkArchive{}, e.err
			}
			encHashHex = e.encHashHex
		case <-time.After(5 * time.Minute):
			return ChunkArchive{}, fmt.Errorf("timeout waiting for concurrent worker to process hash %s", plainHashHex)
		}
	} else {
		// We own this hash for this session — encrypt it using the pre-computed keyed nonce
		cipherBuf := <-p.cipherBufs
		var ciphertext []byte
		var encErr error
		if p.encryptor != nil {
			ciphertext, encErr = p.encryptor.EncryptWithNonce(chunk, keyedHash[:crypto.NonceSizeX], cipherBuf)
		} else {
			ciphertext, encErr = crypto.EncryptTo(p.Key, chunk, cipherBuf)
		}
		if encErr != nil {
			entry.err = fmt.Errorf("encryption error: %w", encErr)
			close(entry.done)
			p.cipherBufs <- cipherBuf[:0]
			p.sessionUploads.Delete(plainHashHex)
			return ChunkArchive{}, entry.err
		}

		// Hash ciphertext chunk
		encHash := crypto.Hash(ciphertext)
		encHashHex = hex.EncodeToString(encHash)

		// Update session cache with actual encHashHex and signal waiting workers
		entry.encHashHex = encHashHex
		close(entry.done)

		// Queue for upload (In-Memory) — uploader calls Release to return buffer
		bufs := p.cipherBufs // capture for closure
		p.UploadChan <- UploadJob{
			Hash:      encHashHex,
			Size:      int64(ciphertextSize),
			Data:      ciphertext,
			IsSpecial: false,
			Release: func() {
				bufs <- cipherBuf[:0]
			},
		}
	}

	return ChunkArchive{
		Sequence:  sequence,
		PlainHash: plainHashHex,
		EncHash:   encHashHex,
		Size:      ciphertextSize,
	}, nil
}

func (p *CryptoPool) processFile(job FileJob, zstdEncoder *zstd.Encoder, compressBuf *[]byte) error {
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
		Size:     info.Size(),
		UID:      fileUID,
		GID:      fileGID,
		Mode:     uint32(fileMode),
		Chunks:   []ChunkArchive{},
	}

	threshold := p.LargeFileThreshold
	if threshold <= 0 {
		threshold = defaultLargeFileThreshold
	}

	// 4. Process in 4MB blocks:
	//    - Large files fan out chunk compression/hashing/encryption across all
	//      shared chunk workers so a single giant file saturates multiple cores.
	//    - Small/medium files run inline with zero extra channel overhead.
	if p.chunkJobChan != nil && info.Size() > threshold {
		if err := p.processLargeFileChunks(inFile, info.Size(), fullPlainHasher, &archive); err != nil {
			return err
		}
	} else {
		chunkBuf := p.rawChunkPool.Get().([]byte)
		defer p.rawChunkPool.Put(chunkBuf)
		sequence := 0

		for {
			n, err := io.ReadFull(inFile, chunkBuf)
			if n > 0 {
				rawChunk := chunkBuf[:n]
				fullPlainHasher.Write(rawChunk) // Full file hash uses raw data

				ca, procErr := p.processChunk(sequence, rawChunk, zstdEncoder, compressBuf)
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
	archive.PlainHash = hex.EncodeToString(fullPlainHasher.Sum(nil))
	p.ArchiveChan <- archive

	if p.Stats != nil {
		p.Stats.AddFileRead(info.Size())
	}

	return nil
}

func (p *CryptoPool) processLargeFileChunks(inFile *os.File, fileSize int64, fullPlainHasher *blake3.Hasher, archive *FileArchive) error {
	estChunks := int((fileSize + defaultBlockSize - 1) / defaultBlockSize)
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
	var readErr error

	for {
		if state.aborted.Load() {
			break
		}
		inFlightSem <- struct{}{}
		buf := p.rawChunkPool.Get().([]byte)
		n, err := io.ReadFull(inFile, buf)
		if n > 0 {
			fullPlainHasher.Write(buf[:n])
			fileWG.Add(1)
			p.chunkJobChan <- chunkWorkItem{
				seq:    sequence,
				buf:    buf,
				rawLen: n,
				state:  state,
				sem:    inFlightSem,
				fileWG: &fileWG,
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
		return readErr
	}
	if state.firstErr != nil {
		return state.firstErr
	}
	archive.Chunks = state.chunks[:sequence]
	return nil
}
