package client

import (
	"fmt"
	"io"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
	"lukechampine.com/blake3"
	"p2p-backup/internal/crypto"
)

// CryptoBenchOptions configures the zero-I/O client crypto/hashing benchmark.
type CryptoBenchOptions struct {
	ThreadCounts []int         // Worker thread counts to test (e.g. []int{1, 4, 8, 16})
	Duration     time.Duration // Duration per measurement (default 3s)
	BlockSizeKB  int           // Chunk size in KiB (default 4096 = 4 MiB)
	PoolMB       int           // Pre-generated fake data pool in MiB (default 256)
	Compress     bool          // Include Zstandard compression before hashing/encrypting
	DataPattern  string        // "random", "compressible", or "zero"
	Breakdown    bool          // Also benchmark each individual stage at the last thread count
	Out          io.Writer     // Output writer (defaults to io.Discard if nil)
}

// CryptoBenchResult captures throughput metrics for one thread-count measurement.
type CryptoBenchResult struct {
	Label        string
	Threads      int
	Elapsed      time.Duration
	Blocks       int64
	RawBytes     int64
	OutBytes     int64
	SinkChecksum uint64
}

// ParseThreadCounts parses a comma-separated list of positive worker thread counts (e.g. "1,2,4,8").
func ParseThreadCounts(spec string) ([]int, error) {
	var counts []int
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("thread count %q must be a positive integer", part)
		}
		counts = append(counts, n)
	}
	if len(counts) == 0 {
		return nil, fmt.Errorf("at least one thread count is required")
	}
	return counts, nil
}

// RunCryptoBench runs an in-memory, zero-I/O benchmark of the exact client
// CryptoPool pipeline (optional zstd + plaintext chunk BLAKE3 + full-file BLAKE3
// + convergent XChaCha20-Poly1305 EncryptTo + ciphertext BLAKE3).
func RunCryptoBench(opts CryptoBenchOptions) ([]CryptoBenchResult, error) {
	out := opts.Out
	if out == nil {
		out = io.Discard
	}
	if len(opts.ThreadCounts) == 0 {
		opts.ThreadCounts = []int{runtime.NumCPU()}
	}
	if opts.Duration <= 0 {
		opts.Duration = 3 * time.Second
	}
	if opts.BlockSizeKB <= 0 {
		opts.BlockSizeKB = 4096
	}
	if opts.PoolMB <= 0 {
		opts.PoolMB = 256
	}
	if opts.DataPattern == "" {
		opts.DataPattern = "random"
	}

	blockSize := opts.BlockSizeKB * 1024
	numBlocks := (opts.PoolMB * 1024 * 1024) / blockSize
	if numBlocks < 1 {
		numBlocks = 1
	}

	blocks, err := generateBenchBlocks(numBlocks, blockSize, opts.DataPattern)
	if err != nil {
		return nil, err
	}

	key := crypto.Hash([]byte("bdr-client-bench-key-v1"))
	chunkEnc, err := crypto.NewChunkEncryptor(key)
	if err != nil {
		return nil, fmt.Errorf("init chunk encryptor: %w", err)
	}

	fmt.Fprintf(out, "BDR Client Crypto Pipeline Benchmark (zero disk/network I/O)\n")
	fmt.Fprintf(out, "CPU: %d logical cores (%s/%s) | Block: %d KiB | Pool: %d blocks (%d MiB) | Pattern: %s | Compress: %t | Duration: %s\n\n",
		runtime.NumCPU(), runtime.GOOS, runtime.GOARCH,
		opts.BlockSizeKB, numBlocks, (numBlocks*blockSize)/(1024*1024),
		opts.DataPattern, opts.Compress, opts.Duration)

	fmt.Fprintf(out, "=== Full Client Pipeline (")
	if opts.Compress {
		fmt.Fprintf(out, "zstd + ")
	}
	fmt.Fprintf(out, "keyed BLAKE3 nonce/hash + file BLAKE3 + XChaCha20-Poly1305 Seal + enc BLAKE3) ===\n")
	fmt.Fprintf(out, "%-8s | %-10s | %-12s | %-10s | %-12s | %-10s | %-12s\n",
		"Threads", "Blocks", "Input MB/s", "Input Gbps", "Output MB/s", "Ratio", "MB/s / Core")
	fmt.Fprintln(out, strings.Repeat("-", 92))

	results := make([]CryptoBenchResult, 0, len(opts.ThreadCounts))
	var sinkTotal uint64
	for _, n := range opts.ThreadCounts {
		res := runFullPipelineBench(blocks, chunkEnc, n, opts.Duration, opts.Compress)
		sinkTotal ^= res.SinkChecksum
		results = append(results, res)
		printBenchRow(out, res)
	}

	if opts.Breakdown {
		tCount := opts.ThreadCounts[len(opts.ThreadCounts)-1]
		fmt.Fprintf(out, "\n=== Per-Stage Breakdown (%d thread(s)) ===\n", tCount)
		fmt.Fprintf(out, "%-36s | %-12s | %-10s | %-12s\n", "Stage", "Input MB/s", "Input Gbps", "MB/s / Core")
		fmt.Fprintln(out, strings.Repeat("-", 80))

		// Pre-encrypt the block pool once so Stage 5 benchmarks BLAKE3 over real ciphertext blocks.
		encBlocks := make([][]byte, len(blocks))
		for i, b := range blocks {
			ct, err := crypto.Encrypt(key, b)
			if err != nil {
				return nil, fmt.Errorf("prepare encrypted benchmark block %d: %w", i, err)
			}
			encBlocks[i] = ct
		}
		var fixedNonce [crypto.NonceSizeX]byte

		stages := []struct {
			name   string
			blocks [][]byte
			fn     func([]byte, *zstd.Encoder, *[]byte, []byte) ([]byte, uint64)
		}{
			{
				name:   "1. File BLAKE3 (crypto.Hash)",
				blocks: blocks,
				fn: func(raw []byte, _ *zstd.Encoder, _ *[]byte, _ []byte) ([]byte, uint64) {
					h := crypto.Hash(raw)
					return raw, uint64(h[0])
				},
			},
			{
				name:   "2. Zstd compress (EncodeAll)",
				blocks: blocks,
				fn: func(raw []byte, enc *zstd.Encoder, cbuf *[]byte, _ []byte) ([]byte, uint64) {
					*cbuf = enc.EncodeAll(raw, (*cbuf)[:0])
					return *cbuf, uint64(len(*cbuf))
				},
			},
			{
				name:   "3. Keyed BLAKE3 (nonce + dedup hash)",
				blocks: blocks,
				fn: func(raw []byte, _ *zstd.Encoder, _ *[]byte, _ []byte) ([]byte, uint64) {
					h := chunkEnc.KeyedChunkHash(raw)
					return raw, uint64(h[0])
				},
			},
			{
				name:   "4. XChaCha20-Poly1305 Seal only",
				blocks: blocks,
				fn: func(raw []byte, _ *zstd.Encoder, _ *[]byte, ciph []byte) ([]byte, uint64) {
					ct, err := chunkEnc.EncryptWithNonce(raw, fixedNonce[:], ciph)
					if err != nil {
						panic(err)
					}
					return ct, uint64(ct[0])
				},
			},
			{
				name:   "5. Encrypted BLAKE3 (crypto.Hash)",
				blocks: encBlocks,
				fn: func(ct []byte, _ *zstd.Encoder, _ *[]byte, _ []byte) ([]byte, uint64) {
					h := crypto.Hash(ct)
					return ct, uint64(h[0])
				},
			},
		}

		for _, st := range stages {
			res := runStageBench(st.name, st.blocks, tCount, opts.Duration, st.fn)
			sinkTotal ^= res.SinkChecksum
			secs := res.Elapsed.Seconds()
			inMBs := float64(res.RawBytes) / (1024 * 1024) / secs
			inGbps := float64(res.RawBytes) * 8 / 1e9 / secs
			perCore := inMBs / float64(res.Threads)
			fmt.Fprintf(out, "%-36s | %12.1f | %10.2f | %12.1f\n", st.name, inMBs, inGbps, perCore)
		}
	}

	if sinkTotal == 0xdeadbeefcafebabe {
		fmt.Fprintf(out, "sink=%x\n", sinkTotal)
	}
	return results, nil
}

func printBenchRow(out io.Writer, res CryptoBenchResult) {
	secs := res.Elapsed.Seconds()
	inMBs := float64(res.RawBytes) / (1024 * 1024) / secs
	inGbps := float64(res.RawBytes) * 8 / 1e9 / secs
	outMBs := float64(res.OutBytes) / (1024 * 1024) / secs
	ratio := float64(res.RawBytes) / float64(max(1, res.OutBytes))
	perCore := inMBs / float64(res.Threads)
	fmt.Fprintf(out, "%-8d | %-10d | %12.1f | %10.2f | %12.1f | %9.2fx | %12.1f\n",
		res.Threads, res.Blocks, inMBs, inGbps, outMBs, ratio, perCore)
}

func runFullPipelineBench(blocks [][]byte, chunkEnc *crypto.ChunkEncryptor, threads int, dur time.Duration, compress bool) CryptoBenchResult {
	var totalBlocks atomic.Int64
	var totalRaw atomic.Int64
	var totalOut atomic.Int64
	var sink atomic.Uint64
	var stop atomic.Bool

	startGate := make(chan struct{})
	var readyWG sync.WaitGroup
	var doneWG sync.WaitGroup

	blockSize := len(blocks[0])
	cipherCap := blockSize + crypto.NonceSizeX + 16 + 1024

	for w := 0; w < threads; w++ {
		readyWG.Add(1)
		doneWG.Add(1)
		go func(workerID int) {
			defer doneWG.Done()

			var zstdEnc *zstd.Encoder
			var compressBuf []byte
			if compress {
				var err error
				zstdEnc, err = zstd.NewWriter(nil)
				if err != nil {
					panic(err)
				}
				defer zstdEnc.Close()
				compressBuf = make([]byte, 0, blockSize)
			}
			cipherBuf := make([]byte, 0, cipherCap)
			fileHasher := blake3.New(32, nil)

			idx := workerID % len(blocks)
			var localBlocks, localRaw, localOut int64
			var localSink uint64

			readyWG.Done()
			<-startGate

			for !stop.Load() {
				rawChunk := blocks[idx]
				idx++
				if idx == len(blocks) {
					idx = 0
				}

				chunk := rawChunk
				if compress {
					compressBuf = zstdEnc.EncodeAll(rawChunk, compressBuf[:0])
					chunk = compressBuf
				}

				keyedHash := chunkEnc.KeyedChunkHash(chunk)
				_, _ = fileHasher.Write(rawChunk)

				ciphertext, err := chunkEnc.EncryptWithNonce(chunk, keyedHash[:crypto.NonceSizeX], cipherBuf)
				if err != nil {
					panic(err)
				}

				encHash := crypto.Hash(ciphertext)

				localSink ^= uint64(keyedHash[0]) ^ (uint64(encHash[0]) << 8)
				localBlocks++
				localRaw += int64(len(rawChunk))
				localOut += int64(len(ciphertext))

				if localBlocks&7 == 0 {
					s := fileHasher.Sum(nil)
					localSink ^= uint64(s[0]) << 16
					fileHasher.Reset()
				}
			}

			totalBlocks.Add(localBlocks)
			totalRaw.Add(localRaw)
			totalOut.Add(localOut)
			sink.Add(localSink)
		}(w)
	}

	readyWG.Wait()
	start := time.Now()
	close(startGate)
	time.Sleep(dur)
	stop.Store(true)
	doneWG.Wait()
	elapsed := time.Since(start)

	return CryptoBenchResult{
		Label:        "full",
		Threads:      threads,
		Elapsed:      elapsed,
		Blocks:       totalBlocks.Load(),
		RawBytes:     totalRaw.Load(),
		OutBytes:     totalOut.Load(),
		SinkChecksum: sink.Load(),
	}
}

func runStageBench(name string, blocks [][]byte, threads int, dur time.Duration, fn func([]byte, *zstd.Encoder, *[]byte, []byte) ([]byte, uint64)) CryptoBenchResult {
	var totalBlocks atomic.Int64
	var totalRaw atomic.Int64
	var totalOut atomic.Int64
	var sink atomic.Uint64
	var stop atomic.Bool

	startGate := make(chan struct{})
	var readyWG sync.WaitGroup
	var doneWG sync.WaitGroup

	blockSize := len(blocks[0])
	cipherCap := blockSize + crypto.NonceSizeX + 16 + 1024

	for w := 0; w < threads; w++ {
		readyWG.Add(1)
		doneWG.Add(1)
		go func(workerID int) {
			defer doneWG.Done()

			zstdEnc, err := zstd.NewWriter(nil)
			if err != nil {
				panic(err)
			}
			defer zstdEnc.Close()
			compressBuf := make([]byte, 0, blockSize)
			cipherBuf := make([]byte, 0, cipherCap)

			idx := workerID % len(blocks)
			var localBlocks, localRaw, localOut int64
			var localSink uint64

			readyWG.Done()
			<-startGate

			for !stop.Load() {
				rawChunk := blocks[idx]
				idx++
				if idx == len(blocks) {
					idx = 0
				}
				out, s := fn(rawChunk, zstdEnc, &compressBuf, cipherBuf)
				localSink ^= s
				localBlocks++
				localRaw += int64(len(rawChunk))
				localOut += int64(len(out))
			}

			totalBlocks.Add(localBlocks)
			totalRaw.Add(localRaw)
			totalOut.Add(localOut)
			sink.Add(localSink)
		}(w)
	}

	readyWG.Wait()
	start := time.Now()
	close(startGate)
	time.Sleep(dur)
	stop.Store(true)
	doneWG.Wait()
	elapsed := time.Since(start)

	return CryptoBenchResult{
		Label:        name,
		Threads:      threads,
		Elapsed:      elapsed,
		Blocks:       totalBlocks.Load(),
		RawBytes:     totalRaw.Load(),
		OutBytes:     totalOut.Load(),
		SinkChecksum: sink.Load(),
	}
}

func generateBenchBlocks(count, blockSize int, pattern string) ([][]byte, error) {
	blocks := make([][]byte, count)
	switch strings.ToLower(strings.TrimSpace(pattern)) {
	case "zero":
		for i := range blocks {
			blocks[i] = make([]byte, blockSize)
		}
	case "compressible", "text":
		phrase := []byte("2026-12-12T00:00:00Z INFO backup.pipeline chunk=000000 status=ok path=/home/user/projects/backups-done-right/internal/client/worker.go bytes=4194304\n")
		for i := range blocks {
			b := make([]byte, blockSize)
			var state uint64 = 0x9e3779b97f4a7c15 ^ uint64(i+1)*0xbf58476d1ce4e5b9
			for off := 0; off < blockSize; {
				if (off/len(phrase))%4 == 0 {
					state ^= state >> 12
					state ^= state << 25
					state ^= state >> 27
					v := state * 0x2545f4914f6cdd1d
					for k := 0; k < 8 && off < blockSize; k++ {
						b[off] = byte('a' + (v>>uint(k*8))%26)
						off++
					}
				}
				n := copy(b[off:], phrase)
				off += n
			}
			blocks[i] = b
		}
	case "random":
		var state uint64 = 0x243f6a8885a308d3
		for i := range blocks {
			b := make([]byte, blockSize)
			for off := 0; off+8 <= blockSize; off += 8 {
				state ^= state >> 12
				state ^= state << 25
				state ^= state >> 27
				v := state * 0x2545f4914f6cdd1d
				b[off] = byte(v)
				b[off+1] = byte(v >> 8)
				b[off+2] = byte(v >> 16)
				b[off+3] = byte(v >> 24)
				b[off+4] = byte(v >> 32)
				b[off+5] = byte(v >> 40)
				b[off+6] = byte(v >> 48)
				b[off+7] = byte(v >> 56)
			}
			blocks[i] = b
		}
	default:
		return nil, fmt.Errorf("unknown -data pattern %q (expected 'random', 'compressible', or 'zero')", pattern)
	}
	return blocks, nil
}
