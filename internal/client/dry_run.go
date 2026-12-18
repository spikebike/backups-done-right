package client

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log"
	"runtime"
	"sync"
	"time"

	"p2p-backup/internal/config"
	"p2p-backup/internal/rpc"
)

// DryRunOptions configures RunBackupDryRun.
type DryRunOptions struct {
	DB                *sql.DB
	RPCClient         RPCClient
	DataKey           []byte
	Sources           []config.BackupSource
	GlobalExcludes    []string
	ExcludeCaches     *bool // Defaults to true when nil
	ExcludeSQLiteDB   string
	ScanThreads       int
	CryptoThreads     int
	OfferThreads      int
	BatchSize         int
	MaxPipelineMemMB  int
	BlockSizeBytes    int
	EnableCompression bool
	Verbose           bool
}

// DryRunReport summarizes what a real backup would find and upload,
// without writing to backup.db or uploading any data to the server.
type DryRunReport struct {
	Crawl                 CrawlMetrics
	ChunksOffered         int64
	ChunksOfferedBytes    int64 // Total encrypted bytes of all offered chunks
	ChunksDeduped         int64
	ChunksDedupedBytes    int64 // Encrypted bytes already present on server
	ChunksToUpload        int64
	UploadEncryptedBytes  int64 // Encrypted bytes the server would request
	FilesToUpload         int64 // Distinct new/changed files with >= 1 chunk needed by server
	FilesToUploadRawBytes int64 // Total raw (uncompressed) bytes of files needing upload
	OfferErrors           int64
	Runtime               time.Duration
	TopChurnByFiles       []DirChurnStat
	TopChurnByBytes       []DirChurnStat
}

// PrintSummary formats a clear, human-readable dry-run report.
func (r *DryRunReport) PrintSummary(w io.Writer) {
	fmt.Fprintln(w, "\n=== Backup Dry-Run Summary (read-only; no data uploaded, backup.db unchanged) ===")
	fmt.Fprintf(w, "Runtime:                 %s\n", r.Runtime.Round(time.Millisecond))
	fmt.Fprintln(w, "---------------------------------------------------------------------------------")
	fmt.Fprintf(w, "Total files found:       %d (%s)\n", r.Crawl.TotalFiles(), formatBytes(r.Crawl.TotalBytes()))
	fmt.Fprintf(w, "  Unchanged files:       %d (%s)\n", r.Crawl.UnchangedFiles, formatBytes(r.Crawl.UnchangedBytes))
	fmt.Fprintf(w, "  New files:             %d (%s)\n", r.Crawl.NewFiles, formatBytes(r.Crawl.NewBytes))
	fmt.Fprintf(w, "  Changed files:         %d (%s)\n", r.Crawl.ChangedFiles, formatBytes(r.Crawl.ChangedBytes))
	fmt.Fprintf(w, "  Deleted files:         %d (%s)\n", r.Crawl.DeletedFiles, formatBytes(r.Crawl.DeletedBytes))
	if r.Crawl.SkippedCacheDirs > 0 {
		fmt.Fprintf(w, "  Skipped cache dirs:    %d (CACHEDIR.TAG / .nobackup)\n", r.Crawl.SkippedCacheDirs)
	}
	fmt.Fprintln(w, "---------------------------------------------------------------------------------")
	fmt.Fprintf(w, "Files needing upload:    %d (%s raw)\n", r.FilesToUpload, formatBytes(r.FilesToUploadRawBytes))
	fmt.Fprintf(w, "Chunks offered:          %d (%s encrypted)\n", r.ChunksOffered, formatBytes(r.ChunksOfferedBytes))
	fmt.Fprintf(w, "Chunks already on server:%d (%s deduplicated)\n", r.ChunksDeduped, formatBytes(r.ChunksDedupedBytes))
	fmt.Fprintf(w, "Chunks needing upload:   %d (%s encrypted)\n", r.ChunksToUpload, formatBytes(r.UploadEncryptedBytes))
	if r.OfferErrors > 0 {
		fmt.Fprintf(w, "Offer RPC errors:        %d\n", r.OfferErrors)
	}
	if len(r.TopChurnByFiles) > 0 || len(r.TopChurnByBytes) > 0 {
		fmt.Fprintln(w, "---------------------------------------------------------------------------------")
		PrintTopChurnDirs(w, r.TopChurnByFiles, r.TopChurnByBytes)
	}
	fmt.Fprintln(w, "=================================================================================")
}

// RunBackupDryRun executes the full crawler + compression + convergent encryption
// pipeline and sends strictly read-only OfferItems probes (Size=0) to the server.
// Neither backup.db nor the server's blobs/blob_owners/pendingItems state is mutated.
func RunBackupDryRun(ctx context.Context, opts DryRunOptions) (*DryRunReport, error) {
	start := time.Now()

	scanThreads := opts.ScanThreads
	if scanThreads <= 0 {
		scanThreads = 4
	}
	cryptoThreads := opts.CryptoThreads
	if cryptoThreads <= 0 {
		cryptoThreads = runtime.NumCPU()
	}
	offerThreads := opts.OfferThreads
	if offerThreads <= 0 {
		offerThreads = 2
	}
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	maxMemMB := opts.MaxPipelineMemMB
	if maxMemMB <= 0 {
		maxMemMB = 400
	}
	blockSize := opts.BlockSizeBytes
	if blockSize <= 0 {
		blockSize = 4 * 1024 * 1024
	}
	uploadQueueSize := (maxMemMB * 1024 * 1024) / blockSize
	if uploadQueueSize <= 0 {
		uploadQueueSize = 1
	}

	var backupPaths []string
	for _, s := range opts.Sources {
		backupPaths = append(backupPaths, s.Path)
	}

	jobChan := make(chan FileJob, 1000)
	uploadChan := make(chan UploadJob, uploadQueueSize)
	archiveChan := make(chan FileArchive, 1000)

	crawler := NewCrawler(opts.DB, nil, backupPaths, jobChan, scanThreads, opts.Verbose)
	if opts.ExcludeCaches != nil {
		crawler.ExcludeCaches = *opts.ExcludeCaches
	}
	if len(opts.GlobalExcludes) > 0 {
		crawler.AddGlobalExcludes(opts.GlobalExcludes)
	}
	if opts.ExcludeSQLiteDB != "" {
		crawler.ExcludeSQLiteDB(opts.ExcludeSQLiteDB)
	}
	for _, s := range opts.Sources {
		if len(s.Excludes) > 0 {
			crawler.SetExcludes(s.Path, s.Excludes)
		}
	}

	cryptoPool := NewCryptoPool(opts.DataKey, cryptoThreads, uploadChan, archiveChan, opts.Verbose, opts.EnableCompression, nil, batchSize, offerThreads)
	cryptoPool.SetBlockSize(blockSize)

	// Drain archiveChan in memory (never writes to SQLite) to map files -> chunk hashes.
	type dryFileRecord struct {
		size        int64
		chunkHashes []string
	}
	var fileRecords []dryFileRecord
	archiveDone := make(chan struct{})
	go func() {
		defer close(archiveDone)
		for arc := range archiveChan {
			if arc.Deleted {
				continue
			}
			hashes := make([]string, 0, len(arc.Chunks))
			for _, ch := range arc.Chunks {
				hashes = append(hashes, ch.EncHash)
			}
			fileRecords = append(fileRecords, dryFileRecord{
				size:        arc.Size,
				chunkHashes: hashes,
			})
		}
	}()

	// Launch read-only offer workers (Size=0 signals read-only existence check on server).
	var mu sync.Mutex
	neededHashes := make(map[string]struct{})
	report := &DryRunReport{}

	processDryBatch := func(batch []UploadJob) {
		if len(batch) == 0 {
			return
		}
		defer releaseBatch(batch)

		itemsToOffer := make([]rpc.Metadata, len(batch))
		var batchEncBytes int64
		for i, job := range batch {
			itemsToOffer[i] = rpc.Metadata{
				Hash:      job.Hash,
				Size:      0, // Size=0 signals read-only dry-run probe on server
				IsSpecial: false,
			}
			batchEncBytes += job.Size
		}

		offerCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		plan, err := opts.RPCClient.OfferItems(offerCtx, itemsToOffer)
		cancel()

		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			log.Printf("Dry-run OfferItems failed: %v", err)
			report.OfferErrors++
			return
		}

		neededSet := make(map[int32]bool, len(plan.NeededIndices))
		for _, idx := range plan.NeededIndices {
			neededSet[idx] = true
		}

		report.ChunksOffered += int64(len(batch))
		report.ChunksOfferedBytes += batchEncBytes
		for i, job := range batch {
			if neededSet[int32(i)] {
				report.ChunksToUpload++
				report.UploadEncryptedBytes += job.Size
				neededHashes[job.Hash] = struct{}{}
			} else {
				report.ChunksDeduped++
				report.ChunksDedupedBytes += job.Size
			}
		}
	}

	var offerWG sync.WaitGroup
	for w := 0; w < offerThreads; w++ {
		offerWG.Add(1)
		go func() {
			defer offerWG.Done()
			var batch []UploadJob
			for job := range uploadChan {
				batch = append(batch, job)
				if len(batch) >= batchSize {
					processDryBatch(batch)
					batch = nil
				}
			}
			if len(batch) > 0 {
				processDryBatch(batch)
			}
		}()
	}

	// Execute pipeline
	cryptoPool.Start(jobChan)
	crawler.Start(0)
	cryptoPool.Wait()
	close(uploadChan)
	close(archiveChan)
	offerWG.Wait()
	<-archiveDone

	report.Crawl = crawler.Metrics()
	report.TopChurnByFiles, report.TopChurnByBytes = crawler.TopChurnDirs(10)
	for _, fr := range fileRecords {
		needsUpload := false
		for _, h := range fr.chunkHashes {
			if _, ok := neededHashes[h]; ok {
				needsUpload = true
				break
			}
		}
		if needsUpload {
			report.FilesToUpload++
			report.FilesToUploadRawBytes += fr.size
		}
	}
	report.Runtime = time.Since(start)

	return report, nil
}
