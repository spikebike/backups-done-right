package client

import (
	"bytes"
	"context"
	"encoding/hex"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"p2p-backup/internal/db"
	"p2p-backup/internal/rpc"
)

// Uploader manages the syncing of encrypted files and deletions to the server.
type Uploader struct {
	DBJobChan          chan<- db.DBJob
	UploadChan         <-chan UploadJob
	RPCClient          RPCClient
	NumWorkers         int
	BatchUploadSize    int
	FakeUpload         bool
	Verbose            bool
	CurrentBackupID    int64
	Stats              *BackupStats
	MaxRetries         int           // Total attempts per offer/upload batch (default 3 when <= 0)
	RetryBackoff       time.Duration // Initial retry backoff (default 100ms when == 0; < 0 disables sleep in tests)
	wg                 sync.WaitGroup
	uploadWg           sync.WaitGroup
	uploadPipelineChan chan pendingUpload
	failedBatches      atomic.Int64

	hashMu          sync.Mutex
	failedHashes    map[string]struct{}
	succeededHashes map[string]struct{}
}

// FailedBatches returns the number of offer or upload batches that encountered an error.
func (u *Uploader) FailedBatches() int64 {
	return u.failedBatches.Load()
}

// FailedHashes returns a sorted list of encrypted chunk hashes whose offer or upload
// failed permanently and never subsequently succeeded during this backup run.
func (u *Uploader) FailedHashes() []string {
	u.hashMu.Lock()
	defer u.hashMu.Unlock()
	if len(u.failedHashes) == 0 {
		return nil
	}
	out := make([]string, 0, len(u.failedHashes))
	for h := range u.failedHashes {
		out = append(out, h)
	}
	sort.Strings(out)
	return out
}

// RollbackFailedUploads removes any file_versions rows created in CurrentBackupID
// whose file_blobs reference a failed chunk hash so subsequent incremental backups
// automatically retry those files without requiring a client reset.
// Must be called after both uploader.Wait() and stateManager.Wait() complete, and
// before closing DBJobChan.
func (u *Uploader) RollbackFailedUploads() (int64, error) {
	return rollbackFailedUploadVersions(u.DBJobChan, u.CurrentBackupID, u.FailedHashes())
}

func (u *Uploader) effectiveAttempts() int {
	if u.MaxRetries <= 0 {
		return 3
	}
	return u.MaxRetries
}

func (u *Uploader) sleepRetryBackoff(retryIdx int) {
	if u.RetryBackoff < 0 {
		return
	}
	base := u.RetryBackoff
	if base == 0 {
		base = 100 * time.Millisecond
	}
	time.Sleep(base << min(retryIdx, 4))
}

func isNonRetryableUploadErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not trusted") ||
		strings.Contains(msg, "quota") ||
		strings.Contains(msg, "status 3") ||
		strings.Contains(msg, "blocked")
}

func (u *Uploader) recordBatchFailure(jobs []UploadJob) {
	u.hashMu.Lock()
	if u.failedHashes == nil {
		u.failedHashes = make(map[string]struct{})
	}
	for _, j := range jobs {
		if j.Hash == "" {
			continue
		}
		if _, ok := u.succeededHashes[j.Hash]; !ok {
			u.failedHashes[j.Hash] = struct{}{}
		}
	}
	u.hashMu.Unlock()
}

func (u *Uploader) recordBatchSuccess(jobs []UploadJob) {
	u.hashMu.Lock()
	if u.succeededHashes == nil {
		u.succeededHashes = make(map[string]struct{})
	}
	for _, j := range jobs {
		if j.Hash == "" {
			continue
		}
		u.succeededHashes[j.Hash] = struct{}{}
		delete(u.failedHashes, j.Hash)
	}
	u.hashMu.Unlock()
}

type pendingUpload struct {
	Items []rpc.ItemData
	Jobs  []UploadJob
}

// NewUploader creates a new Uploader instance.
func NewUploader(dbJobChan chan<- db.DBJob, uploadChan <-chan UploadJob, rpcClient RPCClient, numWorkers, batchSize int, fakeUpload, verbose bool, currentBackupID int64, stats *BackupStats) *Uploader {
	if batchSize <= 0 {
		batchSize = 10 // Default batch size
	}
	if numWorkers <= 0 {
		numWorkers = 1
	}
	return &Uploader{
		DBJobChan:       dbJobChan,
		UploadChan:      uploadChan,
		RPCClient:       rpcClient,
		NumWorkers:      numWorkers,
		BatchUploadSize: batchSize,
		FakeUpload:      fakeUpload,
		Verbose:         verbose,
		CurrentBackupID: currentBackupID,
		Stats:           stats,
		failedHashes:    make(map[string]struct{}),
		succeededHashes: make(map[string]struct{}),
	}
}

// Start begins listening for upload jobs.
func (u *Uploader) Start() {
	if u.Verbose {
		log.Printf("Launching %d offer pipeline threads and %d upload data pump threads", u.NumWorkers, u.NumWorkers)
	}

	u.uploadPipelineChan = make(chan pendingUpload, u.NumWorkers*4)

	for i := 0; i < u.NumWorkers; i++ {
		u.wg.Add(1)
		go u.offerWorker(i + 1)

		u.uploadWg.Add(1)
		go u.uploadWorker(i + 1)
	}
}

func (u *Uploader) offerWorker(workerID int) {
	defer u.wg.Done()

	var batch []UploadJob
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case job, ok := <-u.UploadChan:
			if !ok {
				// Process remaining jobs in the final batch
				if len(batch) > 0 {
					u.processOfferBatch(batch, workerID)
				}
				return
			}
			batch = append(batch, job)
			if len(batch) >= u.BatchUploadSize {
				u.processOfferBatch(batch, workerID)
				batch = nil
			}
		case <-ticker.C:
			if len(batch) > 0 {
				if u.Verbose {
					log.Printf("[Offer Pipeline %d] Flushing partial batch of %d items due to timeout", workerID, len(batch))
				}
				u.processOfferBatch(batch, workerID)
				batch = nil
			}
		}
	}
}

func (u *Uploader) uploadWorker(workerID int) {
	defer u.uploadWg.Done()

	for pending := range u.uploadPipelineChan {
		uploadedOK := false
		batchFailed := false
		if len(pending.Items) > 0 {
			if u.FakeUpload {
				if u.Verbose {
					log.Printf("[Upload Pump %d] Fake upload: Pretending to stream %d items", workerID, len(pending.Items))
				}
			} else {
				attempts := u.effectiveAttempts()
				var err error
				for attempt := 0; attempt < attempts; attempt++ {
					if attempt > 0 {
						u.sleepRetryBackoff(attempt - 1)
					}
					ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)

					items := make([]rpc.StreamItem, 0, len(pending.Items))
					for _, b := range pending.Items {
						hashBytes, _ := hex.DecodeString(b.Meta.Hash)
						item := rpc.StreamItem{
							Header: rpc.StreamItemHeader{
								OpCode: rpc.OpCodePush,
								Flags:  rpc.FlagTypeClientBlob,
								Size:   uint64(len(b.Data)),
							},
							Data: bytes.NewReader(b.Data),
						}
						copy(item.Header.Hash[:], hashBytes)
						items = append(items, item)
					}

					err = u.RPCClient.UploadItemsStreamed(ctx, items)
					cancel()
					if err == nil || isNonRetryableUploadErr(err) {
						break
					}
					if u.Verbose {
						log.Printf("[Upload Pump %d] Upload stream attempt %d/%d failed: %v", workerID, attempt+1, attempts, err)
					}
				}

				if err != nil {
					batchFailed = true
					u.failedBatches.Add(1)
					log.Printf("[Upload Pump %d] Failed to upload stream to server: %v", workerID, err)
					u.recordBatchFailure(pending.Jobs)
				} else {
					uploadedOK = true
					u.recordBatchSuccess(pending.Jobs)
					// Track upload stats (bytes per chunk; files via FileTracker when present)
					if u.Stats != nil {
						for i, item := range pending.Items {
							if i < len(pending.Jobs) && pending.Jobs[i].FileTracker != nil {
								u.Stats.AddBytesUploaded(int64(len(item.Data)))
							} else {
								u.Stats.AddFileUploaded(int64(len(item.Data)))
							}
						}
					}
					// Update database with upload count
					updateBackupUploadedCount(u.DBJobChan, u.CurrentBackupID, len(pending.Items))
				}
			}
		}

		// Always release buffers back to pool and finalize per-file upload tracking
		finishBatch(pending.Jobs, uploadedOK, batchFailed)
	}
}

// releaseBatch returns pooled ciphertext buffers without marking chunks uploaded or failed.
func releaseBatch(batch []UploadJob) {
	finishBatch(batch, false, false)
}

// finishBatch returns all pooled ciphertext buffers to the free-list, notifies OnFail
// callbacks on permanent failure, and finalizes per-file trackers.
func finishBatch(batch []UploadJob, uploaded bool, failed bool) {
	for i := range batch {
		if failed && batch[i].OnFail != nil {
			batch[i].OnFail()
			batch[i].OnFail = nil
		}
		if batch[i].Release != nil {
			batch[i].Release()
			batch[i].Release = nil
		}
		if batch[i].FileTracker != nil {
			batch[i].FileTracker.ChunkDone(uploaded)
			batch[i].FileTracker = nil
		}
	}
}

func (u *Uploader) processOfferBatch(batch []UploadJob, workerID int) {
	if u.Verbose {
		log.Printf("[Offer Pipeline %d] Offering batch of %d jobs", workerID, len(batch))
	}

	var itemsToOffer []rpc.Metadata
	for _, job := range batch {
		itemsToOffer = append(itemsToOffer, rpc.Metadata{
			Hash:      job.Hash,
			Size:      job.Size,
			IsSpecial: job.IsSpecial,
		})
	}

	if len(batch) == 0 {
		return
	}

	var plan rpc.UploadPlan
	var err error

	if u.FakeUpload {
		if u.Verbose {
			log.Printf("[Offer Pipeline %d] Fake upload: Pretending to offer %d items", workerID, len(itemsToOffer))
		}
		for i := range itemsToOffer {
			plan.NeededIndices = append(plan.NeededIndices, int32(i))
		}
	} else {
		attempts := u.effectiveAttempts()
		for attempt := 0; attempt < attempts; attempt++ {
			if attempt > 0 {
				u.sleepRetryBackoff(attempt - 1)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			plan, err = u.RPCClient.OfferItems(ctx, itemsToOffer)
			cancel()
			if err == nil || isNonRetryableUploadErr(err) {
				break
			}
			if u.Verbose {
				log.Printf("[Offer Pipeline %d] OfferItems attempt %d/%d failed: %v", workerID, attempt+1, attempts, err)
			}
		}
		if err != nil {
			u.failedBatches.Add(1)
			log.Printf("[Offer Pipeline %d] Failed to prepare upload: %v", workerID, err)
			u.recordBatchFailure(batch)
			finishBatch(batch, false, true) // Abort, invalidate session cache, release buffers.
			return
		}
	}
	neededIndices := plan.NeededIndices

	if u.Verbose {
		log.Printf("[Offer Pipeline %d] Server requested %d out of %d offered items", workerID, len(neededIndices), len(itemsToOffer))
	}

	// Figure out which ones are needed vs not needed
	neededMap := make(map[int32]bool)
	for _, idx := range neededIndices {
		neededMap[idx] = true
	}

	var neededJobs []UploadJob
	var itemsToUpload []rpc.ItemData
	var unneededJobs []UploadJob

	for i, job := range batch {
		if neededMap[int32(i)] {
			neededJobs = append(neededJobs, job)
			itemsToUpload = append(itemsToUpload, rpc.ItemData{
				Meta: itemsToOffer[i],
				Data: job.Data,
			})
		} else {
			unneededJobs = append(unneededJobs, job)
		}
	}

	// Immediately release unneeded jobs (server confirmed they are already stored)
	if len(unneededJobs) > 0 {
		u.recordBatchSuccess(unneededJobs)
		finishBatch(unneededJobs, false, false)
	}

	// Send needed chunks to data pump pipeline for upload
	if len(itemsToUpload) > 0 {
		u.uploadPipelineChan <- pendingUpload{
			Items: itemsToUpload,
			Jobs:  neededJobs,
		}
	}

	// Update database with offered count
	updateBackupOfferedCount(u.DBJobChan, u.CurrentBackupID, len(itemsToOffer))
}

// Wait blocks until all upload jobs are processed.
func (u *Uploader) Wait() {
	u.wg.Wait()
	if u.Verbose {
		log.Println("Offer pipeline threads finished. Closing data pump...")
	}
	close(u.uploadPipelineChan)
	u.uploadWg.Wait()
	if u.Verbose {
		log.Println("All data pump threads finished. Uploader complete.")
	}
}
