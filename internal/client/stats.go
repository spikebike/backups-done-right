package client

import (
	"fmt"
	"sync/atomic"
	"time"
)

// BackupStats tracks performance metrics during a backup run.
type BackupStats struct {
	StartTime         time.Time
	FilesRead         atomic.Int64
	BytesRead         atomic.Int64
	FilesQueuedUpload atomic.Int64
	FilesUploaded     atomic.Int64
	BytesUploaded     atomic.Int64
}

// NewBackupStats creates a new BackupStats instance with the start time set to now.
func NewBackupStats() *BackupStats {
	return &BackupStats{
		StartTime: time.Now(),
	}
}

// AddFileRead records a file being read by the crypto pool.
func (s *BackupStats) AddFileRead(bytes int64) {
	s.FilesRead.Add(1)
	s.BytesRead.Add(bytes)
}

// AddBytesUploaded records transmitted ciphertext bytes without incrementing FilesUploaded.
func (s *BackupStats) AddBytesUploaded(bytes int64) {
	s.BytesUploaded.Add(bytes)
}

// AddFileUploaded records a file being uploaded (used when no per-file tracker is attached).
func (s *BackupStats) AddFileUploaded(bytes int64) {
	s.FilesUploaded.Add(1)
	s.BytesUploaded.Add(bytes)
}

// FileUploadTracker tracks a single file across one or more queued upload chunks so
// BackupStats.FilesQueuedUpload and BackupStats.FilesUploaded count actual files
// (not internal chunks/blobs) even when large files are processed concurrently.
type FileUploadTracker struct {
	stats     *BackupStats
	remaining atomic.Int64
	hadChunks atomic.Bool
	uploaded  atomic.Bool
}

// NewFileUploadTracker initializes a tracker with an active reader reference.
// Callers must call FinishReading once all chunks of the file have been queued (or aborted).
func NewFileUploadTracker(stats *BackupStats) *FileUploadTracker {
	if stats == nil {
		return nil
	}
	t := &FileUploadTracker{stats: stats}
	t.remaining.Store(1)
	return t
}

// AddChunk registers one chunk queued for upload for this file.
// Must be called BEFORE sending the chunk's UploadJob to UploadChan.
func (t *FileUploadTracker) AddChunk() {
	if t == nil {
		return
	}
	t.remaining.Add(1)
	if !t.hadChunks.Swap(true) {
		t.stats.FilesQueuedUpload.Add(1)
	}
}

// ChunkDone marks one queued chunk finished. Set uploaded=true if the chunk was
// actually transmitted to the server (false if deduplicated or failed).
func (t *FileUploadTracker) ChunkDone(uploaded bool) {
	if t == nil {
		return
	}
	if uploaded {
		t.uploaded.Store(true)
	}
	if t.remaining.Add(-1) == 0 {
		t.finalize()
	}
}

// FinishReading releases the initial reader reference for this file.
func (t *FileUploadTracker) FinishReading() {
	if t == nil {
		return
	}
	if t.remaining.Add(-1) == 0 {
		t.finalize()
	}
}

func (t *FileUploadTracker) finalize() {
	if t.hadChunks.Load() {
		t.stats.FilesQueuedUpload.Add(-1)
	}
	if t.uploaded.Load() {
		t.stats.FilesUploaded.Add(1)
	}
}

// PrintSummary prints a human-readable performance report.
func (s *BackupStats) PrintSummary() {
	elapsed := time.Since(s.StartTime)
	secs := elapsed.Seconds()
	if secs == 0 {
		secs = 0.001 // avoid division by zero
	}

	filesRead := s.FilesRead.Load()
	bytesRead := s.BytesRead.Load()
	filesUploaded := s.FilesUploaded.Load()
	bytesUploaded := s.BytesUploaded.Load()

	fmt.Println("\n=== Backup Performance Summary ===")
	fmt.Printf("Runtime:           %s\n", elapsed.Round(time.Millisecond))
	fmt.Printf("Files read:        %d (%.1f files/sec)\n", filesRead, float64(filesRead)/secs)
	fmt.Printf("Bytes read:        %s (%.1f MB/sec)\n", formatBytes(bytesRead), float64(bytesRead)/(secs*1024*1024))
	fmt.Printf("Files uploaded:    %d (%.1f files/sec)\n", filesUploaded, float64(filesUploaded)/secs)
	fmt.Printf("Bytes uploaded:    %s (%.1f MB/sec)\n", formatBytes(bytesUploaded), float64(bytesUploaded)/(secs*1024*1024))
	fmt.Println("==================================")
}

func formatBytes(b int64) string {
	switch {
	case b >= 1024*1024*1024:
		return fmt.Sprintf("%.2f GB", float64(b)/(1024*1024*1024))
	case b >= 1024*1024:
		return fmt.Sprintf("%.2f MB", float64(b)/(1024*1024))
	case b >= 1024:
		return fmt.Sprintf("%.2f KB", float64(b)/1024)
	default:
		return fmt.Sprintf("%d B", b)
	}
}
