# Client Upload Pipeline

The client uses a multi-stage, channel-based pipeline to back up files. Each stage runs as one or more concurrent goroutines connected by Go channels, providing natural backpressure and bounded memory usage.

## Pipeline Stages

```text
┌────────────┐    jobChan       ┌────────────┐   uploadChan   ┌───────────────┐  UploadPipelineChan ┌─────────────┐
│ Scanners   ├─────────────────►│ CryptoPool ├───────────────►│ Offer Pipeline├────────────────────►│ Upload Pump │
│ (4 threads)│  FileJob(1000)   │ (4 threads)│ UploadJob(100) │ (4 threads)   │   pendingUpload     │ (4 threads) │
└────────────┘                  └─────┬──────┘                └───────┬───────┘                     └──────┬──────┘
                                      │                               │   (releases unneeded)              │
                                ┌─────▼──────┐                  ┌─────▼──────┐                       ┌─────▼──────┐
                                │ cipherBufs │◄─────────────────│ Release()  │◄──────────────────────│ Release()  │
                                │ (free-list)│                  └────────────┘    (releases uploaded)└────────────┘
                                └────────────┘                                                                      
```

### 1. Scanner Pool (`scan_threads`, default 4)

Scanner workers walk the configured backup directories and compare each file's metadata against the local SQLite database: modification time (`mtime` + sub-second `mtime_ns`), file size, regular-file vs. symlink type, and symlink target. Files that are new or changed (including size changes, older `mtime`, sub-second edits, or file/symlink swaps) are sent as `FileJob` structs into `jobChan` (buffered channel, capacity 1000). Deleted files are marked in the database.

### 2. Crypto Pool (`crypto_threads`, default `NumCPU`)

Crypto workers consume `FileJob` entries from `jobChan`. Files larger than `4 * block_size_bytes` (16 MiB by default) automatically fan their chunks across a shared chunk-worker pool so a single large file saturates multiple cores. For each file:

1. **Read & full-file hash** — Read the file in `block_size_bytes` (default 4 MiB) chunks using a pooled read buffer and stream raw bytes into a whole-file BLAKE3 hasher (`hash_plain`, verified later on restore).
2. **Compress (optional)** — If `crypto.enable_compression` is true, acquire a lazily allocated, pooled single-threaded Zstandard encoder (`SpeedFastest`) and reusable compression buffer (capped at `crypto_threads` total across file and chunk workers, so idle or zero-change incremental runs allocate 0 encoders/buffers upfront), compress the chunk, and return the encoder/buffer immediately after encryption.
3. **Keyed BLAKE3 & session deduplication** — Compute one 32-byte keyed BLAKE3 hash over the post-compression chunk. Its full `[32]byte` value is used as the key in a bounded FIFO in-memory session deduplication cache (avoiding duplicate crypto work and hex-encoding allocations), and its first 24 bytes serve as the convergent XChaCha20-Poly1305 nonce.
4. **Grab a cipher buffer** — Acquire a slot from the bounded semaphore and pull a reusable buffer from the lazy free-list (allocating on demand up to the configured cap). This blocks if all slots are in use, providing natural backpressure.
5. **Encrypt & ciphertext hash** — Encrypt the chunk using XChaCha20-Poly1305 (`EncryptWithNonce`) and compute the unkeyed BLAKE3 hash of the ciphertext (`hash_encrypted`), which the zero-knowledge server uses for ingest verification and cross-host deduplication.
6. **Send an `UploadJob`** — Push the encrypted chunk into `uploadChan`, carrying `Release()` (returns the buffer to the free-list) and `OnFail()` (evicts the chunk from the session cache if upload fails so subsequent chunks in the same run can self-heal).
7. **Record the recipe** — Save the file version (`file_versions`, including `mtime`, `mtime_ns`, exact bytes read, and whole-file `hash_plain`) and per-chunk recipe (`file_blobs`, including `hash_encrypted`, `size`, `sequence`, and `compressed`) in local SQLite (`backup.db`).

### 3. Offer Pipeline (`upload_threads`, default 2)

Offer Pipeline workers consume `UploadJob` entries from `uploadChan` and accumulate them into batches of `batch_upload_size`. For each full batch:

1. **Offer** — Send the batch's hashes and sizes to the server over PQ-TLS (`/tbr/stream/2.0.0`). The server executes a bulk SQLite check and responds with indices of chunks it doesn't already have. Transient network/RPC errors are retried with bounded exponential backoff (non-retryable auth/quota errors fail fast).
2. **Filter & Release** — Instantly release buffers for any unneeded chunks back to the free-list, preventing them from consuming memory pipeline slots.
3. **Dispatch** — Push the needed chunks into `UploadPipelineChan` for the next stage.

### 4. Upload Data Pump (`upload_threads`, default 2)

Upload Pump workers consume the filtered batches from `UploadPipelineChan`.

1. **Stream** — Stream only the required ciphertext chunks to the server over `/tbr/stream/2.0.0`, retrying transient failures with bounded backoff.
2. **Release & Failure Rollback** — Call `Release()` on every job regardless of outcome. If any batch permanently fails to offer or upload, `OnFail()` evicts those chunks from the session cache and `Uploader.RollbackFailedUploads()` rolls back any `file_versions` (and their `file_blobs`) referencing un-uploaded chunks before `backup.db` is committed — ensuring failed files are never falsely marked clean and are automatically retried on the next backup run.

Because the Offer Phase and Upload Phase are handled by asynchronous goroutines, the client flawlessly hides network TTFB (time-to-first-byte) latency. It can saturate high-bandwidth links by continuously pipelining chunk bundles without blocking on a single rigid sequence.

## Memory Management

### Bounded Lazy Cipher Buffer Pool

The pipeline caps in-flight ~4 MiB cipher buffers via a semaphore (`cipherSem`) and recycles them through a buffered channel free-list (`cipherFree`). Buffers are allocated **lazily on demand** so idle or small incremental backups allocate minimal RAM upfront, while sustained full-speed runs recycle a fixed set of buffers with zero repeated GC churn.

```
Pool cap = cap(uploadChan) + (numWorkers * 2) + (numUploaders * batchSize) + 10
```

Recycled buffers are kept in a **buffered channel** (`chan []byte`), not a `sync.Pool`, because `sync.Pool` entries are cleared on GC cycles whereas the buffered channel keeps active buffers hot across the entire backup.

**Buffer lifecycle:**
```
free-list ──► crypto worker ──► uploadChan ──► uploader batch ──► stream ──► free-list
   ▲                                                                             │
   └─────────────────────────────────────────────────────────────────────────────┘
```

Buffers are returned to the free-list regardless of outcome — whether the server accepted the chunk, already had it, or the upload failed.

### Backpressure

The pipeline self-regulates through channel blocking:

- If the **uploader is slow** (network bottleneck), `uploadChan` fills up → crypto workers block trying to send → scanner results queue up in `jobChan`.
- If **all cipher buffer slots are in use**, crypto workers block on `cipherSem`, preventing memory from growing beyond the configured cap.
- If the **scanner is slow** (disk I/O), crypto workers block on `jobChan` → uploaders drain remaining work.

### Memory Budget

Total pipeline memory is bounded by `max_pipeline_mem_mb` (default 400 MB):

```
upload channel capacity = max_pipeline_mem_mb / block_size_bytes
                        = 400 MB / 4 MB = 100 slots
```

Each slot holds one encrypted chunk. The actual memory footprint is slightly higher due to the extra `numWorkers` buffers and compression intermediates.

## Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `pipeline.scan_threads` | 4 | Concurrent directory scanner workers |
| `pipeline.crypto_threads` | `NumCPU` | Concurrent encryption workers (defaults to all logical CPUs) |
| `pipeline.upload_threads` | 2 | Concurrent uploader workers |
| `pipeline.batch_upload_size` | 10 | Chunks per OfferBlobs/UploadBlobs RPC call |
| `pipeline.max_pipeline_mem_mb` | 400 | Memory budget for the upload queue |
| `crypto.block_size_bytes` | 4194304 | Chunk size (4 MB) |
