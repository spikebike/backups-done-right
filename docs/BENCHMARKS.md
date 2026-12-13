# Client Crypto Pipeline Benchmarks

BDR includes a built-in zero-I/O benchmark (`client bench`) that exercises the exact `CryptoPool` pipeline (optional Zstandard compression, keyed BLAKE3 convergent nonce/dedup hash, full-file plaintext BLAKE3, XChaCha20-Poly1305 authenticated encryption, and encrypted ciphertext BLAKE3) entirely in RAM. Use it to tune `pipeline.crypto_threads` and distinguish client crypto CPU limits from disk I/O, SQLite, or network bottlenecks.

---

## Reference System: AMD Strix Halo 395 (16 Cores / 32 Threads, Zen 5)

- **OS / Arch:** `linux/amd64` (Go `1.27.5`)
- **Workload:** 4 MiB blocks (`-block-kb 4096`), 256 MiB pre-generated incompressible random block pool (`-data random`), `-compress=false`, `-duration 1s`

### Command

```bash
./client bench 1,4,8,16 -compress=false -data random -duration 1s
```

### Full Client Crypto Pipeline Scaling

Every block undergoes all four cryptographic steps:
1. Keyed BLAKE3 (`KeyedChunkHash`) — deterministic 24-byte convergent nonce + 32-byte local dedup key
2. Full-file plaintext BLAKE3 (`fileHasher.Write`) — whole-file integrity hash for `backup.db` / `client verify`
3. XChaCha20-Poly1305 authenticated encryption (`EncryptWithNonce`)
4. Encrypted ciphertext BLAKE3 (`crypto.Hash`) — content-addressed blob hash offered to the server

| Threads | Blocks (4 MiB) | Input Throughput | Wire-Equivalent | Output Throughput | Per-Core Throughput |
|--------:|---------------:|-----------------:|----------------:|------------------:|--------------------:|
| 1 | 267 | 1,066.9 MiB/s | 8.95 Gbps | 1,066.9 MiB/s | 1,066.9 MiB/s / core |
| 4 | 1,218 | 4,866.5 MiB/s | 40.82 Gbps | 4,866.5 MiB/s | 1,216.6 MiB/s / core |
| 8 | 2,180 | 8,699.2 MiB/s | 72.97 Gbps | 8,699.3 MiB/s | 1,087.4 MiB/s / core |
| 16 | 3,061 | **12,191.5 MiB/s** | **102.27 Gbps** | **12,191.6 MiB/s** | 762.0 MiB/s / core |

### Per-Stage Breakdown (16 Threads)

| Stage | Input Throughput | Wire-Equivalent | Per-Core Throughput |
|---|---:|---:|---:|
| 1. File BLAKE3 (`crypto.Hash`) | 49,986.5 MiB/s | 419.32 Gbps | 3,124.2 MiB/s / core |
| 2. Zstd compress (`EncodeAll`, random data) | 22,256.7 MiB/s | 186.70 Gbps | 1,391.0 MiB/s / core |
| 3. Keyed BLAKE3 (nonce + dedup hash) | 47,369.5 MiB/s | 397.36 Gbps | 2,960.6 MiB/s / core |
| 4. XChaCha20-Poly1305 `Seal` only | 29,722.6 MiB/s | 249.33 Gbps | 1,857.7 MiB/s / core |
| 5. Encrypted BLAKE3 (`crypto.Hash`) | 48,694.3 MiB/s | 408.48 Gbps | 3,043.4 MiB/s / core |

---

## Key Takeaways for Tuning

- **Single core (~1.07 GiB/s / 8.95 Gbps):** Even `crypto_threads: 1` approaches 10GbE line rate; `crypto_threads: 4` (~4.87 GiB/s) already saturates typical desktop/server NVMe read speeds and 25–40GbE links.
- **16 cores (~12.19 GiB/s / 102.27 Gbps):** Exceeds 100GbE wire speed and Gen4 NVMe SSD bandwidth (~7 GB/s). The drop in per-core rate at 16 threads reflects aggregate RAM/L3 bandwidth (~50+ GB/s across 4 passes per block).
- **Diagnosing real-world bottlenecks:** If `client backup` runs significantly slower than your `client bench` result for the configured `pipeline.crypto_threads`, the bottleneck is outside crypto CPU — typically small-file filesystem stat/open latency, SQLite writes, disk read speed, or network/server throughput.

---

## Running Your Own Benchmarks

```bash
# Scaling sweep without compression (worst-case incompressible data)
./client bench 1,2,4,8,16 -compress=false -data random

# With Zstandard compression on structured compressible data
./client bench 1,4,8,16 -compress=true -data compressible -duration 3s

# Single thread-count check with per-stage breakdown
./client bench 8
```
