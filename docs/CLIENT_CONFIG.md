# Client Configuration (`client.yaml`)

> **Tip:** You do not need to create `client.yaml` by hand. Run `./client init` with your 24-word recovery phrase and server address (or `libp2p` PeerID) to automatically discover and pin the server's P-384 and ML-DSA-87 keys, recover `backup.db` if returning, and write `client.yaml` with `0600` permissions. For multi-host fleets, see [SECURITY_MODEL.md](SECURITY_MODEL.md).

## top-level
| Parameter | Type | Description |
|-----------|------|-------------|
| `mnemonic` | string | 24-word recovery phrase for standalone single-host clients (deterministically derives the client's ECDSA P-384 + ML-DSA-87 hybrid identity and 256-bit `MasterKey`). Omit when using `host_key`. |
| `host_name` | string | Optional host identifier (e.g. `web-01`) for managed hosts provisioned from a Group/Fleet Root Mnemonic via `client provision -host <name>` or `client init -host <name>`. |
| `host_key` | string | Optional 64-character hex 256-bit per-host seed derived from a Group/Fleet Root Mnemonic (`HKDF(groupSeed, "p2p-backup-host-seed-v1:" + host_name)`). Replaces `mnemonic` on managed hosts so the Group Mnemonic never lives on disk. |
| `exclude_caches` | bool | Default `true`. Automatically skips any directory containing a valid [Cache Directory Tagging Specification](https://bford.info/cachedir/) `CACHEDIR.TAG` file (`Signature: 8a477f597d28d172789f06886806bc55`) or a `.nobackup` marker file. Set to `false` to back up cache-tagged directories. |
| `excludes` | []string | Global exclude paths or glob patterns applied across all backed-up directories. Supports `~`, absolute paths, basename globs (`*.tmp`), and recursive `**` globs (`**/.cache`, `**/CacheStorage`, `**/Code Cache`, `**/storage/default/*/cache`). Fresh configs created by `client init` / `client provision` are pre-populated with sensible desktop browser/trash cache defaults. |

## server
| Parameter | Type | Description |
|-----------|------|-------------|
| `address` | string | Server address and port (e.g. `127.0.0.1:8081`, `[::1]:8081`, `backup.lan:8081`, or a full libp2p multiaddr) |
| `expected_server_key` | string | Mandatory. The Hex ECDSA P-384 public key of the server (get it via `server identity`). |
| `expected_server_pq_key` | string | Mandatory. The 64-char hex BLAKE3-256 fingerprint of the server's ML-DSA-87 key (get it via `server identity`). Enforces post-quantum mutual TLS pinning on every stream. |
| `preferred_transport` | string | Optional. Preferred transport when connecting to the server: `tcp` (default — fastest bulk throughput over LAN/WAN/100G+ links with automatic QUIC fallback) or `quic` (QUIC-first with TCP fallback). |

## crypto
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `shared_key` | string | — | Optional. A 64-character hex 256-bit key (generate via `client gen-shared-key`) or a 24-word BIP-39 mnemonic. When set, file chunks and convergent nonces are keyed by `shared_key` so multiple machines in the same trust group deduplicate against each other while keeping unique `mnemonic` identities and private metadata backups. When omitted (default), file chunks use this client's own `mnemonic` for strict per-client isolation. |
| `password` | string | — | **Legacy (unused).** Encryption keys are derived from `mnemonic` (or `shared_key` when set). |
| `block_size_bytes` | int | 4194304 | Chunk size in bytes for file splitting (default 4MB) |
| `enable_compression` | bool | true | Enable zstd compression before encryption. Set to false for pre-compressed data (videos, images, archives) |

## pipeline
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `scan_threads` | int | 4 | Number of concurrent directory scanner workers |
| `crypto_threads` | int | `NumCPU` | Number of concurrent encryption workers (defaults to all logical CPUs when omitted) |
| `upload_threads` | int | 2 | Number of concurrent uploader workers (Pseudo-Streaming) |
| `max_pipeline_mem_mb` | int | 400 | Max RAM to use for the upload queue (in MB). |
| `batch_upload_size` | int | 10 | Number of 4MB chunks per upload batch (10 = ~40MB per RPC call) |

## storage
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `sqlite_path` | string | `backup.db` | Path to the client's local SQLite database |
| `spool_dir` | string | `spool` | **Legacy.** Previously used for temp encryption. No longer used. |
| `upload_dir` | string | `upload` | **Legacy.** Previously used for upload staging. No longer used. |

## retention
Configures Grandfather-Father-Son (GFS) per-file version retention applied by `client prune` (and optionally at the end of `client backup` when `auto_prune: true`). A version is kept if **any** enabled rule selects it, and live (non-deleted) files always keep at least their latest version.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `keep_all` | bool | false | If `true`, never expire historical file versions (`client prune` only deletes orphaned server blobs) |
| `keep_last` | int | 1 | Keep the newest `N` versions of each file |
| `keep_daily` | int | 7 | Keep the newest version per calendar day for the last `N` days with changes |
| `keep_weekly` | int | 4 | Keep the newest version per ISO week for the last `N` weeks with changes |
| `keep_monthly` | int | 12 | Keep the newest version per calendar month for the last `N` months with changes |
| `keep_yearly` | int | 3 | Keep the newest version per calendar year for the last `N` years with changes |
| `keep_deleted_days` | int | 30 | Days to retain versions of deleted files before expiring them (`0` = keep forever) |
| `auto_prune` | bool | false | If `true`, automatically apply retention and prune after every clean `client backup` |

## backup_directories
A list of directories to back up by default if none are specified on the command line. Each entry supports an optional list of exclusion paths.

| Parameter | Type | Description |
|-----------|------|-------------|
| `path` | string | Path to the directory to back up (supports leading `~`) |
| `excludes` | []string | List of subdirectories, files, or glob patterns to skip for this root (supports leading `~`, absolute paths, paths relative to `path`, basename globs like `*.tmp`, and recursive `**` globs like `**/.cache`) |

## Example
```yaml
mnemonic: "word1 word2 ... word24"

server:
  address: "127.0.0.1:8081"
  expected_server_key: "3076...a1b2"
  expected_server_pq_key: "9f4c...7d0e"

exclude_caches: true # Auto-skip CACHEDIR.TAG and .nobackup directories
excludes:
  - "**/.cache"
  - "**/Cache"
  - "**/CacheStorage"
  - "**/Code Cache"
  - "**/GPUCache"
  - "**/DawnCache"
  - "**/GrShaderCache"
  - "**/ShaderCache"
  - "**/storage/default/*/cache"
  - "**/.local/share/Trash"

backup_directories:
  - path: "~"
    excludes:
      - "~/models"
      - "tmp"
  - path: "/etc"

crypto:
  # Optional: uncomment and share across machines in a trusted group (e.g. a department)
  # to enable cross-client deduplication while keeping per-machine identities/metadata private.
  # shared_key: "0123...cdef"
  enable_compression: true

pipeline:
  scan_threads: 4
  # crypto_threads: 16 # Optional: defaults to all logical CPUs when omitted
  batch_upload_size: 10

storage:
  sqlite_path: "backup.db"

retention:
  keep_last: 1
  keep_daily: 7
  keep_weekly: 4
  keep_monthly: 12
  keep_yearly: 3
  keep_deleted_days: 30
  auto_prune: false
```
