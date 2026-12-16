# Server Configuration (`server.yaml`)

> **CLI Logging Flags:** Run `./server -v` to log a once-a-minute status line summarizing uptime, fully replicated shards, shards needing replication, open shard fill, hosted peer shards, peers needed, and peers adopted in the last minute. Run `./server -vv` (or `./server -v -v`) to also enable detailed per-piece, per-shard, and per-worker debug logging.

## top-level
| Parameter | Type | Description |
|-----------|------|-------------|
| `mnemonic` | string | Mandatory. The 24-word recovery phrase that deterministically derives the server's ECDSA P-384 + ML-DSA-87 hybrid identity and 256-bit `MasterKey`. |
| `admin_public_key` | string | Recommended. Hex ECDSA P-384 public key of the client authorized to run management RPCs (`addpeer`, `updatepeer`, `listpeers`, `addclient`, `updateclient`, `listclients`, `status`). Fails closed: if omitted, all management RPCs are rejected. |
| `admin_pq_public_key` | string | Optional. The 64-char hex ML-DSA-87 fingerprint pinned for the admin client (get it via `client identity`). |
| `allowed_clients` | []string | Optional. List of client ECDSA P-384 public keys (hex) automatically pre-authorized as `trusted` on server startup with unlimited quota (`0`, bounded only by `storage.max_storage_gb`). |
| `contact_info` | string | Optional. Contact details for the server operator (email, social, etc.) |

## network
| Parameter | Type | Description |
|-----------|------|-------------|
| `listen_address` | string | Address and port to listen on (default `0.0.0.0:8080`) |
| `standalone_mode` | bool | If true, disables all peer communication, erasure coding, challenges, and repair. Server acts as a simple upload target (default false) |
| `max_concurrent_streams` | int | Max number of concurrent out-of-band `/tbr/stream/2.0.0` piece transfers. When `0` or omitted, auto-scales with CPU cores (`clamp(NumCPU, 8, 32)`). Set higher (e.g. `64`–`128`) on 100G–200G Ethernet/IPoIB links; `libp2p` `ResourceManager` stream and memory budgets scale automatically. |
| `preferred_transport` | string | Preferred transport for direct peer connections: `tcp` (default — fastest bulk throughput via kernel TCP + hardware AES-GCM TLS + 16 MiB yamux windows, with automatic QUIC fallback and UDP hole-punching for NAT'd peers) or `quic` (QUIC-first with TCP fallback). |
| `max_upload_kbps` | int | Maximum outbound bandwidth in KB/s (default 0, unlimited) |
| `max_download_kbps` | int | Maximum inbound bandwidth in KB/s (default 0, unlimited) |
| `peer_min_rtt_ms` | float | Minimum ping RTT in milliseconds required before automatically adopting a DHT-discovered peer (default `4` — clears same rack/office/datacenter). Set to `0` to disable and allow peers on the local network. Manually added peers (`client addpeer`) always bypass all limits. |
| `peer_prefer_lowest_rtt` | bool | When placing outbound shard pieces, prefer the lowest measured RTT among eligible peers above `peer_min_rtt_ms` (default `true`). RTT is seeded via libp2p ping and continuously updated via EWMA from `ChallengePiece` responses. |
| `peer_subnet_ipv4_bits` | int | IPv4 CIDR prefix length for off-site subnet diversity during DHT adoption and shard placement (default `24`). Set to `0` to disable IPv4 subnet checks and allow local-network peers. Manually added peers always bypass. |
| `peer_subnet_ipv6_bits` | int | IPv6 CIDR prefix length for off-site subnet diversity during DHT adoption and shard placement (default `60`). Set to `0` to disable IPv6 subnet checks and allow local-network peers. Manually added peers always bypass. |
| `peer_require_subnet_diversity` | bool | If `true`, strictly refuse placing two Reed-Solomon pieces of the same shard onto DHT peers in the same subnet. Default `false` (soft preference during placement: prefers distinct subnets when available, falls back in small swarms; manually added peers always bypass). |

## erasure_coding
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `data_shards_n` | int | 10 | Number of data shards for Reed-Solomon encoding |
| `parity_shards_k` | int | 4 | Number of parity shards for Reed-Solomon encoding |
| `target_piece_size_mb` | int | 256 | Size of each distributed piece in MB. Total shard = `data_shards_n × target_piece_size_mb` |
| `target_piece_size_bytes` | int64 | — | Optional exact byte override for sub-MB pieces (primarily for accelerated testing; overrides `target_piece_size_mb` when > 0) |
| `challenges_per_piece` | int | 16 (or 8 with `keep_local_copy: true`) | Number of Proof-of-Storage fingerprints generated per piece at upload (defaults to `16` when `keep_local_copy: false` since local replenishment isn't available, or `8` when `keep_local_copy: true`) |

## storage
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `sqlite_path` | string | `server_state.db` | Path to the server's SQLite database |
| `spool_dir` | string | — | Temporary spool directory |
| `queue_dir` | string | `server_queue` | Directory for erasure-coded pieces awaiting P2P distribution |
| `blob_store_dir` | string | `server_blobs` | Directory for stored encrypted blobs and hosted peer shards |
| `master_password` | string | — | Password used to encrypt the server's own database backups |
| `keep_local_copy` | bool | false | If true, retain local shards after full P2P distribution (Hybrid NAS mode) |
| `keep_deleted_minutes` | int | 43200 | Minutes to retain blobs after client deletes them before garbage collection (default 30 days) |
| `keep_metadata_minutes` | int | 43200 | Minutes to retain special recovery metadata bundles (`backup.db` + server rescue shards) before GC (default 30 days; clients cannot delete `special=1` blobs) |
| `disable_client_delete` | bool | false | Append-only ransomware defense: reject `DeleteItems` (`client prune`) from non-admin clients so a compromised host cannot trigger GC expiration even over long dwell times |
| `waste_threshold` | float64 | 0.25 | Fraction (0.0 to 1.0) of expired/wasted bytes in a sealed shard required to trigger GC repacking (default `0.25`, i.e. repack shards that are less than 75% live) |
| `gc_interval_minutes` | int | 60 | How often to run the background GC worker (default 60 minutes) |
| `purge_client_days` | int | 0 | Automatically block and soft-delete all blobs (including metadata bundles) of non-admin, non-peer clients not seen for this many days during GC sweeps. Set to `0` (default) to disable automatic client purging. Soft-deleted blobs remain recoverable via `client undelete <id>` during `keep_deleted_minutes` before GC reclaims their shards. |
| `self_backup_interval_minutes` | int | 60 | How often to backup the server's own database to the swarm (default 60 minutes / 1 hour) |
| `seal_idle_minutes` | int | 15 | Automatically seal a partially filled open shard after this many minutes with no new writes so small/incremental backups replicate off-site promptly. Set to `0` to disable. |
| `max_open_shard_minutes` | int | 1440 | Maximum age (in minutes, default 24 hours) a partially filled open shard may stay unsealed even under steady trickle writes. Set to `0` to disable. |
| `peer_grace_period_hours` | int | 12 | Hours an offline peer is spared trust-tier demotion during reboots or hardware repair (`peer_grace_period_seconds` overrides in seconds for testing) |
| `peer_eviction_hours` | int | 24 | Hours an unreachable peer stays offline before `RepairWorker` marks its pieces `'lost'` and re-replicates them (`peer_eviction_seconds` overrides in seconds for testing) |
| `max_storage_gb` | int | 0 | Maximum total storage (in GB) used across local shards and hosted peer pieces (`0` = unlimited). Remaining available headroom is advertised in peer `Announce` handshakes (coarse power-of-2 bucket to untrusted peers, exact bytes to trusted peers, `FULL` when reached) so peers skip full servers and prefer peers with free space. |
| `untrusted_peer_upload_limit_mb` | int | 1024 | Max MB an untrusted peer may store. Set to 0 to reject all untrusted peers |

### s3 (nested under storage)
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `enabled` | bool | false | If true, stores hosted peer pieces (`peer_<hash>`) and sealed shards in the specified S3-compatible backend (Amazon S3, Backblaze B2, MinIO, etc.). |
| `endpoint` | string | — | S3 Endpoint hostname (e.g., `s3.amazonaws.com` or `s3.us-west-004.backblazeb2.com`; accidental `https://` prefixes are stripped automatically). |
| `region` | string | — | Optional S3 region (e.g., `us-west-004` for Backblaze B2 or `us-east-1` for AWS). Leave empty to let the client auto-detect from the endpoint. |
| `bucket` | string | — | The target S3 bucket name (must already exist). |
| `access_key` | string | — | S3 Access Key ID (or Backblaze B2 `keyID`). |
| `secret_key` | string | — | S3 Secret Access Key (or Backblaze B2 `applicationKey`). |
| `use_ssl` | bool | true | Set to false if connecting to a local insecure MinIO instance. |

> **Backblaze B2 / Small VPS Notes:**
> - **Lifecycle Rule:** In your B2 bucket settings, select **"Keep only the last version of the file"** so deleted/released peer pieces are removed immediately instead of accumulating hidden version storage charges.
> - **Predictable Costs:** Set `storage.max_storage_gb` to cap total hosted storage inside your B2 budget.
> - **Bandwidth & API Calls:** Proof-of-Storage challenges (`ChallengePiece`) issue a single 32-byte HTTP Range `GET` directly against B2 (no redundant `HEAD` call and no full 256 MB download).
> - **Local Staging Disk:** Inbound 256 MB pieces stage briefly in `storage.spool_dir` during BLAKE3 verification before uploading to B2 and being deleted locally, so keep a small local disk (20–40 GB is plenty for `max_concurrent_streams: 4`–`8`) for `server_state.db` and `spool_dir`.

## discovery
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `enabled` | bool | false | Enable DHT-based peer discovery (logs an hourly TBR swarm size estimate) |
| `protocol_prefix` | string | — | Optional private DHT protocol prefix (e.g., `"/tbr/kad/1.0.0"`). When empty, joins the public IPFS DHT; when set, connects strictly to `bootstrap_peers` on an isolated private DHT. |
| `listen_address` | string | `0.0.0.0:8080` (UDP) | Address for DHT Kademlia queries |
| `bootstrap_peers` | []string | — | List of multiaddrs (supports `/dns4/...`, `/dns6/...`, `/ip4/...`, `/ip6/...`) to seed the DHT from |
| `automatic_adoption` | object | — | Configuration for testing new DHT-discovered peers |

## adoption
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `enabled` | bool | false | If true, automatically test and promote new DHT peers to `'trusted'` |
| `test_period_minutes` | int | 60 | Baseline duration for the 3-stage cryptographically randomized adoption window (total span 1.0x–2.2x) |
| `test_period_seconds` | int | — | Optional seconds override for accelerated testing |
| `stages` | int | 3 | Number of randomized adoption checkpoints (intermediate 32-byte Proof-of-Storage checks + final full retrieval) |
| `challenge_pieces` | int | 1 | Number of random test pieces (sized to `target_piece_size`) sent to the peer for testing |
| `poll_interval_seconds` | int | 60 | How often `AdoptionWorker` checks for due adoption checkpoints |

## workers
| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `outbound_interval_seconds` | int | 60 | Interval for `OutboundWorker` queue scans and mirrored shard sync |
| `challenge_interval_seconds` | int | 60 | Mean interval for `ChallengeWorker` Proof-of-Storage checks (jittered ±50% with `crypto/rand`) |
| `challenge_cooldown_minutes` | int | 10 | Minutes to skip re-challenging a peer after any successful Proof-of-Storage check or verified full block retrieval. Set to `0` to disable cooldown (useful for accelerated contract/trust testing). |
| `discovery_interval_seconds` | int | 900 | Interval for DHT re-discovery and peer reconnection (default 15 minutes) |
| `repair_interval_seconds` | int | 900 | Interval for `RepairWorker` swarm health checks and redundancy restoration (default 15 minutes) |

## trust_ramp
Controls the graduated outbound storage quota ramp for DHT-adopted peers (`is_manual = 0`). Manually added peers bypass the ramp.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `tiers` | []object | *(14-day schedule)* | Ordered list of `{min_age_seconds, min_pass_streak, max_pieces}` rules (`max_pieces: 0` = unlimited). Defaults to 4 → 16 → 64 → 256 → unlimited pieces over 0s / 24h / 72h / 7d / 14d. |

## contracts
Minimal bilateral storage contracts exchanged between peers via `NegotiateContract`. Near expiry (during `renewal_notice_pct`), each peer may propose up to 2× quota (if it needs more space) and 2× duration (capped at `max_contract_days`), stay flat, reduce, or decline renewal (`renew=false`) with **zero reputation penalty** so both sides can migrate pieces cleanly before expiry.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `initial_pieces` | int | 4 | Initial bilateral contract quota in pieces (e.g., 4 × 256 MB = 1 GiB) |
| `initial_duration_hours` | int | 24 | Initial contract term length in hours (`initial_duration_seconds` overrides in seconds for testing) |
| `max_contract_days` | int | 30 | Maximum contract term ceiling in days when doubling duration (`max_contract_seconds` overrides in seconds for testing) |
| `renewal_notice_pct` | int | 25 | Final percentage of the contract term during which renewals and penalty-free pre-expiry migrations occur (1–50) |
| `check_interval_seconds` | int | 300 | How often `ContractWorker` sweeps for due renewals and departing-peer migrations (default 5 minutes) |
| `min_uptime_pct` | int | 90 | Target uptime percentage per contract term (default `90` → `10%` allowed downtime: `2.4h` on a 1-day contract, `16.8h` on a 1-week contract, `3 days` on a 30-day contract). Peers exceeding this downtime have their pieces evicted for repair and step down a trust tier (swarm-relative so local outages never penalize peers). |
| `max_crypto_fail_pct` | float | 0.1 | Maximum tolerated cryptographic challenge failure rate in percent (default `0.1%`, i.e. 1 in 1,000) so an isolated bad disk sector on a long-term peer is repaired without destroying trust. Failures exceeding this rate immediately demote to `trust_tier = 0` and permanently quarantine (`trust_tier = -1`, evacuating remaining pieces) at 3 strikes. |
| `decoy_renewals` | int | 0 | Optional secret decoy trial: when `> 0`, new DHT peers receive randomized zero-disk XChaCha20 decoy pieces for `1..decoy_renewals` completed renewals before real RS shard pieces are assigned (`0` = disabled) |

## status_web
Optional read-only HTTP status dashboard (`GET /` and `GET /api/status`) displaying live open-shard fill, replication health, peer traffic sparklines, and peer Proof-of-Storage stats in a browser. Disabled by default.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `enabled` | bool | false | Enable the read-only local HTTP status dashboard |
| `listen_address` | string | `127.0.0.1:8081` | Address and port to bind (defaults to loopback-only; use `127.0.0.1:0` for an ephemeral free port) |
| `refresh_seconds` | int | 10 | Default browser auto-refresh interval in seconds |
| `auth_token` | string | — | Optional shared secret required via `Authorization: Bearer <token>` or HTTP Basic Auth password (recommended if binding beyond `127.0.0.1`) |

## Recommended Settings by Machine Class

Reed-Solomon encoding runs in parallel across CPU cores (both across sealed shards and inside `klauspost/reedsolomon`), while peer transfers and per-peer XChaCha20 encryption run concurrently across distinct destination peers up to `network.max_concurrent_streams`. Note that inbound and outbound `/tbr/stream/2.0.0` transfers share `max_concurrent_streams`, which also automatically scales the `libp2p` `ResourceManager` stream limits.

| Parameter | Laptop / Slow Home Internet | Large Multi-Core File Server (10G–200G) |
|-----------|-----------------------------|-----------------------------------------|
| `network.preferred_transport` | `tcp` (default; automatic QUIC fallback + NAT hole punching) | `tcp` (default; avoids userspace QUIC UDP ceiling on 10G–200G Ethernet/IPoIB) |
| `network.max_concurrent_streams` | `4`–`8` (default auto-scales `8`–`32` by CPU cores) | `32`–`128` (scales across CPU cores, peers, and `libp2p` `ResourceManager` budgets) |
| `network.max_upload_kbps` | `1000`–`5000` (avoid saturating uplink) | `0` (unlimited) |
| `network.max_download_kbps` | `0` (or cap to taste) | `0` (unlimited) |
| `network.peer_min_rtt_ms` | `4` (skip same-building/LAN DHT peers; `0` to allow LAN) | `4`–`10` (strict off-site geographic separation) |
| `network.peer_prefer_lowest_rtt` | `true` (fastest off-site peers first) | `true` (lowest RTT above `peer_min_rtt_ms`) |
| `network.peer_subnet_ipv4_bits` / `ipv6_bits` | `24` / `60` (`0` to allow local network) | `24` / `60` (or `16` / `48` for broader diversity) |
| `network.peer_require_subnet_diversity` | `false` (soft preference during placement) | `true` (strict subnet separation across shard pieces) |
| `client.yaml` `pipeline.upload_threads` | `2` | `8`–`16` |

> **100G Throughput Note:** Each single peer-to-peer stream carries per-peer XChaCha20 + inner PQ-TLS 1.3 + outer TLS 1.3 on one goroutine (~3–15 Gbps per core). To utilize a 10G–100G link, set `max_concurrent_streams: 16`–`32` and maintain enough peers (`10+`) so outbound batches fan out across many parallel streams and CPU cores simultaneously.

### Profile Example: Laptop / Home Desktop
```yaml
network:
  listen_address: "0.0.0.0:8080"
  enable_upnp: true
  max_concurrent_streams: 4
  max_upload_kbps: 2000     # ~2 MB/s cap so backups stay unobtrusive
  max_download_kbps: 0
```

### Profile Example: Multi-Core 10G–100G File Server
```yaml
network:
  listen_address: "0.0.0.0:8080"
  max_concurrent_streams: 32
  max_upload_kbps: 0        # unlimited
  max_download_kbps: 0      # unlimited
  peer_min_rtt_ms: 4
  peer_prefer_lowest_rtt: true
  peer_subnet_ipv4_bits: 24
  peer_subnet_ipv6_bits: 60
  peer_require_subnet_diversity: true
```

## Example
```yaml
mnemonic: "word1 word2 ... word24"
admin_public_key: "6b3c...a2d4"

network:
  listen_address: "0.0.0.0:8081"
  # Off-site peer diversity for automatic DHT adoption (manual peers bypass all limits).
  # Set to 0 to disable and allow peers on the local network.
  peer_min_rtt_ms: 4
  peer_prefer_lowest_rtt: true
  peer_subnet_ipv4_bits: 24
  peer_subnet_ipv6_bits: 60

erasure_coding:
  data_shards_n: 2
  parity_shards_k: 1
  target_piece_size_mb: 256
  challenges_per_piece: 8

storage:
  sqlite_path: "server_state.db"
  blob_store_dir: "server_blobs"
  spool_dir: "spool"
  queue_dir: "server_queue"
  keep_local_copy: true
  keep_deleted_minutes: 60
  waste_threshold: 0.25
  gc_interval_minutes: 60
  purge_client_days: 0         # Set e.g. 30 to auto-purge inactive clients not seen for 30 days (0 = disabled)
  self_backup_interval_minutes: 60
  untrusted_peer_upload_limit_mb: 1024
  
  s3:
    enabled: true
    endpoint: "s3.amazonaws.com"
    bucket: "my-tbr-bucket"
    access_key: "AKIAIOSFODNN7EXAMPLE"
    secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
    use_ssl: true

discovery:
  enabled: true

adoption:
  enabled: true
  test_period_minutes: 60
  challenge_pieces: 1
```
