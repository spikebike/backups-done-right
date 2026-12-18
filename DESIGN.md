# P2P Backup System Design Document

## Vision
A decentralized, peer-to-peer backup system designed for high-performance storage exchange between trusted and untrusted nodes.

## Architecture Overview
The system is split into two distinct programs to enforce a strict zero-knowledge security boundary.

### 1. The Client (Trusted)
Runs on the user's machine, crawls directories, and handles all plaintext data.

#### Concurrency Pipeline (Go Channels)
The client uses a highly parallel, configurable pipeline to maximize hardware utilization:
1. **Initialization**: Reads config (threads, directories, keys). Queues target directories into `dbJobChan` and `jobChan`.
2. **Scanner Pool (`scan_threads`)**: Workers walk directories and detect new/changed files by comparing `mtime`, sub-second `mtime_ns`, file size, regular/symlink type, and symlink target against `backup.db`, enqueueing `FileJob`s to `jobChan`.
3. **Crypto Pool (`crypto_threads`)**: Workers dequeue files (fanning chunks of large files > `4 * block_size_bytes` across a shared chunk-worker pool). For each file:
   - Streams raw bytes into a whole-file plaintext BLAKE3 hasher (`hash_plain`) while reading in `block_size_bytes` (default 4 MiB) chunks.
   - Optionally compresses each chunk with Zstandard (`enable_compression`) using a lazily allocated, semaphore-bounded pool of at most `crypto_threads` encoders and compression buffers shared across file and chunk workers (0 upfront allocation on idle/unchanged runs).
   - Computes one 32-byte keyed BLAKE3 hash over the post-compression chunk: the full `[32]byte` value keys a bounded FIFO session deduplication cache, and the first 24 bytes form the convergent XChaCha20-Poly1305 nonce.
   - Encrypts into a lazily allocated, semaphore-bounded cipher buffer and computes the unkeyed ciphertext BLAKE3 hash (`hash_encrypted`).
   - Records the file version and chunk sequence in local SQLite (`backup.db`).
   - Enqueues an in-memory `UploadJob` (with buffer `Release` and failure cache-eviction `OnFail` callbacks) to `uploadChan`.
4. **Uploader (`upload_threads`)**: Batches chunks, offers hashes to the server over PQ-TLS `/tbr/stream/2.0.0`, streams only missing chunks with bounded retries, and rolls back any `file_versions` referencing permanently failed chunks before `backup.db` is committed.

#### Local State (SQLite)
Normalized schema acts as the versioned File System Manifest (`backup.db`):
- **`backups` table**: `id` (PK), `timestamp`, `status`.
- **`directories` table**: `id` (PK), `full_path`, `first_seen`, `last_seen`.
- **`files` table**: `id` (PK), `dir_id` (FK), `filename`, `first_seen`, `last_seen`.
- **`file_versions` table**: `id` (PK), `file_id` (FK), `backup_id` (FK), `mtime`, `mtime_ns`, `size`, `uid`, `gid`, `mode`, `hash_plain`, `deleted`, `symlink_target`.
- **`file_blobs` table**: Maps `file_version_id` directly to `hash_encrypted`, `size`, `sequence`, and `compressed` (`1` = Zstd-compressed, `0` = raw). This is the recipe to rebuild a file during restore.

#### Client CLI Commands
- `backup <dir1> <dir2> ...` — Run a backup of the specified directories.
- `restore [-b backup_id] <file/dir> [destination_dir]` — Restore files from the newest (or specified) backup, using relative path mapping for clean destination placement.
- `status` — Display server status, replication metrics, and uptime.
- `addpeer <multiaddr>` — Instruct the server to dial and register a new peer (must include `/p2p/` ID).
- `updatepeer <id> <trusted|untrusted|blocked>` — Change a peer's trust status.
- `listpeers` — Display all known peers with their status, storage usage, and last-seen timestamp.

#### Restoration
The client features a concurrent, streaming restorer that mirrors the upload pipeline's pooling optimizations:
- **Pooled Keep-Alive Streaming & Zero-Alloc Buffers**: Restores multiple files concurrently across a worker pool (`Restorer.NumWorkers`, default up to 4) over pooled keep-alive PQ-TLS `/tbr/stream/2.0.0` streams (reusing ML-DSA-87 / ML-KEM-1024 sessions across batches and files, with transparent stale-stream retry). Each worker streams verified chunks through a pooled read buffer, cached XChaCha20-Poly1305 AEAD (`ChunkEncryptor.DecryptTo`), reusable decrypt/decompress buffers, and a per-worker single-threaded Zstandard decoder (`file_blobs.compressed`).
- **Whole-File Integrity Verification**: Streams every restored byte (including zero-filled sparse holes) through BLAKE3 and asserts both the final `hash_plain` and exact byte count against `file_versions` before keeping the output file; partial or corrupted output is removed on error.
- **Relative Path Mapping & Metadata**: Strips the origin target directory root safely inside `destination_dir` (`ResolveRestorePath`) to prevent path traversal and restores file permissions and nanosecond-precision `mtime`/`mtime_ns`.

### 2. The Server (Zero-Knowledge P2P Node)
Runs locally or remotely. Never sees plaintext data or client encryption keys.
- **Data Integrity Validation**: Evaluates the BLAKE3 cryptographic hash of every incoming encrypted chunk payload actively against the client's claimed checksum reference during the initial RPC ingestion flow, immediately warning of mismatches before disk commit.
- **Deduplication**: Tracks which encrypted 4MB chunk hashes already exist. Only stores one copy of identical encrypted chunks, even across multiple clients.
- **Infinite Stream Packing**: Packs incoming 4MB chunks sequentially into massive shard files. Tracks exact offsets in `blob_locations`.
- **Pluggable Storage Backend (LayeredBlobStore)**: The server abstracts storage via a `BlobStore` interface. It can store shards purely on the local filesystem (`LocalBlobStore`), or seamlessly offload sealed shards to an S3-compatible object storage provider (`S3BlobStore` via Minio). Incoming client streams are rapidly staged locally in a `spool_dir` and asynchronously flushed to S3 upon sealing, ensuring high ingestion performance without memory exhaustion.
- **Garbage Collection (GC)**: A background `GCWorker` periodically scans for "wasted" shards.
  - **Waste Threshold**: Shards are eligible for GC if the ratio of deleted bytes (from blobs with `ref_count=0` and expired `deleted_at`) exceeds `waste_threshold`.
  - **Rep repack**: Live blobs are extracted from wasted shards and re-ingested into the current open shard using the primary ingestion pipeline.
  - **Zero-Copy Swapping**: Old shard pieces are only released from peers after the new shard is fully distributed.
  - **Pure Swarm Recovery**: If `keep_local_copy` is false, the GC worker automatically downloads enough pieces from peers to reconstruct the shard for repacking.
- **Swarm Healing (RepairWorker)**: A background worker monitors the health of the swarm.
  - **Peer Eviction**: If a peer is offline for more than `peer_eviction_hours`, its hosted pieces are marked as `lost`.
  - **Redundancy Restoration**: If a shard's healthy piece count drops below the threshold (N+K), the worker triggers a repair.
  - **Transparent Reconstruction**: Uses `EnsureShardLocal` to pull remaining pieces from the swarm, reconstruct the full shard locally, and then re-encode and distribute the missing pieces to new peers.
- **Erasure Coding**: Uses `klauspost/reedsolomon` (Streaming API). When a shard seals, it mathematically slices it into N data + K parity pieces (e.g., 10+4 or 2+1) in a background thread.
- **Peer Encryption**: Derives a unique encryption key for each peer dynamically using HKDF (HMAC-based Key Derivation Function) combining the Server's Master Key and the Peer's Public Key.
- **Swarm Distribution (Out-of-Band Streaming)**: An Outbound Worker actively looks for peers under their storage quota who don't already have a piece for the given shard. To support high-bandwidth (100mbit to 400gbit) connections without exhausting RAM, the system decouples the **Control Plane** from the **Data Plane**:
  - **Control Plane (Cap'n Proto)**: The sender negotiates what pieces are needed via lightweight RPCs (`offerShards` and `prepareUpload`), keeping multiplexed streams responsive.
  - **Data Plane (Raw libp2p `/tbr/data/1.0.0`)**: The sender initiates a dedicated raw byte stream. Data is piped natively from disk to socket using `io.CopyBuffer` in 4MB memory chunks. The receiver parses a small 41-byte header (`[OpCode][Checksum][Size]`) and streams the payload directly to a temporary file on disk using an `io.TeeReader` to generate the BLAKE3 hash on-the-fly. This guarantees the application never allocates a 256MB slice of memory, completely eliminating garbage collection spikes while fully saturating the network interface.
- **Storage Strategy**: Can act as a "Hybrid NAS" (`keep_local_copy: true`) retaining the shard for fast local restores, or a "Pure Swarm Node" (`keep_local_copy: false`) which deletes the local shard once fully replicated to the P2P network.

#### Server SQLite Schema
- **`blobs`**: Tracks every encrypted 4MB chunk by hash, size, ref_count, and special flag. Includes `deleted_at` timestamp.
- **`shards`**: Tracks packed shard files (id, filename, current_size, status, hash).
- **`blob_locations`**: Maps blob hashes to their `shard_id`, `piece_index`, and offset/size.
- **`peers`**: Dynamic peer registry keyed by public key, with `status` (untrusted/trusted/blocked), `last_seen`, `max_storage_size`, `current_storage_size`, and `outbound_storage_size`.
- **`outbound_pieces`**: Tracks which erasure piece was sent to which peer.
- **`hosted_shards`**: Tracks shard pieces received from other peers.
- **`piece_challenges`**: Stores random 32-byte fingerprints sampled from piece data at upload time for later Proof of Storage verification.
- **`challenge_results`**: Logs the outcome of each challenge (pass/fail/unavailable) with timestamps for reputation and uptime tracking.

## Peer Management

### Mnemonic-Based Identity (BIP-39)
The system uses 24-word recovery mnemonics to deterministically derive all cryptographic identities.
- **Deterministic TLS**: The mnemonic generates a consistent Ed25519 private key. This ensures a node always has the same Public Key (Identity), even after a total data loss and reinstall.
- **Deterministic Encryption**: The same mnemonic derives the Master Encryption Key used for local database snapshots and client data.
- **Self-Healing Identity**: A user only needs their 24 words to "re-incarnate" their server or client.

### Dynamic Discovery
Peers and Clients are managed dynamically via the server's SQLite database. 
- **Client Authorization**: When a client connects, the server extracts its public key. If the key is not in the `clients` table, it is registered as `pending` with zero quota. An Admin must explicitly `updateclient` to grant access.
- **DHT Peer Discovery**: Nodes can optionally enable Kademlia-based discovery (service tag: `tbr-v1.0`). A background `DiscoveryWorker` automatically finds and connects to other members of the TBR swarm, triggering secure handshakes and "lazy registration" without manual `addpeer` calls. If automatic adoption is enabled, the nodes will immediately and bidirectionally initiate a rigorous adoption test phase involving full 256MB shard retrievals and continuous statistical sampling before promoting each other to 'trusted' status.

### Connection Model
- **QUIC Transport**: Every connection (Client-Server and Peer-Peer) uses the libp2p QUIC transport (UDP), enabling native stream multiplexing and superior NAT traversal.
- **Secure Identities**: Nodes identify themselves using Ed25519 public keys derived from mnemonics. libp2p handles the secure handshake (Noise/TLS 1.3).
- **Public Key Pinning**: Clients strictly enforce server identity by pinning the server's Public Key Hex (`expected_server_key`) in their configuration. If the server's Peer ID doesn't match the derived key, the client disconnects.
- **Lazy Registration**: Shard and client quotas are enforced by public key. Peers are automatically registered in the database upon their first valid RPC call.

### Bidirectional NAT Traversal (Capability Passing)
Servers maintain persistent connection pools (`ActivePeers`). When Peer A dials Peer B, A calls the `Announce` RPC and passes a live Cap'n Proto capability (`callback :PeerNode`) pointing to its own local engine. Peer B saves this capability. Later, when B needs to send data to A, it uses this capability to push data *backwards* through the exact same TCP connection A originally opened, completely bypassing NATs and firewalls without port forwarding.
### Automated UPnP Port Mapping
Servers can optionally attempt to negotiate automatic port forwards with home routers using UPnP and NAT-PMP. This is controlled by the `enable_upnp` configuration flag. If successful, the server becomes directly reachable from the public internet.

### Bandwidth Throttling (Resource Management)
To ensure the backup system doesn't saturate the host's internet connection, the server implements global ingress and egress rate limiting.
- **Token Bucket Algorithm**: Uses `golang.org/x/time/rate` to provide smooth, precise bandwidth control.
- **Stream Wrapping**: Every libp2p network stream is wrapped in a `ThrottledReadWriteCloser`. This ensures that all P2P shard trades, metadata exchanges, and client interactions collectively respect the `max_upload_kbps` and `max_download_kbps` limits.
- **Configurable Limits**: Throttling can be disabled by setting values to `-1` (default).

### Uniform Trade Units (256MB Padding)
...
To ensure a fair and consistent "space-for-space" trade economy, ALL P2P data exchanges are normalized to exactly 256MB pieces.
- **Data Shards**: Standard files are ingested until the active shard hits the configured threshold, then erasure-coded into N pieces of exactly 256MB.
- **Recovery Shards**: Special metadata backups (like the server's own SQLite database) are padded with cryptographic zeros to exactly 256MB before being mirrored to the swarm, obscuring the size of the metadata.

### Trust & Quota Enforcement
- **Client Quotas**: Trusted clients are assigned a `max_storage_size` in the `clients` table.
- **Peer Quotas**: Untrusted peers are limited by `untrusted_peer_upload_limit_mb` (default 1024 MB).
- **Admin Access**: A specific `admin_public_key` in the server configuration grants a client the right to manage other clients and peers.

## Disaster Recovery

### Passive Server Rescue
If a server loses its local state, it can be recovered using only its 24-word mnemonic:
1. **Re-incarnation**: User enters the mnemonic on a fresh install. The server derives its identity and starts its libp2p host.
2. **Passive Discovery**: The server waits for its peers to initiate their hourly heartbeat calls.
3. **Reconstruction**: When a peer calls, the server recognizes the connection and calls `listSpecialPieces()`. It downloads the "Special" pieces, extracts the peer map, dials the rest of the swarm in parallel, and reconstructs its compressed database.

### Automatic Redundancy Restoration
If a node remains offline beyond `peer_eviction_hours`, the swarm's `RepairWorker` automatically reassigns its pieces to healthy nodes. If redundancy falls below the safety threshold, the server transparently reconstructs the missing data from the remaining pieces in the swarm and re-distributes new pieces to restore full redundancy.

## Proof of Storage (Reputation & Health)

A multi-signal reputation system ensures peers are reliable and honest.

### Real-World Health Signals
While hourly background challenges provide a baseline, the system prioritizes real-world interactions as health signals:
1. **Successful Uploads**: Counts as an "Uptime" check (`status='ok'`). If a peer answers an `uploadShards` request, it is reachable.
2. **Successful Downloads (GC/Restore)**: Counts as a "Passed Challenge" (`status='pass'`). Downloading a piece and verifying its BLAKE3 hash provides 100% certainty of data integrity.
3. **Failed Interactions**: Network timeouts count as `unavailable`, and checksum mismatches count as `fail`.

### Background Fingerprint Challenges
1. **Fingerprint Generation**: When the Outbound Worker uploads a piece to a peer, it reads `challenges_per_piece` (default 8) random 32-byte samples from the piece data at random offsets and stores them in the `piece_challenges` table.
2. **Hourly Challenge Cycle**: A background `ChallengeWorker` wakes every hour. For each peer that is storing pieces and has fingerprints, it sends a `challengePiece` RPC.
3. **Verification**: challenger compares the received bytes against the stored expected value.

### Reputation Metrics
Challenge outcomes are logged in `challenge_results` over a rolling 7-day window. These are displayed in the `listpeers` command:
- **Uptime**: (Successful Connections / Total Challenges Made)
- **Integrity (Pass%)**: (Checksum Passes / Total Challenges Made)

## Cap'n Proto Schema (`api/schema.capnp`)

```capnp
@0xdf5e7a9b8c1d2e3f;

using Go = import "/go.capnp";
$Go.package("rpc");
$Go.import("p2p-backup/internal/rpc");

# ... (rest of structs) ...

interface PeerNode {
  offerShards @0 (shards :List(PeerShardMetadata)) -> (neededIndices :List(UInt32));
  uploadShards @1 (shards :List(PeerShardData)) -> (success :Bool, error :Text);
  challengePiece @2 (shardChecksum :Data, offset :UInt64) -> (data :Data);
  releasePiece @3 (shardChecksum :Data) -> (success :Bool, error :Text);
  downloadPiece @4 (shardChecksum :Data) -> (data :Data);
}
```

## Configuration Files (YAML)

### Client Configuration (`client.yaml`)
```yaml
mnemonic: "word1 word2 ... word24"

server:
  address: "127.0.0.1:8080"
  expected_server_key: "4a2b...f3e1" # Hex key from 'server identity'

storage:
  sqlite_path: "backup.db"
  spool_dir: "spool"
  upload_dir: "upload"
```

### Server Configuration (`server.yaml`)
```yaml
mnemonic: "word1 word2 ... word24"
admin_public_key: "6b3c...a2d4" # Authorized client for management

network:
  listen_address: "0.0.0.0:8080"
  enable_upnp: true
  max_upload_kbps: 5120
  max_download_kbps: 10240

discovery:
  enabled: true
  mode: "server"  # or "client"

storage:
  sqlite_path: "server_state.db"
  blob_store_dir: "server_blobs"
  spool_dir: "spool"
  queue_dir: "server_queue"
  keep_local_copy: true
  keep_deleted_minutes: 30
  waste_threshold: 0.5
  gc_interval_minutes: 720
  peer_eviction_hours: 24

  s3:
    enabled: false
    endpoint: "s3.amazonaws.com"
    bucket: "my-tbr-bucket"
    access_key: "..."
    secret_key: "..."
    use_ssl: true
```

## Dependencies
- **`github.com/libp2p/go-libp2p`**: Peer-to-peer networking, QUIC transport, and NAT traversal.
- **`capnproto.org/go/capnp/v3`**: RPC and serialization.
- **`lukechampine.com/blake3`**: Cryptographic hashing.
- **`modernc.org/sqlite`**: Pure-Go SQLite driver (no CGo).
- **`github.com/klauspost/reedsolomon`**: Erasure coding.
- **`github.com/klauspost/compress/zstd`**: Fast compression.
- **`golang.org/x/crypto`**: XChaCha20-Poly1305 AEAD encryption and HKDF key derivation.
- **`github.com/tyler-smith/go-bip39`**: Mnemonic phrase support.

## Future Work
- **DHT Discovery**: Kademlia-based automatic peer discovery.
- **Storage Contracts**: Time-bound agreements for data retention.
- **Reputation System**: Automated trust escalation based on challenge history and uptime metrics.
- **Reed-Solomon Challenge Regeneration**: Client-side generation of fresh fingerprint challenges for shards that have exhausted their initial pool.
