# Server Disaster Recovery Guide

This guide explains how to recover a TBR server from scratch after a catastrophic hardware failure (lost OS disk, `server_state.db`, `server.yaml`, `server_blobs/`, `server_spool/`, and `server_queue/`) using **only your 24-word server recovery mnemonic** and the surviving peers in your swarm.

---

## Prerequisites (Before a Disaster Happens)

For bare-metal server recovery to succeed, three things must be in place before hardware fails:

1. **Your 24-word server recovery phrase** is stored safely offline (paper, password manager, etc.). Your server's ECDSA P-384 `PeerID`, `ML-DSA-87` post-quantum key, and `MasterKey` are all deterministically derived from this phrase.
2. **Periodic self-backups are enabled** (on by default: `storage.self_backup_interval_minutes: 60` in `server.yaml`). Every hour, the server creates a consistent SQLite snapshot (`VACUUM INTO`), bundles it with `server.yaml` and `peers.json`, pads it to the piece size, encrypts it with your `MasterKey` (XChaCha20-Poly1305), signs it with a 64-byte keyed BLAKE3 MAC, and mirrors copies across your trusted peers as a special recovery shard.
3. **At least one surviving peer** in your swarm holds a copy of your latest special mirrored recovery shard.

---

## Step-by-Step Recovery Procedure

### 1. Reinstall or Rebuild TBR on the Replacement Hardware

Install Go `1.27.5+` and build the `server` binary (or copy your prebuilt binary onto the replacement machine):

```bash
go build -o server ./cmd/server
```

Create a clean working directory for the recovered server:

```bash
mkdir -p ~/tbr-server
cd ~/tbr-server
```

### 2. Run `server init` with Your Recovery Phrase

Run `server init` and paste your 24-word recovery phrase when prompted (leaving it out of shell history):

```bash
/path/to/repo/server init
```

- If you know a surviving peer's multiaddr, you can optionally pass `-peer <multiaddr>` to pull the rescue shard immediately (~1 second) instead of waiting for a peer's next reconnect cycle.
- If your swarm uses a private DHT, pass `-bootstrap <multiaddr> -protocol-prefix <prefix>`.
- If you prefer to extract into a staging folder first instead of installing in place, use `/path/to/repo/server recover ./recovered`.

`server init` derives your original `PeerID`, P-384 key, `ML-DSA-87` key, and `MasterKey`, joins the DHT so surviving peers can discover your replacement machine even on a **new IP address or behind NAT**, and waits for a surviving peer to connect.

When a peer connects, `server init` automatically:
1. Downloads the newest special mirrored recovery shard over `/tbr/stream/2.0.0`.
2. Unwraps per-peer encryption, verifies the 64-byte keyed BLAKE3 MAC, and decrypts the bundle with your `MasterKey`.
3. Installs your recovered **`server.yaml`** (mode `0600`) and places **`server.db`** directly at the `storage.sqlite_path` configured inside `server.yaml` (mode `0600`), then exits.

### 3. Start the Recovered Server

```bash
/path/to/repo/server -config ./server.yaml
```

Your server is now back online with its original cryptographic identity (`PeerID`, P-384 key, and `ML-DSA-87` key), all client authorizations, and full knowledge of every shard stored across the swarm.

### 4. Verify Health and Client Restores

From your admin client machine (no client reconfiguration is needed if the server IP/port is unchanged):

```bash
# Confirm the server is online and sees its shards
./client status

# Confirm peers are reconnecting and hosted pieces are repopulating
./client listpeers

# Optionally verify a client restore works end-to-end
./client restore /path/to/test/file ./verify_restore
```

---

## How Recovery Works Under the Hood

Here is what happens automatically from the moment hardware fails until your server is back to full swarm parity:

### 1. Outage Detection & Offline Grace Period
- While your server is down, surviving peers continue running periodic Proof-of-Storage challenges (`ChallengeWorker`).
- Because your server is unreachable (`"unavailable"` rather than returning corrupt data), peers record `offline_since` and hold off on penalizing your trust tier during `storage.peer_grace_period_hours` (**default: 12 hours**).
- As long as you bring the server back within the grace window (and before `storage.peer_eviction_hours`, **default: 24 hours**), DHT peers do **not** demote your trust tier or evict your shards.
- Meanwhile, surviving peers periodically attempt to reconnect (`DiscoveryWorker.retryKnownPeers`). If your direct IP fails, peers with `discovery.enabled: true` fall back to `DHT.FindPeer(yourPeerID)` to locate your server even if it moved to a new IP or port.

### 2. Passive Rescue & Zero-Knowledge Verification
- When `server recover` starts, it derives the exact same P-384 `PeerID`, `ML-DSA-87` key, and `MasterKey` from your 24-word mnemonic.
- As soon as a surviving peer connects over mutual TLS 1.3 + PQ-TLS (`ML-DSA-87` + `SecP384r1MLKEM1024`), your server calls `ListSpecialItems` on that peer, finds the highest-sequence mirrored recovery shard, and downloads it over `/tbr/stream/2.0.0`.
- Your server unwraps the per-peer XChaCha20 stream encryption layer (using `MasterKey` + the peer's public key + shard metadata — requiring zero local DB state), verifies the 64-byte keyed BLAKE3 MAC, decrypts the XChaCha20-Poly1305 AEAD bundle, and unpacks `server.db`, `server.yaml`, and `peers.json`. A malicious or corrupted peer cannot forge or tamper with the bundle.

### 3. Startup Reconciliation on an Empty Disk
- When you start `./server -config server.yaml` with the recovered `server_state.db` and an empty `server_blobs/` directory:
  - **`ReconcileHostedShards`** checks every `hosted_shards` entry in the recovered DB against `server_blobs/`. Because your local disk was wiped, stale entries whose files no longer exist on disk are cleared cleanly so your server never lies about holding pieces it lost.
  - Your server's **own client shards** remain tracked in `shards`, `blobs`, `blob_locations`, and `outbound_pieces` — pointing to the Reed-Solomon pieces safely held by your surviving peers.

### 4. Client Restores Work Immediately (On-Demand Reconstruction)
- You do **not** have to wait for your local disk to refill before restoring client files.
- Whenever a client requests a blob whose local shard is missing on disk, the server's `EnsureShardLocal` automatically fetches any $N$ of $N+K$ Reed-Solomon pieces from surviving peers over `/tbr/stream/2.0.0`, unwraps each piece's per-peer encryption, reconstructs the full shard in memory/disk, and serves the requested blobs to the client.

### 5. Automatic Re-Hosting of Peer Pieces (Returning to Full Swarm Parity)
- As surviving peers reconnect and challenge your reborn server for pieces it previously hosted, your server honestly replies `"not actively tracked"`.
- Seeing this, each peer marks that piece as `'lost'` and runs a fast 1-RTT read-only **`AuditPeerPieces`** check (`OfferItems` with `size=0`) across all pieces it thinks your server holds, marking every wiped piece `'lost'` at once.
- Those peers' `OutboundWorker`s then automatically re-encrypt and re-upload replacement pieces to your reborn server, bringing your `HOSTED` count back to full swarm parity without manual intervention.

---

## Testing Disaster Recovery Yourself (`swarmtest`)

You can watch the entire catastrophic-wipe → grace-period → rescue → RS-reconstruction → re-hosting cycle live on a local 6-node swarm using the built-in `disaster_recovery` scenario:

```bash
go build -o swarmtest ./cmd/swarmtest
./swarmtest -config scenarios/disaster_recovery.yaml
```

For an automated fast CI run (~25 seconds):

```bash
go test -v -run TestSwarmHardwareFailureDisasterRecovery ./tests/...
```

See [SWARM_TESTING.md](SWARM_TESTING.md) for dashboard column explanations and scenario configuration options.
