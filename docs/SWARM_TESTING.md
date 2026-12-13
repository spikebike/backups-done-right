# Multi-Node Swarm Testing (`swarmtest`)

`swarmtest` is a config-driven multi-node test runner and live observer for Backups Done Right (BDR). It launches a dedicated private Kademlia DHT bootstrap node alongside multiple real `(server, client)` pairs on localhost using the full production stack:
- Real `libp2p` hosts with TLS 1.3-only outer transport and strict inner Go PQ-TLS 1.3 (`ML-DSA-87` + `SecP384r1MLKEM1024`) on `/bdr/rpc/2.0.0` and `/bdr/stream/2.0.0`
- Real per-peer SQLite databases, BlobStores, Reed-Solomon erasure coding, per-peer XChaCha20 stream obfuscation, 3-stage randomized adoption, Proof-of-Storage challenges, and the graduated trust ramp
- Accelerated, YAML-configurable piece sizes, worker intervals, adoption windows, and trust-ramp tier timers so multi-week swarm behavior can be watched in seconds or minutes

---

## Quick Start

Build the standalone `swarmtest` binary from the repository root:

```bash
go build -o swarmtest ./cmd/swarmtest
```

Run the interactive ~5-minute watch scenario (~1 minute per trust tier, live table every 10 seconds):

```bash
./swarmtest -config scenarios/watch_6peers.yaml
```

Run the fast ~25-second scenario (live table every 3 seconds):

```bash
./swarmtest -config scenarios/fast_6peers.yaml
```

Run the automated Go E2E test directly:

```bash
go test -v -count=1 -run TestSwarmCollectiveBehavior4TrustedPlus2Untrusted ./tests/...
```

*(Pass `-short` to `go test ./...` if you want to skip the multi-node swarm E2E test during quick unit-test loops.)*

---

## CLI Flags

| Flag | Default | Description |
| :--- | :--- | :--- |
| `-config <path>` | `scenarios/watch_6peers.yaml` | Path to the YAML swarm scenario configuration file. |
| `-workdir <dir>` | *(auto temp dir)* | Directory where each node's state, SQLite DBs, blobs, and restored files are stored. Automatically preserved after completion. |
| `-keep` | `false` | Keep the auto-generated temporary workdir after the run finishes so you can inspect node SQLite databases. |
| `-v` | `false` | Enable verbose per-node server logging in addition to the live dashboard table. |

---

## Available Scenarios

| File | Approx. Runtime | Topology | Purpose |
| :--- | :--- | :--- | :--- |
| `scenarios/watch_6peers.yaml` | ~5–6 minutes | 1 bootstrap + 4 trusted pairs (128 files × 48 KiB) + 2 untrusted peers, RS `3+2` (5 pieces/shard, 256 KiB/piece) | Interactive real-time observation: ~1 minute per trust tier (`Tier 0 → Tier 1 → Tier 2`), live table every 10s, kills 2 peers in Phase 3 and verifies all 512 files restore byte-for-byte. |
| `scenarios/fast_6peers.yaml` | ~25 seconds | 1 bootstrap + 4 trusted pairs (128 files × 32 KiB) + 2 untrusted peers, RS `3+2` (5 pieces/shard, 256 KiB/piece) | Fast iteration and automated CI test (`tests/swarm_test.go`): 2s/tier ramp, live table every 3s, full 512-file Reed-Solomon restore verification after killing 2 peers. |
| `scenarios/disaster_recovery.yaml` | ~4–6 minutes | 1 bootstrap + 4 trusted pairs + 2 untrusted peers + full hardware wipe & bare-metal mnemonic recovery of `p1` | Live-watch hardware-failure test: wipes `p1`'s entire server disk, waits within its grace period (`grace_period_seconds: 120`), reinstalls bare `p1` with only its 24-word mnemonic on a new port, recovers `server.db` via a peer-initiated DHT connection (`AttemptRescue`), restores all 128 client files via RS reconstruction, and rejoins the swarm. |
| `scenarios/fast_disaster_recovery.yaml` | ~30 seconds | Same as `disaster_recovery.yaml` with accelerated timers | Fast automated E2E disaster recovery verification (`TestSwarmHardwareFailureDisasterRecovery`). |
| `scenarios/watch_6untrusted.yaml` | ~4–5 minutes | 1 bootstrap + **6 untrusted pairs** (`trusted_peers: 0`, `untrusted_with_clients: true`), RS `3+2`, `min_trust_tier: 3` | Live-watch zero-trust bootstrap: 6 strangers discover each other via DHT, complete 3-stage adoption across all 30 directed links, stall at Tier 0's 4-piece cap, climb `T0 → T1 → T2 → T3` with zero manually trusted peers, reach 100% replication, survive 2 peer deaths, and restore all 512 surviving files byte-for-byte. |
| `scenarios/fast_6untrusted.yaml` | ~30 seconds | Same as `watch_6untrusted.yaml` with accelerated timers | Fast automated E2E test (`TestSwarmAll6UntrustedPeersTrustRamp`) verifying all 30/30 untrusted peer relationships climb to Tier 3 without any pre-trusted peers. |

---

## Scenario Lifecycle (Phases)

Each scenario executes three automated phases:

1. **Phase 1 — Trusted Peers Settling:** Spawns `trusted_peers` mutually trusted `(server, client)` pairs, generates `files_per_client` incompressible random files on each client, backs them all up through the real client pipeline, and waits until every sealed shard has replicated across all available trusted remote peers (intentionally stalling below `N+K` if `trusted_peers - 1 < N+K`).
2. **Phase 2 — Untrusted Peers Join, Adopt & Ramp Trust:** Spawns `untrusted_peers` fresh nodes pointed only at the private DHT bootstrap node. Each trusted peer discovers them via the private DHT, runs 3-stage randomized adoption (two surprise 32-byte Proof-of-Storage checks + full retrieval), promotes them to **Tier 0** (probationary 4-piece cap), and ramps them through `trust_ramp.tiers` via Proof-of-Storage challenges until every sealed shard reaches `N+K` (100% replication).
3. **Phase 3 — Peer Failure & RS Restore Verification:** Kills `kill_peers_before_restore` peers (up to `parity_shards_k`), then restores every file on every surviving trusted client over `/bdr/stream/2.0.0` (forcing Reed-Solomon reconstruction whenever `keep_local_copy: false` purged local shards) and verifies every file byte-for-byte against the original source data.

---

## Reading the Live Dashboard

Every `status_interval_seconds`, the observer queries each live node's SQLite database and prints a snapshot table:

```text
=== [T+00:15] Phase 2: DHT Adoption, Trust Ramp & Full Replication ===
NODE   ROLE      SHARDS  FULL_REP OUT_PCS     HOSTED  PEERS(T/A)  PEER_TRUST_STATE
--------------------------------------------------------------------------------------------------------
p1     trusted   5       5/5      25/25        15      5/0         p2:M(5) p3:M(5) p4:M(5) u1:T1(s=2,p=5) u2:T1(s=1,p=5)
p2     trusted   5       4/5      24/25        15      5/0         p1:M(5) p3:M(5) p4:M(5) u1:T3(s=3,p=5) u2:T0(s=0,p=4)
p3     trusted   5       4/5      24/25        15      5/0         p1:M(5) p2:M(5) p4:M(5) u1:T0(s=0,p=4) u2:T3(s=4,p=5)
p4     trusted   5       4/5      24/25        15      5/0         p1:M(5) p2:M(5) p3:M(5) u1:T0(s=0,p=4) u2:T3(s=4,p=5)
u1     untrusted 0       0/0      0/0         18      5/0         p1:T0(s=0,p=0) p2:T0(s=0,p=0) p3:T0(s=0,p=0) p4:T0(s=0,p=0) u2:T0(s=0,p=0)
u2     untrusted 0       0/0      0/0         19      5/0         p1:T0(s=0,p=0) p2:T0(s=0,p=0) p3:T0(s=0,p=0) p4:T0(s=0,p=0) u1:T0(s=0,p=0)
```

### Column Reference

| Column | Meaning |
| :--- | :--- |
| **`NODE`** | Node identifier (`p1..pN` for initial trusted pairs, `u1..uM` for dynamically added untrusted peers). |
| **`ROLE`** | `trusted`, `untrusted`, or `KILLED` (after Phase 3 failure injection). |
| **`SHARDS`** | Number of sealed non-mirrored data shards created by this node's paired client. |
| **`FULL_REP`** | `fully_replicated / total_sealed_shards`. Stalls at `0/N` in Phase 1 while remote peers are fewer than `N+K`, then climbs to `N/N` in Phase 2 as untrusted peers adopt and climb trust tiers. |
| **`OUT_PCS`** | `uploaded_pieces / total_pieces_needed` across all sealed shards (e.g., `15/25` in Phase 1 → `25/25` in Phase 2). |
| **`HOSTED`** | Total remote peer pieces currently stored on disk by this node (`hosted_shards` table). |
| **`PEERS(T/A)`** | `trusted_peers / active_adoption_tests` tracked in this node's `peers` table. |
| **`PEER_TRUST_STATE`** | Compact per-peer relationship summary (see legend below). |

### `PEER_TRUST_STATE` Legend

- **`p2:M(5)`** — Manually trusted peer (`is_manual=1`) currently storing `5` of this node's outbound pieces.
- **`u1:test(1/3)`** — Untrusted peer undergoing randomized multi-stage adoption (currently on stage `1` of `3`).
- **`u1:T0(s=0,p=4)`** — Newly promoted DHT peer at **Trust Tier 0** (probationary 4-piece cap), challenge pass streak `s=0`, holding `p=4` outbound pieces.
- **`u1:T2(s=4,p=5)`** — DHT peer promoted to **Trust Tier 2** after `4` consecutive challenge passes, now holding `5` outbound pieces.
- **`u1:discovered`** — Newly discovered peer not yet in adoption or whose adoption failed.

---

## Writing Custom Scenarios

Copy `scenarios/watch_6peers.yaml` and adjust any field:

- **Peer Count vs. Reed-Solomon Math:** A server never sends its own erasure-coded pieces to itself, so reaching 100% replication (`data_shards_n + parity_shards_k` pieces per shard) requires at least `data_shards_n + parity_shards_k` **other** peers (`total_peers >= N + K + 1`).
  - Example 1: `RS 3+2` (5 pieces/shard) → `4 trusted + 2 untrusted = 6 total peers` (5 remote peers per node).
  - Example 2: `RS 4+2` (6 pieces/shard) → `4 trusted + 3 untrusted = 7 total peers` (6 remote peers per node).
- **Observing Multi-Tier Quota Bottlenecks:** Set `files_per_client * file_size_bytes` high enough that each trusted node seals more than `tiers[0].max_pieces` (default `4`) shards so untrusted peers visibly pause at Tier 0 and unlock more pieces upon reaching Tier 1 and Tier 2.
- **Inspecting SQLite State After a Run:** Run with `-keep` or `-workdir /tmp/my-swarm`, then query any node's database:
  ```bash
  sqlite3 /tmp/my-swarm/p1/server_state.db \
    "SELECT id, source, status, adoption_status, trust_tier, challenge_pass_streak, outbound_storage_size FROM peers;"
  ```
