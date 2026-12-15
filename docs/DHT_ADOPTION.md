# DHT Discovery and Automatic Adoption Pipeline

The Troc Backup (TBR) system utilizes a fully automated, trust-escalating peer discovery pipeline. This document outlines how nodes find each other on the Kademlia DHT, how they undergo rigorous testing, and how they are eventually promoted to a fully trusted status capable of participating in erasure-coded shard distribution.

## 1. DHT Discovery (`DiscoveryWorker`)
- **Initialization:** Nodes with DHT discovery enabled join the libp2p Kademlia DHT. Nodes with public IP addresses (like VPS servers) can be configured to act as routing servers (`ModeAuto`), making the network resilient and discoverable.
- **Advertisement & Search:** Every ~15 minutes, the worker advertises its presence on the DHT using the service tag `"tbr-v1.0"`. Concurrently, it actively searches for other peers advertising the same tag.
- **Connection & Lazy Registration:** When a new peer is found, the node attempts to connect, triggers a "lazy registration" via the Cap'n Proto `Announce` RPC, and measures baseline latency with libp2p ping (`/ipfs/ping/1.0.0`, minimum of 3 samples).
- **Off-Site Diversity Gate (DHT Peers Only):** Before spending adoption bandwidth, automatic DHT adoption enforces the `network.peer_*` off-site rules (unless disabled by setting them to `0`):
  - **Minimum RTT (`peer_min_rtt_ms`, default `4` ms):** Rejects peers closer than the threshold (e.g. same rack, office, or datacenter) with `status = 'rejected'` and reason `RTT too low (<measured>ms < <min>ms)`.
  - **Subnet Diversity (`peer_subnet_ipv4_bits`, default `24`; `peer_subnet_ipv6_bits`, default `60`):** Rejects peers sharing a CIDR prefix with the local server or an existing trusted/testing peer with reason `Same subnet (<cidr>)`.
  - **Manual Peer Bypass:** Peers added via `client addpeer` (`is_manual = 1`) bypass all RTT and subnet limits. Rejected DHT peers and their exact reasons are visible in `client listpeers`.
  - **Ongoing RTT Tracking & Placement Preference:** Every passing `ChallengePiece` updates `peers.rtt_ms` via EWMA (`alpha = 0.25`). With `peer_prefer_lowest_rtt: true` (default), `OutboundWorker` ranks eligible peers by lowest RTT above `peer_min_rtt_ms` so backups favor fast nearby off-site peers.

## 2. Immediate Bidirectional Testing
To prevent nodes from idling in a discovered state until their own periodic DHT scan fires, the system utilizes **Immediate Bidirectional Testing**. 
- When Peer A dials Peer B and sends an `Announce` RPC, Peer B immediately registers Peer A.
- During the exact same RPC handler execution, Peer B checks if Automatic Adoption is enabled. If it is, Peer B instantly initiates `StartAdoptionTest` against Peer A in the background.
- This ensures that the moment two nodes make contact, their testing timers start concurrently, establishing a fair and immediate testing cycle.

## 3. The Testing Phase: Dual Verification
During the "Lazy Registration" period, a peer is inserted into the local SQLite database with a primary `status` of `'discovered'` and an `adoption_status` of `'testing'`.

To ensure maximum reliability before granting a node the privilege to hold critical backup data, the system subjects the new node to **two distinct layers of verification**:

### A. The Recovery Shard (Statistical Sampling)
Because the node is now in the database, it becomes eligible to receive the server's mirrored **Recovery Shard** (a 256MB encrypted bundle containing the server's own database and peer list). 
- **Action:** The `OutboundWorker` pushes this shard to the node.
- **Testing Mechanism:** During the upload, the server generates 8 random 32-byte cryptographic fingerprints (Proof of Storage). Throughout the node's lifecycle, a background `ChallengeWorker` will randomly wake up and demand these specific 32 bytes back.
- **Purpose:** This tests latency, baseline honesty, and active disk persistence (random I/O reads). Note: Mirrored shards only require 2 trusted/testing peers to be considered fully replicated.

### B. The Dedicated Test Shard (Unpredictable Multi-Stage Verification)
The `StartAdoptionTest` routine generates a dedicated, mathematically random 256MB test piece specifically for the new node.
- **Action:** While streaming the test piece to compute its BLAKE3 hash, the server captures 4 cryptographically random 32-byte Proof-of-Storage samples (`adoption_challenges`) and uploads the piece to the peer.
- **Testing Mechanism:** Instead of a single predictable timer, adoption runs across **3 cryptographically randomized stages** spanning **1.0x–2.2x** of `test_period_minutes`:
  1. **Stage 0 (random 25%–55% of `test_period_minutes`):** Surprise 32-byte `ChallengePiece` Proof-of-Storage check.
  2. **Stage 1 (random +35%–75% of `test_period_minutes`):** Second surprise 32-byte `ChallengePiece` check at a different random offset.
  3. **Stage 2 (random +40%–90% of `test_period_minutes`):** **100% full retrieval** of all test pieces via `PullPieceRaw` and full BLAKE3 hash verification.
- **Purpose:** Prevents automated/malicious peers from gaming a fixed test window and dropping data right after a single check, while still testing both random-I/O persistence and sustained 256MB bandwidth.

## 4. Promotion to Trusted & Graduated Trust Ramp
When the `AdoptionWorker` completes all randomized stages:
- **Pass:** The test pieces and challenge samples are deleted. The peer's `adoption_status` is marked `'completed'` and its `status` is promoted to `'trusted'`, starting at **Trust Tier 0 (probationary)** rather than immediately receiving unlimited storage.
- **Graduated Trust Ramp (DHT Peers Only):** As the peer sustains jittered Proof-of-Storage challenges (every 30s–90s) over time, its outbound quota ramps gradually:
  - **Tier 0 (Probationary):** 4 pieces (1 GiB at 256 MB/piece)
  - **Tier 1 (24h+ trusted & ≥5 consecutive passes):** 16 pieces (4 GiB)
  - **Tier 2 (3d+ trusted & ≥20 consecutive passes):** 64 pieces (16 GiB)
  - **Tier 3 (7d+ trusted & ≥60 consecutive passes):** 256 pieces (64 GiB)
  - **Tier 4 (14d+ trusted & ≥150 consecutive passes):** Full / unlimited (subject to `max_storage_size`)
- **Demotion & Quarantine:** Unavailability resets the pass streak and steps the peer down one tier; a cryptographic challenge mismatch (`fail`) immediately drops a DHT peer back to Tier 0, and 3 cumulative cryptographic failures quarantine it (`trust_tier = -1`) from receiving new outbound pieces. Manually added peers (`is_manual = 1` / `source = 'manual'`) bypass the ramp.
- **Fail:** If any stage times out, refuses the connection, or returns mismatched data/hash, `adoption_status` becomes `'failed'` and `status` reverts to `'discovered'`.