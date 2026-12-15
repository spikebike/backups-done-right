# Cryptographic Hardening & Post-Quantum Roadmap

**Created:** 2026-12-11  
**Baseline:** Go `1.27.5` (`go.mod` pinned to `1.27.5`), `github.com/libp2p/go-libp2p v0.52.0`, `github.com/libp2p/go-libp2p-kad-dht v0.43.1`  
**Purpose:** Track cryptographic, post-quantum (PQC), CNSA 2.0, and AI-guided threat recommendations for Troc Backup (TBR) so each item can be discussed, prioritized, and implemented without anything getting dropped.

---

## 1. Threat Model & Context

Recent industry shifts—Chrome distrusting ECDSA P-256 CAs (effective March 2027), Firefox prioritizing P-384 fallbacks, OpenSSH moving defaults from Ed25519 to ECDSA P-384 with `ML-DSA-87 + P-384` hybrids, and NSA CNSA 2.0 guidance—reflect two converging pressures:

1. **Shortened timelines for quantum cryptanalysis (Shor’s algorithm):** Lower qubit/gate estimates for breaking 256-bit elliptic curves (P-256, Ed25519, X25519) are pushing ecosystems to adopt a **192-bit classical transition floor (P-384)** and **NIST post-quantum hybrids (ML-KEM / ML-DSA)**.
2. **AI-guided adversaries:** While AI does not break modern symmetric ciphers or lattice cryptography mathematically, it significantly amplifies **Sybil/Eclipse attacks on public DHTs**, **protocol/reputation gaming**, **traffic/metadata correlation**, and **automated fuzzing/exploit discovery** against custom parsers.

### Critical Distinction: Confidentiality vs. Authentication
* **Confidentiality ("Harvest Now, Decrypt Later" — HNDL)** is urgent **today**. Encrypted backup shards held by untrusted peers or recorded network traffic can be archived and decrypted years later.
* **Authentication / Signatures** (PeerIDs, TLS certificates) only need to hold **at handshake time**. Moving identities from Ed25519/P-256 to P-384 raises the interim bar, **but P-384 is still broken by a full quantum computer (Shor’s algorithm)**. True long-term PQ authentication requires **ML-DSA** (FIPS 204) or symmetric MACs where only one party verifies.

---

## 2. Current TBR Cryptographic Audit

| Layer | Current Implementation | Files | Assessment |
| :--- | :--- | :--- | :--- |
| **Data at Rest (Client → Shards)** | XChaCha20-Poly1305 (256-bit key from `mnemonic` or optional `crypto.shared_key`) + **keyed BLAKE3** convergent nonces (HKDF-derived) | `internal/crypto/crypto.go`, `internal/crypto/identity.go`, `cmd/client/main.go` | **Hardened (1.2 Done).** ~128-bit PQ confidentiality vs. Grover’s algorithm; eliminates unkeyed file-confirmation leakage while allowing opt-in cross-client deduplication via `crypto.shared_key`. |
| **Transport Key Exchange (In-Transit)** | Outer `libp2p` TLS 1.3 (`X25519MLKEM768` / `P-384`) + **Inner Go 1.27.5 PQ-TLS 1.3 strictly enforcing `SecP384r1MLKEM1024` only** on `/tbr/rpc/2.0.0` & `/tbr/stream/2.0.0` | `internal/p2p/security.go`, `internal/p2p/pqtls.go` | **Hardened (1.1, 2.2, 3.1 Done — Zero Downgrade).** Inner TLS 1.3 rejects P-256, X25519, classical P-384, and ML-KEM-768; requires `SecP384r1MLKEM1024` on every TBR RPC and data stream. |
| **Ephemeral TLS Certificates** | Outer `go-libp2p@v0.52.0` (`elliptic.P256()`); **Inner PQ-TLS uses deterministic ML-DSA-87 certs** | `internal/p2p/pqtls.go`, upstream `go-libp2p` | **Mitigated (2.2 + 3.1 Done).** Even if an active quantum attacker breaks `go-libp2p`'s outer P-256 ephemeral cert, they cannot MITM or decrypt the inner `ML-DSA-87` + `SecP384r1MLKEM1024` session. |
| **Long-Term Identities & Recovery Integrity** | **Hybrid ECDSA P-384 (outer PeerID) + ML-DSA-87 (inner PQ-TLS, pinned in config & SQLite)**; **64-byte keyed BLAKE3 MAC** for recovery shards | `internal/crypto/identity.go`, `internal/crypto/libp2p.go`, `internal/p2p/pqtls.go` | **Hardened (1.3, 2.1, 3.1 Done — Zero Downgrade).** Legacy Ed25519 & P-256 keys are strictly rejected; an attacker must break **both** ECDSA P-384 and ML-DSA-87 to impersonate a node. |
| **Per-Peer Storage Encryption** | Streaming **XChaCha20** per peer (`DerivePeerKey` + deterministic piece nonce) with O(1) challenge seeking & zero-DB rescue | `internal/server/crypto.go`, `outbound_worker.go`, `engine.go`, `rescue.go`, `challenge_worker.go` | **Hardened (2.3 Done).** Exact 256 MB pieces, zero RAM spike; hides client blob boundaries, nonces, and zero-padding from remote peers and decorrelates mirrored shards across peers. |
| **DoS / Resource Bounds** | Tuned `libp2p` `ResourceManager` (`NewServerResourceManager` / `NewClientResourceManager`); **`MaxRPCMessageSize = 8 MiB`** across all Cap'n Proto control planes; bounded `/tbr/stream/2.0.0` framing (`MaxBatchCount`, `MaxStreamItemSize`) + path traversal guards | `internal/p2p/security.go`, `internal/rpc/stream_io.go`, `internal/client/restorer.go`, `internal/server/peer_client.go` | **Hardened (1.4 & 3.4 Done).** All bulk transfers (client uploads/downloads + peer pushes/pulls) use `/tbr/stream/2.0.0`; Cap'n Proto control plane capped at 8 MiB and fuzz-tested. |

---

## 3. Prioritized Recommendations

### Tier 1: Immediate Wins (Low Effort, High ROI, Minimal/No Protocol Overhaul)

- [x] **1.1 Disable Noise & Enforce TLS 1.3 Only in `libp2p`**
  * **Where:** `internal/p2p/security.go`, `cmd/server/main.go`, `cmd/client/main.go`, `cmd/dht-scanner/main.go`
  * **Action:** Pass `p2p.TLSOnlySecurity()` (`libp2p.Security(libp2ptls.ID, libp2ptls.New)`) explicitly in all `libp2p.New(...)` calls so TCP connections cannot be downgraded to classical X25519 Noise.
  * **Benefit:** Guarantees Go hybrid post-quantum TLS 1.3 key exchange (`X25519MLKEM768` / `SecP384r1MLKEM1024`) on *all* QUIC and TCP connections.
  * **Compatibility note:** Verify all TBR nodes (and any public IPFS DHT bootstrap peers, if public DHT stays enabled) speak `/tls/1.0.0` (standard in modern `go-libp2p`).

- [x] **1.2 Switch Convergent Nonces from Unkeyed to Keyed BLAKE3 (+ Optional Shared Dedup Key)**
  * **Where:** `internal/crypto/crypto.go` (`DeriveNonceKey`, `KeyedNonce`, `GenerateSharedKeyHex`, `DeriveSharedKey`, `Encrypt`, `EncryptTo`), `internal/config/config.go`, `cmd/client/main.go`, `docs/CLIENT_CONFIG.md`, `docs/CLIENT_COMMANDS.md`
  * **Action:** Derived a domain-separated 32-byte `NonceKey` from the active encryption key via HKDF-BLAKE3 (`"p2p-backup-convergent-nonce"`) and switched convergent nonces to keyed BLAKE3. Added optional `crypto.shared_key` (64-char hex or BIP-39 mnemonic, with `client gen-shared-key`) for opt-in cross-client deduplication within a trust group while keeping per-machine `mnemonic` identities and machine-private metadata backups (`backup.db` + `client.yaml`).
  * **Benefit:** Eliminates offline file-confirmation attacks outside the key holder(s) while letting users choose between strict per-client isolation (default) and shared-group deduplication (e.g., sysadmin/department). Existing backups with unkeyed nonces remain backwards-compatible for `Decrypt`.

- [x] **1.3 Replace Ed25519 Recovery Shard Signatures with a Symmetric MAC**
  * **Where:** `internal/crypto/identity.go` (`DeriveRecoveryMACKey`, `SignRecoveryShard`, `VerifyRecoveryShard`, `RecoveryMACSize`), `cmd/client/main.go`, `internal/server/self_backup.go`, `internal/server/rescue.go`, `tests/integration_test.go`
  * **Action:** Replaced Ed25519 recovery shard signatures with a 64-byte keyed BLAKE3 MAC (key derived from `MasterKey` via HKDF-BLAKE3) verified in constant time (`subtle.ConstantTimeCompare`).
  * **Benefit:** Removes an unnecessary asymmetric 256-bit ECC primitive and makes recovery shard integrity 100% post-quantum secure today.

- [x] **1.4 Replace `rcmgr.InfiniteLimits` with Tuned `libp2p` Resource Limits**
  * **Where:** `internal/p2p/security.go` (`NewServerResourceManager`, `NewClientResourceManager`), `cmd/server/main.go`, `cmd/client/main.go`, `cmd/dht-scanner/main.go`
  * **Action:** Replaced `rcmgr.InfiniteLimits` with autoscaled server limits (including `SetDefaultServiceLimits` and protocol/per-peer caps for `/tbr/rpc/1.0.0` and `/tbr/stream/1.0.0`) and tightly bounded client limits.
  * **Benefit:** Directly mitigates automated/AI-driven connection floods, stream exhaustion, and OOM attacks.

---

### Tier 2: Medium-Term Hardening (Eliminating P-256 & Enabling Crypto Agility)

- [x] **2.1 Decouple Peer Identities from Ed25519 (Crypto Agility + P-384 Support)**
  * **Where:** `internal/crypto/identity.go`, `internal/crypto/libp2p.go`, `internal/config/config.go`, `cmd/server/main.go`, `cmd/client/main.go`, `internal/server/peer_management.go`, `internal/server/data_stream.go`, `internal/server/rescue.go`
  * **Action:**
    1. Added deterministic **ECDSA P-384** identity derivation from BIP-39 mnemonics per FIPS 186-5 Appendix A.2.2 (`ecdsa.ParseRawPrivateKey(elliptic.P384(), ...)`), set as the new default (`identity_key_type: "p384"`), with optional `"ed25519"` for legacy migration. `MasterKey` derivation is unchanged so existing backups stay readable across migrations.
    2. Made `internal/crypto/libp2p.go` crypto-agile: `PubKeyHexForStream` / `PubKeyHexForPeer` resolve keys from the verified connection & `host.Peerstore().PubKey(pid)` before falling back to inline `ExtractPublicKey()`. `PubKeyFromHex` accepts PKIX DER (ECDSA P-256/P-384/P-521, Ed25519), self-describing `libp2pcrypto.MarshalPublicKey` protobufs, and legacy raw 32-byte Ed25519.
    3. Updated `AddPeer` and `RegisterAndHandshakeDHT` to connect and populate Peerstore when a PeerID does not inline its public key (e.g. P-384).
  * **Benefit:** Removes Ed25519 lock-in, upgrades default node identities to CNSA 2.0's P-384 floor immediately, maintains full interop with legacy Ed25519 peers, and prepares the schema for future PQ PeerIDs.

- [x] **2.2 Eliminate Hardcoded P-256 Ephemeral TLS Certs & Prefer `SecP384r1MLKEM1024` (Option B Adopted)**
  * **Where:** `go.mod`, `go.sum`, `internal/p2p/security_test.go`
  * **Decision & Action Taken (Option B):**
    1. Pinned `go.mod` to **Go `1.27.5`** (enforcing Go 1.27's `tlsdemote256ecc` + `{X25519MLKEM768, CurveP384}` defaults and unlocking stdlib `crypto/mldsa` for Item 3.1).
    2. Upgraded `github.com/libp2p/go-libp2p` (`v0.48.0` → `v0.52.0`), `github.com/libp2p/go-libp2p-kad-dht` (`v0.39.0` → `v0.43.1`), `quic-go` (`v0.59.0` → `v0.64.1`), and `golang.org/x/crypto` (`v0.49.0` → `v0.59.0`).
    3. Verified `v0.52.0` still hardcodes `elliptic.P256()` in `p2p/security/tls/crypto.go:243`; deferred custom TLS/QUIC transport forking (Option A) to keep full QUIC & DHT compatibility while tracking upstream `go-libp2p` for P-384/ML-DSA ephemeral cert support.
    4. Added live regression tests in `internal/p2p/security_test.go` (`TestLibp2pTLSNegotiatesPostQuantumHybridKeyExchange` asserting `X25519MLKEM768` / ML-KEM hybrid negotiation on TLS 1.3, and `TestQUICWithTLSOnlyAndP384Identities` verifying QUIC v1 + P-384 Peerstore resolution).

- [x] **2.3 Wire Up Per-Peer Piece Obfuscation (`DerivePeerKey`)**
  * **Where:** `internal/server/crypto.go` (`DerivePeerKey`, `DerivePeerPieceNonce`, `NewPeerCipherReader`, `XORPeerPieceBytes`, `XORPeerPieceRangeAt`), `internal/server/outbound_worker.go`, `internal/server/engine.go`, `internal/server/rescue.go`, `internal/server/challenge_worker.go`
  * **Action:** Wired `DerivePeerKey` into a zero-overhead streaming XChaCha20 encryption layer for every piece sent to a peer (keyed by `MasterKey` + `peerPubKey`, with deterministic 24-byte nonce derived from `parentShardHash || sequence || pieceIndex`). Uses O(1) ChaCha20 block seeking (`XORPeerPieceRangeAt`) for Proof-of-Storage challenge sampling, unwraps before Reed-Solomon reconstruction in `EnsureShardLocal`, and unwraps cleanly with zero local DB during `AttemptRescue`.
  * **Benefit:** Keeps pieces at exact 256 MB with zero RAM spike, hides client blob boundaries/nonces/zero-padding from remote peers, and ensures colluding peers receive completely uncorrelated ciphertexts even for mirrored recovery shards.

---

### Tier 3: Long-Term Post-Quantum Authentication & AI-Guided Threat Defenses

- [x] **3.1 Inner PQ-TLS 1.3 Wrapper (`ML-DSA-87` + `SecP384r1MLKEM1024`-Only, Zero Downgrade)**
  * **Where:** `internal/crypto/identity.go`, `internal/crypto/libp2p.go`, `internal/p2p/pqtls.go`, `internal/server/db.go`, `internal/server/queries.go`, `internal/server/peer_client.go`, `internal/server/data_stream.go`, `internal/client/capnp_client.go`, `cmd/server/main.go`, `cmd/client/main.go`
  * **Action:**
    1. Deterministically derived an **ML-DSA-87** (FIPS 204) keypair and self-signed X.509 cert from the BIP-39 mnemonic via HKDF-BLAKE3 using Go 1.27.5 stdlib `crypto/mldsa` (zero external dependencies) with a 64-char hex BLAKE3-256 fingerprint (`PQKeyFingerprint`).
    2. Built an isolated inner Go TLS 1.3 wrapper (`internal/p2p/pqtls.go`) on bumped protocol IDs `/tbr/rpc/2.0.0` and `/tbr/stream/2.0.0` strictly enforcing `MinVersion == MaxVersion == TLS 1.3`, `CurvePreferences == [SecP384r1MLKEM1024]`, and mutual **ML-DSA-87** certificates (rejecting P-256, Ed25519, RSA, ML-DSA-44/65, classical ECDHE, and ML-KEM-768).
    3. Dropped legacy Ed25519 & P-256 identity acceptance in `internal/crypto/libp2p.go` so outer connections strictly require ECDSA P-384 PeerIDs.
    4. Required `expected_server_pq_key` on clients (`client.yaml`), added optional `admin_pq_public_key` (`server.yaml`), and bound `pq_public_key` in SQLite `peers`/`clients` (`VerifyOrBindPQKey`) to prevent post-handshake key substitution.
  * **Migration Path:** All PQ-TLS logic is isolated in `internal/p2p/pqtls.go` with zero `api/schema.capnp` or storage engine changes—easy to remove when `go-libp2p` natively ships `ML-DSA-87` + `SecP384r1MLKEM1024`.

- [x] **3.2 Private DHT Option, Hourly Swarm Estimation & Subnet Diversity for RS Placement**
  * **Where:** `internal/server/discovery.go`, `internal/server/subnet.go`, `internal/server/outbound_worker.go`, `internal/config/config.go`, `cmd/server/main.go`, `cmd/bootstrap/main.go`, `docs/SERVER_CONFIG.md`
  * **Action:**
    1. Raised `FindPeers` limit to `1000`, deduplicated unique PeerIDs, and added an always-on **hourly TBR swarm population estimate log** (so operators can track growth toward the ~300–500 peer private-DHT cutover threshold).
    2. Added optional `discovery.protocol_prefix` (defaults to empty = public IPFS DHT; when set, e.g., `"/tbr/kad/1.0.0"`, runs an isolated private Kademlia DHT using `bootstrap_peers`).
    3. Added `cmd/bootstrap/main.go`, a minimal dedicated DHT bootstrap server (`ModeServer`, IPv4+IPv6 TCP/QUIC, TLS-only, bounded `rcmgr`, optional Circuit Relay v2 for DCUtR hole punching, DNS multiaddr examples).
    4. Added configurable IPv4/IPv6 subnet diversity (`peer_subnet_ipv4_bits` default `/24`, `peer_subnet_ipv6_bits` default `/60`) and RTT off-site gating (`peer_min_rtt_ms` default `4` ms via libp2p ping + `ChallengePiece` EWMA, `peer_prefer_lowest_rtt` default `true`) in `internal/server/subnet.go`, `peer_management.go`, and `outbound_worker.go`, with manual-peer bypass, explicit `0` disable for local/LAN testing, `peer_require_subnet_diversity` strict placement option, and `RTT` + rejection `Reason` visibility in `client listpeers`.

- [x] **3.3 Unpredictable Adoption Testing & Graduated Trust Ramp**
  * **Where:** `internal/server/trust.go`, `internal/server/adoption_worker.go`, `internal/server/peer_management.go`, `internal/server/challenge_worker.go`, `internal/server/outbound_worker.go`, `internal/server/queries.go`, `internal/server/db.go`, `docs/DHT_ADOPTION.md`
  * **Action:**
    1. Replaced the fixed predictable adoption timer with a **3-stage cryptographically randomized adoption schedule** spanning 1.0x–2.2x of `test_period_minutes`: two surprise 32-byte Proof-of-Storage checks (pre-sampled via `adoptionChallengeSampler` into `adoption_challenges`) followed by full 100% retrieval + BLAKE3 verification.
    2. Added a **5-tier graduated trust ramp** (`trust_tier` 0→4: 1 GiB → 4 GiB → 16 GiB → 64 GiB → Full over 14 days and 150 consecutive challenge passes) enforced in `OutboundWorker` for DHT-adopted peers while keeping manually configured peers unrestricted. Cryptographic mismatches immediately demote to Tier 0 and quarantine after 3 failures; unavailability resets streaks and steps down a tier.
    3. Switched `ChallengeWorker` from a fixed 1-minute ticker to a crypto-jittered 30s–90s timer and replaced `math/rand` challenge offsets with `crypto/rand`.

- [x] **3.4 Unified `/tbr/stream/2.0.0` Bulk Transport, 8 MiB Cap'n Proto Cap, Path Traversal Guards & Native Fuzz Testing**
  * **Where:** `internal/p2p/security.go`, `internal/rpc/stream_io.go`, `internal/rpc/stream_io_fuzz_test.go`, `internal/server/data_stream.go`, `internal/server/peer_client.go`, `internal/server/stream_download_test.go`, `internal/client/capnp_client.go`, `internal/client/restorer.go`, `internal/client/restorer_test.go`, `cmd/server/main.go`
  * **Action:**
    1. Migrated client `DownloadItems` restores onto the raw binary PQ-TLS `/tbr/stream/2.0.0` transport (`OpCodePull` + `FlagTypeClientBlob`, authorized via `authorizeClientRead` without blocking full-quota clients), unifying 100% of bulk transfers (client uploads/downloads and peer pushes/pulls) onto `/tbr/stream/2.0.0`.
    2. Reduced Cap'n Proto `MaxMessageSize` and `TraverseLimit` from `512 MB` down to **`8 MiB`** (`p2p.MaxRPCMessageSize`) across `cmd/server`, `internal/server/peer_client.go`, and `internal/client/capnp_client.go`.
    3. Hardened `internal/rpc/stream_io.go` against malicious batch counts (`MaxBatchCount = 10000`) and `uint64->int64` item size overflows (`MaxStreamItemSize = 512 MiB`), and added `ResolveRestorePath` in `internal/client/restorer.go` to strictly block `..` / backslash / NUL-byte path traversal escapes.
    4. Added Go native fuzz tests (`FuzzStreamBatchReceive`, `FuzzCapnpDecoderBounded`, `FuzzResolveRestorePath`) and live E2E verification (`TestClientStreamDownloadAndOversizedCapnpRejection`) proving 10 MiB restores succeed over `/tbr/stream/2.0.0` while >8 MiB Cap'n Proto frames and untrusted pulls are rejected.

---

## 4. Discussion & Decision Log

Use this section to capture decisions as we discuss each item:

| Item | Decision / Notes | Target Milestone |
| :--- | :--- | :--- |
| 1.1 TLS-only (disable Noise) | **Done** (`internal/p2p/security.go`, applied to server, recover, client, dht-scanner) | Tier 1 |
| 1.2 Keyed BLAKE3 convergent nonces | **Done** (HKDF-derived keyed BLAKE3 nonces + optional `crypto.shared_key` + `client gen-shared-key`; metadata backups stay per-machine) | Tier 1 |
| 1.3 Symmetric MAC for recovery shards | **Done** (64-byte keyed BLAKE3 MAC via HKDF-BLAKE3, constant-time verify) | Tier 1 |
| 1.4 `rcmgr` resource limits | **Done** (`NewServerResourceManager` + `NewClientResourceManager`, protocol + per-peer caps) | Tier 1 |
| 2.1 Crypto-agile identities / P-384 | **Done** (deterministic FIPS 186-5 P-384 default + `identity_key_type` legacy `"ed25519"` opt-in + Peerstore/protobuf key agility; P-384↔P-384 & P-384↔Ed25519 E2E verified) | Tier 2 |
| 2.2 Custom TLS transport vs. upstream `go-libp2p` | **Done (Option B)** — Pinned `go 1.27.5`, upgraded `go-libp2p` → `v0.52.0`, `kad-dht` → `v0.43.1`, `quic-go` → `v0.64.1`; added PQ hybrid TLS 1.3 + QUIC P-384 verification tests; tracking upstream for P-384 ephemeral cert | Tier 2 |
| 2.3 Per-peer piece obfuscation (`DerivePeerKey`) | **Done** (zero-overhead streaming XChaCha20 per peer + O(1) challenge sampling + zero-DB rescue unwrap; E2E verified over live TLS 1.3 libp2p) | Tier 2 |
| 3.1 Hybrid ML-DSA-87 + P-384 PQ-TLS auth | **Done** (`internal/p2p/pqtls.go` strict `ML-DSA-87` + `SecP384r1MLKEM1024`-only inner TLS 1.3 on `/tbr/*/2.0.0`, Ed25519/P-256 dropped, DB + config PQ pinning; downgrade tests verified) | Tier 3 |
| 3.2 Private DHT + off-site RTT & subnet diversity | **Done** (hourly swarm-size log w/ limit 1000, opt-in `discovery.protocol_prefix`, `cmd/bootstrap` VPS binary, configurable `peer_min_rtt_ms` / `peer_prefer_lowest_rtt` / `peer_subnet_ipv4_bits` (`/24`) / `peer_subnet_ipv6_bits` (`/60`) / `peer_require_subnet_diversity` w/ manual-peer bypass & `listpeers` rejection reasons) | Tier 3 |
| 3.3 Unpredictable adoption & graduated trust | **Done** (3-stage crypto-randomized adoption w/ surprise 32-byte checks, 5-tier 14-day DHT trust quota ramp w/ demotion & quarantine, jittered `ChallengeWorker` + `crypto/rand` offsets) | Tier 3 |
| 3.4 Fuzzing, `/tbr/stream/2.0.0` downloads & 8 MiB Cap'n Proto cap | **Done** (client `DownloadItems` migrated to `/tbr/stream/2.0.0`, Cap'n Proto `MaxMessageSize`/`TraverseLimit` reduced 512 MB → 8 MiB, `stream_io.go` overflow/count bounds, `ResolveRestorePath` traversal guard, 3 native Go fuzzers verified) | Tier 3 |
