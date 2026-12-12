# Cryptographic Hardening & Post-Quantum Roadmap

**Created:** 2026-12-11  
**Baseline:** Go `1.27.5` (`go.mod` minimum `1.26.1`), `github.com/libp2p/go-libp2p v0.48.0`  
**Purpose:** Track cryptographic, post-quantum (PQC), CNSA 2.0, and AI-guided threat recommendations for Backups Done Right (BDR) so each item can be discussed, prioritized, and implemented without anything getting dropped.

---

## 1. Threat Model & Context

Recent industry shifts—Chrome distrusting ECDSA P-256 CAs (effective March 2027), Firefox prioritizing P-384 fallbacks, OpenSSH moving defaults from Ed25519 to ECDSA P-384 with `ML-DSA-87 + P-384` hybrids, and NSA CNSA 2.0 guidance—reflect two converging pressures:

1. **Shortened timelines for quantum cryptanalysis (Shor’s algorithm):** Lower qubit/gate estimates for breaking 256-bit elliptic curves (P-256, Ed25519, X25519) are pushing ecosystems to adopt a **192-bit classical transition floor (P-384)** and **NIST post-quantum hybrids (ML-KEM / ML-DSA)**.
2. **AI-guided adversaries:** While AI does not break modern symmetric ciphers or lattice cryptography mathematically, it significantly amplifies **Sybil/Eclipse attacks on public DHTs**, **protocol/reputation gaming**, **traffic/metadata correlation**, and **automated fuzzing/exploit discovery** against custom parsers.

### Critical Distinction: Confidentiality vs. Authentication
* **Confidentiality ("Harvest Now, Decrypt Later" — HNDL)** is urgent **today**. Encrypted backup shards held by untrusted peers or recorded network traffic can be archived and decrypted years later.
* **Authentication / Signatures** (PeerIDs, TLS certificates) only need to hold **at handshake time**. Moving identities from Ed25519/P-256 to P-384 raises the interim bar, **but P-384 is still broken by a full quantum computer (Shor’s algorithm)**. True long-term PQ authentication requires **ML-DSA** (FIPS 204) or symmetric MACs where only one party verifies.

---

## 2. Current BDR Cryptographic Audit

| Layer | Current Implementation | Files | Assessment |
| :--- | :--- | :--- | :--- |
| **Data at Rest (Client → Shards)** | XChaCha20-Poly1305 (256-bit key from `mnemonic` or optional `crypto.shared_key`) + **keyed BLAKE3** convergent nonces (HKDF-derived) | `internal/crypto/crypto.go`, `internal/crypto/identity.go`, `cmd/client/main.go` | **Hardened (1.2 Done).** ~128-bit PQ confidentiality vs. Grover’s algorithm; eliminates unkeyed file-confirmation leakage while allowing opt-in cross-client deduplication via `crypto.shared_key`. |
| **Transport Key Exchange (In-Transit)** | **TLS 1.3 only** on QUIC v1 & TCP (`p2p.TLSOnlySecurity()`, Noise disabled) running on **Go 1.27.5** | `internal/p2p/security.go`, `cmd/server/main.go`, `cmd/client/main.go` | **Hardened (1.1 Done + Go 1.27.5).** Go 1.27.5 demotes 256-bit ECC by default (`tlsdemote256ecc`): order is `X25519MLKEM768` → `SecP256r1MLKEM768` → `SecP384r1MLKEM1024` → `MLKEM1024` → `CurveP384` → `CurveP521` → `X25519` → `CurveP256`, and ClientHello sends `{X25519MLKEM768, CurveP384}` initial shares. No Noise downgrade possible. |
| **Ephemeral TLS Certificates** | Hardcoded `ecdsa.GenerateKey(elliptic.P256(), ...)` inside `go-libp2p@v0.48.0` (`p2p/security/tls/crypto.go:243`), 100-year cert lifetime (per process) | Upstream `go-libp2p` | **Still P-256** (unchanged through `go-libp2p v0.52.0`). Per-process handshake wrapper only—cannot retroactively decrypt ML-KEM sessions—but misaligned with P-384 / CNSA 2.0 guidance. |
| **Long-Term Identities & Recovery Integrity** | **Deterministic ECDSA P-384** default (`identity_key_type: "p384"`, optional `"ed25519"` legacy); **64-byte keyed BLAKE3 MAC** for recovery shards | `internal/crypto/identity.go`, `internal/crypto/libp2p.go` | **Hardened (1.3 & 2.1 Done).** Recovery MAC is 100% PQ; `libp2p.go` resolves remote keys via connection/Peerstore (`PubKeyHexForStream`/`PubKeyHexForPeer`) and parses PKIX (ECDSA/Ed25519) + self-describing libp2p protobuf keys. `MasterKey` is independent of identity curve. |
| **Per-Peer Storage Encryption** | Streaming **XChaCha20** per peer (`DerivePeerKey` + deterministic piece nonce) with O(1) challenge seeking & zero-DB rescue | `internal/server/crypto.go`, `outbound_worker.go`, `engine.go`, `rescue.go`, `challenge_worker.go` | **Hardened (2.3 Done).** Exact 256 MB pieces, zero RAM spike; hides client blob boundaries, nonces, and zero-padding from remote peers and decorrelates mirrored shards across peers. |
| **DoS / Resource Bounds** | Tuned `libp2p` `ResourceManager` (`NewServerResourceManager` / `NewClientResourceManager`); `MaxMessageSize = 512 MB` in Cap'n Proto decoder | `internal/p2p/security.go`, `internal/server/peer_client.go` | **libp2p bounds hardened (1.4 Done).** Cap'n Proto `MaxMessageSize` still 512 MB (**Item 3.4**). |

---

## 3. Prioritized Recommendations

### Tier 1: Immediate Wins (Low Effort, High ROI, Minimal/No Protocol Overhaul)

- [x] **1.1 Disable Noise & Enforce TLS 1.3 Only in `libp2p`**
  * **Where:** `internal/p2p/security.go`, `cmd/server/main.go`, `cmd/client/main.go`, `cmd/dht-scanner/main.go`
  * **Action:** Pass `p2p.TLSOnlySecurity()` (`libp2p.Security(libp2ptls.ID, libp2ptls.New)`) explicitly in all `libp2p.New(...)` calls so TCP connections cannot be downgraded to classical X25519 Noise.
  * **Benefit:** Guarantees Go hybrid post-quantum TLS 1.3 key exchange (`X25519MLKEM768` / `SecP384r1MLKEM1024`) on *all* QUIC and TCP connections.
  * **Compatibility note:** Verify all BDR nodes (and any public IPFS DHT bootstrap peers, if public DHT stays enabled) speak `/tls/1.0.0` (standard in modern `go-libp2p`).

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
  * **Action:** Replaced `rcmgr.InfiniteLimits` with autoscaled server limits (including `SetDefaultServiceLimits` and protocol/per-peer caps for `/bdr/rpc/1.0.0` and `/bdr/stream/1.0.0`) and tightly bounded client limits.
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

- [ ] **2.2 Eliminate Hardcoded P-256 Ephemeral TLS Certs & Prefer `SecP384r1MLKEM1024`**
  * **Where:** Upstream `go-libp2p` (or optional custom package `internal/p2p/tls`) + `cmd/server/main.go`, `cmd/client/main.go`
  * **Go 1.27.5 Impact (Verified in stdlib `crypto/tls/defaults.go` & `handshake_client.go`):**
    * Go 1.27.5 enables `tlsdemote256ecc` by default: key-exchange preference is `X25519MLKEM768` → `SecP256r1MLKEM768` → `SecP384r1MLKEM1024` → `MLKEM1024` → **`CurveP384` → `CurveP521`** → `X25519` → `CurveP256`, and ClientHello sends `{X25519MLKEM768, CurveP384}` initial key shares (dropping standalone X25519 fallback).
    * Go 1.27.5 also ships native **`crypto/mldsa`** (FIPS 204: `MLDSA44`, `MLDSA65`, `MLDSA87`) and native ML-DSA TLS 1.3 certificate support in `crypto/tls`.
    * Remaining gap in `go-libp2p`: through `v0.52.0` (Nov 14, 2026), `p2p/security/tls/crypto.go:243` still hardcodes `elliptic.P256()` for the ephemeral per-process cert (100-year validity) and does not expose `CurvePreferences` (so Go prefers `X25519MLKEM768` ahead of `SecP384r1MLKEM1024`).
  * **Upstream `go-libp2p` Timeline Outlook:**
    * *P-384 long-term PeerIDs:* Already supported today (**Item 2.1**).
    * *P-384 ephemeral TLS cert:* No published release yet, but wire-compatible under the existing libp2p TLS spec (single-line/option change), so likely near-term (weeks to a few months) following Dec 2026 Chrome/OpenSSH/NSA announcements.
    * *Native PQ PeerIDs (ML-DSA in libp2p specs/multiformats):* Longer-term (6–18+ months) due to cross-implementation spec alignment.
  * **Options:**
    * **Option A (Custom BDR TLS Transport — Deferred):** Register a custom transport (`/bdr/tls/2.0.0`) using short-lived **ECDSA P-384** or **ML-DSA-87** certs (via Go 1.27.5 stdlib) and `CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024, tls.X25519MLKEM768}`. Downside: requires wrapping `go-libp2p`’s QUIC transport too and complicates public IPFS DHT interop until private DHT (**3.2**) is in place.
    * **Option B (Recommended — Track Upstream `go-libp2p` + Pair with 2.1 & 3.1):** Rely on Go 1.27.5’s automatic `X25519MLKEM768` + `CurveP384` fallback via standard `libp2ptls` now, upgrade `go-libp2p` (currently `v0.48.0`, latest `v0.52.0+`) as upstream lands P-384/ML-DSA cert support, and achieve true quantum-safe peer authentication early via **Item 3.1** using Go 1.27.5’s stdlib `crypto/mldsa`.

- [x] **2.3 Wire Up Per-Peer Piece Obfuscation (`DerivePeerKey`)**
  * **Where:** `internal/server/crypto.go` (`DerivePeerKey`, `DerivePeerPieceNonce`, `NewPeerCipherReader`, `XORPeerPieceBytes`, `XORPeerPieceRangeAt`), `internal/server/outbound_worker.go`, `internal/server/engine.go`, `internal/server/rescue.go`, `internal/server/challenge_worker.go`
  * **Action:** Wired `DerivePeerKey` into a zero-overhead streaming XChaCha20 encryption layer for every piece sent to a peer (keyed by `MasterKey` + `peerPubKey`, with deterministic 24-byte nonce derived from `parentShardHash || sequence || pieceIndex`). Uses O(1) ChaCha20 block seeking (`XORPeerPieceRangeAt`) for Proof-of-Storage challenge sampling, unwraps before Reed-Solomon reconstruction in `EnsureShardLocal`, and unwraps cleanly with zero local DB during `AttemptRescue`.
  * **Benefit:** Keeps pieces at exact 256 MB with zero RAM spike, hides client blob boundaries/nonces/zero-padding from remote peers, and ensures colluding peers receive completely uncorrelated ciphertexts even for mirrored recovery shards.

---

### Tier 3: Long-Term Post-Quantum Authentication & AI-Guided Threat Defenses

- [ ] **3.1 Application-Layer Hybrid Post-Quantum Auth (`ML-DSA-87 + P-384`)**
  * **Where:** `internal/crypto/identity.go`, `api/schema.capnp`, `internal/server/rpc_handler.go`, `internal/client/capnp_client.go`
  * **Action:** Without waiting for upstream `go-libp2p` PQ `PeerID` standardization:
    1. Deterministically derive an **ML-DSA-87** (FIPS 204) keypair from the existing 24-word BIP-39 mnemonic via HKDF-BLAKE3 using **Go 1.27.5’s built-in `crypto/mldsa`** (`mldsa.NewPrivateKey(mldsa.MLDSA87(), seed)`, zero external dependencies!).
    2. Pin/exchange the ML-DSA public key alongside `expected_server_key` and in peer records.
    3. During `/bdr/rpc/1.0.0` session setup (`Announce` / client handshake), verify an ML-DSA-87 challenge-response signature bound to the underlying connection (ideally via TLS exporter bytes from `ExportKeyingMaterial` to prevent relay/MITM splicing).
  * **Benefit:** Delivers full **CNSA 2.0–level confidentiality AND authentication** (ML-KEM transport, ML-DSA-87 + P-384 identity auth, XChaCha20-Poly1305 at rest) while preserving `libp2p` NAT traversal.

- [ ] **3.2 Private DHT (`/bdr/kad/1.0.0`) & Subnet/ASN Diversity for Reed-Solomon Placement**
  * **Where:** `internal/server/discovery.go`, `internal/server/outbound_worker.go`, `internal/server/repair_worker.go`
  * **Action:**
    * Isolate BDR discovery from the public IPFS DHT (already planned in `TODO.md`).
    * Enforce network diversity when placing erasure-coded pieces: never assign two pieces of the same shard to peers in the same `/24` IPv4 (or `/48` IPv6) subnet—and optionally same ASN—so an AI-orchestrated Sybil cluster on one VPS provider cannot capture `K+1` pieces of a shard.

- [ ] **3.3 Unpredictable Adoption Testing & Graduated Trust Ramp**
  * **Where:** `internal/server/adoption_worker.go`, `internal/server/challenge_worker.go`, `internal/server/peer_management.go`
  * **Action:**
    * Replace the predictable fixed 60-minute adoption timer (`docs/DHT_ADOPTION.md`) with randomized multi-stage verification windows so malicious/automated nodes cannot game the test window and drop data immediately afterward.
    * Ramp peer quotas gradually based on sustained multi-day/multi-week challenge pass history rather than granting full trusted status in a single step.

- [ ] **3.4 Fuzz Testing Custom Binary & RPC Parsers**
  * **Where:** `internal/rpc/stream_io.go`, `internal/server/data_stream.go`, `internal/client/restorer.go`, `internal/server/peer_client.go`
  * **Action:**
    * Add Go native fuzz tests (`go test -fuzz`) for `/bdr/stream/1.0.0` binary header/batch framing, restore path normalization (preventing path traversal from a compromised/malicious manifest), and Cap'n Proto RPC handlers.
    * Re-evaluate `MaxMessageSize = 512 MB` in `internal/server/peer_client.go`—now that bulk data uses `/bdr/stream/1.0.0`, the Cap'n Proto control plane likely needs a much smaller message cap (e.g., 16–32 MB) to shrink the DoS attack surface.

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
| 2.2 Custom TLS transport vs. upstream `go-libp2p` | **Option B recommended** — Go 1.27.5 already gives `X25519MLKEM768` + `CurveP384` fallback by default; defer custom TLS fork, track upstream `go-libp2p` (`v0.52.0+`) for P-384 ephemeral cert, and use Go 1.27.5 stdlib `crypto/mldsa` in 3.1 | Tier 2 |
| 2.3 Per-peer piece obfuscation (`DerivePeerKey`) | **Done** (zero-overhead streaming XChaCha20 per peer + O(1) challenge sampling + zero-DB rescue unwrap; E2E verified over live TLS 1.3 libp2p) | Tier 2 |
| 3.1 Hybrid ML-DSA-87 + P-384 app-layer auth | *Unlocked with zero external deps* via Go 1.27.5 stdlib `crypto/mldsa` | Tier 3 |
| 3.2 Private DHT + subnet/ASN placement diversity | *Pending discussion* | |
| 3.3 Unpredictable adoption & graduated trust | *Pending discussion* | |
| 3.4 Fuzzing & Cap'n Proto message cap reduction | *Pending discussion* | |
