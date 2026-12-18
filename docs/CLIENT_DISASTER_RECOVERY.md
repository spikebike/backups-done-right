# Client Disaster Recovery Guide

This guide explains how to recover your files onto a brand-new machine (for example, after losing a laptop or hard drive) using **only your 24-word client recovery phrase**, the `client` binary, and your TBR server's address or `PeerID`.

---

## Prerequisites (Before a Disaster Happens)

Because TBR enforces a strict zero-knowledge boundary, your server **never** sees your filenames, directory structure, file contents, or encryption keys. To recover after losing a client machine, you need:

1. **Your 24-word Group recovery phrase and original host name** (for example, `my-laptop` or `web-01`) stored safely offline (paper, password manager, etc.). Together they deterministically derive that host's identity (`PeerID` + `ML-DSA-87` key), private `backup.db` `MasterKey`, and group `crypto.shared_key`. Without them, recovery is cryptographically impossible. *(Legacy `-standalone` clients initialized without a host name only need their 24-word mnemonic with `-standalone`.)*
2. **Your TBR server's address or `PeerID`** (for example, `backup.example.com:8080`, `192.168.1.10:8080`, a libp2p multiaddr, or a bare libp2p `PeerID` resolvable via the DHT).
3. **At least one completed backup** — at the end of every backup, the client automatically checkpoints `backup.db`, bundles it with `client.yaml` (including any `crypto.shared_key`), encrypts and MAC-signs the bundle with your `MasterKey`, and uploads it to the server as a special recovery blob.

---

## Step-by-Step Recovery Procedure

### 1. Install or Rebuild the Client Binary

Install Go `1.27.5+` and build the `client` binary (or copy your prebuilt `client` binary onto the new machine):

```bash
go build -o client ./cmd/client
```

Create a working directory for the recovered client state:

```bash
mkdir -p ~/tbr-client
cd ~/tbr-client
```

### 2. Run `client init` and Enter Your Recovery Phrase

```bash
/path/to/repo/client init
```

`client init` walks you through four prompts:
1. **Host name:** Enter the **original host name** of the machine you are recovering (e.g. `my-laptop` or `web-01` — important if your replacement machine has a different default hostname!).
2. **24-word Group recovery phrase:** Paste your existing 24-word recovery phrase *(entering it at the prompt keeps it out of shell history, and it is NOT written to `client.yaml`)*.
3. **Server address:** Enter your server's `host:port`, libp2p multiaddr, or bare `PeerID` *(if using a private DHT to resolve a bare `PeerID`, pass `-bootstrap <multiaddr> -protocol-prefix <prefix>`)*.
4. **Trust and pin server keys:** Compare the displayed **Server P-384 Key** and **Server ML-DSA-87 Key** against `server -config server.yaml identity` on your server, then type `y` *(or pass `-server-pq-key <hex>` to verify automatically without prompting)*.

Because the server already recognizes your derived client public key, `client init` automatically:
- Writes a pinned **`client.yaml`** (mode `0600`)
- Downloads, verifies, and decrypts your newest special recovery bundle
- Restores your **`backup.db`** manifest (and merges your original `client.yaml` settings, such as `backup_directories` and `crypto.shared_key`, while keeping the newly pinned server address/keys)

*(If your server was also rebuilt, or you want to extract into a staging directory or roll back to an **earlier** pre-ransomware `backup.db`, run `/path/to/repo/client recover --list` to inspect all retained `backup.db` snapshots — retained for 30 days by default and protected against client deletion — and extract a specific version with `/path/to/repo/client recover --version <N> ./recovered`.)*

### Recovering a Managed Fleet Host (or Restoring Host A onto Host B)

If your host was provisioned from a **Group/Fleet Root Mnemonic** (`client provision -host web-01`), you only need your **Group 24-word recovery phrase** and the **host name** (`web-01`) — either on replacement hardware or on another host (`web-02`):

```bash
# On replacement hardware (or on web-02 using separate -config/-db paths):
/path/to/repo/client init -host web-01 -config web01.yaml -db web01.db
```

`client init -host web-01` re-derives `web-01`'s exact `host_key`, P-384 + `ML-DSA-87` identity, private `backup.db` `MasterKey`, and group `crypto.shared_key`, writes `web01.yaml` (`0600`) **without** saving the Group Mnemonic to disk, and automatically recovers `web-01`'s `backup.db` so you can browse and restore `web-01`'s files with:

```bash
/path/to/repo/client -db web01.db ls
/path/to/repo/client -config web01.yaml -db web01.db restore /path/on/web01 ./restored_from_web01
```

### 3. Inspect Snapshots and Browse Backed-Up Files (Offline)

Once `backup.db` is restored, browsing your backup history is **100% offline** (no server traffic required):

```bash
# List all available backup snapshots (IDs, timestamps, status, counts)
/path/to/repo/client backup --list

# Browse all backed-up files in the latest snapshot (or pass -b <id> for an older snapshot)
/path/to/repo/client ls
/path/to/repo/client ls -b 3 /home/alice/Documents

# View every historical version of a specific file
/path/to/repo/client history /home/alice/Documents/report.pdf
```

### 4. Restore Your Files

Restore a single file, a subdirectory, or an entire tree into a destination folder:

```bash
# Restore from the latest backup
/path/to/repo/client restore /home/alice/Documents ./restored_docs

# Restore from a specific earlier backup snapshot
/path/to/repo/client restore -b 3 /home/alice/Documents ./restored_docs_v3
```

### 5. Verify Restored Integrity (Optional)

Verify that every restored file on disk matches the backup snapshot byte-for-byte using full-file BLAKE3 checksums (offline):

```bash
/path/to/repo/client verify /home/alice/Documents ./restored_docs
# Or against a specific backup ID:
/path/to/repo/client verify -b 3 /home/alice/Documents ./restored_docs_v3
```

Once your files are back in place, you can resume normal incremental backups with `/path/to/repo/client backup`.

---

## How Recovery Works Under the Hood

Here is what happens step by step when you run `client init` with an existing recovery phrase:

### 1. Deterministic Identity & Key Derivation
- From your 24-word BIP-39 mnemonic, the client deterministically derives the exact same:
  - **256-bit `MasterKey`** (HKDF-BLAKE3) — decrypts your private metadata bundle (and your file chunks, unless `crypto.shared_key` is configured)
  - **ECDSA P-384 libp2p key** — authenticates you to the server over outer TLS 1.3
  - **ML-DSA-87 post-quantum key** — authenticates you over inner PQ-TLS 1.3 (`ML-DSA-87` + `SecP384r1MLKEM1024`)

### 2. Server Probe & Key Pinning
- `client init` connects to the server (resolving a bare `PeerID` through the DHT if needed), verifies the server's libp2p TLS 1.3 and inner PQ-TLS certificates, and asks you to confirm and pin both the P-384 and `ML-DSA-87` keys into `client.yaml` (`0600`).

### 3. Zero-Knowledge Manifest Recovery (`backup.db` + `client.yaml`)
- Because the server has zero knowledge of which special blob belongs to which client or which filenames exist, `client init` calls `ListSpecialItems` on the server (requiring an already-authorized client key) and scans special blobs newest-first.
- For each candidate blob downloaded over PQ-TLS `/tbr/stream/2.0.0`, the client checks the **64-byte keyed BLAKE3 MAC** using your `MasterKey`. Blobs belonging to other clients (or corrupted/tampered blobs) fail the MAC check immediately and are skipped.
- On the first valid MAC match, the client decrypts the XChaCha20-Poly1305 ciphertext, decompresses the `tar.zst` archive safely (using `filepath.Base` to prevent path traversal), extracts **`backup.db`**, and merges non-connection settings (like `crypto.shared_key` and `backup_directories`) from the recovered `client.yaml`.

### 4. On-Demand File Restoration & Decryption
- When you run `client restore`, the client queries your recovered `backup.db` for the ordered list of encrypted chunk hashes (`file_blobs`) for each requested file at the chosen backup ID.
- It pulls those encrypted blobs concurrently across restore workers over pooled keep-alive PQ-TLS `/tbr/stream/2.0.0` streams (reusing ML-DSA-87 / ML-KEM-1024 sessions and pooled buffers across batches and files).
- If the server purged its local shard copy (`keep_local_copy: false`) or recently recovered from its own hardware failure, the server transparently reconstructs the shard from $N$ of $N+K$ Reed-Solomon pieces held by remote peers before streaming the blobs back to you.
- The client verifies every downloaded chunk's ciphertext BLAKE3 hash, decrypts each chunk locally with your `dataKey` (`MasterKey` or recovered `crypto.shared_key`), decompresses with Zstandard when the chunk's `file_blobs.compressed` flag is set, reassembles the file strictly confined inside your destination directory (`ResolveRestorePath`), verifies the full reconstructed file's plaintext BLAKE3 hash (`hash_plain`) and exact byte size against `backup.db` (deleting any partial output on mismatch), and restores original permissions and nanosecond-precision modification times.

---

## What If Both the Client AND Server Were Lost?

Recover the server first, then the client:
1. Follow [SERVER_DISASTER_RECOVERY.md](SERVER_DISASTER_RECOVERY.md) (`server init` with your **server** 24-word phrase) to restore your server's `server.yaml` and `server_state.db` from surviving peers.
2. Start the recovered server (`server -config server.yaml`).
3. Run `client init` on the new client machine with your **client** 24-word phrase — the server automatically reconstructs both your special recovery blob (`backup.db`) and your file chunks on demand from its peers.

---

## See Also
- [Getting Started](GETTING_STARTED.md)
- [Client Commands Reference](CLIENT_COMMANDS.md)
- [Server Disaster Recovery Guide](SERVER_DISASTER_RECOVERY.md)
