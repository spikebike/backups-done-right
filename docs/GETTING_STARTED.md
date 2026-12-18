# Getting Started

This guide walks through the simplest end-to-end TBR setup: **one server** (joining the DHT to discover and adopt peers automatically) and **one client** backing up a single directory.

**Prerequisites:** Go `1.27.5+` installed.

---

## 1. Compile the Binaries

From the repository root:

```bash
go build -o server ./cmd/server
go build -o client ./cmd/client
```

---

## 2. Create and Start the Server

Keep the server's state in its own dedicated directory outside any folder you plan to back up, and run `server init`:

```bash
mkdir -p ~/tbr-server
cd ~/tbr-server
/path/to/repo/server init
```

Press **Enter** at the recovery phrase prompt to start the guided setup wizard (or pass `-yes` for non-interactive defaults). `server init` walks you through:
1. **Generating & verifying your 24-word Server recovery phrase** (including a quick 2-word confirmation check so you know your offline copy is accurate).
2. **Listen address, blob directory, and `max_storage_gb` cap.**
3. **Peer discovery & auto-adoption** (pros/cons of automatic DHT peers vs. manual `client addpeer` friends-only).
4. **Local safety copy (`keep_local_copy`)** and the optional **read-only status web dashboard** (`http://127.0.0.1:8081`).
5. **Optional paired local `client.yaml`:** If you are also running your first (admin) client on this same machine, answer `y` and the wizard generates both `server.yaml` and `client.yaml` (mode `0600`) with `admin_public_key`, `admin_pq_public_key`, and server keys already pinned — letting you skip Steps 3 and 4 below!

Write down the printed 24-word **Mnemonic** somewhere safe (it is the only way to recover your server after hardware failure — see [SERVER_DISASTER_RECOVERY.md](SERVER_DISASTER_RECOVERY.md)).

Start the server:

```bash
/path/to/repo/server -config server.yaml
```

*(In another terminal inside `~/tbr-server`, you can run `/path/to/repo/server -config server.yaml identity` at any time to display the server's P-384 and ML-DSA-87 keys.)*

---

## 3. Initialize the Client (`client init`)

In a new terminal (on the same machine or on a laptop pointing at your server's IP), create a directory for your client config and local manifest database:

```bash
mkdir -p ~/tbr-client
cd ~/tbr-client
/path/to/repo/client init
```

`client init` launches a guided setup wizard (pass `-yes` for non-interactive mode) that walks you through:
1. **Client identity & deduplication mode:** Choose between **Group / multi-machine mode** (default — cross-host deduplication with per-host derived `host_key` and mnemonic kept off-disk) or **Standalone mode** (strict per-host isolation).
2. **24-word recovery phrase:** Press **Enter** to generate a new phrase with a 2-word backup confirmation check (or paste an existing phrase to join an existing group or recover a lost machine).
3. **Server address & key pinning:** Enter `127.0.0.1:8080` (or `<server-ip>:8080`, or a `libp2p` multiaddr) and confirm the displayed **Server P-384 Key** and **Server ML-DSA-87 Key** against `server -config server.yaml identity`.
4. **Directories, cache exclusions, compression & retention:** Pick default `backup_directories`, enable automatic `CACHEDIR.TAG` / `.nobackup` + desktop browser cache exclusions, Zstandard compression, and GFS retention.

`client init` writes a pinned `client.yaml` (`chmod 600`) containing only this host's derived `host_key` and group `crypto.shared_key`, registers the host on the server as `pending`, and prints your **Client P-384 Public Key** and **Client ML-DSA-87 PQ Key**.

### 3a. Optional: Adding Additional Hosts

Once your first (admin) client is authorized in Step 4, you can add any number of extra hosts without restarting the server:

- **Same deduplication group (e.g., your 2nd laptop or 100 managed servers):**
  - Run `client provision -host web-02 -out web-02.yaml` on your admin workstation using the **same 24-word Group recovery phrase** (and copy `web-02.yaml` to the new host), **or** run `client init` directly on the new host and paste the same Group phrase.
  - Pre-authorize or approve the new host from your admin client:
    ```bash
    /path/to/repo/client addclient <Host P-384 Public Key> trusted --max=500
    # Or if the host ran `client init` first:
    /path/to/repo/client listclients
    /path/to/repo/client updateclient <id> trusted --max=500
    ```
  - All hosts in the same group deduplicate identical chunks with each other while staying unable to read each other's files or `backup.db`.
- **Separate private user (no shared deduplication):**
  - Have them run `client init` and press **Enter** to generate their own 24-word Group recovery phrase, then approve them via `client listclients` and `client updateclient <id> trusted --max=500`.

---

## 4. Tell the Server to Accept the Client

Open `~/tbr-server/server.yaml` and add your client's keys from Step 3 (making this client both authorized to back up and able to manage the server):

```yaml
admin_public_key: "<Client P-384 Public Key from Step 3>"
admin_pq_public_key: "<Client ML-DSA-87 PQ Key from Step 3>"
```

Restart the server (`Ctrl+C`, then `/path/to/repo/server -config server.yaml`).

---

## 5. Back Up a Directory

From `~/tbr-client`:

```bash
/path/to/repo/client backup /path/to/your/folder
```

> **Important:** Do **not** back up a directory that contains the server's own state (`server_blobs/`, `server_spool/`, `server_queue/`, `server_state.db*`), or each backup will recursively back up the shards generated by the previous backup. *(The client automatically excludes its own active `backup.db` during crawls and uploads a clean checkpointed copy of `backup.db` + `client.yaml` at the end of every backup as a special recovery blob.)*

---

## 6. Inspect Backups, Peers, and Test a Restore

From `~/tbr-client`:

```bash
# View server status & shard replication progress
/path/to/repo/client status

# Watch DHT peers being discovered, tested, and promoted
/path/to/repo/client listpeers

# List backup snapshots and browse backed-up files (offline)
/path/to/repo/client backup --list
/path/to/repo/client ls

# Test restoring your folder into a temporary directory and verify it matches the backup
/path/to/repo/client restore /path/to/your/folder ./test_restore
/path/to/repo/client verify /path/to/your/folder ./test_restore
```

---

## Where to Go Next
- [Security Model & Key Hierarchy](SECURITY_MODEL.md)
- [Client Commands & Bare-Metal Recovery](CLIENT_COMMANDS.md)
- [Client Disaster Recovery Guide](CLIENT_DISASTER_RECOVERY.md)
- [Client Configuration Reference](CLIENT_CONFIG.md)
- [Server Configuration & Machine-Class Tuning](SERVER_CONFIG.md)
- [Server Disaster Recovery Guide](SERVER_DISASTER_RECOVERY.md)
- [Multi-Node Swarm Testing (`swarmtest`)](SWARM_TESTING.md)
- [Client Crypto Pipeline Benchmarks](BENCHMARKS.md)
