# Getting Started

This guide walks through the simplest end-to-end BDR setup: **one server** (joining the DHT to discover and adopt peers automatically) and **one client** backing up a single directory.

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

Generate the server's 24-word recovery phrase:

```bash
./server keygen
```

Write down the printed 24-word **Mnemonic** somewhere safe (it is the only way to recover your server after hardware failure).

Create a minimal `server.yaml`:

```yaml
mnemonic: "word1 word2 ... word24"

network:
  listen_address: "0.0.0.0:8080"
  enable_upnp: true

storage:
  sqlite_path: "server_state.db"
  blob_store_dir: "server_blobs"
  spool_dir: "server_spool"
  queue_dir: "server_queue"

discovery:
  enabled: true        # Join the DHT and search for BDR peers

adoption:
  enabled: true        # Automatically test and adopt discovered untrusted peers
  test_period_minutes: 60
  challenge_pieces: 1
```

Start the server:

```bash
./server -config server.yaml
```

*(In a second terminal, you can run `./server -config server.yaml identity` at any time to display the server's P-384 and ML-DSA-87 keys.)*

---

## 3. Initialize the Client (`client init`)

In a new terminal (on the same machine or on a laptop pointing at your server's IP):

```bash
./client init
```

`client init` will walk you through three prompts:
1. **24-word recovery phrase:** Press **Enter** to generate a new one (or paste an existing phrase to recover an old machine). Write the generated phrase down safely — it is the only way to decrypt and restore your files.
2. **Server address:** Enter `127.0.0.1:8080` (or `<server-ip>:8080`, or a `libp2p` multiaddr).
3. **Trust and pin server keys:** Compare the displayed **Server P-384 Key** and **Server ML-DSA-87 Key** against `./server -config server.yaml identity`, then type `y`.

`client init` writes a pinned `client.yaml` (`chmod 600`), registers the client on the server as `pending`, and prints your **Client P-384 Public Key** and **Client ML-DSA-87 PQ Key**.

---

## 4. Tell the Server to Accept the Client

Open `server.yaml` and add your client's keys from Step 3 (making this client both authorized to back up and able to manage the server):

```yaml
admin_public_key: "<Client P-384 Public Key from Step 3>"
admin_pq_public_key: "<Client ML-DSA-87 PQ Key from Step 3>"
```

Restart the server (`Ctrl+C`, then `./server -config server.yaml`).

> **Adding more clients later (no server restart needed):** Run `./client init` on another laptop, then approve it from your admin client:
> ```bash
> ./client listclients
> ./client updateclient <id> trusted --max=500
> ```
> *(Or list additional client P-384 keys under `allowed_clients:` in `server.yaml`.)*

---

## 5. Back Up a Directory

```bash
./client backup /path/to/your/folder
```

At the end of every backup, the client automatically uploads an encrypted copy of its local `backup.db` and `client.yaml` so you can recover onto a blank machine using only your 24-word recovery phrase.

---

## 6. Inspect Backups, Peers, and Test a Restore

```bash
# View server status & shard replication progress
./client status

# Watch DHT peers being discovered, tested, and promoted
./client listpeers

# List backup snapshots and browse backed-up files (offline)
./client backup --list
./client ls

# Test restoring your folder into a temporary directory
./client restore /path/to/your/folder ./test_restore
```

---

## Where to Go Next
- [Client Commands & Bare-Metal Recovery](CLIENT_COMMANDS.md)
- [Client Configuration Reference](CLIENT_CONFIG.md)
- [Server Configuration & Machine-Class Tuning](SERVER_CONFIG.md)
- [Multi-Node Swarm Testing (`swarmtest`)](SWARM_TESTING.md)
