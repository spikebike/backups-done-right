# Security Model & Key Hierarchy

TBR enforces a strict **zero-knowledge boundary** between clients (trusted), your TBR server (zero-knowledge aggregator), and remote P2P swarm peers (untrusted storage exchange), while letting operators choose where to sit on the **deduplication vs. privacy** spectrum.

---

## Key Hierarchy

A single TBR server supports one server identity, one server admin key, and an **arbitrary number** of independent client groups (1 to 100s of hosts each) or standalone users:

```
Server 24-word Mnemonic (server.yaml)
├── Server P-384 + ML-DSA-87 Identity
├── Server MasterKey (encrypts/MAC-signs hourly server_state.db + server.yaml rescue shards)
└── Per-Peer Stream Keys (wraps every outbound 256 MB Reed-Solomon piece per remote peer)

Server Admin Client Key (admin_public_key / admin_pq_public_key in server.yaml)
└── Authorizes client/peer management RPCs (addclient, updateclient, listclients, addpeer, updatepeer, status)

Group / Fleet 24-word Root Mnemonic (kept ONLY in admin vault — never on managed hosts)
├── Group Dedup Key (crypto.shared_key = HKDF(groupSeed, "p2p-backup-group-dedup-v1"))
│   └── Shared by all hosts in this group for cross-host chunk deduplication
└── Per-Host Seed (host_key = HKDF(groupSeed, "p2p-backup-host-seed-v1:" + host_name))
    ├── Host P-384 + ML-DSA-87 Identity (unique per host — cannot impersonate other hosts)
    └── Host MasterKey (unique per host — encrypts/MAC-signs ONLY this host's backup.db)

Standalone 1-Host 24-word Mnemonic (optional — for individual users wanting full isolation)
├── Unique P-384 + ML-DSA-87 Identity
└── Unique MasterKey (encrypts both backup.db and file chunks; zero dedup with any other client)
```

---

## What Each Party Can and Cannot See

| Actor | Can See / Do | Cannot See / Do |
|---|---|---|
| **Host A & Host B** *(same Group Mnemonic)* | Deduplicate identical chunks across the group (`crypto.shared_key`); back up, prune, and restore their **own** files and `backup.db`. *(Because they share the group dedup key, a host that already possesses a plaintext chunk could probe `OfferItems` to test if that chunk exists in the group.)* | **Cannot** read, list, download, decrypt, or delete each other's files or `backup.db` (distinct P-384/`ML-DSA-87` identities, distinct `backup.db` `MasterKey`s, and server-side `blob_owners` enforcement on `ListAllItems`, `ListSpecialItems`, `DownloadItems`, and `DeleteItems`). **Cannot** impersonate each other or recover the Group Mnemonic. |
| **Host C** *(different Group or Standalone Mnemonic)* | Full isolation for its own backups. | Zero deduplication or visibility with Host A/B's group. |
| **TBR Server** *(Zero-Knowledge)* | Sees each client's public key (`clients`), which encrypted blob hashes each host owns (`blob_owners`), and the compressed+encrypted blob sizes and timestamps (`blobs`). | **Never** receives any Group Mnemonic, `host_key`, `MasterKey`, or `crypto.shared_key`. **Cannot** read filenames, directory paths, plaintext hashes, or file contents. |
| **Remote P2P Swarm Peers** *(Untrusted)* | Store fixed-size 256 MB Reed-Solomon pieces wrapped in per-peer XChaCha20 encryption (over TLS 1.3 + inner PQ-TLS 1.3 `ML-DSA-87` / `SecP384r1MLKEM1024`). | **Cannot** see plaintext, filenames, blob boundaries, blob counts, blob sizes, or cross-client deduplication patterns. |

---

## Choosing Your Deduplication vs. Privacy Tradeoff

- **Sysadmin managing 1 to 100s of hosts:** Run `client init` on your first host (which generates a **Group Root Mnemonic** and writes only that host's derived `host_key` + group `crypto.shared_key` to `client.yaml`). Add additional hosts anytime via `client provision -host <name> -out <name>.yaml` or `client init` with the same Group Mnemonic (see [CLIENT_COMMANDS.md](CLIENT_COMMANDS.md)). All hosts in the group get cross-host deduplication, individual cryptographic revocation (`client updateclient <id> blocked`), and bare-metal or cross-host recovery using `(Group Mnemonic, host_name)`.
- **Individual user wanting privacy on a shared server:** Run `client init` and press **Enter** to generate your own Group Root Mnemonic (a 1-host group — with the option to add your own second laptop later). You give up cross-user deduplication with other users on that server and gain complete isolation from all other groups.
- **Maximum privacy (no shared server):** Run both the `client` and your own `server` on hardware you control. Even though you don't deduplicate with outsiders, your server still trades fixed-size, per-peer-encrypted Reed-Solomon pieces with untrusted P2P swarm peers safely.

---

## Ransomware Protections

If ransomware compromises a desktop (obtaining its local `client.yaml` with `host_key` + `crypto.shared_key`, but not the Group Mnemonic or Server Admin key):

- **Other hosts are isolated:** The compromised host cannot impersonate other hosts, read their `backup.db`, download their private blobs, or delete shared blobs still referenced by healthy hosts.
- **30-day soft-delete retention:** Both file blobs (`keep_deleted_minutes: 43200`) and metadata recovery bundles (`keep_metadata_minutes: 43200`) default to **30 days** before `GCWorker` can physically reclaim shards.
- **Protected recovery history:** Clients are blocked from deleting `special = 1` recovery blobs (`backup.db`) via `DeleteItems`. Even if ransomware uploads a wiped `backup.db`, `client recover --list` and `client recover --version <N>` let you roll back to the clean pre-ransomware manifest.
- **One-command rollback (`client undelete`):** Soft-deleting `blob_owners` rows lets the server admin cancel a malicious `prune` before GC runs (`client updateclient <id> blocked`, then `client undelete <id> [--since 7d]`), restoring both unique and shared blob ownership while keeping the compromised host blocked.
- **Optional append-only mode (`storage.disable_client_delete: true`):** Rejects `DeleteItems` (`client prune`) from all non-admin clients so even patient ransomware with >30 days of dwell time cannot age out historical backups.

---

## See Also
- [Client Commands & Provisioning](CLIENT_COMMANDS.md)
- [Client Configuration (`client.yaml`)](CLIENT_CONFIG.md)
- [Client Disaster Recovery Guide](CLIENT_DISASTER_RECOVERY.md)
- [Server Disaster Recovery Guide](SERVER_DISASTER_RECOVERY.md)
- [Post-Quantum & Cryptography Roadmap](SECURITY_PQC_ROADMAP.md)
