# Proposed Feature: Organization Membership Certificates (Private Institutional Swarms)

**Status:** Proposal (Future Feature for Large Organizations)
**Target Use Case:** Universities, research institutions, and enterprises that want to run a private, members-only BDR backup swarm — including off-campus laptops behind NATs — while preserving BDR's strict zero-knowledge guarantees and mnemonic-based disaster recovery.

---

## 1. Problem Statement

BDR already supports running a dedicated private Kademlia DHT via `discovery.protocol_prefix` and `cmd/bootstrap`. However, `protocol_prefix` is **namespace separation, not cryptographic access control**:

- The `protocol_prefix` string (e.g., `/uofm/bdr/kad/1.0.0`) is advertised in cleartext during `libp2p`'s `/ipfs/id/1.0.0` (Identify) handshake.
- If a single bootstrap multiaddr (`IP/DNS + port + PeerID`) leaks — via a student's `server.yaml`, an internal wiki, or port scanning — an outsider can connect to the bootstrap node, learn the protocol prefix, join the private DHT, enumerate member peers, consume NAT relay slots, and attempt to get adopted into trading storage.
- Outsiders still **cannot** decrypt backups (convergent encryption, per-peer XChaCha20 wrapping, and recovery MACs remain zero-knowledge), but they can abuse organizational storage and network resources.

### Why Standard Pre-Shared Keys (`libp2p.PrivateNetwork`) Are Insufficient

1. **Incompatible with QUIC:** `go-libp2p`'s QUIC transport explicitly rejects `pnet.PSK` (`"QUIC doesn't support private networks yet"`), which would force TCP-only operation and break QUIC + UDP hole punching.
2. **Unrevocable at Organizational Scale:** Sharing a single static swarm key across 10,000+ students/employees means a single stolen laptop, graduating student, or leaked config compromises the entire swarm and forces a coordinated key rotation across every machine.
3. **Firewall/VPN Limitations:** Restricting the bootstrap node to campus IP blocks works for desktop labs, but prevents traveling faculty and students on off-campus Wi-Fi from backing up or restoring without connecting to a campus VPN.

---

## 2. Design Goals

1. **Zero-Knowledge Preserved:** The organization IT team **never** sees a user's 24-word recovery mnemonic, private keys, or plaintext files.
2. **Works Everywhere:** Full QUIC, AutoNAT, signaling-only Circuit Relay v2, and DCUtR hole punching support for off-campus laptops.
3. **Post-Quantum Native:** Built directly on Go 1.27.5's native X.509 `ML-DSA-87` certificate chains and BDR's existing strict inner PQ-TLS 1.3 (`SecP384r1MLKEM1024`) wrapper.
4. **Per-Device Revocation Without Global Key Rotation:** Losing a laptop or graduating from the organization revokes only that user's/device's swarm membership.
5. **Seamless Disaster Recovery:** A user who loses their laptop can buy a replacement, enter their 24-word recovery mnemonic, re-authenticate with org SSO for a fresh membership certificate, and restore all backups from the org swarm.

---

## 3. Core Architecture: Separating Data Ownership from Swarm Membership

BDR already derives two deterministic identities from each user's local 24-word mnemonic (`internal/crypto/identity.go`):
- An outer `ECDSA P-384` `libp2p` `PeerID`
- An inner `ML-DSA-87` post-quantum identity keypair (currently wrapped in a self-signed X.509 certificate)

This proposal replaces the **self-signed** `ML-DSA-87` certificate with an **Org-CA-signed `ML-DSA-87` Membership Certificate** when operating in an institutional swarm:

```
┌───────────────────────────────────────────────────────────────────┐
│ Organization Root CA (Offline / HSM ML-DSA-87 Keypair)            │
│   └── Intermediate Issuing CA (Online Enrollment Service)         │
│         └── Signs short-lived (7–30 day) Leaf Membership Cert     │
│             Subject Public Key: User's deterministic ML-DSA-87    │
│             SAN / Extension:    User's libp2p P-384 PeerID        │
│             Role / EKU:         member | restore-only             │
└───────────────────────────────────────────────────────────────────┘
```

- **What IT controls:** Who is currently authorized to participate in the organization's DHT, NAT relay, and storage exchange.
- **What the User controls:** Their 24-word recovery mnemonic (file encryption keys, recovery shard MAC key, `P-384` private key, and `ML-DSA-87` private key). Private keys never leave the user's device.

---

## 4. Certificate Profile & Cryptographic Binding

Each issued Org Membership Certificate is a standard X.509v3 certificate using `ML-DSA-87` throughout the chain:

- **Signature Algorithm:** `ML-DSA-87` (FIPS 204, native in Go 1.27.5 `crypto/x509`).
- **Subject Public Key:** The node's deterministic `ML-DSA-87` public key derived from its local mnemonic.
- **PeerID Binding (Critical):** A Subject Alternative Name URI (e.g., `urn:bdr:peerid:<libp2p-PeerID>`) or custom OID extension binding the `ML-DSA-87` certificate to the exact `ECDSA P-384` `libp2p` `PeerID`. This prevents a rogue node from borrowing another member's `PeerID` or reusing a cert across identities.
- **Validity Window (TTL):** Short-lived (recommended **7–30 days**, configurable per org), eliminating the operational complexity of distributed CRLs/OCSP for routine offboarding.
- **Optional Role Extension:**
  - `member` — full DHT participation, NAT introductions, and bidirectional storage trading.
  - `restore-only` — temporary certificate issued during offboarding/alumni recovery allowing read-only shard pulls without onboarding new outbound storage.

---

## 5. Enrollment & Automatic Renewal Flow

1. **Local Key Generation:** The user installs BDR and generates (or enters) their 24-word mnemonic locally. BDR derives their `P-384` `PeerID` and `ML-DSA-87` keypair on-device.
2. **CSR Submission:** BDR generates an `ML-DSA-87` Certificate Signing Request (CSR) containing only the public key and `PeerID` binding (proving possession of the private key via CSR signature).
3. **SSO Authentication:** The user authenticates to the organization's lightweight enrollment endpoint via existing campus/enterprise identity infrastructure (OIDC / SAML / Shibboleth / Kerberos / ACME-style device flow).
4. **Issuance:** The enrollment service verifies active organizational membership and returns the signed short-lived `ML-DSA-87` certificate chain (`org_member_cert.pem`).
5. **Silent Renewal:** While the user's organizational account remains active, BDR automatically renews the certificate before expiry (e.g., at 50% of TTL) using a refresh token or mTLS renewal endpoint.

---

## 6. Enforcement Points in BDR

When `security.org_ca_cert` is configured, enforcement happens at every layer without weakening QUIC or PQ-TLS:

### 6.1 Data & Control Plane (`internal/p2p/pqtls.go`)
- Both `/bdr/rpc/2.0.0` and `/bdr/stream/2.0.0` already run mutual `ML-DSA-87` + `SecP384r1MLKEM1024`-only TLS 1.3.
- In org mode, `VerifyPeerMLDSA87` additionally verifies:
  1. The peer's leaf certificate chains cleanly to the configured `org_ca_cert.pem` root pool (`x509.VerifyOptions`) and is within its `NotBefore`–`NotAfter` validity window.
  2. The certificate's `PeerID` SAN matches `s.Conn().RemotePeer()`.
- Uncertified outsiders cannot complete a BDR RPC or data stream handshake, so they can never announce, adopt, or trade a single byte of storage.

### 6.2 DHT & NAT Introduction Gate (`cmd/bootstrap/main.go`, `internal/server/discovery.go`, `internal/p2p/nat.go`)
To prevent outsiders from joining the private DHT, discovering campus peer IPs, or abusing Circuit Relay v2 NAT introductions:

1. **Admission Protocol (`/bdr/org-auth/1.0.0`):**
   - Immediately upon connecting to a bootstrap node or peer in org mode, the connecting node opens a lightweight `/bdr/org-auth/1.0.0` stream wrapped in the same strict `ML-DSA-87` + `SecP384r1MLKEM1024` PQ-TLS handshake and presents its Org Membership Certificate.
   - Upon verification, the peer's `PeerID` is added to an in-memory `VerifiedOrgPeers` cache (keyed by `PeerID` with expiry matching `cert.NotAfter`).
   - Connections from peers that fail to authenticate within a short grace period (e.g., 5 seconds) are automatically closed.
2. **Kademlia Routing Table Gate (`dht.RoutingTableFilter`):**
   - Both `cmd/bootstrap` and `cmd/server` supply `dht.RoutingTableFilter` checking `VerifiedOrgPeers.IsVerified(pid)`.
   - Unverified outsiders are **never inserted into the Kademlia routing table** and never returned to peers in `FIND_NODE` / provider queries.
3. **NAT Introduction Relay Gate (`relay.ACLFilter`):**
   - `AllowReserve(p, addr)` and `AllowConnect(src, srcAddr, dest)` in `internal/p2p/nat.go` return `false` unless the participating peers are in `VerifiedOrgPeers`.
   - Outsiders cannot reserve signaling slots or probe NAT'd university laptops via the bootstrap node.

---

## 7. Proposed Configuration

### Backup Server (`server.yaml`)
```yaml
security:
  # Path to the organization's ML-DSA-87 Root CA bundle (PEM).
  # When set, only peers presenting a valid, unexpired Org Membership Certificate
  # chaining to this CA are admitted to the DHT, NAT relay, and storage exchange.
  org_ca_cert: "/etc/bdr/uofm_root_ca.pem"

  # Path to this node's signed ML-DSA-87 Org Membership Certificate chain (PEM).
  org_member_cert: "/var/lib/bdr/member_cert.pem"

  # Optional: enrollment/renewal endpoint for automatic short-lived cert refresh.
  org_enroll_url: "https://bdr-ca.university.edu/v1/renew"
```

### Bootstrap Node (`cmd/bootstrap`)
```bash
./bootstrap \
  -protocol-prefix /uofm/bdr/kad/1.0.0 \
  -org-ca-cert /etc/bdr/uofm_root_ca.pem \
  -org-member-cert /etc/bdr/boot1_member_cert.pem \
  -v
```

---

## 8. Operational Lifecycles

### Lost or Stolen Laptop (Disaster Recovery)
1. **Confidentiality:** The thief has no access to backups (protected by local disk encryption and the user's 24-word mnemonic, which is never stored on peers or the org CA).
2. **Access Revocation:** IT suspends the lost device's renewal token (or adds its cert serial to an optional short CRL). Once the short TTL expires, the stolen laptop is locked out of the DHT, NAT relay, and peer trading — **with zero key rotation required for other users**.
3. **User Recovery:** On a new laptop, the user enters their **24-word recovery mnemonic** (deterministically re-deriving their exact `P-384` `PeerID`, `ML-DSA-87` keypair, and file decryption/recovery MAC keys), authenticates via university SSO to receive a fresh Org Membership Certificate, rejoins the private DHT, and runs `server recover` + `client restore`.

### Graduation / Employee Offboarding
- When the user's SSO account is deactivated, automatic certificate renewal stops and the node naturally ages out of the swarm at TTL expiry.
- Optionally, IT can issue a one-time, short-lived `restore-only` certificate during offboarding so departing members can pull their personal data before leaving.

### Org CA Key Rotation
- `org_ca_cert.pem` accepts a standard PEM bundle containing multiple root CAs. IT can deploy `old_root + new_root`, switch the issuing CA to `new_root`, wait one leaf-cert TTL (e.g., 30 days) for all active nodes to renew, and then drop `old_root` with zero downtime.

---

## 9. Optional Future Enhancements

- **Federation Across Institutions:** Because `org_ca_cert.pem` is a standard X.509 trust bundle, multiple universities (e.g., a research consortium) can federate their backup swarms simply by trusting each other's Org Root CAs — gaining geographic disaster resilience across campuses while remaining closed to the public internet.
- **Departmental Convergent Deduplication:** Inside a trusted department, users can additionally pair Org Membership Certificates with BDR's existing `crypto.shared_key` (`client.yaml`) for cross-machine deduplication within their department while still trading zero-knowledge erasure-coded shards across the wider university swarm.
- **Emergency Immediate Revocation:** For high-security environments where waiting out a 7-day TTL is too long, bootstrap nodes can optionally fetch a lightweight signed revocation list (CRL) of revoked `PeerID`/serial hashes every few minutes and broadcast rejections during `/bdr/org-auth/1.0.0`.
