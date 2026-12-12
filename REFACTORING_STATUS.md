# Refactoring Status — P2P Backup Codebase

**Last updated**: 2026-04-10T23:49 MDT

## Completed Phases

### Phase 1: Dead Code Removal ✅
- Deleted `ListAllBlobs` (duplicate of `ListAllItems`) from engine.go
- Deleted `hexToBytes` (never called) from engine.go
- Removed orphaned comments (`ListPeerSpecialItems`, `DownloadPiece`)
- Fixed misleading log messages in `GetItems` ("GetHostedItems" → "GetItems"), removed duplicate log line
- Removed `peer_blobs` table from server schema (`internal/server/db.go`) — never used
- Removed `orphaned_blobs` table from client schema (`internal/db/client_db.go`) — never used
- Removed `test_dial.go` (standalone debugging tool at repo root)

### Phase 2: Extract `queries.go` (DAL Helpers) ✅
Created `internal/server/queries.go` with 7 centralized helpers replacing 21 inline SQL queries:

| Helper | What it replaces |
|---|---|
| `IsShardMirrored(ctx, shardID)` | 4× `SELECT mirrored FROM shards WHERE id = ?` |
| `GetTotalStorageUsed(ctx)` | 2× paired `SELECT COALESCE(SUM(size), 0) FROM shards/hosted_shards` |
| `CheckGlobalStorageLimit(ctx, bytes)` | 2× global storage limit check pattern |
| `CountUploadedPiecesForPeer(ctx, peerID)` | 2× `SELECT COUNT(*) FROM outbound_pieces WHERE peer_id = ? AND status = 'uploaded'` |
| `RecordChallengeResult(ctx, ...)` | 4× `INSERT INTO challenge_results ...` |
| `InsertPieceChallenge(ctx, ...)` | 2× `INSERT INTO piece_challenges ...` |
| `GetPieceHash(ctx, ...)` | 3× `SELECT piece_hash FROM piece_challenges WHERE ... LIMIT 1` |

Also extracted `MaybeStartAdoption(ctx, peerID)` — consolidates 3 duplicate adoption trigger blocks into one race-safe function using atomic `UPDATE ... WHERE adoption_status = 'none'` + `RowsAffected()`.

### Bug Fixes (found during refactoring)
1. **Duplicate adoption test pieces**: Race condition where `AddPeer` and the reciprocal `Announce` handler both fired `StartAdoptionTest` concurrently. Fixed via atomic CAS in `MaybeStartAdoption`.
2. **Recovery shard ordering**: Self-backup/recovery shard was sent after adoption test pieces because it waited for the 60s outbound worker tick. Fixed by calling `syncMirroredShards()` before `StartAdoptionTest` in `MaybeStartAdoption`.

### Phase 3: File Reorganization (split engine.go) ✅
Split `engine.go` from 2,189 lines into 5 focused files:

| File | Lines | Contents |
|---|---|---|
| `engine.go` | 1,397 | Engine struct, NewEngine, Wait, Hash, HasItem, OfferItems, UploadItems, IngestItems, IngestItemsStreamed, GetHostedItems, GetItems, DeleteItems, ListAllItems, ListSpecialItems, PadReader, encodeShard, PreparePeerUpload, UploadPeerItems, GetStatus, ChallengePiece, ReleasePiece, isClient, checkPeerQuota, AuthorizeAndCheckQuota, ShardReservation |
| `peer_management.go` | 546 | SyncPeers, AddPeer, RegisterAndHandshakeDHT, MaybeStartAdoption, StartAdoptionTest, randomDataStream, AddOrUpdatePeer, UpdatePeer, GetPeerIDByPubKey, AnnouncePeer, PeerDBInfo, ListPeers, RegisterActivePeer, GetActivePeer, RemoveActivePeer, GetOrDialPeer |
| `client_management.go` | 98 | AuthorizeClient, UpdateClient, AddClient, ListClients, ClientDBInfo |
| `rescue.go` | 160 | AttemptRescue |
| `queries.go` | 67 | DAL helpers (see Phase 2) |

---

## Remaining Phases

### Phase 4: `NewEngine` → `EngineConfig` Struct
**Goal**: Replace the 34-parameter `NewEngine` constructor with a self-documenting config struct.

**Current constructor** (line 92 of engine.go):
```go
func NewEngine(db *sql.DB, configPath string, sqlitePath string, blobStoreDir, queueDir string, 
    dataShards, parityShards int, shardSize int64, keepLocalCopy bool, p2pHost host.Host, 
    listenAddress string, untrustedLimitMB int, verbose bool, extraVerbose bool, 
    challengesPerPiece int, keepDeletedMinutes int, keepMetadataMinutes int, 
    wasteThreshold float64, gcIntervalMinutes int, selfBackupIntervalMinutes int, 
    peerEvictionHours int, basePieceBuffer int, maxStorageGB int, maxUploadKBPS int, 
    maxDownloadKBPS int, masterKey []byte, adminPublicKey string, contactInfo string, 
    maxConcurrentStreams int, standaloneMode bool, adoptionEnabled bool, 
    adoptionPeriodMinutes int, adoptionChallengePieces int, bootstrapPeers []string) *Engine
```

**Proposed replacement**:
```go
type EngineConfig struct {
    DB                        *sql.DB
    ConfigPath                string
    SQLitePath                string
    BlobStoreDir              string
    QueueDir                  string
    DataShards                int
    ParityShards              int
    ShardSize                 int64
    KeepLocalCopy             bool
    P2PHost                   host.Host
    ListenAddress             string
    UntrustedPeerUploadLimitMB int
    Verbose                   bool
    ExtraVerbose              bool
    ChallengesPerPiece        int
    KeepDeletedMinutes        int
    KeepMetadataMinutes       int
    WasteThreshold            float64
    GCIntervalMinutes         int
    SelfBackupIntervalMinutes int
    PeerEvictionHours         int
    BasePieceBuffer           int
    MaxStorageGB              int
    MaxUploadKBPS             int
    MaxDownloadKBPS           int
    MasterKey                 []byte
    AdminPublicKey            string
    ContactInfo               string
    MaxConcurrentStreams       int
    StandaloneMode            bool
    AdoptionEnabled           bool
    AdoptionPeriodMinutes     int
    AdoptionChallengePieces   int
    BootstrapPeers            []string
}

func NewEngine(cfg EngineConfig) *Engine { ... }
```

**Files to update**:
- `internal/server/engine.go` — define struct, update constructor
- `cmd/server/main.go` — update call site
- `cmd/localtest/main.go` — update call site
- `tests/integration_test.go` — update all `NewEngine(...)` calls (multiple)

### Phase 5: Padding/Challenge Deduplication
**Goal**: Extract duplicated mirrored-shard padding logic in `challenge_worker.go`.

The pattern "if mirrored, pad data to targetPieceSize" appears twice in `replenishPool()`:
- Lines ~182-190 (computing hash with padding)
- Lines ~203-215 (reading data with padding)

**Proposed helper**:
```go
// padToTargetPieceSize pads data with zeros to reach targetSize if it's smaller.
func padToTargetPieceSize(data []byte, targetSize int64) []byte {
    if int64(len(data)) < targetSize {
        padded := make([]byte, targetSize)
        copy(padded, data)
        return padded
    }
    return data
}
```

Then both blocks simplify to:
```go
pieceData := data
if isMirrored {
    pieceData = padToTargetPieceSize(data, e.ShardSize / int64(e.DataShards))
}
```

---

## Verification
All phases verified with:
```bash
go build ./...   # Clean compilation
go vet ./...     # Static analysis clean
go test ./...    # All tests pass (integration: ~5s)
```
