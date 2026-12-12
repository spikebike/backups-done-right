package tests

import (
	"archive/tar"
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"p2p-backup/internal/client"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/db"
	"p2p-backup/internal/rpc"
	"p2p-backup/internal/server"
)

func runBackupCycle(t *testing.T, clientDB *sql.DB, dbJobChan chan db.DBJob, rpcClient client.RPCClient, backupDirs []string, key []byte) int64 {
	resChan := make(chan db.DBResult)
	dbJobChan <- db.DBJob{
		Query:      "INSERT INTO backups (start_time, status) VALUES (CURRENT_TIMESTAMP, 'running')",
		ResultChan: resChan,
	}
	backupID := (<-resChan).ID

	jobChan := make(chan client.FileJob, 1000)
	uploadChan := make(chan client.UploadJob, 100)

	crawler := client.NewCrawler(clientDB, dbJobChan, backupDirs, jobChan, 4, false)
	archiveChan := make(chan client.FileArchive, 1000)
	cryptoPool := client.NewCryptoPool(key, 4, uploadChan, archiveChan, false, true, nil, 10, 1)
	uploader := client.NewUploader((chan<- db.DBJob)(dbJobChan), uploadChan, rpcClient, 2, 10, false, false, backupID, nil)
	stateManager := client.NewStateManager(clientDB, dbJobChan, archiveChan, false)

	go stateManager.Start()
	uploader.Start()
	cryptoPool.Start(jobChan)
	crawler.Start(backupID)

	cryptoPool.Wait()
	close(uploadChan)
	close(archiveChan)
	uploader.Wait()
	stateManager.Wait()

	dbJobChan <- db.DBJob{
		Query:      "UPDATE backups SET end_time = CURRENT_TIMESTAMP, status = 'complete' WHERE id = ?",
		Args:       []interface{}{backupID},
		ResultChan: resChan,
	}
	<-resChan

	return backupID
}

func TestEndToEndBackup(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()

	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 10,
		ParityShards:               4,
		ShardSize:                  10 * 1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer clientDB.Close()
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	key := []byte("01234567890123456789012345678901")
	os.WriteFile(filepath.Join(sourceDir, "file1.txt"), []byte("Hello, World!"), 0644)

	rpcClient := client.NewMockRPCClient(engine)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	var blobCount int
	serverDB.QueryRow("SELECT COUNT(*) FROM blobs").Scan(&blobCount)
	if blobCount == 0 {
		t.Errorf("Expected blobs in server DB")
	}

	restoredDir := filepath.Join(baseDir, "restored")
	restorer := client.NewRestorer(clientDB, rpcClient, key, restoredDir, false)
	err := restorer.RestoreFile(context.Background(), filepath.Join(sourceDir, "file1.txt"), 0, sourceDir)
	if err != nil {
		t.Fatalf("Restore failed: %v", err)
	}

	data, _ := os.ReadFile(filepath.Join(restoredDir, "file1.txt"))
	if string(data) != "Hello, World!" {
		t.Errorf("Data mismatch: %s", string(data))
	}
}

func TestDeduplication(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 10,
		ParityShards:               4,
		ShardSize:                  10 * 1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer clientDB.Close()
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	key := []byte("01234567890123456789012345678901")
	content := []byte("DUPLICATE")
	os.WriteFile(filepath.Join(sourceDir, "f1.txt"), content, 0644)
	os.WriteFile(filepath.Join(sourceDir, "f2.txt"), content, 0644)

	rpcClient := client.NewMockRPCClient(engine)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	var blobCount int
	serverDB.QueryRow("SELECT COUNT(*) FROM blobs").Scan(&blobCount)
	if blobCount != 1 {
		t.Errorf("Expected 1 blob (dedup), got %d", blobCount)
	}
}

func TestLargeFile(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 2,
		ParityShards:               1,
		ShardSize:                  100 * 1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer clientDB.Close()
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	key := []byte("01234567890123456789012345678901")
	fileSize := 10 * 1024 * 1024
	largeContent := make([]byte, fileSize)
	for i := range largeContent {
		largeContent[i] = byte((i ^ (i >> 8) ^ (i >> 16)) % 256)
	}
	os.WriteFile(filepath.Join(sourceDir, "large.bin"), largeContent, 0644)

	rpcClient := client.NewMockRPCClient(engine)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	var blobCount int
	serverDB.QueryRow("SELECT COUNT(*) FROM blobs").Scan(&blobCount)
	if blobCount != 3 {
		t.Errorf("Expected 3 blobs, got %d", blobCount)
	}
}

func TestIncrementalBackup(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 10,
		ParityShards:               4,
		ShardSize:                  100 * 1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer clientDB.Close()
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	key := []byte("01234567890123456789012345678901")
	f1 := filepath.Join(sourceDir, "f1.txt")
	os.WriteFile(f1, []byte("V1"), 0644)

	rpcClient := client.NewMockRPCClient(engine)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	time.Sleep(1100 * time.Millisecond)
	os.WriteFile(f1, []byte("V2"), 0644)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	var vCount int
	clientDB.QueryRow("SELECT COUNT(*) FROM file_versions").Scan(&vCount)
	if vCount != 2 {
		t.Errorf("Expected 2 versions, got %d", vCount)
	}
}

func TestFileDeletion(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 10,
		ParityShards:               4,
		ShardSize:                  100 * 1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer clientDB.Close()
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	key := []byte("01234567890123456789012345678901")
	f1 := filepath.Join(sourceDir, "f1.txt")
	os.WriteFile(f1, []byte("Content"), 0644)

	rpcClient := client.NewMockRPCClient(engine)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	os.Remove(f1)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	var deleted int
	clientDB.QueryRow("SELECT deleted FROM files WHERE filename = 'f1.txt'").Scan(&deleted)
	if deleted != 1 {
		t.Errorf("Expected deleted=1, got %d", deleted)
	}
}

func TestServerGC(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 10,
		ParityShards:               4,
		ShardSize:                  5,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		ChallengesPerPiece:         8,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()
	engine.KeepDeletedMinutes = 0
	engine.KeepMetadataMinutes = 0

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer clientDB.Close()
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	h := hex.EncodeToString(crypto.Hash([]byte("some data")))
	ingestErr := engine.IngestItems(context.Background(), "system-self-backup", []rpc.ItemData{
		{Meta: rpc.Metadata{Hash: h, Size: int64(len("some data")), IsSpecial: true, Type: 0}, Data: []byte("some data")},
	}, false)
	if ingestErr != nil {
		t.Fatalf("IngestItems failed: %v", ingestErr)
	}
	var blobHash string
	serverDB.QueryRow("SELECT hash FROM blobs LIMIT 1").Scan(&blobHash)
	engine.DeleteItems(context.Background(), "system-self-backup", []string{blobHash})
	serverDB.Exec("UPDATE blobs SET deleted_at = datetime('now', '-1 hour'), ref_count = 0 WHERE hash = ?", blobHash)
	serverDB.Exec("UPDATE shards SET status = 'sealed'")

	// Wait for any background encoding to finish before we start deleting things
	engine.Wait()

	engine.TriggerGC(context.Background())

	var exists int
	serverDB.QueryRow("SELECT COUNT(*) FROM shards").Scan(&exists)
	if exists != 0 {
		t.Errorf("Expected 0 shards after GC, got %d", exists)
	}
}

type MockPiece struct {
	Data []byte
	Meta rpc.Metadata
}

type MockPeerHandler struct {
	Pieces map[string]MockPiece
}

func (h *MockPeerHandler) OfferItems(ctx context.Context, call rpc.PeerNode_offerItems) error {
	args := call.Args()
	shards, _ := args.Items()
	res, _ := call.AllocResults()
	needed, _ := res.NewNeededIndices(int32(shards.Len()))
	for i := 0; i < shards.Len(); i++ {
		needed.Set(i, uint32(i))
	}
	return nil
}

func (h *MockPeerHandler) PrepareUpload(ctx context.Context, call rpc.PeerNode_prepareUpload) error {
	args := call.Args()
	shards, _ := args.Items()
	for i := 0; i < shards.Len(); i++ {
		s := shards.At(i)
		hashBytes, _ := s.Checksum()
		hash := hex.EncodeToString(hashBytes)
		parentHashBytes, _ := s.ParentShardHash()
		h.Pieces[hash] = MockPiece{
			Data: nil, // Data arrives via raw stream (skipped in test mode)
			Meta: rpc.Metadata{
				Hash:            hash,
				Size:            int64(s.Size()),
				IsSpecial:       s.IsSpecial(),
				PieceIndex:      int(s.PieceIndex()),
				ParentShardHash: hex.EncodeToString(parentHashBytes),
				SequenceNumber:  s.SequenceNumber(),
				TotalPieces:     int(s.TotalPieces()),
				Type:            1, // PeerShard
			},
		}
	}
	res, _ := call.AllocResults()
	res.SetSuccess(true)
	return nil
}

func (h *MockPeerHandler) ChallengePiece(ctx context.Context, call rpc.PeerNode_challengePiece) error {
	args := call.Args()
	hashBytes, _ := args.Checksum()
	hashHex := hex.EncodeToString(hashBytes)
	offset := args.Offset()
	p, ok := h.Pieces[hashHex]
	if !ok {
		return fmt.Errorf("not found")
	}
	res, _ := call.AllocResults()
	return res.SetData(p.Data[offset : offset+32])
}

func (h *MockPeerHandler) ReleasePiece(ctx context.Context, call rpc.PeerNode_releasePiece) error {
	res, _ := call.AllocResults()
	res.SetSuccess(true)
	return nil
}

func (h *MockPeerHandler) ListSpecialItems(ctx context.Context, call rpc.PeerNode_listSpecialItems) error {
	var specials []rpc.Metadata
	for _, p := range h.Pieces {
		if p.Meta.IsSpecial {
			specials = append(specials, p.Meta)
		}
	}
	res, _ := call.AllocResults()
	shards, _ := res.NewItems(int32(len(specials)))
	for i, m := range specials {
		s := shards.At(i)
		hb, _ := hex.DecodeString(m.Hash)
		s.SetChecksum(hb)
		s.SetSize(uint64(m.Size))
		s.SetIsSpecial(true)
		s.SetPieceIndex(uint32(m.PieceIndex))
		s.SetTotalPieces(uint32(m.TotalPieces))
		s.SetSequenceNumber(m.SequenceNumber)
		phb, _ := hex.DecodeString(m.ParentShardHash)
		s.SetParentShardHash(phb)
	}
	return nil
}

func (h *MockPeerHandler) Announce(ctx context.Context, call rpc.PeerNode_announce) error {
	res, _ := call.AllocResults()
	res.SetSuccess(true)
	return nil
}

func (h *MockPeerHandler) DownloadItems(ctx context.Context, call rpc.PeerNode_downloadItems) error {
	return nil
}

func TestOutboundWorkerFlow(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 1,
		ParityShards:               1,
		ShardSize:                  10,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	mh1 := &MockPeerHandler{Pieces: make(map[string]MockPiece)}
	mh2 := &MockPeerHandler{Pieces: make(map[string]MockPiece)}
	serverDB.Exec("INSERT INTO peers (public_key, ip_address, status, max_storage_size) VALUES ('p1', '127.0.0.1', 'trusted', 1000)")
	serverDB.Exec("INSERT INTO peers (public_key, ip_address, status, max_storage_size) VALUES ('p2', '127.0.0.2', 'trusted', 1000)")
	var id1, id2 int64
	serverDB.QueryRow("SELECT id FROM peers WHERE public_key='p1'").Scan(&id1)
	serverDB.QueryRow("SELECT id FROM peers WHERE public_key='p2'").Scan(&id2)
	engine.RegisterActivePeer(id1, rpc.PeerNode_ServerToClient(mh1))
	engine.RegisterActivePeer(id2, rpc.PeerNode_ServerToClient(mh2))

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer clientDB.Close()
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	key := []byte("01234567890123456789012345678901")
	os.WriteFile(filepath.Join(sourceDir, "f1.txt"), []byte("Chunk 1 data longer than 10 bytes"), 0644)
	rpcClient := client.NewMockRPCClient(engine)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	// Wait for background encoding to finish
	engine.Wait()

	engine.TriggerOutbound(context.Background())

	// Verify pieces were distributed by checking the outbound_pieces table
	// (PrepareUpload + PushPiece are skipped in test mode, but the DB is updated)
	var uploadedCount int
	serverDB.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE status = 'uploaded'").Scan(&uploadedCount)
	if uploadedCount < 2 {
		t.Errorf("Expected at least 2 uploaded pieces, got %d", uploadedCount)
	}
}

func TestChallengeWorkerFlow(t *testing.T) {
	baseDir := t.TempDir()
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")
	os.MkdirAll(serverBlobDir, 0755)
	os.MkdirAll(serverQueueDir, 0755)

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 1,
		ParityShards:               1,
		ShardSize:                  1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	mh := &MockPeerHandler{Pieces: make(map[string]MockPiece)}
	serverDB.Exec("INSERT INTO peers (public_key, ip_address, status, max_storage_size) VALUES ('p1', '127.0.0.1', 'trusted', 1000)")
	var pid int64
	serverDB.QueryRow("SELECT id FROM peers WHERE public_key='p1'").Scan(&pid)
	engine.RegisterActivePeer(pid, rpc.PeerNode_ServerToClient(mh))

	data := make([]byte, 1024)
	pieceHash := hex.EncodeToString(crypto.Hash(data))
	mh.Pieces[pieceHash] = MockPiece{Data: data, Meta: rpc.Metadata{IsSpecial: false, Type: 1}}
	serverDB.Exec("INSERT INTO shards (id, status, size) VALUES (1, 'sealed', 1024)")
	serverDB.Exec("INSERT INTO outbound_pieces (shard_id, piece_index, peer_id, status) VALUES (1, 0, ?, 'uploaded')", pid)
	serverDB.Exec("INSERT INTO piece_challenges (shard_id, piece_index, peer_id, piece_hash, offset, expected_data) VALUES (1, 0, ?, ?, 100, ?)", pid, pieceHash, data[100:132])

	engine.TriggerChallenge(context.Background())

	var status string
	serverDB.QueryRow("SELECT status FROM challenge_results WHERE peer_id=?", pid).Scan(&status)
	if status != "pass" {
		t.Errorf("Challenge failed: %s", status)
	}
}

func TestRepairWorkerFlow(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 2,
		ParityShards:               1,
		ShardSize:                  1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer clientDB.Close()
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	key := []byte("01234567890123456789012345678901")
	os.WriteFile(filepath.Join(sourceDir, "f1.txt"), []byte("Repair data"), 0644)
	rpcClient := client.NewMockRPCClient(engine)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	var sid int64
	serverDB.QueryRow("SELECT id FROM shards LIMIT 1").Scan(&sid)
	serverDB.Exec("UPDATE shards SET status='sealed', size=1024*1024, total_pieces=3 WHERE id=?", sid)
	engine.TriggerEncodeShard(sid)

	serverDB.Exec("UPDATE outbound_pieces SET status='lost' WHERE piece_index=2")
	engine.TriggerRepair(context.Background())

	entries, _ := os.ReadDir(serverQueueDir)
	found := false
	for _, e := range entries {
		if strings.Contains(e.Name(), "piece_2") {
			found = true
		}
	}
	if !found {
		t.Errorf("Piece 2 not enqueued for repair")
	}
}

func TestReedSolomonIntegration(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 2,
		ParityShards:               1,
		ShardSize:                  1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer clientDB.Close()
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	key := []byte("01234567890123456789012345678901")
	content := make([]byte, 512*1024)
	os.WriteFile(filepath.Join(sourceDir, "f1.txt"), content, 0644)
	rpcClient := client.NewMockRPCClient(engine)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	var sid int64
	serverDB.QueryRow("SELECT id FROM shards LIMIT 1").Scan(&sid)
	serverDB.Exec("UPDATE shards SET status='sealed', size=1024*1024, total_pieces=3 WHERE id=?", sid)
	engine.TriggerEncodeShard(sid)

	handlers := []*MockPeerHandler{{Pieces: make(map[string]MockPiece)}, {Pieces: make(map[string]MockPiece)}, {Pieces: make(map[string]MockPiece)}}
	for i := 0; i < 3; i++ {
		pPath := filepath.Join(serverQueueDir, fmt.Sprintf("shard_%d_piece_%d", sid, i))
		data, _ := os.ReadFile(pPath)
		h := hex.EncodeToString(crypto.Hash(data))
		handlers[i].Pieces[h] = MockPiece{Data: data, Meta: rpc.Metadata{IsSpecial: false, Type: 1}}
		serverDB.Exec("INSERT INTO peers (public_key, ip_address, status) VALUES (?, '127.0.0.1', 'trusted')", fmt.Sprintf("p%d", i))
		var pid int64
		serverDB.QueryRow("SELECT id FROM peers WHERE public_key=?", fmt.Sprintf("p%d", i)).Scan(&pid)
		engine.RegisterActivePeer(pid, rpc.PeerNode_ServerToClient(handlers[i]))
		serverDB.Exec("INSERT INTO outbound_pieces (shard_id, piece_index, peer_id, status) VALUES (?, ?, ?, 'uploaded')", sid, i, pid)
		serverDB.Exec("INSERT INTO piece_challenges (shard_id, piece_index, peer_id, piece_hash, offset, expected_data) VALUES (?, ?, ?, ?, 0, ?)", sid, i, pid, h, []byte{0})
	}

	// Verify erasure coding produced the expected number of pieces
	var pieceCount int
	serverDB.QueryRow("SELECT COUNT(*) FROM outbound_pieces WHERE shard_id = ?", sid).Scan(&pieceCount)
	if pieceCount != 3 {
		t.Errorf("Expected 3 outbound pieces, got %d", pieceCount)
	}

	// Verify all 3 piece files were created by the encoder
	for i := 0; i < 3; i++ {
		pPath := filepath.Join(serverQueueDir, fmt.Sprintf("shard_%d_piece_%d", sid, i))
		if _, err := os.Stat(pPath); err != nil {
			t.Errorf("Expected piece file %s to exist", pPath)
		}
	}

	// Note: EnsureShardLocal/PullPiece reconstruction requires a live libp2p Host
	// and is tested in full integration with real P2P networking, not in this unit test.
}

func TestDisasterRecovery(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 2,
		ParityShards:               1,
		ShardSize:                  100 * 1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)

	key := []byte("01234567890123456789012345678901")
	os.WriteFile(filepath.Join(sourceDir, "important.txt"), []byte("Important"), 0644)
	rpcClient := client.NewMockRPCClient(engine)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClient, []string{sourceDir}, key)

	close(dbJobChan)
	clientDB.Close()

	// Create tar.zst bundle
	var buf bytes.Buffer
	enc, _ := zstd.NewWriter(&buf)
	tw := tar.NewWriter(enc)
	dbData, _ := os.ReadFile(filepath.Join(baseDir, "client.db"))
	hdr := &tar.Header{Name: "client.db", Size: int64(len(dbData)), Mode: 0644}
	tw.WriteHeader(hdr)
	tw.Write(dbData)
	tw.Close()
	enc.Close()

	cipher, _ := crypto.Encrypt(key, buf.Bytes())
	mac := crypto.SignRecoveryShard(key, cipher)
	signedCipher := make([]byte, crypto.RecoveryMACSize+len(cipher))
	copy(signedCipher[:crypto.RecoveryMACSize], mac)
	copy(signedCipher[crypto.RecoveryMACSize:], cipher)

	h := hex.EncodeToString(crypto.Hash(signedCipher))
	hashBytes, _ := hex.DecodeString(h)
	item := rpc.StreamItem{
		Header: rpc.StreamItemHeader{
			OpCode: rpc.OpCodePush,
			Flags:  rpc.FlagTypeClientBlob,
			Size:   uint64(len(signedCipher)),
		},
		Data: bytes.NewReader(signedCipher),
	}
	copy(item.Header.Hash[:], hashBytes)

	_, err := rpcClient.OfferItems(context.Background(), []rpc.Metadata{
		{Hash: h, Size: int64(len(signedCipher)), IsSpecial: true, Type: 0},
	})
	if err != nil {
		t.Fatalf("Failed to prepare client bundle metadata: %v", err)
	}

	err = rpcClient.UploadItemsStreamed(context.Background(), []rpc.StreamItem{item})
	if err != nil {
		t.Fatalf("Failed to upload client bundle metadata: %v", err)
	}

	os.Remove(filepath.Join(baseDir, "client.db"))
	specials, _ := rpcClient.ListSpecialItems(context.Background())
	if len(specials) == 0 {
		t.Fatalf("No special blobs listed")
	}
	blobs, missing, err := rpcClient.DownloadItems(context.Background(), []string{specials[0].Hash})
	if err != nil {
		t.Fatalf("DownloadItems failed: %v", err)
	}
	if len(missing) > 0 {
		t.Fatalf("Missing blob: %s", missing[0])
	}
	if len(blobs) == 0 {
		t.Fatalf("No blobs returned")
	}

	actualData := blobs[0].Data
	if len(actualData) < crypto.RecoveryMACSize {
		t.Fatalf("Downloaded payload too short for MAC")
	}
	rcvMAC := actualData[:crypto.RecoveryMACSize]
	rcvCipher := actualData[crypto.RecoveryMACSize:]
	if !crypto.VerifyRecoveryShard(key, rcvMAC, rcvCipher) {
		t.Fatalf("Test payload MAC verification failed")
	}

	dec, err := crypto.Decrypt(key, rcvCipher)
	if err != nil {
		t.Fatalf("Decrypt failed: %v", err)
	}

	decoder, _ := zstd.NewReader(bytes.NewReader(dec))
	tr := tar.NewReader(decoder)
	tr.Next() // Should be client.db
	outF, _ := os.Create(filepath.Join(baseDir, "client.db"))
	io.Copy(outF, tr)
	outF.Close()

	recDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	defer recDB.Close()
	restorer := client.NewRestorer(recDB, rpcClient, key, filepath.Join(baseDir, "restored"), false)
	restorer.RestoreFile(context.Background(), filepath.Join(sourceDir, "important.txt"), 0, sourceDir)
}

func TestServerDisasterRecovery(t *testing.T) {
	baseDir := t.TempDir()
	sourceDir := filepath.Join(baseDir, "source")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")

	for _, dir := range []string{sourceDir, serverBlobDir, serverQueueDir} {
		os.MkdirAll(dir, 0755)
	}

	serverDB, _ := server.InitDB(serverDBPath)
	masterKey := []byte("01234567890123456789012345678901")
	engineA := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 2,
		ParityShards:               1,
		ShardSize:                  20 * 1024 * 1024,
		KeepLocalCopy:              true,
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		MasterKey:                  masterKey,
		MaxConcurrentStreams:       4,
	})
	defer engineA.Wait()
	defer serverDB.Close()

	clientDB, _ := db.InitClientDB(filepath.Join(baseDir, "client.db"))
	dbJobChan := make(chan db.DBJob, 100)
	go db.StartDBWriter(clientDB, dbJobChan)
	defer close(dbJobChan)

	clientKey := []byte("client-key-32-bytes-long-padded0")
	os.WriteFile(filepath.Join(sourceDir, "f1.txt"), []byte("Some original user data"), 0644)
	rpcClientA := client.NewMockRPCClient(engineA)
	_ = runBackupCycle(t, clientDB, dbJobChan, rpcClientA, []string{sourceDir}, clientKey)

	mockPeers := []*MockPeerHandler{
		{Pieces: make(map[string]MockPiece)},
		{Pieces: make(map[string]MockPiece)},
		{Pieces: make(map[string]MockPiece)},
	}
	for i := 0; i < 3; i++ {
		serverDB.Exec("INSERT INTO peers (public_key, ip_address, status, max_storage_size) VALUES (?, '127.0.0.1', 'trusted', 1000000000)", fmt.Sprintf("peer-%d", i))
		var pid int64
		serverDB.QueryRow("SELECT id FROM peers WHERE public_key = ?", fmt.Sprintf("peer-%d", i)).Scan(&pid)
		engineA.RegisterActivePeer(pid, rpc.PeerNode_ServerToClient(mockPeers[i]))
	}

	// Ensure shard 1 is encoded and pushed
	var shard1ID int64
	serverDB.QueryRow("SELECT id FROM shards LIMIT 1").Scan(&shard1ID)
	engineA.TriggerEncodeShard(shard1ID)
	engineA.TriggerOutbound(context.Background())

	engineA.RunSelfBackup(context.Background())
	engineA.TriggerSyncMirrored(context.Background())
	engineA.TriggerOutbound(context.Background())

	// Wait for all encoding tasks to finish BEFORE wiping
	engineA.Wait()

	// Verify self-backup produced special mirrored shards and they were distributed
	var specialCount int
	serverDB.QueryRow("SELECT COUNT(*) FROM shards WHERE mirrored = 1").Scan(&specialCount)
	if specialCount == 0 {
		t.Fatal("Self-backup did not create any mirrored shards")
	}

	// Verify mock peers received special piece metadata via PrepareUpload
	totalSpecial := 0
	for _, mp := range mockPeers {
		for _, p := range mp.Pieces {
			if p.Meta.IsSpecial {
				totalSpecial++
			}
		}
	}
	if totalSpecial == 0 {
		t.Fatal("No special pieces distributed to mock peers")
	}
	t.Logf("Self-backup created %d mirrored shards, distributed %d special pieces to peers", specialCount, totalSpecial)

	// Note: Full AttemptRescue/PullPieceDirect round-trip requires a live libp2p Host
	// and is tested in full P2P integration, not in this unit test.
}

func TestContactInfoPropagation(t *testing.T) {
	baseDir := t.TempDir()
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")
	os.MkdirAll(serverBlobDir, 0755)
	os.MkdirAll(serverQueueDir, 0755)

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()

	myContact := "operator@server-a.com"
	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 1,
		ParityShards:               1,
		ShardSize:                  1024,
		KeepLocalCopy:              true,
		ListenAddress:              "127.0.0.1:8080",
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		ContactInfo:                myContact,
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	// 1. Verify Engine has contact info
	if engine.ContactInfo != myContact {
		t.Errorf("Engine did not store contact info: %s", engine.ContactInfo)
	}

	// 2. Simulate a peer announcing itself with contact info
	peerContact := "@twitter_handle"
	peerPubKey := "peer-pub-key-hex-string-32-chars-long"
	peerAddr := "1.2.3.4:8081"

	peerID, err := engine.AnnouncePeer(context.Background(), peerPubKey, peerAddr, peerContact, "incoming")
	if err != nil {
		t.Fatalf("AnnouncePeer failed: %v", err)
	}

	// 3. Verify it's in the DB
	var dbContact string
	err = serverDB.QueryRow("SELECT contact_info FROM peers WHERE id = ?", peerID).Scan(&dbContact)
	if err != nil {
		t.Fatalf("Failed to query peer contact info: %v", err)
	}
	if dbContact != peerContact {
		t.Errorf("DB did not store peer contact info correctly. Got %s, want %s", dbContact, peerContact)
	}

	// 4. Verify ListPeers returns it
	peers, err := engine.ListPeers(context.Background())
	if err != nil {
		t.Fatalf("ListPeers failed: %v", err)
	}
	found := false
	for _, p := range peers {
		if p.ID == peerID {
			if p.ContactInfo != peerContact {
				t.Errorf("ListPeers returned wrong contact info: %s", p.ContactInfo)
			}
			found = true
		}
	}
	if !found {
		t.Error("Peer not found in ListPeers")
	}
	t.Log("Success! Contact info propagated correctly through the engine and DB.")
}

func TestMultiPeerDeduplicationAndChallenge(t *testing.T) {
	baseDir := t.TempDir()
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")
	os.MkdirAll(serverBlobDir, 0755)
	os.MkdirAll(serverQueueDir, 0755)

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()

	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 1,
		ParityShards:               1,
		ShardSize:                  1024 * 1024,
		KeepLocalCopy:              true,
		ListenAddress:              "127.0.0.1:8080",
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		ContactInfo:                "test@operator.com",
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	peerA_PK := "peer-a-pk-32-chars-long-01234567"
	peerB_PK := "peer-b-pk-32-chars-long-76543210"

	// 1. Register Peers
	engine.AnnouncePeer(context.Background(), peerA_PK, "1.1.1.1:8081", "", "incoming")
	engine.AnnouncePeer(context.Background(), peerB_PK, "2.2.2.2:8082", "", "incoming")

	// 2. Peer A offers and uploads Shard X
	shardX_Data := []byte("This is the unique data for shard X - 32 bytes.")
	shardX_Hash := hex.EncodeToString(crypto.Hash(shardX_Data))
	metaA := []rpc.Metadata{{
		Hash:      shardX_Hash,
		Size:      int64(len(shardX_Data)),
		IsSpecial: true,
	}}

	planA, _ := engine.OfferItems(context.Background(), peerA_PK, metaA)
	if len(planA.NeededIndices) != 1 {
		t.Fatal("A: Shard should be needed")
	}

	err := engine.UploadPeerItems(context.Background(), peerA_PK, []rpc.ItemData{{
		Meta: metaA[0],
		Data: shardX_Data,
	}})
	if err != nil {
		t.Fatalf("A: Upload failed: %v", err)
	}

	// 3. Peer B offers the SAME Shard X
	metaB := []rpc.Metadata{{
		Hash:      shardX_Hash,
		Size:      int64(len(shardX_Data)),
		IsSpecial: true,
	}}
	planB, _ := engine.OfferItems(context.Background(), peerB_PK, metaB)
	if len(planB.NeededIndices) != 0 {
		t.Fatal("B: Shard should NOT be needed (deduplication should work)")
	}

	// 4. Verify DB has two ownership records
	var count int
	serverDB.QueryRow("SELECT COUNT(*) FROM hosted_shards WHERE hash = ?", shardX_Hash).Scan(&count)
	if count != 2 {
		t.Errorf("Expected 2 hosted_shards records, got %d", count)
	}

	// 5. Challenge both peers
	resA, err := engine.ChallengePiece(context.Background(), peerA_PK, crypto.Hash(shardX_Data), 0)
	if err != nil {
		t.Errorf("A: Challenge failed: %v", err)
	}
	if !bytes.Equal(resA, shardX_Data[:32]) {
		t.Errorf("A: Challenge data mismatch")
	}

	resB, err := engine.ChallengePiece(context.Background(), peerB_PK, crypto.Hash(shardX_Data), 0)
	if err != nil {
		t.Errorf("B: Challenge failed (THIS WAS THE BUG): %v", err)
	}
	if !bytes.Equal(resB, shardX_Data[:32]) {
		t.Errorf("B: Challenge data mismatch")
	}

	// 6. Release A and ensure file stays
	shardPath := filepath.Join(serverBlobDir, "peer_"+shardX_Hash)
	_ = engine.ReleasePiece(context.Background(), crypto.Hash(shardX_Data), peerA_PK)
	if _, err := os.Stat(shardPath); os.IsNotExist(err) {
		t.Error("File deleted while Peer B still owns it!")
	}

	// 7. Release B and ensure file is gone
	_ = engine.ReleasePiece(context.Background(), crypto.Hash(shardX_Data), peerB_PK)
	if _, err := os.Stat(shardPath); !os.IsNotExist(err) {
		t.Error("File NOT deleted after last owner released it!")
	}
}

func TestDuplicateHashReferenceCounting(t *testing.T) {
	baseDir := t.TempDir()
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")
	os.MkdirAll(serverBlobDir, 0755)
	os.MkdirAll(serverQueueDir, 0755)

	serverDB, _ := server.InitDB(serverDBPath)
	defer serverDB.Close()

	engine := server.NewEngine(server.EngineConfig{
		DB:                         serverDB,
		SQLitePath:                 serverDBPath,
		BlobStoreDir:               serverBlobDir,
		QueueDir:                   serverQueueDir,
		DataShards:                 1,
		ParityShards:               1,
		ShardSize:                  1024 * 1024,
		KeepLocalCopy:              true,
		ListenAddress:              "127.0.0.1:8080",
		UntrustedPeerUploadLimitMB: 1024,
		Verbose:                    true,
		ChallengesPerPiece:         8,
		KeepDeletedMinutes:         43200,
		KeepMetadataMinutes:        43200,
		WasteThreshold:             0.5,
		GCIntervalMinutes:          720,
		SelfBackupIntervalMinutes:  1440,
		PeerEvictionHours:          24,
		BasePieceBuffer:            4,
		ContactInfo:                "test@operator.com",
		MaxConcurrentStreams:       4,
	})
	defer engine.Wait()

	peerPK := "peer-ref-count-0123456789abcdef01"
	engine.AnnouncePeer(context.Background(), peerPK, "1.1.1.1:8081", "", "manual")

	shardData := []byte("Reference counted shard data - unique string.")
	shardHash := hex.EncodeToString(crypto.Hash(shardData))
	meta := rpc.Metadata{
		Hash:      shardHash,
		Size:      int64(len(shardData)),
		IsSpecial: true,
	}

	// 1. First upload
	_, _ = engine.OfferItems(context.Background(), peerPK, []rpc.Metadata{meta})
	_ = engine.UploadPeerItems(context.Background(), peerPK, []rpc.ItemData{{Meta: meta, Data: shardData}})

	// 2. Second upload (deduplicated)
	plan2, _ := engine.OfferItems(context.Background(), peerPK, []rpc.Metadata{meta})
	if len(plan2.NeededIndices) != 0 {
		t.Fatal("Second offer should be deduplicated")
	}

	// 3. Verify ref_count is 2
	var refCount int
	serverDB.QueryRow("SELECT ref_count FROM hosted_shards WHERE hash = ?", shardHash).Scan(&refCount)
	if refCount != 2 {
		t.Errorf("Expected ref_count 2, got %d", refCount)
	}

	// 4. Release once
	_ = engine.ReleasePiece(context.Background(), crypto.Hash(shardData), peerPK)

	// 5. Verify still tracked and file exists
	serverDB.QueryRow("SELECT ref_count FROM hosted_shards WHERE hash = ?", shardHash).Scan(&refCount)
	if refCount != 1 {
		t.Errorf("Expected ref_count 1 after first release, got %d", refCount)
	}
	shardPath := filepath.Join(serverBlobDir, "peer_"+shardHash)
	if _, err := os.Stat(shardPath); os.IsNotExist(err) {
		t.Fatal("File deleted after only one of two references released!")
	}

	// 6. Challenge should still work
	res, err := engine.ChallengePiece(context.Background(), peerPK, crypto.Hash(shardData), 0)
	if err != nil || !bytes.Equal(res, shardData[:32]) {
		t.Errorf("Challenge failed after first release: %v", err)
	}

	// 7. Release again
	_ = engine.ReleasePiece(context.Background(), crypto.Hash(shardData), peerPK)

	// 8. Verify gone
	var count int
	serverDB.QueryRow("SELECT COUNT(*) FROM hosted_shards WHERE hash = ?", shardHash).Scan(&count)
	if count != 0 {
		t.Error("hosted_shards record still exists after final release")
	}
	if _, err := os.Stat(shardPath); !os.IsNotExist(err) {
		t.Error("File NOT deleted after last reference released!")
	}
}

func TestSharedKeyDeduplicationAndIsolation(t *testing.T) {
	baseDir := t.TempDir()
	srcA := filepath.Join(baseDir, "srcA")
	srcB := filepath.Join(baseDir, "srcB")
	serverBlobDir := filepath.Join(baseDir, "server_blobs")
	serverQueueDir := filepath.Join(baseDir, "server_queue")
	serverDBPath := filepath.Join(baseDir, "server.db")
	for _, d := range []string{srcA, srcB, serverBlobDir, serverQueueDir} {
		if err := os.MkdirAll(d, 0755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	payload := []byte("Departmental shared dataset identical across machines A and B")
	if err := os.WriteFile(filepath.Join(srcA, "shared.bin"), payload, 0644); err != nil {
		t.Fatalf("write srcA: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcB, "shared.bin"), payload, 0644); err != nil {
		t.Fatalf("write srcB: %v", err)
	}

	serverDB, err := server.InitDB(serverDBPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer serverDB.Close()

	engine := server.NewEngine(server.EngineConfig{
		DB:                   serverDB,
		SQLitePath:           serverDBPath,
		BlobStoreDir:         serverBlobDir,
		QueueDir:             serverQueueDir,
		DataShards:           2,
		ParityShards:         1,
		ShardSize:            10 * 1024 * 1024,
		KeepLocalCopy:        true,
		ChallengesPerPiece:   2,
		KeepDeletedMinutes:   60,
		KeepMetadataMinutes:  60,
		WasteThreshold:       0.5,
		GCIntervalMinutes:    60,
		BasePieceBuffer:      4,
		MaxConcurrentStreams: 4,
	})
	defer engine.Wait()
	rpcClient := client.NewMockRPCClient(engine)

	// 1. Per-client private keys (distinct keys) -> NO cross-client dedup (2 distinct blobs)
	keyA := []byte("client-a-private-32-byte-key-001")
	keyB := []byte("client-b-private-32-byte-key-002")

	dbA, _ := db.InitClientDB(filepath.Join(baseDir, "clientA.db"))
	defer dbA.Close()
	chanA := make(chan db.DBJob, 100)
	go db.StartDBWriter(dbA, chanA)
	_ = runBackupCycle(t, dbA, chanA, rpcClient, []string{srcA}, keyA)

	dbB, _ := db.InitClientDB(filepath.Join(baseDir, "clientB.db"))
	defer dbB.Close()
	chanB := make(chan db.DBJob, 100)
	go db.StartDBWriter(dbB, chanB)
	_ = runBackupCycle(t, dbB, chanB, rpcClient, []string{srcB}, keyB)

	var blobCount int
	if err := serverDB.QueryRow("SELECT COUNT(*) FROM blobs").Scan(&blobCount); err != nil {
		t.Fatalf("count blobs: %v", err)
	}
	if blobCount != 2 {
		t.Fatalf("expected 2 isolated blobs for distinct client keys, got %d", blobCount)
	}

	// 2. Shared group key -> cross-client dedup (adds only 1 new shared blob for BOTH machines)
	sharedHex, err := crypto.GenerateSharedKeyHex()
	if err != nil {
		t.Fatalf("GenerateSharedKeyHex: %v", err)
	}
	sharedKey, err := crypto.DeriveSharedKey(sharedHex)
	if err != nil {
		t.Fatalf("DeriveSharedKey: %v", err)
	}

	dbGroupA, _ := db.InitClientDB(filepath.Join(baseDir, "groupA.db"))
	defer dbGroupA.Close()
	chanGA := make(chan db.DBJob, 100)
	go db.StartDBWriter(dbGroupA, chanGA)
	_ = runBackupCycle(t, dbGroupA, chanGA, rpcClient, []string{srcA}, sharedKey)

	dbGroupB, _ := db.InitClientDB(filepath.Join(baseDir, "groupB.db"))
	defer dbGroupB.Close()
	chanGB := make(chan db.DBJob, 100)
	go db.StartDBWriter(dbGroupB, chanGB)
	_ = runBackupCycle(t, dbGroupB, chanGB, rpcClient, []string{srcB}, sharedKey)

	if err := serverDB.QueryRow("SELECT COUNT(*) FROM blobs").Scan(&blobCount); err != nil {
		t.Fatalf("count blobs after shared backup: %v", err)
	}
	if blobCount != 3 {
		t.Fatalf("expected 3 total blobs (2 isolated + 1 deduplicated shared blob), got %d", blobCount)
	}

	// Verify both group clients can restore cleanly using sharedKey
	restoreDir := filepath.Join(baseDir, "restored_groupB")
	restorer := client.NewRestorer(dbGroupB, rpcClient, sharedKey, restoreDir, false)
	if err := restorer.Restore(context.Background(), srcB, 0); err != nil {
		t.Fatalf("Restore for group client B failed: %v", err)
	}
	restoredBytes, err := os.ReadFile(filepath.Join(restoreDir, "shared.bin"))
	if err != nil {
		t.Fatalf("read restored shared.bin: %v", err)
	}
	if !bytes.Equal(restoredBytes, payload) {
		t.Fatalf("restored content mismatch: got %q, want %q", restoredBytes, payload)
	}

	close(chanA)
	close(chanB)
	close(chanGA)
	close(chanGB)
}
