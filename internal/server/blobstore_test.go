package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/reedsolomon"
	"p2p-backup/internal/config"
)

func TestNormalizeS3Endpoint(t *testing.T) {
	cases := []struct {
		raw      string
		inSSL    bool
		wantEP   string
		wantSSL  bool
	}{
		{"s3.us-west-004.backblazeb2.com", true, "s3.us-west-004.backblazeb2.com", true},
		{"https://s3.us-west-004.backblazeb2.com/", false, "s3.us-west-004.backblazeb2.com", true},
		{"http://127.0.0.1:9000/", true, "127.0.0.1:9000", false},
		{"  s3.amazonaws.com/  ", true, "s3.amazonaws.com", true},
	}
	for _, tc := range cases {
		ep, ssl := normalizeS3Endpoint(tc.raw, tc.inSSL)
		if ep != tc.wantEP || ssl != tc.wantSSL {
			t.Errorf("normalizeS3Endpoint(%q, %v) = (%q, %v), want (%q, %v)",
				tc.raw, tc.inSSL, ep, ssl, tc.wantEP, tc.wantSSL)
		}
	}
}

// mockS3Server implements the minimal path-style S3 HTTP surface used by minio-go
// (BucketExists, PutObject, GetObject + Range, StatObject, RemoveObject) and counts HEAD vs GET requests.
type mockS3Server struct {
	bucket    string
	mu        sync.RWMutex
	objects   map[string][]byte
	headCalls atomic.Int64
	getCalls  atomic.Int64
}

func newMockS3Server(bucket string) (*mockS3Server, *httptest.Server) {
	m := &mockS3Server{
		bucket:  bucket,
		objects: make(map[string][]byte),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trimmed := strings.TrimPrefix(r.URL.Path, "/")
		parts := strings.SplitN(trimmed, "/", 2)
		if len(parts) == 0 || parts[0] != m.bucket {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist.</Message></Error>`))
			return
		}
		// Bucket-level HEAD (BucketExists) or GET (?location=)
		if len(parts) == 1 || parts[1] == "" {
			if r.URL.Query().Has("location") {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-west-004</LocationConstraint>`))
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}

		key := parts[1]
		switch r.Method {
		case http.MethodPut:
			body, err := readS3PutBody(r)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			m.mu.Lock()
			m.objects[key] = body
			m.mu.Unlock()
			w.Header().Set("ETag", `"deadbeef"`)
			w.WriteHeader(http.StatusOK)

		case http.MethodHead:
			m.headCalls.Add(1)
			m.mu.RLock()
			data, ok := m.objects[key]
			m.mu.RUnlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Header().Set("ETag", `"deadbeef"`)
			w.WriteHeader(http.StatusOK)

		case http.MethodGet:
			m.getCalls.Add(1)
			m.mu.RLock()
			data, ok := m.objects[key]
			m.mu.RUnlock()
			if !ok {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`))
				return
			}
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				bounds := strings.SplitN(strings.TrimPrefix(rng, "bytes="), "-", 2)
				start, _ := strconv.Atoi(bounds[0])
				end, _ := strconv.Atoi(bounds[1])
				if start < 0 || start >= len(data) || end < start {
					w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
					return
				}
				if end >= len(data) {
					end = len(data) - 1
				}
				slice := data[start : end+1]
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
				w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
				w.Header().Set("ETag", `"deadbeef"`)
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(slice)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Header().Set("ETag", `"deadbeef"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		case http.MethodDelete:
			m.mu.Lock()
			delete(m.objects, key)
			m.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	return m, srv
}

func readS3PutBody(r *http.Request) ([]byte, error) {
	if !strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		return io.ReadAll(r.Body)
	}
	br := bufio.NewReader(r.Body)
	var out bytes.Buffer
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		hexLen := strings.SplitN(line, ";", 2)[0]
		sz, err := strconv.ParseInt(hexLen, 16, 64)
		if err != nil {
			return nil, err
		}
		if sz == 0 {
			return out.Bytes(), nil
		}
		if _, err := io.CopyN(&out, br, sz); err != nil {
			return nil, err
		}
		// Consume trailing \r\n after chunk data
		if _, err := br.ReadString('\n'); err != nil {
			return nil, err
		}
	}
}

func TestS3BlobStoreAndLayeredFallback(t *testing.T) {
	ctx := context.Background()
	mock, srv := newMockS3Server("test-tbr-bucket")
	defer srv.Close()

	s3Store, err := NewS3BlobStore(config.S3Config{
		Enabled:   true,
		Endpoint:  srv.URL, // includes http:// to also verify normalizeS3Endpoint
		Region:    "us-west-004",
		AccessKey: "testkey",
		SecretKey: "testsecret",
		Bucket:    "test-tbr-bucket",
		UseSSL:    true, // overridden to false by http:// prefix
	})
	if err != nil {
		t.Fatalf("NewS3BlobStore: %v", err)
	}

	spoolDir := t.TempDir()
	spoolStore := NewLocalBlobStore(spoolDir)
	layered := NewLayeredBlobStore(s3Store, spoolStore)

	// 1. Put & Get / GetRange on S3 with ZERO extra HEAD calls
	payload := bytes.Repeat([]byte("0123456789abcdef"), 16) // 256 bytes
	if err := s3Store.Put(ctx, "peer_abc", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("S3 Put: %v", err)
	}

	headsBefore := mock.headCalls.Load()
	getsBefore := mock.getCalls.Load()

	rc, err := s3Store.GetRange(ctx, "peer_abc", 10, 32)
	if err != nil {
		t.Fatalf("S3 GetRange: %v", err)
	}
	gotRange, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll GetRange: %v", err)
	}
	if !bytes.Equal(gotRange, payload[10:42]) {
		t.Fatalf("GetRange mismatch: got %q, want %q", gotRange, payload[10:42])
	}
	if mock.headCalls.Load() != headsBefore {
		t.Fatalf("expected 0 HEAD requests during S3 GetRange, got %d", mock.headCalls.Load()-headsBefore)
	}
	if mock.getCalls.Load()-getsBefore != 1 {
		t.Fatalf("expected exactly 1 GET request during S3 GetRange, got %d", mock.getCalls.Load()-getsBefore)
	}

	// 2. 0-byte and 1-byte objects work cleanly through eagerOpenReadCloser
	for _, tc := range []struct {
		key  string
		data []byte
	}{
		{"empty_obj", nil},
		{"one_byte", []byte("X")},
	} {
		if err := s3Store.Put(ctx, tc.key, bytes.NewReader(tc.data), int64(len(tc.data))); err != nil {
			t.Fatalf("Put %s: %v", tc.key, err)
		}
		r, err := s3Store.Get(ctx, tc.key)
		if err != nil {
			t.Fatalf("Get %s: %v", tc.key, err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil || !bytes.Equal(got, tc.data) {
			t.Fatalf("Get %s = (%q, %v), want (%q, nil)", tc.key, got, err, tc.data)
		}
	}

	// 3. Missing key in S3 returns error immediately on Get/GetRange (NOT deferred to Read)
	if _, err := s3Store.Get(ctx, "does_not_exist"); err == nil {
		t.Fatal("expected immediate error from S3BlobStore.Get on missing key, got nil")
	} else if !isRemotePieceMissingErr(err) {
		t.Fatalf("expected isRemotePieceMissingErr(%v) == true", err)
	}
	if _, err := s3Store.GetRange(ctx, "does_not_exist", 0, 32); err == nil {
		t.Fatal("expected immediate error from S3BlobStore.GetRange on missing key, got nil")
	}

	// 4. LayeredBlobStore seamlessly falls back to local spool when key is not yet in S3!
	spoolPayload := []byte("open-shard-sitting-in-local-spool-before-s3-flush")
	if err := spoolStore.Put(ctx, "open_shard_1", bytes.NewReader(spoolPayload), int64(len(spoolPayload))); err != nil {
		t.Fatalf("spool Put: %v", err)
	}

	lr, err := layered.Get(ctx, "open_shard_1")
	if err != nil {
		t.Fatalf("LayeredBlobStore.Get fallback failed: %v", err)
	}
	gotFull, err := io.ReadAll(lr)
	_ = lr.Close()
	if err != nil || !bytes.Equal(gotFull, spoolPayload) {
		t.Fatalf("LayeredBlobStore.Get fallback = (%q, %v), want %q", gotFull, err, spoolPayload)
	}

	lrr, err := layered.GetRange(ctx, "open_shard_1", 5, 13)
	if err != nil {
		t.Fatalf("LayeredBlobStore.GetRange fallback failed: %v", err)
	}
	gotSub, err := io.ReadAll(lrr)
	_ = lrr.Close()
	if err != nil || !bytes.Equal(gotSub, spoolPayload[5:18]) {
		t.Fatalf("LayeredBlobStore.GetRange fallback = (%q, %v), want %q", gotSub, err, spoolPayload[5:18])
	}
}

type countingBlobStore struct {
	inner     BlobStore
	statCalls atomic.Int64
	rangeCalls atomic.Int64
}

func (c *countingBlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	return c.inner.Get(ctx, key)
}
func (c *countingBlobStore) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	c.rangeCalls.Add(1)
	return c.inner.GetRange(ctx, key, offset, length)
}
func (c *countingBlobStore) Put(ctx context.Context, key string, reader io.Reader, size int64) error {
	return c.inner.Put(ctx, key, reader, size)
}
func (c *countingBlobStore) PutFile(ctx context.Context, key, srcPath string, size int64) error {
	return c.inner.PutFile(ctx, key, srcPath, size)
}
func (c *countingBlobStore) Stat(ctx context.Context, key string) (int64, error) {
	c.statCalls.Add(1)
	return c.inner.Stat(ctx, key)
}
func (c *countingBlobStore) Delete(ctx context.Context, key string) error {
	return c.inner.Delete(ctx, key)
}

func TestChallengePieceSkipsRedundantStat(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := InitDB(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{
		DB:           db,
		BlobStoreDir: filepath.Join(dir, "blobs"),
		SpoolDir:     filepath.Join(dir, "spool"),
		QueueDir:     filepath.Join(dir, "queue"),
	})
	spy := &countingBlobStore{inner: eng.BlobStore}
	eng.BlobStore = spy

	peerPub := "aabbccddeeff00112233445566778899"
	res, err := db.ExecContext(ctx, `INSERT INTO peers (ip_address, public_key, status) VALUES ('127.0.0.1:8080', ?, 'trusted')`, peerPub)
	if err != nil {
		t.Fatalf("insert peer: %v", err)
	}
	peerID, _ := res.LastInsertId()

	pieceData := make([]byte, 4096)
	for i := range pieceData {
		pieceData[i] = byte(i % 251)
	}
	pieceHashBytes := bytes.Repeat([]byte{0x42}, 32)
	pieceHashHex := hex.EncodeToString(pieceHashBytes)

	if err := eng.BlobStore.Put(ctx, "peer_"+pieceHashHex, bytes.NewReader(pieceData), int64(len(pieceData))); err != nil {
		t.Fatalf("Put piece: %v", err)
	}
	_, err = db.ExecContext(ctx,
		`INSERT INTO hosted_shards (hash, size, peer_id, ref_count) VALUES (?, ?, ?, 1)`,
		pieceHashHex, len(pieceData), peerID)
	if err != nil {
		t.Fatalf("insert hosted_shards: %v", err)
	}

	got, err := eng.ChallengePiece(ctx, peerPub, pieceHashBytes, 1024)
	if err != nil {
		t.Fatalf("ChallengePiece: %v", err)
	}
	if !bytes.Equal(got, pieceData[1024:1056]) {
		t.Fatalf("ChallengePiece bytes mismatch")
	}
	if spy.statCalls.Load() != 0 {
		t.Fatalf("expected 0 BlobStore.Stat calls when hosted_shards.size is known, got %d", spy.statCalls.Load())
	}
	if spy.rangeCalls.Load() != 1 {
		t.Fatalf("expected 1 BlobStore.GetRange call, got %d", spy.rangeCalls.Load())
	}

	// Out-of-bounds offset fails locally without touching BlobStore at all
	if _, err := eng.ChallengePiece(ctx, peerPub, pieceHashBytes, 4080); err == nil {
		t.Fatal("expected error for out-of-bounds challenge offset")
	}
	if spy.statCalls.Load() != 0 || spy.rangeCalls.Load() != 1 {
		t.Fatalf("expected out-of-bounds check to avoid BlobStore calls; got stat=%d range=%d",
			spy.statCalls.Load(), spy.rangeCalls.Load())
	}
}

func TestLocalBlobStorePutFileAndAtomicPut(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	spoolDir := filepath.Join(dir, "spool")
	blobDir := filepath.Join(dir, "blobs")
	_ = os.MkdirAll(spoolDir, 0755)
	store := NewLocalBlobStore(blobDir)

	// 1. PutFile on the same filesystem must preserve the inode (O(1) os.Rename) and remove srcPath.
	srcPath := filepath.Join(spoolDir, "piece_0")
	payload := bytes.Repeat([]byte{0xAB}, 4096)
	if err := os.WriteFile(srcPath, payload, 0644); err != nil {
		t.Fatalf("write src: %v", err)
	}
	srcInfo, err := os.Stat(srcPath)
	if err != nil {
		t.Fatalf("stat src: %v", err)
	}

	if err := store.PutFile(ctx, "piece_0", srcPath, int64(len(payload))); err != nil {
		t.Fatalf("PutFile: %v", err)
	}
	if _, err := os.Stat(srcPath); !os.IsNotExist(err) {
		t.Fatalf("expected srcPath to be moved away, got err=%v", err)
	}
	dstPath, ok := store.LocalPath("piece_0")
	if !ok {
		t.Fatal("expected LocalBlobStore.LocalPath to return ok=true")
	}
	dstInfo, err := os.Stat(dstPath)
	if err != nil {
		t.Fatalf("stat dst: %v", err)
	}
	if !os.SameFile(srcInfo, dstInfo) {
		t.Fatalf("expected PutFile to move inode via zero-copy os.Rename")
	}

	// 2. Atomic Put must never overwrite an existing hardlinked inode in-place.
	linkPath := filepath.Join(dir, "hardlink_piece_0")
	if err := os.Link(dstPath, linkPath); err != nil {
		t.Fatalf("os.Link: %v", err)
	}
	newPayload := bytes.Repeat([]byte{0xCD}, 4096)
	if err := store.Put(ctx, "piece_0", bytes.NewReader(newPayload), int64(len(newPayload))); err != nil {
		t.Fatalf("atomic Put overwrite: %v", err)
	}
	gotLink, err := os.ReadFile(linkPath)
	if err != nil {
		t.Fatalf("read hardlink: %v", err)
	}
	if !bytes.Equal(gotLink, payload) {
		t.Fatalf("atomic Put corrupted existing hardlinked inode")
	}
	gotNew, err := os.ReadFile(dstPath)
	if err != nil {
		t.Fatalf("read new dst: %v", err)
	}
	if !bytes.Equal(gotNew, newPayload) {
		t.Fatalf("atomic Put did not write new payload")
	}
}

func TestSealAndEncodeShardZeroCopyRenameAndHardlink(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := InitDB(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	spoolDir := filepath.Join(dir, "spool")
	blobDir := filepath.Join(dir, "blobs")
	queueDir := filepath.Join(dir, "queue")
	_ = os.MkdirAll(spoolDir, 0755)

	const (
		dataShards   = 4
		parityShards = 2
		pieceSize    = 8192
	)
	eng := NewEngine(EngineConfig{
		DB:            db,
		BlobStoreDir:  blobDir,
		SpoolDir:      spoolDir,
		QueueDir:      queueDir,
		DataShards:    dataShards,
		ParityShards:  parityShards,
		ShardSize:     dataShards * pieceSize,
		KeepLocalCopy: true,
	})
	defer eng.Wait()

	_, err = db.ExecContext(ctx, "INSERT INTO shards (id, status, size, sequence, mirrored, total_pieces) VALUES (1, 'sealed', ?, 1, 0, ?)", dataShards*pieceSize, dataShards+parityShards)
	if err != nil {
		t.Fatalf("insert shard: %v", err)
	}

	// Stage full-sized data pieces in SpoolDir and record their original FileInfo (inodes).
	spoolInfos := make([]os.FileInfo, dataShards)
	origPieces := make([][]byte, dataShards)
	for i := 0; i < dataShards; i++ {
		data := make([]byte, pieceSize)
		for j := range data {
			data[j] = byte((i*37 + j) % 251)
		}
		origPieces[i] = data
		p := filepath.Join(spoolDir, fmt.Sprintf("shard_1_piece_%d", i))
		if err := os.WriteFile(p, data, 0644); err != nil {
			t.Fatalf("write spool piece %d: %v", i, err)
		}
		info, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat spool piece %d: %v", i, err)
		}
		spoolInfos[i] = info
	}

	eng.wg.Add(1)
	eng.sealShard(1)
	eng.Wait()

	// Verify SpoolDir -> BlobStoreDir (os.Rename) AND BlobStoreDir -> QueueDir (os.Link)
	// all share the EXACT SAME inode for every full data piece (zero bytes copied!).
	for i := 0; i < dataShards; i++ {
		blobPath := filepath.Join(blobDir, fmt.Sprintf("shard_1_piece_%d", i))
		queuePath := filepath.Join(queueDir, fmt.Sprintf("shard_1_piece_%d", i))
		blobInfo, err := os.Stat(blobPath)
		if err != nil {
			t.Fatalf("stat blob piece %d: %v", i, err)
		}
		queueInfo, err := os.Stat(queuePath)
		if err != nil {
			t.Fatalf("stat queue piece %d: %v", i, err)
		}
		if !os.SameFile(spoolInfos[i], blobInfo) {
			t.Fatalf("piece %d: expected SpoolDir -> BlobStoreDir zero-copy os.Rename", i)
		}
		if !os.SameFile(blobInfo, queueInfo) {
			t.Fatalf("piece %d: expected BlobStoreDir -> QueueDir zero-copy os.Link hardlink", i)
		}
	}

	// Verify shards.hash was populated.
	var shardHash string
	if err := db.QueryRowContext(ctx, "SELECT hash FROM shards WHERE id = 1").Scan(&shardHash); err != nil || len(shardHash) != 64 {
		t.Fatalf("expected 64-char hex shard hash, got %q (err=%v)", shardHash, err)
	}

	// Verify RS parity pieces in QueueDir reconstruct 2 dropped data pieces byte-for-byte.
	shards := make([][]byte, dataShards+parityShards)
	for i := 0; i < dataShards+parityShards; i++ {
		b, err := os.ReadFile(filepath.Join(queueDir, fmt.Sprintf("shard_1_piece_%d", i)))
		if err != nil {
			t.Fatalf("read queue piece %d: %v", i, err)
		}
		if len(b) != pieceSize {
			t.Fatalf("queue piece %d size = %d, want %d", i, len(b), pieceSize)
		}
		shards[i] = b
	}
	shards[0] = nil
	shards[2] = nil
	rs, err := reedsolomon.New(dataShards, parityShards)
	if err != nil {
		t.Fatalf("reedsolomon.New: %v", err)
	}
	if err := rs.Reconstruct(shards); err != nil {
		t.Fatalf("rs.Reconstruct: %v", err)
	}
	if !bytes.Equal(shards[0], origPieces[0]) || !bytes.Equal(shards[2], origPieces[2]) {
		t.Fatalf("reconstructed data pieces did not match originals")
	}

	// Unlinking QueueDir pieces (as OutboundWorker does) must leave BlobStoreDir intact.
	for i := 0; i < dataShards; i++ {
		if err := os.Remove(filepath.Join(queueDir, fmt.Sprintf("shard_1_piece_%d", i))); err != nil {
			t.Fatalf("remove queue piece %d: %v", i, err)
		}
		got, err := os.ReadFile(filepath.Join(blobDir, fmt.Sprintf("shard_1_piece_%d", i)))
		if err != nil || !bytes.Equal(got, origPieces[i]) {
			t.Fatalf("BlobStore piece %d damaged after unlinking QueueDir hardlink: err=%v", i, err)
		}
	}
}

func TestEncodePartialShardSinglePassParity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := InitDB(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	spoolDir := filepath.Join(dir, "spool")
	blobDir := filepath.Join(dir, "blobs")
	queueDir := filepath.Join(dir, "queue")
	_ = os.MkdirAll(spoolDir, 0755)

	const (
		dataShards   = 3
		parityShards = 1
		pieceSize    = 4096
	)
	eng := NewEngine(EngineConfig{
		DB:            db,
		BlobStoreDir:  blobDir,
		SpoolDir:      spoolDir,
		QueueDir:      queueDir,
		DataShards:    dataShards,
		ParityShards:  parityShards,
		ShardSize:     dataShards * pieceSize,
		KeepLocalCopy: true,
	})
	defer eng.Wait()

	// Piece 0 is full, piece 1 is partial (1000 bytes), piece 2 is absent (empty).
	fullPiece := bytes.Repeat([]byte{0x11}, pieceSize)
	partialPiece := bytes.Repeat([]byte{0x22}, 1000)
	_ = os.WriteFile(filepath.Join(spoolDir, "shard_1_piece_0"), fullPiece, 0644)
	_ = os.WriteFile(filepath.Join(spoolDir, "shard_1_piece_1"), partialPiece, 0644)
	_, _ = db.ExecContext(ctx, "INSERT INTO shards (id, status, size, sequence, mirrored, total_pieces) VALUES (1, 'sealed', ?, 1, 0, ?)", pieceSize+len(partialPiece), dataShards+parityShards)

	eng.wg.Add(1)
	eng.sealShard(1)
	eng.Wait()

	// Piece 0 must be hardlinked; pieces 1 & 2 must be zero-padded to pieceSize in QueueDir.
	b0, _ := os.Stat(filepath.Join(blobDir, "shard_1_piece_0"))
	q0, _ := os.Stat(filepath.Join(queueDir, "shard_1_piece_0"))
	if !os.SameFile(b0, q0) {
		t.Fatalf("expected full piece 0 in partial shard to be hardlinked")
	}

	shards := make([][]byte, dataShards+parityShards)
	for i := 0; i < dataShards+parityShards; i++ {
		data, err := os.ReadFile(filepath.Join(queueDir, fmt.Sprintf("shard_1_piece_%d", i)))
		if err != nil {
			t.Fatalf("read queue piece %d: %v", i, err)
		}
		if len(data) != pieceSize {
			t.Fatalf("queue piece %d len=%d, want %d", i, len(data), pieceSize)
		}
		shards[i] = data
	}

	expectedP1 := append(append([]byte{}, partialPiece...), make([]byte, pieceSize-len(partialPiece))...)
	if !bytes.Equal(shards[1], expectedP1) {
		t.Fatalf("partial piece 1 was not zero-padded accurately")
	}

	// Drop piece 1 and reconstruct from pieces 0, 2, and parity 3.
	shards[1] = nil
	rs, _ := reedsolomon.New(dataShards, parityShards)
	if err := rs.Reconstruct(shards); err != nil {
		t.Fatalf("rs.Reconstruct partial shard: %v", err)
	}
	if !bytes.Equal(shards[1], expectedP1) {
		t.Fatalf("reconstructed partial piece 1 mismatch")
	}
}

func TestFinalizePeerShardZeroCopyRename(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := InitDB(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	spoolDir := filepath.Join(dir, "spool")
	blobDir := filepath.Join(dir, "blobs")
	_ = os.MkdirAll(spoolDir, 0755)

	eng := NewEngine(EngineConfig{
		DB:           db,
		BlobStoreDir: blobDir,
		SpoolDir:     spoolDir,
		QueueDir:     filepath.Join(dir, "queue"),
	})
	defer eng.Wait()

	peerPub := "1122334455667788"
	res, err := db.ExecContext(ctx, "INSERT INTO peers (ip_address, public_key, status) VALUES ('127.0.0.1:8080', ?, 'trusted')", peerPub)
	if err != nil {
		t.Fatalf("insert peer: %v", err)
	}
	peerID, _ := res.LastInsertId()

	tokenHex := hex.EncodeToString(bytes.Repeat([]byte{0xAA}, 32))
	contentHex := hex.EncodeToString(bytes.Repeat([]byte{0xBB}, 32))
	tmpPath := filepath.Join(spoolDir, "tmp_"+tokenHex)
	payload := bytes.Repeat([]byte{0x5A}, 4096)
	if err := os.WriteFile(tmpPath, payload, 0644); err != nil {
		t.Fatalf("write tmp peer piece: %v", err)
	}
	tmpInfo, _ := os.Stat(tmpPath)

	eng.pendingInboundStreams.Store(tokenHex, PendingStreamMeta{
		PeerID:      peerID,
		Size:        uint64(len(payload)),
		PieceIndex:  0,
		TotalPieces: 6,
	})

	if err := eng.finalizePeerShard(peerPub, tokenHex, contentHex, uint64(len(payload)), tmpPath); err != nil {
		t.Fatalf("finalizePeerShard: %v", err)
	}
	dstInfo, err := os.Stat(filepath.Join(blobDir, "peer_"+contentHex))
	if err != nil {
		t.Fatalf("stat peer blob: %v", err)
	}
	if !os.SameFile(tmpInfo, dstInfo) {
		t.Fatalf("expected finalizePeerShard to move tmp file into BlobStore via zero-copy os.Rename")
	}
}
