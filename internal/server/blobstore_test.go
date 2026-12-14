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
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
