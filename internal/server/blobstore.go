package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"p2p-backup/internal/config"
)

// BlobStore abstracts the backend storage where shard pieces are retained.
type BlobStore interface {
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
	Put(ctx context.Context, key string, reader io.Reader, size int64) error
	// PutFile stores an existing local file at key and removes srcPath on success.
	// Local filesystem backends perform an O(1) zero-copy os.Rename when possible,
	// falling back to copy+remove across mount boundaries or remote backends (S3).
	PutFile(ctx context.Context, key, srcPath string, size int64) error
	Stat(ctx context.Context, key string) (int64, error)
	Delete(ctx context.Context, key string) error
}

// localPathStore is an optional interface implemented by local-backed BlobStores
// so callers like encodeStandardShard can hardlink immutable pieces into QueueDir
// without copying gigabytes across disk.
type localPathStore interface {
	LocalPath(key string) (string, bool)
}

func localBlobPath(bs BlobStore, key string) (string, bool) {
	if lp, ok := bs.(localPathStore); ok {
		return lp.LocalPath(key)
	}
	return "", false
}

// LocalBlobStore implements the BlobStore interface using the local filesystem.
type LocalBlobStore struct {
	BaseDir string
}

func NewLocalBlobStore(baseDir string) *LocalBlobStore {
	return &LocalBlobStore{BaseDir: baseDir}
}

func (l *LocalBlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	path := filepath.Join(l.BaseDir, key)
	return os.Open(path)
}

func (l *LocalBlobStore) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	path := filepath.Join(l.BaseDir, key)
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	// We return a section reader wrapped in a ReadCloser
	sr := io.NewSectionReader(f, offset, length)
	return &sectionReadCloser{SectionReader: sr, closer: f}, nil
}

type sectionReadCloser struct {
	*io.SectionReader
	closer io.Closer
}

func (s *sectionReadCloser) Close() error {
	return s.closer.Close()
}

func (l *LocalBlobStore) LocalPath(key string) (string, bool) {
	return filepath.Join(l.BaseDir, key), true
}

func (l *LocalBlobStore) Put(ctx context.Context, key string, reader io.Reader, size int64) error {
	path := filepath.Join(l.BaseDir, key)
	dir := filepath.Dir(path)

	// Create directory if it doesn't exist
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	// Write to a sibling temporary file and atomically rename into place so Put
	// never truncates or mutates an existing hardlinked inode in-place.
	tmp, err := os.CreateTemp(dir, ".put-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	written, err := io.Copy(tmp, reader)
	if closeErr := tmp.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if size >= 0 && written != size {
		return fmt.Errorf("local put size mismatch: expected %d, got %d", size, written)
	}
	if err := os.Chmod(tmpPath, 0644); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (l *LocalBlobStore) PutFile(ctx context.Context, key, srcPath string, size int64) error {
	dstPath := filepath.Join(l.BaseDir, key)
	if err := os.MkdirAll(filepath.Dir(dstPath), 0755); err != nil {
		return err
	}
	// Fast path: O(1) zero-copy atomic rename when SpoolDir and BlobStoreDir
	// reside on the same filesystem.
	if err := os.Rename(srcPath, dstPath); err == nil {
		return nil
	}
	// Cross-filesystem fallback (e.g. EXDEV across mounts): stream copy + remove.
	f, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	putErr := l.Put(ctx, key, f, size)
	f.Close()
	if putErr != nil {
		return putErr
	}
	_ = os.Remove(srcPath)
	return nil
}

func (l *LocalBlobStore) Stat(ctx context.Context, key string) (int64, error) {
	path := filepath.Join(l.BaseDir, key)
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (l *LocalBlobStore) Delete(ctx context.Context, key string) error {
	path := filepath.Join(l.BaseDir, key)
	return os.Remove(path)
}

// normalizeS3Endpoint strips any accidental http:// or https:// scheme and
// trailing slashes so users pasting full Backblaze B2 / S3 URLs still work.
func normalizeS3Endpoint(rawEndpoint string, useSSL bool) (string, bool) {
	ep := strings.TrimSpace(rawEndpoint)
	if strings.HasPrefix(ep, "https://") {
		ep = strings.TrimPrefix(ep, "https://")
		useSSL = true
	} else if strings.HasPrefix(ep, "http://") {
		ep = strings.TrimPrefix(ep, "http://")
		useSSL = false
	}
	ep = strings.TrimRight(ep, "/")
	return ep, useSSL
}

// S3BlobStore implements the BlobStore interface using an S3-compatible backend.
type S3BlobStore struct {
	client *minio.Client
	bucket string
}

func NewS3BlobStore(cfg config.S3Config) (*S3BlobStore, error) {
	endpoint, useSSL := normalizeS3Endpoint(cfg.Endpoint, cfg.UseSSL)
	minioClient, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Region: cfg.Region,
		Secure: useSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to initialize S3 client: %w", err)
	}

	// Ensure bucket exists or fail early
	ctx := context.Background()
	exists, err := minioClient.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("failed to check if S3 bucket exists: %w", err)
	}
	if !exists {
		return nil, fmt.Errorf("S3 bucket '%s' does not exist", cfg.Bucket)
	}

	return &S3BlobStore{
		client: minioClient,
		bucket: cfg.Bucket,
	}, nil
}

func (s *S3BlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	obj, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	// minio-go GetObject is lazy and defers the HTTP GET until Read/Stat.
	// Eagerly peek 1 byte so 404/NoSuchKey surfaces here (allowing LayeredBlobStore
	// to fall back to local spool) without issuing an extra HEAD request.
	return eagerOpenReadCloser(obj)
}

func (s *S3BlobStore) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if length <= 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	opts := minio.GetObjectOptions{}
	if err := opts.SetRange(offset, offset+length-1); err != nil {
		return nil, err
	}
	obj, err := s.client.GetObject(ctx, s.bucket, key, opts)
	if err != nil {
		return nil, err
	}
	return eagerOpenReadCloser(obj)
}

type prefixedReadCloser struct {
	reader io.Reader
	closer io.Closer
}

func (p *prefixedReadCloser) Read(b []byte) (int, error) {
	return p.reader.Read(b)
}

func (p *prefixedReadCloser) Close() error {
	return p.closer.Close()
}

type errReader struct {
	err error
}

func (e errReader) Read([]byte) (int, error) {
	return 0, e.err
}

// eagerOpenReadCloser forces the first read on a lazy stream (like *minio.Object)
// so HTTP 404 / transport errors are returned from Get/GetRange immediately with
// zero extra HEAD round-trips.
func eagerOpenReadCloser(rc io.ReadCloser) (io.ReadCloser, error) {
	var first [1]byte
	for i := 0; i < 4; i++ {
		n, err := rc.Read(first[:])
		if n > 0 {
			if errors.Is(err, io.EOF) {
				_ = rc.Close()
				return io.NopCloser(bytes.NewReader(first[:1])), nil
			}
			if err != nil {
				return &prefixedReadCloser{
					reader: io.MultiReader(bytes.NewReader(first[:1]), errReader{err: err}),
					closer: rc,
				}, nil
			}
			return &prefixedReadCloser{
				reader: io.MultiReader(bytes.NewReader(first[:1]), rc),
				closer: rc,
			}, nil
		}
		if errors.Is(err, io.EOF) {
			_ = rc.Close()
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		if err != nil {
			_ = rc.Close()
			return nil, err
		}
	}
	_ = rc.Close()
	return nil, io.ErrNoProgress
}

func (s *S3BlobStore) Put(ctx context.Context, key string, reader io.Reader, size int64) error {
	_, err := s.client.PutObject(ctx, s.bucket, key, reader, size, minio.PutObjectOptions{})
	return err
}

func (s *S3BlobStore) PutFile(ctx context.Context, key, srcPath string, size int64) error {
	f, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	err = s.Put(ctx, key, f, size)
	f.Close()
	if err != nil {
		return err
	}
	_ = os.Remove(srcPath)
	return nil
}

func (s *S3BlobStore) Stat(ctx context.Context, key string) (int64, error) {
	info, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return 0, err
	}
	return info.Size, nil
}

func (s *S3BlobStore) Delete(ctx context.Context, key string) error {
	return s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{})
}

// LayeredBlobStore wraps a primary BlobStore (e.g., S3) and a fallback BlobStore (e.g., Local staging).
// It attempts to read from the primary store, and if the object is not found, falls back to the secondary store.
// Writes and deletes only affect the primary store.
type LayeredBlobStore struct {
	primary  BlobStore
	fallback BlobStore
}

func NewLayeredBlobStore(primary, fallback BlobStore) *LayeredBlobStore {
	return &LayeredBlobStore{
		primary:  primary,
		fallback: fallback,
	}
}

func (l *LayeredBlobStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := l.primary.Get(ctx, key)
	if err == nil {
		return rc, nil
	}
	// On error, fallback
	return l.fallback.Get(ctx, key)
}

func (l *LayeredBlobStore) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	rc, err := l.primary.GetRange(ctx, key, offset, length)
	if err == nil {
		return rc, nil
	}
	return l.fallback.GetRange(ctx, key, offset, length)
}

func (l *LayeredBlobStore) Put(ctx context.Context, key string, reader io.Reader, size int64) error {
	return l.primary.Put(ctx, key, reader, size)
}

func (l *LayeredBlobStore) PutFile(ctx context.Context, key, srcPath string, size int64) error {
	return l.primary.PutFile(ctx, key, srcPath, size)
}

func (l *LayeredBlobStore) LocalPath(key string) (string, bool) {
	return localBlobPath(l.primary, key)
}

func (l *LayeredBlobStore) Stat(ctx context.Context, key string) (int64, error) {
	size, err := l.primary.Stat(ctx, key)
	if err == nil {
		return size, nil
	}
	return l.fallback.Stat(ctx, key)
}

func (l *LayeredBlobStore) Delete(ctx context.Context, key string) error {
	return l.primary.Delete(ctx, key)
}
