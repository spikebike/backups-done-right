package server

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"p2p-backup/internal/config"
)

// BlobStore abstracts the backend storage where 256MB shards are retained.
type BlobStore interface {
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
	Put(ctx context.Context, key string, reader io.Reader, size int64) error
	Stat(ctx context.Context, key string) (int64, error)
	Delete(ctx context.Context, key string) error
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

func (l *LocalBlobStore) Put(ctx context.Context, key string, reader io.Reader, size int64) error {
	path := filepath.Join(l.BaseDir, key)
	
	// Create directory if it doesn't exist
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	defer f.Close()

	written, err := io.Copy(f, reader)
	if err != nil {
		return err
	}
	if size >= 0 && written != size {
		return fmt.Errorf("local put size mismatch: expected %d, got %d", size, written)
	}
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

// S3BlobStore implements the BlobStore interface using an S3-compatible backend.
type S3BlobStore struct {
	client *minio.Client
	bucket string
}

func NewS3BlobStore(cfg config.S3Config) (*S3BlobStore, error) {
	minioClient, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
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
	return s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
}

func (s *S3BlobStore) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	opts := minio.GetObjectOptions{}
	if err := opts.SetRange(offset, offset+length-1); err != nil {
		return nil, err
	}
	return s.client.GetObject(ctx, s.bucket, key, opts)
}

func (s *S3BlobStore) Put(ctx context.Context, key string, reader io.Reader, size int64) error {
	_, err := s.client.PutObject(ctx, s.bucket, key, reader, size, minio.PutObjectOptions{})
	return err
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
