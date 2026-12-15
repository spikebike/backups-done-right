package rpc

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"

	"lukechampine.com/blake3"
)

const (
	OpCodePush byte = 0x01
	OpCodePull byte = 0x02

	FlagTypeMask       byte = 0x0F
	FlagTypePeerShard  byte = 0x01
	FlagTypeClientBlob byte = 0x02
	// FlagTrailingHash indicates the item payload is immediately followed by a
	// 32-byte BLAKE3 digest computed on the fly during streaming (single-pass
	// upload), while Header.Hash carries the upload correlation token.
	FlagTrailingHash byte = 0x10

	// BatchFlagKeepAlive (in BatchHeader.Reserved) instructs the server to keep
	// the PQ-TLS /tbr/stream/2.0.0 stream open after sending the batch ACK so
	// subsequent batches reuse the existing ML-DSA-87 / ML-KEM-1024 session
	// without paying a full PQ-TLS handshake per batch.
	BatchFlagKeepAlive uint32 = 1 << 0

	// MaxBatchCount caps the number of items accepted in a single /tbr/stream/2.0.0
	// batch to prevent unbounded loops or FD exhaustion from malicious peers.
	MaxBatchCount uint32 = 10000

	// MaxStreamItemSize caps any single streamed item at 512 MiB (2x the 256 MB
	// standard piece size), preventing uint64->int64 overflow in io.LimitReader
	// and absurd size headers.
	MaxStreamItemSize uint64 = 512 * 1024 * 1024
)

// StreamItemHeader defines the per-item metadata in a batched stream.
type StreamItemHeader struct {
	OpCode byte
	Hash   [32]byte
	Size   uint64
	Flags  byte
}

// WriteTo serializes the header into the writer (exactly 42 bytes).
func (h *StreamItemHeader) WriteTo(w io.Writer) (int64, error) {
	buf := make([]byte, 42)
	buf[0] = h.OpCode
	copy(buf[1:33], h.Hash[:])
	binary.BigEndian.PutUint64(buf[33:41], h.Size)
	buf[41] = h.Flags
	n, err := w.Write(buf)
	return int64(n), err
}

// ReadFrom deserializes the header from the reader (exactly 42 bytes).
func (h *StreamItemHeader) ReadFrom(r io.Reader) (int64, error) {
	buf := make([]byte, 42)
	n, err := io.ReadFull(r, buf)
	if err != nil {
		return int64(n), err
	}
	h.OpCode = buf[0]
	copy(h.Hash[:], buf[1:33])
	h.Size = binary.BigEndian.Uint64(buf[33:41])
	h.Flags = buf[41]
	return int64(n), nil
}

// BatchHeader defines the top-level metadata for a batched stream.
type BatchHeader struct {
	Count    uint32
	Reserved uint32
}

func (h *BatchHeader) WriteTo(w io.Writer) (int64, error) {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint32(buf[0:4], h.Count)
	binary.BigEndian.PutUint32(buf[4:8], h.Reserved)
	n, err := w.Write(buf)
	return int64(n), err
}

func (h *BatchHeader) ReadFrom(r io.Reader) (int64, error) {
	buf := make([]byte, 8)
	n, err := io.ReadFull(r, buf)
	if err != nil {
		return int64(n), err
	}
	h.Count = binary.BigEndian.Uint32(buf[0:4])
	h.Reserved = binary.BigEndian.Uint32(buf[4:8])
	return int64(n), nil
}

// StreamItem represents a single item and its data in a batch.
type StreamItem struct {
	Header       StreamItemHeader
	Data         io.Reader
	ComputedHash *[32]byte // Optional: when FlagTrailingHash is set, receives the BLAKE3 digest computed while streaming
}

// StreamSender handles writing a batch of items to a stream.
type StreamSender struct {
	Writer io.Writer
}

func NewStreamSender(w io.Writer) *StreamSender {
	return &StreamSender{Writer: w}
}

func (s *StreamSender) SendBatch(ctx context.Context, items []StreamItem) error {
	return s.SendBatchWithOptions(ctx, items, nil, 0)
}

func (s *StreamSender) SendBatchWithBuffer(ctx context.Context, items []StreamItem, buf []byte) error {
	return s.SendBatchWithOptions(ctx, items, buf, 0)
}

func (s *StreamSender) SendBatchWithOptions(ctx context.Context, items []StreamItem, buf []byte, batchFlags uint32) error {
	batch := BatchHeader{Count: uint32(len(items)), Reserved: batchFlags}
	if _, err := batch.WriteTo(s.Writer); err != nil {
		return fmt.Errorf("write batch header: %w", err)
	}

	for _, item := range items {
		if _, err := item.Header.WriteTo(s.Writer); err != nil {
			return fmt.Errorf("write item header: %w", err)
		}

		if item.Header.Size > MaxStreamItemSize {
			return fmt.Errorf("item size %d exceeds maximum %d", item.Header.Size, MaxStreamItemSize)
		}

		trailingHash := item.Header.Flags&FlagTrailingHash != 0
		var hasher *blake3.Hasher
		if trailingHash {
			hasher = blake3.New(32, nil)
		}

		if item.Header.Size > 0 {
			if item.Data == nil {
				return fmt.Errorf("nil item reader for non-zero size %d", item.Header.Size)
			}

			src := item.Data
			if hasher != nil {
				src = io.TeeReader(src, hasher)
			}

			var n int64
			var err error
			if buf != nil {
				n, err = io.CopyBuffer(s.Writer, src, buf)
			} else {
				n, err = io.Copy(s.Writer, src)
			}

			if err != nil {
				return fmt.Errorf("write item data: %w", err)
			} else if uint64(n) != item.Header.Size {
				return fmt.Errorf("short write: sent %d but expected %d", n, item.Header.Size)
			}
		}

		if hasher != nil {
			var digest [32]byte
			copy(digest[:], hasher.Sum(nil))
			if item.ComputedHash != nil {
				*item.ComputedHash = digest
			}
			if _, err := s.Writer.Write(digest[:]); err != nil {
				return fmt.Errorf("write trailing hash: %w", err)
			}
		}
	}
	return nil
}

// StreamReceiver handles reading a batch of items from a stream.
type StreamReceiver struct {
	Reader io.Reader
}

func NewStreamReceiver(r io.Reader) *StreamReceiver {
	return &StreamReceiver{Reader: r}
}

// ReadBatchHeader reads and validates the 8-byte BatchHeader from the stream.
func (s *StreamReceiver) ReadBatchHeader() (BatchHeader, error) {
	batch := BatchHeader{}
	if _, err := batch.ReadFrom(s.Reader); err != nil {
		return batch, err
	}
	if batch.Count > MaxBatchCount {
		return batch, fmt.Errorf("batch count %d exceeds maximum %d", batch.Count, MaxBatchCount)
	}
	return batch, nil
}

// ReceiveBatchItems reads exactly batch.Count items from the stream after
// ReadBatchHeader has succeeded.
func (s *StreamReceiver) ReceiveBatchItems(ctx context.Context, batch BatchHeader, handler func(header StreamItemHeader, r io.Reader) error) error {
	for i := uint32(0); i < batch.Count; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		header := StreamItemHeader{}
		if _, err := header.ReadFrom(s.Reader); err != nil {
			return fmt.Errorf("read item header: %w", err)
		}
		if header.Size > MaxStreamItemSize {
			return fmt.Errorf("item %d size %d exceeds maximum %d", i, header.Size, MaxStreamItemSize)
		}

		// Create a limited reader for this item's data (+ 32-byte trailing BLAKE3 footer when FlagTrailingHash is set)
		limit := int64(header.Size)
		if header.Flags&FlagTrailingHash != 0 {
			limit += 32
		}
		lr := io.LimitReader(s.Reader, limit)
		if err := handler(header, lr); err != nil {
			return fmt.Errorf("handle item %d: %w", i, err)
		}

		// Drain remaining bytes if handler didn't read everything
		if _, err := io.Copy(io.Discard, lr); err != nil {
			return fmt.Errorf("drain item %d: %w", i, err)
		}
	}
	return nil
}

func (s *StreamReceiver) ReceiveBatch(ctx context.Context, handler func(header StreamItemHeader, r io.Reader) error) error {
	batch, err := s.ReadBatchHeader()
	if err != nil {
		return fmt.Errorf("read batch header: %w", err)
	}
	return s.ReceiveBatchItems(ctx, batch, handler)
}
