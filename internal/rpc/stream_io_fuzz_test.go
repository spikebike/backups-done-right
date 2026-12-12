package rpc

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"testing"

	capnp "capnproto.org/go/capnp/v3"
	"p2p-backup/internal/p2p"
)

func TestStreamBatchLimitsRejectOversizedHeaders(t *testing.T) {
	ctx := context.Background()

	// 1. Batch count above MaxBatchCount must be rejected immediately.
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.BigEndian, uint32(MaxBatchCount+1))
	_ = binary.Write(&buf, binary.BigEndian, uint32(0))
	recv := NewStreamReceiver(&buf)
	if err := recv.ReceiveBatch(ctx, func(h StreamItemHeader, r io.Reader) error { return nil }); err == nil {
		t.Fatalf("expected error for batch count > MaxBatchCount")
	}

	// 2. Item size = MaxUint64 (would overflow int64 to -1 without bounds check) must be rejected.
	buf.Reset()
	_ = binary.Write(&buf, binary.BigEndian, uint32(1))
	_ = binary.Write(&buf, binary.BigEndian, uint32(0))
	hdr := StreamItemHeader{OpCode: OpCodePush, Size: math.MaxUint64, Flags: FlagTypeClientBlob}
	_, _ = hdr.WriteTo(&buf)
	recv = NewStreamReceiver(&buf)
	if err := recv.ReceiveBatch(ctx, func(h StreamItemHeader, r io.Reader) error { return nil }); err == nil {
		t.Fatalf("expected error for item size = MaxUint64")
	}

	// 3. Item size = MaxStreamItemSize + 1 must be rejected.
	buf.Reset()
	_ = binary.Write(&buf, binary.BigEndian, uint32(1))
	_ = binary.Write(&buf, binary.BigEndian, uint32(0))
	hdr = StreamItemHeader{OpCode: OpCodePush, Size: MaxStreamItemSize + 1, Flags: FlagTypePeerShard}
	_, _ = hdr.WriteTo(&buf)
	recv = NewStreamReceiver(&buf)
	if err := recv.ReceiveBatch(ctx, func(h StreamItemHeader, r io.Reader) error { return nil }); err == nil {
		t.Fatalf("expected error for item size > MaxStreamItemSize")
	}
}

func FuzzStreamBatchReceive(f *testing.F) {
	// Seed with valid empty batch, valid 1-item batch, and adversarial headers.
	var valid bytes.Buffer
	sender := NewStreamSender(&valid)
	_ = sender.SendBatch(context.Background(), []StreamItem{
		{
			Header: StreamItemHeader{OpCode: OpCodePush, Size: 5, Flags: FlagTypeClientBlob},
			Data:   bytes.NewReader([]byte("hello")),
		},
	})
	f.Add(valid.Bytes())
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, raw []byte) {
		recv := NewStreamReceiver(bytes.NewReader(raw))
		_ = recv.ReceiveBatch(context.Background(), func(h StreamItemHeader, r io.Reader) error {
			if h.Size > MaxStreamItemSize {
				t.Fatalf("handler received oversized item: %d", h.Size)
			}
			_, err := io.Copy(io.Discard, r)
			return err
		})
	})
}

func FuzzCapnpDecoderBounded(f *testing.F) {
	// Seed with a valid Cap'n Proto message plus truncated/corrupted frames.
	msg, seg, _ := capnp.NewMessage(capnp.SingleSegment(nil))
	if m, err := NewTransferMetadata(seg); err == nil {
		_ = m.SetChecksum(make([]byte, 32))
		m.SetSize(1234)
		_ = msg.SetRoot(m.ToPtr())
	}
	var valid bytes.Buffer
	_ = capnp.NewEncoder(&valid).Encode(msg)
	f.Add(valid.Bytes())
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, raw []byte) {
		dec := capnp.NewDecoder(bytes.NewReader(raw))
		dec.MaxMessageSize = p2p.MaxRPCMessageSize
		decoded, err := dec.Decode()
		if err != nil {
			return
		}
		decoded.TraverseLimit = p2p.MaxRPCMessageSize
		if meta, err := ReadRootTransferMetadata(decoded); err == nil {
			_, _ = meta.Checksum()
			_ = meta.Size()
		}
	})
}
