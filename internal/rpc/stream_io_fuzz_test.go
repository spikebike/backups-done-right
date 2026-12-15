package rpc

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"testing"

	capnp "capnproto.org/go/capnp/v3"
	"lukechampine.com/blake3"
	"p2p-backup/internal/p2p"
)

func TestStreamTrailingHashRoundTrip(t *testing.T) {
	ctx := context.Background()
	payload1 := []byte("single-pass piece payload one")
	payload2 := []byte("second piece in same batch")
	want1 := blake3.Sum256(payload1)
	want2 := blake3.Sum256(payload2)

	var got1, got2 [32]byte
	var token1, token2 [32]byte
	token1[0] = 0xAA
	token2[0] = 0xBB

	var wire bytes.Buffer
	sender := NewStreamSender(&wire)
	err := sender.SendBatch(ctx, []StreamItem{
		{
			Header:       StreamItemHeader{OpCode: OpCodePush, Hash: token1, Size: uint64(len(payload1)), Flags: FlagTypePeerShard | FlagTrailingHash},
			Data:         bytes.NewReader(payload1),
			ComputedHash: &got1,
		},
		{
			Header:       StreamItemHeader{OpCode: OpCodePush, Hash: token2, Size: uint64(len(payload2)), Flags: FlagTypePeerShard | FlagTrailingHash},
			Data:         bytes.NewReader(payload2),
			ComputedHash: &got2,
		},
	})
	if err != nil {
		t.Fatalf("SendBatch: %v", err)
	}
	if got1 != want1 || got2 != want2 {
		t.Fatalf("ComputedHash mismatch")
	}

	var received [][]byte
	var footers [][32]byte
	recv := NewStreamReceiver(&wire)
	err = recv.ReceiveBatch(ctx, func(h StreamItemHeader, r io.Reader) error {
		if h.Flags&FlagTrailingHash == 0 {
			t.Fatalf("expected FlagTrailingHash set")
		}
		data := make([]byte, h.Size)
		if _, err := io.ReadFull(r, data); err != nil {
			return err
		}
		var footer [32]byte
		if _, err := io.ReadFull(r, footer[:]); err != nil {
			return err
		}
		received = append(received, data)
		footers = append(footers, footer)
		return nil
	})
	if err != nil {
		t.Fatalf("ReceiveBatch: %v", err)
	}
	if len(received) != 2 || !bytes.Equal(received[0], payload1) || !bytes.Equal(received[1], payload2) {
		t.Fatalf("received payloads mismatch")
	}
	if footers[0] != want1 || footers[1] != want2 {
		t.Fatalf("received trailing hashes mismatch")
	}
}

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
