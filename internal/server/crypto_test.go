package server

import (
	"bytes"
	"io"
	"testing"
)

func TestPeerPieceStreamEncryptionAndRandomAccess(t *testing.T) {
	masterKey := []byte("server-master-key-32-bytes-00001")
	peerA := "peer-a-public-key-hex"
	peerB := "peer-b-public-key-hex"
	parentHash := "deadbeef0123456789abcdef"
	seq := uint64(1700000000)

	// Build a deterministic 8 KiB plaintext piece containing recognizable zero-padding
	plaintext := make([]byte, 8192)
	for i := 0; i < 4096; i++ {
		plaintext[i] = byte(i * 31)
	}
	// Last 4096 bytes are trailing zero padding (like a partially filled shard)

	// 1. Encrypt via streaming reader for Peer A
	encReader, err := NewPeerCipherReader(bytes.NewReader(plaintext), masterKey, peerA, parentHash, seq, 0)
	if err != nil {
		t.Fatalf("NewPeerCipherReader failed: %v", err)
	}
	ciphertextA, err := io.ReadAll(encReader)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	if len(ciphertextA) != len(plaintext) {
		t.Fatalf("size mismatch: got %d, want %d (must have zero overhead)", len(ciphertextA), len(plaintext))
	}
	if bytes.Equal(ciphertextA, plaintext) {
		t.Fatalf("ciphertext matched plaintext")
	}
	// Trailing zero padding must not remain zeros
	if bytes.Equal(ciphertextA[4096:], make([]byte, 4096)) {
		t.Fatalf("trailing zero padding remained unencrypted")
	}

	// 2. Same piece encrypted for Peer B must be completely different (prevents mirrored shard correlation)
	ciphertextB := append([]byte(nil), plaintext...)
	if err := XORPeerPieceBytes(ciphertextB, masterKey, peerB, parentHash, seq, 0); err != nil {
		t.Fatalf("XORPeerPieceBytes(peerB) failed: %v", err)
	}
	if bytes.Equal(ciphertextA, ciphertextB) {
		t.Fatalf("Peer A and Peer B received identical ciphertexts")
	}

	// 3. Same peer, different pieceIndex or sequence must produce different ciphertexts
	ciphertextPiece1 := append([]byte(nil), plaintext...)
	if err := XORPeerPieceBytes(ciphertextPiece1, masterKey, peerA, parentHash, seq, 1); err != nil {
		t.Fatalf("XORPeerPieceBytes(piece 1) failed: %v", err)
	}
	if bytes.Equal(ciphertextA, ciphertextPiece1) {
		t.Fatalf("different pieceIndex produced identical ciphertext")
	}

	// 4. Round-trip decryption via XORPeerPieceBytes recovers exact plaintext
	decrypted := append([]byte(nil), ciphertextA...)
	if err := XORPeerPieceBytes(decrypted, masterKey, peerA, parentHash, seq, 0); err != nil {
		t.Fatalf("decrypt failed: %v", err)
	}
	if !bytes.Equal(decrypted, plaintext) {
		t.Fatalf("decrypted piece did not match original plaintext")
	}

	// 5. O(1) random-access XORPeerPieceRangeAt must match full-stream encryption byte-for-byte
	// across block boundaries (64-byte ChaCha20 blocks), intra-block offsets, and zero-padded tail
	offsets := []uint64{0, 1, 31, 32, 33, 63, 64, 65, 127, 128, 1000, 4080, 4096, 8160}
	for _, off := range offsets {
		slice := append([]byte(nil), plaintext[off:off+32]...)
		if err := XORPeerPieceRangeAt(slice, off, masterKey, peerA, parentHash, seq, 0); err != nil {
			t.Fatalf("XORPeerPieceRangeAt(offset=%d) failed: %v", off, err)
		}
		if !bytes.Equal(slice, ciphertextA[off:off+32]) {
			t.Fatalf("XORPeerPieceRangeAt(offset=%d) mismatch:\ngot:  %x\nwant: %x", off, slice, ciphertextA[off:off+32])
		}
	}
}
