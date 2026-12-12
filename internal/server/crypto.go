package server

import (
	"crypto/cipher"
	"crypto/sha256"
	"fmt"
	"io"
	"strconv"

	"golang.org/x/crypto/chacha20"
	"golang.org/x/crypto/hkdf"
	"lukechampine.com/blake3"
)

// DerivePeerKey generates a unique 32-byte symmetric encryption key for a
// specific peer using HKDF-SHA256 combining the server's MasterKey and the
// peer's public key.
func DerivePeerKey(masterServerKey []byte, peerPublicKey []byte) ([]byte, error) {
	if len(masterServerKey) == 0 {
		return nil, fmt.Errorf("master server key is empty")
	}
	if len(peerPublicKey) == 0 {
		return nil, fmt.Errorf("peer public key is empty")
	}

	kdf := hkdf.New(sha256.New, masterServerKey, peerPublicKey, []byte("p2p-backup-peer-encryption"))

	key := make([]byte, chacha20.KeySize) // 32 bytes for XChaCha20
	if _, err := io.ReadFull(kdf, key); err != nil {
		return nil, err
	}

	return key, nil
}

// DerivePeerPieceNonce deterministically derives a 24-byte XChaCha20 nonce
// uniquely bound to a shard piece's identity (parentShardHash, sequence,
// pieceIndex). All three fields are stored by hosting peers and returned by
// ListSpecialItems, so even a zero-DB server recovery can recompute the exact
// nonce from the peer's metadata.
func DerivePeerPieceNonce(parentShardHash string, sequence uint64, pieceIndex int) []byte {
	h := blake3.New(chacha20.NonceSizeX, nil)
	_, _ = h.Write([]byte("bdr-peer-piece-nonce-v1|"))
	_, _ = h.Write([]byte(parentShardHash))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write([]byte(strconv.FormatUint(sequence, 10)))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write([]byte(strconv.Itoa(pieceIndex)))
	return h.Sum(nil)
}

func newPeerPieceCipher(masterServerKey []byte, peerPubKeyHex string, parentShardHash string, sequence uint64, pieceIndex int) (*chacha20.Cipher, error) {
	key, err := DerivePeerKey(masterServerKey, []byte(peerPubKeyHex))
	if err != nil {
		return nil, err
	}
	nonce := DerivePeerPieceNonce(parentShardHash, sequence, pieceIndex)
	return chacha20.NewUnauthenticatedCipher(key, nonce)
}

// NewPeerCipherReader wraps r in a zero-overhead streaming XChaCha20 cipher
// keyed specifically for peerPubKeyHex and the given piece metadata. Because
// XChaCha20 is a symmetric XOR stream cipher, the same wrapper handles both
// encryption (on upload) and decryption (on download) without altering the
// 256MB piece size or buffering the piece in RAM.
func NewPeerCipherReader(r io.Reader, masterServerKey []byte, peerPubKeyHex string, parentShardHash string, sequence uint64, pieceIndex int) (io.Reader, error) {
	c, err := newPeerPieceCipher(masterServerKey, peerPubKeyHex, parentShardHash, sequence, pieceIndex)
	if err != nil {
		return nil, err
	}
	return cipher.StreamReader{S: c, R: r}, nil
}

// XORPeerPieceBytes encrypts or decrypts an entire piece buffer in place using
// the per-peer XChaCha20 stream cipher.
func XORPeerPieceBytes(data []byte, masterServerKey []byte, peerPubKeyHex string, parentShardHash string, sequence uint64, pieceIndex int) error {
	c, err := newPeerPieceCipher(masterServerKey, peerPubKeyHex, parentShardHash, sequence, pieceIndex)
	if err != nil {
		return err
	}
	c.XORKeyStream(data, data)
	return nil
}

// XORPeerPieceRangeAt encrypts or decrypts a slice starting at an arbitrary
// byte offset within the piece in O(1) time using XChaCha20 block seeking.
// Used to sample 32-byte Proof-of-Storage challenge fingerprints without
// re-encrypting the entire 256MB piece.
func XORPeerPieceRangeAt(data []byte, offset uint64, masterServerKey []byte, peerPubKeyHex string, parentShardHash string, sequence uint64, pieceIndex int) error {
	c, err := newPeerPieceCipher(masterServerKey, peerPubKeyHex, parentShardHash, sequence, pieceIndex)
	if err != nil {
		return err
	}

	const blockSize = 64
	blockCounter := uint32(offset / blockSize)
	intraBlockOffset := int(offset % blockSize)

	c.SetCounter(blockCounter)
	if intraBlockOffset > 0 {
		var discard [blockSize]byte
		c.XORKeyStream(discard[:intraBlockOffset], discard[:intraBlockOffset])
	}
	c.XORKeyStream(data, data)
	return nil
}

// peerEncryptionEnabled reports whether server-side per-peer piece encryption
// is active (true whenever MasterKey is configured, i.e., all production
// server instances).
func (e *Engine) peerEncryptionEnabled() bool {
	return len(e.MasterKey) > 0
}
