package crypto

import (
	"crypto/cipher"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/tyler-smith/go-bip39"
	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"
	"lukechampine.com/blake3"
)

const (
	// KeySize is the required size for XChaCha20-Poly1305 keys (256 bits)
	KeySize = chacha20poly1305.KeySize
	// NonceSizeX is the size of the XChaCha20 nonce (192 bits)
	NonceSizeX = chacha20poly1305.NonceSizeX
)

var (
	ErrInvalidCiphertext = errors.New("ciphertext too short")
)

// DeriveKey uses Argon2id to derive a 32-byte encryption key from a password.
// In a real deployment, the salt should be generated once randomly and stored
// in the SQLite database or config file.
func DeriveKey(password string, salt []byte) []byte {
	// Argon2id recommended parameters:
	// time: 1 iteration, memory: 64MB, threads: 4, key length: 32 bytes
	return argon2.IDKey([]byte(password), salt, 1, 64*1024, 4, KeySize)
}

// DeriveNonceKey deterministically derives a 32-byte keyed-BLAKE3 nonce key
// from encKey via HKDF-BLAKE3. Domain separation ensures encKey is never
// reused directly as the hash key.
func DeriveNonceKey(encKey []byte) []byte {
	r := hkdf.New(blake3Wrapper, encKey, nil, []byte("p2p-backup-convergent-nonce"))
	nonceKey := make([]byte, KeySize)
	_, _ = io.ReadFull(r, nonceKey)
	return nonceKey
}

// KeyedNonce computes the 24-byte convergent nonce for plaintext using keyed
// BLAKE3 with a domain-separated key derived from encKey. This preserves
// deterministic deduplication for holders of encKey while preventing offline
// file-confirmation attacks by anyone without encKey.
func KeyedNonce(encKey, plaintext []byte) []byte {
	nonceKey := DeriveNonceKey(encKey)
	h := blake3.New(NonceSizeX, nonceKey)
	_, _ = h.Write(plaintext)
	return h.Sum(nil)
}

// GenerateSharedKeyHex generates a random 256-bit shared encryption key
// formatted as a 64-character lowercase hex string for use in crypto.shared_key.
func GenerateSharedKeyHex() (string, error) {
	b := make([]byte, KeySize)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// DeriveSharedKey parses a configured crypto.shared_key into a 32-byte
// encryption key. Accepted formats are:
//   - a 64-character hex-encoded 256-bit key, or
//   - a valid BIP-39 mnemonic phrase (derived via HKDF-BLAKE3).
func DeriveSharedKey(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("shared key is empty")
	}

	// 1. Check for 64-char hex (32 raw bytes)
	if len(trimmed) == KeySize*2 {
		if decoded, err := hex.DecodeString(trimmed); err == nil && len(decoded) == KeySize {
			return decoded, nil
		}
	}

	// 2. Check for a valid BIP-39 mnemonic
	if bip39.IsMnemonicValid(trimmed) {
		seed := bip39.NewSeed(trimmed, "")
		r := hkdf.New(blake3Wrapper, seed, nil, []byte("p2p-backup-shared-encryption"))
		key := make([]byte, KeySize)
		if _, err := io.ReadFull(r, key); err != nil {
			return nil, err
		}
		return key, nil
	}

	return nil, fmt.Errorf("invalid crypto.shared_key: expected a 64-character hex key (generate with 'client gen-shared-key') or a valid BIP-39 mnemonic")
}

// Encrypt secures the plaintext using XChaCha20-Poly1305.
// It uses a 24-byte keyed BLAKE3 hash of the plaintext (keyed via HKDF from
// key) as the nonce, providing domain-scoped Convergent Encryption without
// exposing unkeyed plaintext hashes to untrusted servers or peers.
func Encrypt(key []byte, plaintext []byte) ([]byte, error) {
	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, err
	}

	// Derive 24-byte keyed BLAKE3 convergent nonce
	nonce := KeyedNonce(key, plaintext)

	// Seal appends the encrypted data and authentication tag to the nonce.
	// This means our final byte slice is: [24-byte nonce][encrypted data][16-byte tag]
	ciphertext := aead.Seal(nonce, nonce, plaintext, nil)
	return ciphertext, nil
}

// ChunkEncryptor caches the XChaCha20-Poly1305 AEAD cipher and HKDF-derived
// keyed-BLAKE3 nonce key for a single dataKey so hot loops (CryptoPool,
// client bench) avoid per-chunk HKDF/AEAD setup and compute both the local
// dedup hash and the 24-byte convergent nonce in a single BLAKE3 pass.
// Safe for concurrent use by multiple goroutines.
type ChunkEncryptor struct {
	aead     cipher.AEAD
	nonceKey []byte
}

// NewChunkEncryptor initializes a reusable ChunkEncryptor for key.
func NewChunkEncryptor(key []byte) (*ChunkEncryptor, error) {
	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, err
	}
	return &ChunkEncryptor{
		aead:     aead,
		nonceKey: DeriveNonceKey(key),
	}, nil
}

// KeyedChunkHash computes a 32-byte keyed BLAKE3 hash of chunk using the
// cached domain-separated nonce key. Because BLAKE3 is an XOF, the first
// NonceSizeX (24) bytes are bit-for-bit identical to KeyedNonce(key, chunk).
func (e *ChunkEncryptor) KeyedChunkHash(chunk []byte) [32]byte {
	h := blake3.New(32, e.nonceKey)
	_, _ = h.Write(chunk)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// EncryptWithNonce seals plaintext into dst using a pre-computed 24-byte
// nonce (typically keyedHash[:NonceSizeX] from KeyedChunkHash) without
// re-hashing plaintext or re-initializing AEAD.
func (e *ChunkEncryptor) EncryptWithNonce(plaintext []byte, nonce []byte, dst []byte) ([]byte, error) {
	if len(nonce) != NonceSizeX {
		return nil, fmt.Errorf("invalid nonce length %d (want %d)", len(nonce), NonceSizeX)
	}
	needed := NonceSizeX + len(plaintext) + e.aead.Overhead()
	if cap(dst) >= needed {
		dst = dst[:NonceSizeX]
	} else {
		dst = make([]byte, NonceSizeX, needed)
	}
	copy(dst, nonce)
	return e.aead.Seal(dst, nonce, plaintext, nil), nil
}

// DecryptTo authenticates and decrypts ciphertext into dst using the cached
// XChaCha20-Poly1305 AEAD cipher. When dst has sufficient capacity, its backing
// array is reused without heap allocation. Safe for concurrent use.
func (e *ChunkEncryptor) DecryptTo(ciphertext []byte, dst []byte) ([]byte, error) {
	if len(ciphertext) < NonceSizeX {
		return nil, ErrInvalidCiphertext
	}
	nonce := ciphertext[:NonceSizeX]
	encryptedData := ciphertext[NonceSizeX:]
	plainLen := max(0, len(encryptedData)-e.aead.Overhead())
	if cap(dst) >= plainLen {
		dst = dst[:0]
	} else {
		dst = make([]byte, 0, plainLen)
	}
	return e.aead.Open(dst, nonce, encryptedData, nil)
}

// EncryptTo is like Encrypt but writes into a caller-provided buffer to avoid
// heap allocation. The dst slice is reset to length 0 but its backing array is
// reused when capacity is sufficient. Returns the ciphertext slice (a sub-slice
// of dst's backing array).
func EncryptTo(key []byte, plaintext []byte, dst []byte) ([]byte, error) {
	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, err
	}

	nonce := KeyedNonce(key, plaintext)

	// Total output: nonce (24) + plaintext + poly1305 tag (16)
	needed := NonceSizeX + len(plaintext) + aead.Overhead()

	// Reuse dst's backing array if it has enough capacity
	if cap(dst) >= needed {
		dst = dst[:NonceSizeX]
	} else {
		dst = make([]byte, NonceSizeX, needed)
	}
	copy(dst, nonce)

	// Seal appends encrypted data + tag after the nonce
	ciphertext := aead.Seal(dst, nonce, plaintext, nil)
	return ciphertext, nil
}

// Decrypt extracts the nonce and decrypts the XChaCha20-Poly1305 ciphertext.
func Decrypt(key []byte, ciphertext []byte) ([]byte, error) {
	if len(ciphertext) < NonceSizeX {
		return nil, ErrInvalidCiphertext
	}

	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, err
	}

	// Extract the 24-byte nonce from the beginning
	nonce := ciphertext[:NonceSizeX]
	encryptedData := ciphertext[NonceSizeX:]

	// Open authenticates and decrypts the data
	plaintext, err := aead.Open(nil, nonce, encryptedData, nil)
	if err != nil {
		return nil, err
	}

	return plaintext, nil
}

// Hash generates a 32-byte BLAKE3 checksum for the given data.
// This is used for both plaintext deduplication and encrypted blob addressing.
func Hash(data []byte) []byte {
	hash := blake3.Sum256(data)
	return hash[:]
}

// ReadRand fills the buffer with cryptographically secure random bytes.
func ReadRand(b []byte) (int, error) {
	return rand.Read(b)
}
