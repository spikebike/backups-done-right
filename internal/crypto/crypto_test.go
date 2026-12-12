package crypto

import (
	"bytes"
	"strings"
	"testing"

	"golang.org/x/crypto/chacha20poly1305"
)

func TestKeyedConvergentEncryption(t *testing.T) {
	keyA := []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	keyB := []byte("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	plaintext := []byte("sensitive document content for convergent encryption test")

	ctA1, err := Encrypt(keyA, plaintext)
	if err != nil {
		t.Fatalf("Encrypt(keyA) failed: %v", err)
	}
	ctA2, err := EncryptTo(keyA, plaintext, make([]byte, 0, len(plaintext)+64))
	if err != nil {
		t.Fatalf("EncryptTo(keyA) failed: %v", err)
	}

	// Deterministic within the same key (preserves deduplication)
	if !bytes.Equal(ctA1, ctA2) {
		t.Fatalf("Encrypt and EncryptTo produced different ciphertexts for the same key and plaintext")
	}

	// Nonce must NOT equal unkeyed BLAKE3(plaintext)[:24]
	unkeyedNonce := Hash(plaintext)[:NonceSizeX]
	if bytes.Equal(ctA1[:NonceSizeX], unkeyedNonce) {
		t.Fatalf("nonce matched unkeyed BLAKE3(plaintext)[:24]; keyed BLAKE3 was not used")
	}

	// Different keys must produce different nonces and ciphertexts (no cross-key leakage)
	ctB, err := Encrypt(keyB, plaintext)
	if err != nil {
		t.Fatalf("Encrypt(keyB) failed: %v", err)
	}
	if bytes.Equal(ctA1[:NonceSizeX], ctB[:NonceSizeX]) {
		t.Fatalf("different keys produced identical nonces for the same plaintext")
	}
	if bytes.Equal(ctA1, ctB) {
		t.Fatalf("different keys produced identical ciphertexts")
	}

	// Round-trip decryption
	decA, err := Decrypt(keyA, ctA1)
	if err != nil {
		t.Fatalf("Decrypt(keyA) failed: %v", err)
	}
	if !bytes.Equal(decA, plaintext) {
		t.Fatalf("decrypted plaintext mismatch")
	}

	decB, err := Decrypt(keyB, ctB)
	if err != nil {
		t.Fatalf("Decrypt(keyB) failed: %v", err)
	}
	if !bytes.Equal(decB, plaintext) {
		t.Fatalf("decrypted plaintext mismatch for keyB")
	}

	// Backwards compatibility: legacy ciphertext using unkeyed BLAKE3 nonce must still decrypt
	aead, err := chacha20poly1305.NewX(keyA)
	if err != nil {
		t.Fatalf("chacha20poly1305.NewX failed: %v", err)
	}
	legacyCT := aead.Seal(append([]byte(nil), unkeyedNonce...), unkeyedNonce, plaintext, nil)
	decLegacy, err := Decrypt(keyA, legacyCT)
	if err != nil {
		t.Fatalf("Decrypt failed on legacy unkeyed-nonce ciphertext: %v", err)
	}
	if !bytes.Equal(decLegacy, plaintext) {
		t.Fatalf("legacy decrypted plaintext mismatch")
	}
}

func TestDeriveSharedKey(t *testing.T) {
	// 1. Random 64-char hex key
	hexKey, err := GenerateSharedKeyHex()
	if err != nil {
		t.Fatalf("GenerateSharedKeyHex failed: %v", err)
	}
	if len(hexKey) != KeySize*2 {
		t.Fatalf("expected hex key length %d, got %d", KeySize*2, len(hexKey))
	}

	k1, err := DeriveSharedKey(hexKey)
	if err != nil {
		t.Fatalf("DeriveSharedKey(hex) failed: %v", err)
	}
	k2, err := DeriveSharedKey("  " + strings.ToUpper(hexKey) + "\n")
	if err != nil {
		t.Fatalf("DeriveSharedKey(trimmed upper hex) failed: %v", err)
	}
	if len(k1) != KeySize || !bytes.Equal(k1, k2) {
		t.Fatalf("expected deterministic 32-byte key from hex")
	}

	// 2. Valid BIP-39 mnemonic
	mnemonic, err := GenerateMnemonic()
	if err != nil {
		t.Fatalf("GenerateMnemonic failed: %v", err)
	}
	mk1, err := DeriveSharedKey(mnemonic)
	if err != nil {
		t.Fatalf("DeriveSharedKey(mnemonic) failed: %v", err)
	}
	mk2, err := DeriveSharedKey(mnemonic)
	if err != nil {
		t.Fatalf("DeriveSharedKey(mnemonic) second call failed: %v", err)
	}
	if len(mk1) != KeySize || !bytes.Equal(mk1, mk2) {
		t.Fatalf("expected deterministic 32-byte key from mnemonic")
	}

	// Ensure shared key derived from a mnemonic is domain-separated from DeriveIdentity's MasterKey
	id, err := DeriveIdentity(mnemonic, false)
	if err != nil {
		t.Fatalf("DeriveIdentity failed: %v", err)
	}
	if bytes.Equal(mk1, id.MasterKey) {
		t.Fatalf("shared key should be domain-separated from identity MasterKey")
	}

	// 3. Invalid inputs must be rejected
	for _, bad := range []string{"", "   ", "password123", "deadbeef", "not a valid bip39 mnemonic phrase"} {
		if _, err := DeriveSharedKey(bad); err == nil {
			t.Fatalf("expected DeriveSharedKey(%q) to fail, but it succeeded", bad)
		}
	}
}
