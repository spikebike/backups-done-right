package crypto

import (
	"bytes"
	"testing"
)

func TestChunkEncryptorBitForBitCompatibleWithEncrypt(t *testing.T) {
	key := Hash([]byte("chunk-encryptor-test-key"))
	enc, err := NewChunkEncryptor(key)
	if err != nil {
		t.Fatalf("NewChunkEncryptor: %v", err)
	}

	samples := [][]byte{
		{},
		[]byte("short chunk"),
		bytes.Repeat([]byte("0123456789abcdef"), 4096),
	}

	reuseBuf := make([]byte, 0, 128*1024)
	for i, plain := range samples {
		keyedHash := enc.KeyedChunkHash(plain)
		legacyNonce := KeyedNonce(key, plain)
		if !bytes.Equal(keyedHash[:NonceSizeX], legacyNonce) {
			t.Fatalf("sample %d: KeyedChunkHash[:24] != KeyedNonce", i)
		}

		fastCT, err := enc.EncryptWithNonce(plain, keyedHash[:NonceSizeX], reuseBuf)
		if err != nil {
			t.Fatalf("sample %d: EncryptWithNonce: %v", i, err)
		}
		legacyCT, err := Encrypt(key, plain)
		if err != nil {
			t.Fatalf("sample %d: Encrypt: %v", i, err)
		}
		if !bytes.Equal(fastCT, legacyCT) {
			t.Fatalf("sample %d: EncryptWithNonce ciphertext diverged from Encrypt", i)
		}

		dec, err := Decrypt(key, fastCT)
		if err != nil || !bytes.Equal(dec, plain) {
			t.Fatalf("sample %d: Decrypt failed: err=%v", i, err)
		}
	}
}

func TestChunkEncryptorDecryptToReusesBufferAndRejectsTampering(t *testing.T) {
	key := Hash([]byte("chunk-decryptor-test-key"))
	enc, err := NewChunkEncryptor(key)
	if err != nil {
		t.Fatalf("NewChunkEncryptor: %v", err)
	}

	samples := [][]byte{
		{},
		[]byte("short chunk"),
		bytes.Repeat([]byte("abcdef0123456789"), 4096),
	}

	reuseBuf := make([]byte, 0, 128*1024)
	basePtr := &reuseBuf[:1][0]

	for i, plain := range samples {
		ct, err := Encrypt(key, plain)
		if err != nil {
			t.Fatalf("sample %d: Encrypt: %v", i, err)
		}
		got, err := enc.DecryptTo(ct, reuseBuf)
		if err != nil {
			t.Fatalf("sample %d: DecryptTo: %v", i, err)
		}
		if !bytes.Equal(got, plain) {
			t.Fatalf("sample %d: plaintext mismatch", i)
		}
		if len(got) > 0 && &got[0] != basePtr {
			t.Fatalf("sample %d: expected DecryptTo to reuse dst backing array", i)
		}

		// Tampered byte must be rejected by Poly1305.
		tampered := append([]byte(nil), ct...)
		tampered[len(tampered)-1] ^= 0x01
		if _, err := enc.DecryptTo(tampered, reuseBuf); err == nil {
			t.Fatalf("sample %d: expected tampered ciphertext to fail authentication", i)
		}
	}

	if _, err := enc.DecryptTo([]byte("too-short"), reuseBuf); err != ErrInvalidCiphertext {
		t.Fatalf("expected ErrInvalidCiphertext for short input, got %v", err)
	}
	if _, err := enc.DecryptTo(make([]byte, NonceSizeX+4), reuseBuf); err == nil {
		t.Fatalf("expected truncated tag ciphertext to fail authentication")
	}

	// Steady-state DecryptTo with pre-sized dst must perform 0 heap allocations.
	largePlain := bytes.Repeat([]byte("Z"), 64*1024)
	largeCT, err := Encrypt(key, largePlain)
	if err != nil {
		t.Fatalf("Encrypt large: %v", err)
	}
	dst := make([]byte, 0, len(largePlain))
	allocs := testing.AllocsPerRun(50, func() {
		out, err := enc.DecryptTo(largeCT, dst)
		if err != nil || len(out) != len(largePlain) {
			t.Fatalf("DecryptTo failed: len=%d err=%v", len(out), err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run for DecryptTo with reused buffer, got %.1f", allocs)
	}
}
