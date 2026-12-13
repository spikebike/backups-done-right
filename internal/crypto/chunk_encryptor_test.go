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
