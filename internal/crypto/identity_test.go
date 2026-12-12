package crypto

import (
	"bytes"
	"testing"
)

func TestRecoveryShardMAC(t *testing.T) {
	masterKey := []byte("0123456789abcdef0123456789abcdef")
	otherKey := []byte("fedcba9876543210fedcba9876543210")
	payload := []byte("encrypted-recovery-shard-ciphertext")

	mac := SignRecoveryShard(masterKey, payload)
	if len(mac) != RecoveryMACSize {
		t.Fatalf("expected MAC length %d, got %d", RecoveryMACSize, len(mac))
	}

	// Deterministic for same key + payload
	mac2 := SignRecoveryShard(masterKey, payload)
	if !bytes.Equal(mac, mac2) {
		t.Fatalf("expected deterministic MAC")
	}

	// Valid verification
	if !VerifyRecoveryShard(masterKey, mac, payload) {
		t.Fatalf("expected valid MAC to verify")
	}

	// Wrong key must fail
	if VerifyRecoveryShard(otherKey, mac, payload) {
		t.Fatalf("expected wrong key to fail verification")
	}

	// Tampered payload must fail
	tampered := append([]byte(nil), payload...)
	tampered[0] ^= 0xff
	if VerifyRecoveryShard(masterKey, mac, tampered) {
		t.Fatalf("expected tampered payload to fail verification")
	}

	// Tampered MAC must fail
	badMAC := append([]byte(nil), mac...)
	badMAC[len(badMAC)-1] ^= 0x01
	if VerifyRecoveryShard(masterKey, badMAC, payload) {
		t.Fatalf("expected tampered MAC to fail verification")
	}

	// Truncated MAC must fail
	if VerifyRecoveryShard(masterKey, mac[:32], payload) {
		t.Fatalf("expected truncated MAC to fail verification")
	}
}
