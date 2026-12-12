package crypto

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"encoding/hex"
	"testing"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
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

func TestDeterministicP384AndEd25519Identities(t *testing.T) {
	mnemonic, err := GenerateMnemonic()
	if err != nil {
		t.Fatalf("GenerateMnemonic failed: %v", err)
	}

	// 1. Default DeriveIdentity must produce deterministic ECDSA P-384
	id1, err := DeriveIdentity(mnemonic, true)
	if err != nil {
		t.Fatalf("DeriveIdentity(1) failed: %v", err)
	}
	id2, err := DeriveIdentity(mnemonic, true)
	if err != nil {
		t.Fatalf("DeriveIdentity(2) failed: %v", err)
	}

	if id1.KeyType != IdentityKeyTypeP384 {
		t.Fatalf("expected default key type %q, got %q", IdentityKeyTypeP384, id1.KeyType)
	}
	ecKey, ok := id1.TLSCert.PrivateKey.(*ecdsa.PrivateKey)
	if !ok || ecKey.Curve != elliptic.P384() {
		t.Fatalf("expected *ecdsa.PrivateKey on P-384, got %T", id1.TLSCert.PrivateKey)
	}
	if id1.PubKeyHex != id2.PubKeyHex {
		t.Fatalf("P-384 identity not deterministic: %s vs %s", id1.PubKeyHex, id2.PubKeyHex)
	}

	pidP384, err := peer.IDFromPrivateKey(id1.Libp2pPrivKey)
	if err != nil {
		t.Fatalf("IDFromPrivateKey(P-384): %v", err)
	}
	roundTripP384, err := PeerIDFromPubKeyHex(id1.PubKeyHex)
	if err != nil {
		t.Fatalf("PeerIDFromPubKeyHex(P-384): %v", err)
	}
	if roundTripP384 != pidP384 {
		t.Fatalf("P-384 PeerID round-trip mismatch: got %s, want %s", roundTripP384, pidP384)
	}

	// Also verify self-describing libp2p protobuf hex parsing works for P-384
	pbBytes, err := libp2pcrypto.MarshalPublicKey(id1.Libp2pPrivKey.GetPublic())
	if err != nil {
		t.Fatalf("MarshalPublicKey: %v", err)
	}
	pidFromPB, err := PeerIDFromPubKeyHex(hex.EncodeToString(pbBytes))
	if err != nil {
		t.Fatalf("PeerIDFromPubKeyHex(protobuf): %v", err)
	}
	if pidFromPB != pidP384 {
		t.Fatalf("protobuf PeerID mismatch: got %s, want %s", pidFromPB, pidP384)
	}

	// 2. Legacy Ed25519 opt-in must remain deterministic and preserve the exact same MasterKey
	edID, err := DeriveIdentityWithType(mnemonic, true, IdentityKeyTypeEd25519)
	if err != nil {
		t.Fatalf("DeriveIdentityWithType(ed25519) failed: %v", err)
	}
	if _, ok := edID.TLSCert.PrivateKey.(ed25519.PrivateKey); !ok {
		t.Fatalf("expected ed25519.PrivateKey, got %T", edID.TLSCert.PrivateKey)
	}
	if !bytes.Equal(id1.MasterKey, edID.MasterKey) {
		t.Fatalf("MasterKey changed between P-384 and Ed25519 identity types (would break existing backups!)")
	}

	pidEd, err := peer.IDFromPrivateKey(edID.Libp2pPrivKey)
	if err != nil {
		t.Fatalf("IDFromPrivateKey(Ed25519): %v", err)
	}
	roundTripEd, err := PeerIDFromPubKeyHex(edID.PubKeyHex)
	if err != nil {
		t.Fatalf("PeerIDFromPubKeyHex(Ed25519): %v", err)
	}
	if roundTripEd != pidEd {
		t.Fatalf("Ed25519 PeerID round-trip mismatch: got %s, want %s", roundTripEd, pidEd)
	}

	// Legacy raw 32-byte Ed25519 hex must still parse
	rawEd, _ := edID.Libp2pPrivKey.GetPublic().Raw()
	pidFromRawEd, err := PeerIDFromPubKeyHex(hex.EncodeToString(rawEd))
	if err != nil || pidFromRawEd != pidEd {
		t.Fatalf("legacy raw Ed25519 PeerID parse failed: pid=%s err=%v", pidFromRawEd, err)
	}

	// 3. Unsupported key type must fail cleanly
	if _, err := DeriveIdentityWithType(mnemonic, true, "p256"); err == nil {
		t.Fatalf("expected unsupported key type 'p256' to fail")
	}
}
