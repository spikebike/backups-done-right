package crypto

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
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

	mac2 := SignRecoveryShard(masterKey, payload)
	if !bytes.Equal(mac, mac2) {
		t.Fatalf("expected deterministic MAC")
	}

	if !VerifyRecoveryShard(masterKey, mac, payload) {
		t.Fatalf("expected valid MAC to verify")
	}
	if VerifyRecoveryShard(otherKey, mac, payload) {
		t.Fatalf("expected wrong key to fail verification")
	}

	tampered := append([]byte(nil), payload...)
	tampered[0] ^= 0xff
	if VerifyRecoveryShard(masterKey, mac, tampered) {
		t.Fatalf("expected tampered payload to fail verification")
	}

	badMAC := append([]byte(nil), mac...)
	badMAC[len(badMAC)-1] ^= 0x01
	if VerifyRecoveryShard(masterKey, badMAC, payload) {
		t.Fatalf("expected tampered MAC to fail verification")
	}

	if VerifyRecoveryShard(masterKey, mac[:32], payload) {
		t.Fatalf("expected truncated MAC to fail verification")
	}
}

func TestDeterministicHybridP384AndMLDSA87Identity(t *testing.T) {
	mnemonic, err := GenerateMnemonic()
	if err != nil {
		t.Fatalf("GenerateMnemonic failed: %v", err)
	}

	// 1. Deterministic P-384 + ML-DSA-87 derivation
	id1, err := DeriveIdentity(mnemonic, true)
	if err != nil {
		t.Fatalf("DeriveIdentity(1) failed: %v", err)
	}
	id2, err := DeriveIdentity(mnemonic, true)
	if err != nil {
		t.Fatalf("DeriveIdentity(2) failed: %v", err)
	}

	ecKey, ok := id1.TLSCert.PrivateKey.(*ecdsa.PrivateKey)
	if !ok || ecKey.Curve != elliptic.P384() {
		t.Fatalf("expected *ecdsa.PrivateKey on P-384, got %T", id1.TLSCert.PrivateKey)
	}
	pqKey, ok := id1.PQTLSCert.PrivateKey.(*mldsa.PrivateKey)
	if !ok || pqKey.PublicKey().Parameters() != mldsa.MLDSA87() {
		t.Fatalf("expected *mldsa.PrivateKey with ML-DSA-87, got %T", id1.PQTLSCert.PrivateKey)
	}
	if id1.PubKeyHex != id2.PubKeyHex {
		t.Fatalf("P-384 identity not deterministic: %s vs %s", id1.PubKeyHex, id2.PubKeyHex)
	}
	if id1.PQKeyFingerprint != id2.PQKeyFingerprint {
		t.Fatalf("ML-DSA-87 fingerprint not deterministic: %s vs %s", id1.PQKeyFingerprint, id2.PQKeyFingerprint)
	}
	if len(id1.PQKeyFingerprint) != PQKeyFingerprintHexLen {
		t.Fatalf("expected 64-char hex PQ fingerprint, got len %d", len(id1.PQKeyFingerprint))
	}
	if err := id1.PQTLSCert.Leaf.CheckSignatureFrom(id1.PQTLSCert.Leaf); err != nil {
		t.Fatalf("ML-DSA-87 self-signed certificate verification failed: %v", err)
	}

	// 2. Round-trip P-384 PeerID (PKIX hex and libp2p protobuf hex)
	pidP384, err := peer.IDFromPrivateKey(id1.Libp2pPrivKey)
	if err != nil {
		t.Fatalf("IDFromPrivateKey(P-384): %v", err)
	}
	roundTripP384, err := PeerIDFromPubKeyHex(id1.PubKeyHex)
	if err != nil || roundTripP384 != pidP384 {
		t.Fatalf("P-384 PeerID round-trip failed: got %s, want %s (err=%v)", roundTripP384, pidP384, err)
	}

	pbBytes, err := libp2pcrypto.MarshalPublicKey(id1.Libp2pPrivKey.GetPublic())
	if err != nil {
		t.Fatalf("MarshalPublicKey: %v", err)
	}
	pidFromPB, err := PeerIDFromPubKeyHex(hex.EncodeToString(pbBytes))
	if err != nil || pidFromPB != pidP384 {
		t.Fatalf("protobuf PeerID round-trip failed: got %s, want %s (err=%v)", pidFromPB, pidP384, err)
	}

	// 3. Zero downgrade: Ed25519 and P-256 keys MUST be rejected
	edPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}
	edPKIX, _ := x509.MarshalPKIXPublicKey(edPub)
	if _, err := PeerIDFromPubKeyHex(hex.EncodeToString(edPKIX)); err == nil {
		t.Fatalf("expected Ed25519 PKIX public key to be rejected")
	}
	if _, err := PeerIDFromPubKeyHex(hex.EncodeToString(edPub)); err == nil {
		t.Fatalf("expected raw Ed25519 public key to be rejected")
	}
	lpEdPub, _ := libp2pcrypto.UnmarshalEd25519PublicKey(edPub)
	if _, err := PubKeyHexFromLibp2p(lpEdPub); err == nil {
		t.Fatalf("expected PubKeyHexFromLibp2p to reject Ed25519 key")
	}

	p256Priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey(P-256): %v", err)
	}
	p256PKIX, _ := x509.MarshalPKIXPublicKey(&p256Priv.PublicKey)
	if _, err := PeerIDFromPubKeyHex(hex.EncodeToString(p256PKIX)); err == nil {
		t.Fatalf("expected ECDSA P-256 PKIX public key to be rejected")
	}
	_, lpP256Pub, _ := libp2pcrypto.ECDSAKeyPairFromKey(p256Priv)
	if _, err := PubKeyHexFromLibp2p(lpP256Pub); err == nil {
		t.Fatalf("expected PubKeyHexFromLibp2p to reject ECDSA P-256 key")
	}
}
