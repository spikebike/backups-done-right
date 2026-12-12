package crypto

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"hash"
	"io"
	"math/big"
	"strings"
	"time"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/tyler-smith/go-bip39"
	"golang.org/x/crypto/hkdf"
	"lukechampine.com/blake3"
)

const (
	// RecoveryMACSize is the byte length of the keyed BLAKE3 MAC prepended to
	// recovery shards (512-bit tag).
	RecoveryMACSize = 64

	// PQKeyFingerprintHexLen is the hex length of a 32-byte BLAKE3-256
	// fingerprint of an ML-DSA-87 public key.
	PQKeyFingerprintHexLen = 64
)

func blake3Wrapper() hash.Hash {
	return blake3.New(32, nil)
}

// DeriveRecoveryMACKey deterministically derives a 32-byte symmetric MAC key
// from masterKey via HKDF-BLAKE3 for authenticating recovery shards.
func DeriveRecoveryMACKey(masterKey []byte) []byte {
	macKeyReader := hkdf.New(blake3Wrapper, masterKey, nil, []byte("p2p-backup-recovery-mac"))
	macKey := make([]byte, 32)
	_, _ = io.ReadFull(macKeyReader, macKey)
	return macKey
}

// SignRecoveryShard computes a 64-byte keyed BLAKE3 MAC over data using a key
// derived from masterKey. Recovery shards are self-verified by the holder of
// masterKey, so a symmetric MAC provides post-quantum integrity without
// relying on 256-bit elliptic-curve signatures.
func SignRecoveryShard(masterKey, data []byte) []byte {
	macKey := DeriveRecoveryMACKey(masterKey)
	h := blake3.New(RecoveryMACSize, macKey)
	_, _ = h.Write(data)
	return h.Sum(nil)
}

// VerifyRecoveryShard verifies a recovery shard's 64-byte keyed BLAKE3 MAC in
// constant time.
func VerifyRecoveryShard(masterKey, mac, data []byte) bool {
	if len(mac) != RecoveryMACSize {
		return false
	}
	expected := SignRecoveryShard(masterKey, data)
	return subtle.ConstantTimeCompare(mac, expected) == 1
}

// PQPubKeyFingerprint returns the canonical 64-character lowercase hex
// BLAKE3-256 fingerprint of an ML-DSA-87 public key.
func PQPubKeyFingerprint(pub *mldsa.PublicKey) string {
	sum := blake3.Sum256(pub.Bytes())
	return hex.EncodeToString(sum[:])
}

// GenerateMnemonic creates a new 24-word recovery phrase.
func GenerateMnemonic() (string, error) {
	entropy, err := bip39.NewEntropy(256)
	if err != nil {
		return "", err
	}
	return bip39.NewMnemonic(entropy)
}

// DerivedIdentity holds the deterministic hybrid classical (ECDSA P-384) and
// post-quantum (ML-DSA-87) identity keys plus the 256-bit MasterKey derived
// from a single BIP-39 mnemonic.
type DerivedIdentity struct {
	TLSCert          tls.Certificate      // Self-signed ECDSA P-384 cert
	PQTLSCert        tls.Certificate      // Self-signed ML-DSA-87 cert for inner PQ-TLS 1.3
	MasterKey        []byte               // 256-bit symmetric master key
	Libp2pPrivKey    libp2pcrypto.PrivKey // ECDSA P-384 libp2p identity key
	PubKeyHex        string               // Canonical PKIX hex of ECDSA P-384 public key
	PQKeyFingerprint string               // 64-char hex BLAKE3-256 fingerprint of ML-DSA-87 public key
}

// HostCredentials holds the derived per-host identity and group dedup key
// generated from a Group/Fleet Root Mnemonic + host identifier.
// Only HostKeyHex and DedupKeyHex are deployed to the managed host; the group
// mnemonic remains strictly in the admin's vault.
type HostCredentials struct {
	HostID      string           // Normalized host identifier (lowercase, trimmed)
	HostKeyHex  string           // 64-char hex 32-byte per-host seed (put in client.yaml host_key)
	DedupKeyHex string           // 64-char hex 32-byte group dedup key (put in client.yaml crypto.shared_key)
	Identity    *DerivedIdentity // Unique per-host P-384 + ML-DSA-87 identity and private backup.db MasterKey
	DataKey     []byte           // 32-byte group dedup encryption key
}

// NormalizeHostID canonicalizes a host name/identifier for deterministic key
// derivation (trimmed, lowercase, no control characters).
func NormalizeHostID(hostID string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(hostID))
	if norm == "" {
		return "", fmt.Errorf("host identifier cannot be empty")
	}
	if strings.ContainsAny(norm, "\x00\r\n") {
		return "", fmt.Errorf("host identifier contains invalid control characters")
	}
	return norm, nil
}

// DeriveGroupDedupKey deterministically derives the 256-bit cross-host
// deduplication key shared by all hosts provisioned under groupMnemonic.
func DeriveGroupDedupKey(groupMnemonic string) ([]byte, string, error) {
	if !bip39.IsMnemonicValid(groupMnemonic) {
		return nil, "", fmt.Errorf("invalid group mnemonic")
	}
	seed := bip39.NewSeed(groupMnemonic, "")
	r := hkdf.New(blake3Wrapper, seed, nil, []byte("p2p-backup-group-dedup-v1"))
	key := make([]byte, KeySize)
	if _, err := io.ReadFull(r, key); err != nil {
		return nil, "", err
	}
	return key, hex.EncodeToString(key), nil
}

// DeriveHostSeed deterministically derives a one-way 256-bit per-host seed from
// groupMnemonic + hostID. Knowing a host's seed reveals neither groupMnemonic
// nor any other host's seed.
func DeriveHostSeed(groupMnemonic, hostID string) ([]byte, string, error) {
	if !bip39.IsMnemonicValid(groupMnemonic) {
		return nil, "", fmt.Errorf("invalid group mnemonic")
	}
	normHost, err := NormalizeHostID(hostID)
	if err != nil {
		return nil, "", err
	}
	seed := bip39.NewSeed(groupMnemonic, "")
	r := hkdf.New(blake3Wrapper, seed, nil, []byte("p2p-backup-host-seed-v1:"+normHost))
	hostSeed := make([]byte, 32)
	if _, err := io.ReadFull(r, hostSeed); err != nil {
		return nil, "", err
	}
	return hostSeed, hex.EncodeToString(hostSeed), nil
}

// DeriveIdentityFromHostKey derives a managed host's full P-384 + ML-DSA-87 +
// private MasterKey identity from its 64-character hex host_key.
func DeriveIdentityFromHostKey(hostKeyHex string) (*DerivedIdentity, error) {
	trimmed := strings.TrimSpace(hostKeyHex)
	if len(trimmed) != 64 {
		return nil, fmt.Errorf("invalid host_key: expected 64-character hex string")
	}
	hostSeed, err := hex.DecodeString(trimmed)
	if err != nil || len(hostSeed) != 32 {
		return nil, fmt.Errorf("invalid host_key hex: %w", err)
	}
	return deriveIdentityFromSeed(hostSeed, false)
}

// DeriveHostCredentials derives the complete per-host identity and shared group
// deduplication key for hostID under groupMnemonic.
func DeriveHostCredentials(groupMnemonic, hostID string) (*HostCredentials, error) {
	normHost, err := NormalizeHostID(hostID)
	if err != nil {
		return nil, err
	}
	hostSeed, hostKeyHex, err := DeriveHostSeed(groupMnemonic, normHost)
	if err != nil {
		return nil, err
	}
	id, err := deriveIdentityFromSeed(hostSeed, false)
	if err != nil {
		return nil, err
	}
	dataKey, dedupKeyHex, err := DeriveGroupDedupKey(groupMnemonic)
	if err != nil {
		return nil, err
	}
	return &HostCredentials{
		HostID:      normHost,
		HostKeyHex:  hostKeyHex,
		DedupKeyHex: dedupKeyHex,
		Identity:    id,
		DataKey:     dataKey,
	}, nil
}

// DeriveIdentity deterministically derives:
//  1. A 256-bit MasterKey (HKDF-BLAKE3),
//  2. An ECDSA P-384 libp2p identity key (FIPS 186-5 Appendix A.2.2), and
//  3. An ML-DSA-87 (FIPS 204) post-quantum identity key & TLS 1.3 certificate.
func DeriveIdentity(mnemonic string, isServer bool) (*DerivedIdentity, error) {
	if !bip39.IsMnemonicValid(mnemonic) {
		return nil, fmt.Errorf("invalid mnemonic")
	}

	// 1. Generate Seed from Mnemonic
	seed := bip39.NewSeed(mnemonic, "")
	return deriveIdentityFromSeed(seed, isServer)
}

func deriveIdentityFromSeed(seed []byte, isServer bool) (*DerivedIdentity, error) {

	// 2. Derive Master Encryption Key
	masterKeyReader := hkdf.New(blake3Wrapper, seed, nil, []byte("p2p-backup-master-encryption"))
	masterKey := make([]byte, 32)
	if _, err := io.ReadFull(masterKeyReader, masterKey); err != nil {
		return nil, err
	}

	// 3. Derive Outer ECDSA P-384 Identity Key (no Ed25519 / P-256 downgrade)
	ecdsaPriv, err := deriveDeterministicP384Key(seed)
	if err != nil {
		return nil, fmt.Errorf("failed to derive P-384 identity: %w", err)
	}
	libp2pPrivKey, _, err := libp2pcrypto.ECDSAKeyPairFromKey(ecdsaPriv)
	if err != nil {
		return nil, fmt.Errorf("failed to convert P-384 key to libp2p key: %w", err)
	}
	pubKeyHex, err := PubKeyHexFromLibp2p(libp2pPrivKey.GetPublic())
	if err != nil {
		return nil, fmt.Errorf("failed to encode P-384 public key hex: %w", err)
	}

	// 4. Derive Inner ML-DSA-87 Post-Quantum Identity Key (FIPS 204)
	mldsaSeedReader := hkdf.New(blake3Wrapper, seed, nil, []byte("p2p-backup-mldsa87-identity-v1"))
	mldsaSeed := make([]byte, mldsa.PrivateKeySize) // 32 bytes
	if _, err := io.ReadFull(mldsaSeedReader, mldsaSeed); err != nil {
		return nil, err
	}
	mldsaPriv, err := mldsa.NewPrivateKey(mldsa.MLDSA87(), mldsaSeed)
	if err != nil {
		return nil, fmt.Errorf("failed to derive ML-DSA-87 identity: %w", err)
	}
	pqFingerprint := PQPubKeyFingerprint(mldsaPriv.PublicKey())

	// 5. Build self-signed certificates for P-384 (compat/inspection) and ML-DSA-87 (inner PQ-TLS 1.3)
	commonName := "P2P-Backup-Client"
	if isServer {
		commonName = "P2P-Backup-Server"
	}

	baseTemplate := func() x509.Certificate {
		return x509.Certificate{
			SerialNumber: big.NewInt(time.Now().Unix()),
			Subject: pkix.Name{
				CommonName: commonName,
			},
			NotBefore:             time.Now().Add(-1 * time.Hour),
			NotAfter:              time.Now().Add(100 * 365 * 24 * time.Hour),
			KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
			ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			BasicConstraintsValid: true,
			IsCA:                  true,
		}
	}

	p384Tmpl := baseTemplate()
	p384CertDER, err := x509.CreateCertificate(rand.Reader, &p384Tmpl, &p384Tmpl, ecdsaPriv.Public(), ecdsaPriv)
	if err != nil {
		return nil, fmt.Errorf("failed to create P-384 certificate: %w", err)
	}
	p384CertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p384CertDER})
	p384PrivBytes, err := x509.MarshalPKCS8PrivateKey(ecdsaPriv)
	if err != nil {
		return nil, err
	}
	p384KeyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: p384PrivBytes})
	tlsCert, err := tls.X509KeyPair(p384CertPEM, p384KeyPEM)
	if err != nil {
		return nil, err
	}

	pqTmpl := baseTemplate()
	pqCertDER, err := x509.CreateCertificate(rand.Reader, &pqTmpl, &pqTmpl, mldsaPriv.PublicKey(), mldsaPriv)
	if err != nil {
		return nil, fmt.Errorf("failed to create ML-DSA-87 certificate: %w", err)
	}
	pqLeaf, err := x509.ParseCertificate(pqCertDER)
	if err != nil {
		return nil, fmt.Errorf("failed to parse ML-DSA-87 certificate: %w", err)
	}
	pqTLSCert := tls.Certificate{
		Certificate: [][]byte{pqCertDER},
		PrivateKey:  mldsaPriv,
		Leaf:        pqLeaf,
	}

	return &DerivedIdentity{
		TLSCert:          tlsCert,
		PQTLSCert:        pqTLSCert,
		MasterKey:        masterKey,
		Libp2pPrivKey:    libp2pPrivKey,
		PubKeyHex:        pubKeyHex,
		PQKeyFingerprint: pqFingerprint,
	}, nil
}

// deriveDeterministicP384Key derives a deterministic NIST P-384 ECDSA private
// key from seed per FIPS 186-5 Appendix A.2.2 ("Extra Random Bits"):
// expand 64 uniform bytes (512 bits = 384 + 128 extra bits) via HKDF-BLAKE3
// and compute d = (c mod (N - 1)) + 1. This guarantees uniform distribution
// within 2^-128 and stability across Go versions and platforms.
func deriveDeterministicP384Key(seed []byte) (*ecdsa.PrivateKey, error) {
	kdf := hkdf.New(blake3Wrapper, seed, nil, []byte("p2p-backup-p384-identity-v1"))
	raw := make([]byte, 64) // 512 bits (>= 384 + 64 per FIPS 186-5 A.2.2)
	if _, err := io.ReadFull(kdf, raw); err != nil {
		return nil, err
	}

	curve := elliptic.P384()
	nMinusOne := new(big.Int).Sub(curve.Params().N, big.NewInt(1))
	c := new(big.Int).SetBytes(raw)
	d := new(big.Int).Mod(c, nMinusOne)
	d.Add(d, big.NewInt(1))

	dBytes := make([]byte, (curve.Params().BitSize+7)/8) // 48 bytes for P-384
	d.FillBytes(dBytes)

	return ecdsa.ParseRawPrivateKey(curve, dBytes)
}
