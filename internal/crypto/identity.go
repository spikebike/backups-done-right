package crypto

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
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

	// IdentityKeyTypeP384 selects deterministic ECDSA P-384 node identities
	// (default, aligned with CNSA 2.0 192-bit classical floor).
	IdentityKeyTypeP384 = "p384"

	// IdentityKeyTypeEd25519 selects legacy deterministic Ed25519 node identities
	// for backwards compatibility during rolling upgrades.
	IdentityKeyTypeEd25519 = "ed25519"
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

// GenerateMnemonic creates a new 24-word recovery phrase.
func GenerateMnemonic() (string, error) {
	entropy, err := bip39.NewEntropy(256)
	if err != nil {
		return "", err
	}
	return bip39.NewMnemonic(entropy)
}

// DerivedIdentity holds the deterministic keys generated from a mnemonic.
type DerivedIdentity struct {
	TLSCert       tls.Certificate
	MasterKey     []byte
	Libp2pPrivKey libp2pcrypto.PrivKey
	PubKeyHex     string
	KeyType       string
}

// DeriveIdentity generates deterministic node identity keys (defaulting to
// ECDSA P-384) and a 256-bit MasterKey from a BIP-39 mnemonic.
func DeriveIdentity(mnemonic string, isServer bool) (*DerivedIdentity, error) {
	return DeriveIdentityWithType(mnemonic, isServer, IdentityKeyTypeP384)
}

// DeriveIdentityWithType generates deterministic node identity keys of the
// requested keyType ("p384" or "ed25519"; empty defaults to "p384") and a
// 256-bit MasterKey from a BIP-39 mnemonic. Note that MasterKey derivation is
// independent of keyType so encrypted backups remain readable across identity
// key migrations.
func DeriveIdentityWithType(mnemonic string, isServer bool, keyType string) (*DerivedIdentity, error) {
	if !bip39.IsMnemonicValid(mnemonic) {
		return nil, fmt.Errorf("invalid mnemonic")
	}

	kt := strings.ToLower(strings.TrimSpace(keyType))
	if kt == "" {
		kt = IdentityKeyTypeP384
	}

	// 1. Generate Seed from Mnemonic
	seed := bip39.NewSeed(mnemonic, "")

	// 2. Derive Master Encryption Key (independent of identity key type)
	masterKeyReader := hkdf.New(blake3Wrapper, seed, nil, []byte("p2p-backup-master-encryption"))
	masterKey := make([]byte, 32)
	if _, err := io.ReadFull(masterKeyReader, masterKey); err != nil {
		return nil, err
	}

	// 3. Derive Identity Private Key (P-384 default or legacy Ed25519)
	var stdPrivKey crypto.Signer
	var libp2pPrivKey libp2pcrypto.PrivKey
	var err error

	switch kt {
	case IdentityKeyTypeP384:
		ecdsaPriv, err := deriveDeterministicP384Key(seed)
		if err != nil {
			return nil, fmt.Errorf("failed to derive P-384 identity: %w", err)
		}
		stdPrivKey = ecdsaPriv
		libp2pPrivKey, _, err = libp2pcrypto.ECDSAKeyPairFromKey(ecdsaPriv)
		if err != nil {
			return nil, fmt.Errorf("failed to convert P-384 key to libp2p key: %w", err)
		}

	case IdentityKeyTypeEd25519:
		tlsSeedReader := hkdf.New(blake3Wrapper, seed, nil, []byte("p2p-backup-tls-identity"))
		tlsSeed := make([]byte, 32)
		if _, err := io.ReadFull(tlsSeedReader, tlsSeed); err != nil {
			return nil, err
		}
		edPriv := ed25519.NewKeyFromSeed(tlsSeed)
		stdPrivKey = edPriv
		libp2pPrivKey, err = Libp2pKeyFromEd25519(edPriv)
		if err != nil {
			return nil, fmt.Errorf("failed to convert Ed25519 key to libp2p key: %w", err)
		}

	default:
		return nil, fmt.Errorf("unsupported identity_key_type %q (supported: %q, %q)", keyType, IdentityKeyTypeP384, IdentityKeyTypeEd25519)
	}

	pubKeyHex, err := PubKeyHexFromLibp2p(libp2pPrivKey.GetPublic())
	if err != nil {
		return nil, fmt.Errorf("failed to encode public key hex: %w", err)
	}

	// 4. Create a Self-Signed TLS Certificate (retained for compatibility/inspection)
	commonName := "P2P-Backup-Client"
	if isServer {
		commonName = "P2P-Backup-Server"
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().Unix()),
		Subject: pkix.Name{
			CommonName: commonName,
		},
		NotBefore:             time.Now().Add(-1 * time.Hour),
		NotAfter:              time.Now().Add(100 * 365 * 24 * time.Hour), // 100 years
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}

	certBytes, err := x509.CreateCertificate(rand.Reader, &template, &template, stdPrivKey.Public(), stdPrivKey)
	if err != nil {
		return nil, fmt.Errorf("failed to create certificate: %w", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certBytes})
	privBytes, err := x509.MarshalPKCS8PrivateKey(stdPrivKey)
	if err != nil {
		return nil, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privBytes})

	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, err
	}

	return &DerivedIdentity{
		TLSCert:       tlsCert,
		MasterKey:     masterKey,
		Libp2pPrivKey: libp2pPrivKey,
		PubKeyHex:     pubKeyHex,
		KeyType:       kt,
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
