package crypto

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/hex"
	"fmt"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// Libp2pKeyFromEd25519 converts a standard Go ed25519 private key to a libp2p private key.
func Libp2pKeyFromEd25519(priv ed25519.PrivateKey) (libp2pcrypto.PrivKey, error) {
	return libp2pcrypto.UnmarshalEd25519PrivateKey(priv)
}

// PubKeyFromHex parses a hex-encoded public key into a libp2p PubKey.
// It supports:
//  1. Standard X.509 PKIX DER (ECDSA P-256/P-384/P-521, Ed25519) — BDR's canonical format
//  2. Self-describing libp2p protobuf MarshalPublicKey bytes (future-proof for PQ keys)
//  3. Legacy raw 32-byte Ed25519 public keys
func PubKeyFromHex(pubKeyHex string) (libp2pcrypto.PubKey, error) {
	pubKeyBytes, err := hex.DecodeString(pubKeyHex)
	if err != nil {
		return nil, fmt.Errorf("invalid public key hex: %w", err)
	}

	// 1. Standard X.509 PKIX SubjectPublicKeyInfo (self-describing OID for ECDSA/Ed25519/etc.)
	if parsedKey, err := x509.ParsePKIXPublicKey(pubKeyBytes); err == nil {
		switch k := parsedKey.(type) {
		case *ecdsa.PublicKey:
			return libp2pcrypto.ECDSAPublicKeyFromPubKey(*k)
		case ed25519.PublicKey:
			return libp2pcrypto.UnmarshalEd25519PublicKey(k)
		}
	}

	// 2. Self-describing libp2p protobuf public key (supports any libp2p KeyType)
	if lpKey, err := libp2pcrypto.UnmarshalPublicKey(pubKeyBytes); err == nil {
		return lpKey, nil
	}

	// 3. Legacy raw 32-byte Ed25519 public key
	if len(pubKeyBytes) == ed25519.PublicKeySize {
		return libp2pcrypto.UnmarshalEd25519PublicKey(pubKeyBytes)
	}

	return nil, fmt.Errorf("failed to unmarshal public key (len=%d): unsupported key format", len(pubKeyBytes))
}

// PeerIDFromPubKeyHex converts a hex-encoded public key (ECDSA P-384, Ed25519,
// or self-describing libp2p protobuf) into a libp2p peer.ID.
func PeerIDFromPubKeyHex(pubKeyHex string) (peer.ID, error) {
	libp2pPubKey, err := PubKeyFromHex(pubKeyHex)
	if err != nil {
		return "", err
	}
	return peer.IDFromPublicKey(libp2pPubKey)
}

// PubKeyHexFromLibp2p encodes a libp2p public key into BDR's canonical hex
// representation: X.509 PKIX DER for ECDSA and Ed25519 (maintaining full
// compatibility with existing configs/DBs and OpenSSL tooling), falling back
// to self-describing libp2p protobuf bytes for any other key types.
func PubKeyHexFromLibp2p(pubKey libp2pcrypto.PubKey) (string, error) {
	if pubKey == nil {
		return "", fmt.Errorf("nil public key")
	}

	switch pubKey.Type() {
	case libp2pcrypto.Ed25519:
		rawBytes, err := pubKey.Raw()
		if err != nil {
			return "", fmt.Errorf("failed to get raw Ed25519 public key bytes: %w", err)
		}
		pkixBytes, err := x509.MarshalPKIXPublicKey(ed25519.PublicKey(rawBytes))
		if err != nil {
			return "", fmt.Errorf("failed to marshal Ed25519 PKIX public key: %w", err)
		}
		return hex.EncodeToString(pkixBytes), nil

	case libp2pcrypto.ECDSA:
		// go-libp2p's ECDSAPublicKey.Raw() already returns x509.MarshalPKIXPublicKey bytes.
		pkixBytes, err := pubKey.Raw()
		if err != nil {
			return "", fmt.Errorf("failed to get PKIX ECDSA public key bytes: %w", err)
		}
		return hex.EncodeToString(pkixBytes), nil

	default:
		pbBytes, err := libp2pcrypto.MarshalPublicKey(pubKey)
		if err != nil {
			return "", fmt.Errorf("failed to marshal libp2p public key: %w", err)
		}
		return hex.EncodeToString(pbBytes), nil
	}
}

// PubKeyHexForPeer resolves a peer's canonical hex public key in a crypto-agile
// way: it first checks the host's Peerstore (required for non-inline keys like
// ECDSA P-384, RSA, and future PQ keys), then falls back to inline PeerID
// extraction (legacy Ed25519).
func PubKeyHexForPeer(h host.Host, pid peer.ID) (string, error) {
	if h != nil {
		if pubKey := h.Peerstore().PubKey(pid); pubKey != nil {
			return PubKeyHexFromLibp2p(pubKey)
		}
	}
	return PubKeyHexFromPeerID(pid)
}

// PubKeyHexForStream extracts the remote peer's canonical hex public key from
// an established libp2p stream, preferring the verified connection public key,
// then Peerstore, then inline PeerID extraction.
func PubKeyHexForStream(h host.Host, s network.Stream) (string, error) {
	if s != nil && s.Conn() != nil {
		if pubKey := s.Conn().RemotePublicKey(); pubKey != nil {
			return PubKeyHexFromLibp2p(pubKey)
		}
		return PubKeyHexForPeer(h, s.Conn().RemotePeer())
	}
	return "", fmt.Errorf("stream or connection is nil")
}

// PubKeyHexFromPeerID extracts an inline public key directly from a libp2p
// peer.ID. NOTE: This only succeeds for small inline keys (<=42 bytes, e.g.
// Ed25519). For ECDSA P-384 and larger keys, prefer PubKeyHexForPeer or
// PubKeyHexForStream after handshake.
func PubKeyHexFromPeerID(pid peer.ID) (string, error) {
	pubKey, err := pid.ExtractPublicKey()
	if err != nil {
		return "", fmt.Errorf("failed to extract public key from peer ID (for non-inline keys like P-384, resolve via Peerstore after handshake): %w", err)
	}
	return PubKeyHexFromLibp2p(pubKey)
}
