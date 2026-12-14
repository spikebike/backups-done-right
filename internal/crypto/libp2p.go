package crypto

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"encoding/hex"
	"fmt"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

func validateP384PKIX(pkixBytes []byte) (*ecdsa.PublicKey, error) {
	parsedKey, err := x509.ParsePKIXPublicKey(pkixBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to parse PKIX public key: %w", err)
	}
	ecKey, ok := parsedKey.(*ecdsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("unsupported public key type %T: only ECDSA P-384 is accepted (256-bit curves are disabled)", parsedKey)
	}
	if ecKey.Curve != elliptic.P384() {
		return nil, fmt.Errorf("unsupported ECDSA curve %s: only NIST P-384 is accepted", ecKey.Curve.Params().Name)
	}
	return ecKey, nil
}

// PubKeyFromHex parses a hex-encoded ECDSA P-384 public key into a libp2p PubKey.
// Accepts standard X.509 PKIX DER or self-describing libp2p protobuf bytes, and
// strictly enforces NIST P-384 (rejecting Ed25519, P-256, RSA, etc. to prevent
// identity downgrade attacks).
func PubKeyFromHex(pubKeyHex string) (libp2pcrypto.PubKey, error) {
	pubKeyBytes, err := hex.DecodeString(pubKeyHex)
	if err != nil {
		return nil, fmt.Errorf("invalid public key hex: %w", err)
	}

	// 1. Standard X.509 PKIX SubjectPublicKeyInfo (TBR canonical format)
	if ecKey, err := validateP384PKIX(pubKeyBytes); err == nil {
		return libp2pcrypto.ECDSAPublicKeyFromPubKey(*ecKey)
	}

	// 2. Self-describing libp2p protobuf public key (must still be ECDSA P-384)
	if lpKey, err := libp2pcrypto.UnmarshalPublicKey(pubKeyBytes); err == nil {
		if lpKey.Type() != libp2pcrypto.ECDSA {
			return nil, fmt.Errorf("rejected non-ECDSA libp2p key type %v (only ECDSA P-384 is accepted)", lpKey.Type())
		}
		rawPKIX, err := lpKey.Raw()
		if err != nil {
			return nil, err
		}
		if _, err := validateP384PKIX(rawPKIX); err != nil {
			return nil, err
		}
		return lpKey, nil
	}

	return nil, fmt.Errorf("failed to parse ECDSA P-384 public key (len=%d): only NIST P-384 keys are accepted", len(pubKeyBytes))
}

// PeerIDFromPubKeyHex converts a hex-encoded ECDSA P-384 public key into a
// libp2p peer.ID.
func PeerIDFromPubKeyHex(pubKeyHex string) (peer.ID, error) {
	libp2pPubKey, err := PubKeyFromHex(pubKeyHex)
	if err != nil {
		return "", err
	}
	return peer.IDFromPublicKey(libp2pPubKey)
}

// PubKeyHexFromLibp2p encodes a libp2p ECDSA P-384 public key into TBR's
// canonical PKIX DER hex format, strictly rejecting any non-P-384 key type.
func PubKeyHexFromLibp2p(pubKey libp2pcrypto.PubKey) (string, error) {
	if pubKey == nil {
		return "", fmt.Errorf("nil public key")
	}
	if pubKey.Type() != libp2pcrypto.ECDSA {
		return "", fmt.Errorf("rejected libp2p key type %v: only ECDSA P-384 is accepted", pubKey.Type())
	}

	// go-libp2p's ECDSAPublicKey.Raw() returns x509.MarshalPKIXPublicKey bytes.
	pkixBytes, err := pubKey.Raw()
	if err != nil {
		return "", fmt.Errorf("failed to get PKIX ECDSA public key bytes: %w", err)
	}
	if _, err := validateP384PKIX(pkixBytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(pkixBytes), nil
}

// PubKeyHexForPeer resolves a peer's verified ECDSA P-384 canonical hex public
// key from the host's Peerstore.
func PubKeyHexForPeer(h host.Host, pid peer.ID) (string, error) {
	if h != nil {
		if pubKey := h.Peerstore().PubKey(pid); pubKey != nil {
			return PubKeyHexFromLibp2p(pubKey)
		}
	}
	return "", fmt.Errorf("public key for peer %s not in Peerstore (connect first to complete TLS 1.3 handshake)", pid)
}

// PubKeyHexForStream extracts and validates the remote peer's ECDSA P-384
// canonical hex public key from an established libp2p stream.
func PubKeyHexForStream(h host.Host, s network.Stream) (string, error) {
	if s != nil && s.Conn() != nil {
		if pubKey := s.Conn().RemotePublicKey(); pubKey != nil {
			return PubKeyHexFromLibp2p(pubKey)
		}
		return PubKeyHexForPeer(h, s.Conn().RemotePeer())
	}
	return "", fmt.Errorf("stream or connection is nil")
}
