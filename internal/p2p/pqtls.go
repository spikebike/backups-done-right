package p2p

import (
	"context"
	"crypto/mldsa"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"p2p-backup/internal/crypto"
)

// streamNetConn adapts a libp2p network.Stream to net.Conn so it can be
// directly wrapped by Go's standard crypto/tls TLS 1.3 implementation.
type streamNetConn struct {
	network.Stream
}

type streamAddr string

func (a streamAddr) Network() string { return "libp2p" }
func (a streamAddr) String() string  { return string(a) }

func (c streamNetConn) LocalAddr() net.Addr {
	if c.Stream.Conn() != nil {
		return streamAddr(c.Stream.Conn().LocalMultiaddr().String())
	}
	return streamAddr("libp2p-local")
}

func (c streamNetConn) RemoteAddr() net.Addr {
	if c.Stream.Conn() != nil {
		return streamAddr(c.Stream.Conn().RemoteMultiaddr().String())
	}
	return streamAddr("libp2p-remote")
}

func (c streamNetConn) SetDeadline(t time.Time) error      { return c.Stream.SetDeadline(t) }
func (c streamNetConn) SetReadDeadline(t time.Time) error  { return c.Stream.SetReadDeadline(t) }
func (c streamNetConn) SetWriteDeadline(t time.Time) error { return c.Stream.SetWriteDeadline(t) }

// VerifyPeerMLDSA87 validates that the remote TLS 1.3 peer presented a single
// self-signed X.509 certificate carrying an ML-DSA-87 (FIPS 204) public key,
// verifies its self-signature, and checks its BLAKE3-256 fingerprint against
// expectedFingerprint (if non-empty) in constant time.
func VerifyPeerMLDSA87(rawCerts [][]byte, expectedFingerprint string) (string, error) {
	if len(rawCerts) != 1 {
		return "", fmt.Errorf("pq-tls: expected exactly 1 peer certificate, got %d", len(rawCerts))
	}

	cert, err := x509.ParseCertificate(rawCerts[0])
	if err != nil {
		return "", fmt.Errorf("pq-tls: failed to parse peer certificate: %w", err)
	}

	pub, ok := cert.PublicKey.(*mldsa.PublicKey)
	if !ok {
		return "", fmt.Errorf("pq-tls: rejected non-ML-DSA peer certificate key type %T (ML-DSA-87 required)", cert.PublicKey)
	}
	if pub.Parameters() != mldsa.MLDSA87() {
		return "", fmt.Errorf("pq-tls: rejected weak ML-DSA parameter set %v (ML-DSA-87 required)", pub.Parameters())
	}

	if err := cert.CheckSignatureFrom(cert); err != nil {
		return "", fmt.Errorf("pq-tls: peer ML-DSA-87 certificate signature invalid: %w", err)
	}

	fp := crypto.PQPubKeyFingerprint(pub)
	if expected := strings.ToLower(strings.TrimSpace(expectedFingerprint)); expected != "" {
		if len(expected) != len(fp) || subtle.ConstantTimeCompare([]byte(fp), []byte(expected)) != 1 {
			return "", fmt.Errorf("pq-tls: peer ML-DSA-87 fingerprint mismatch (expected %s, got %s)", expected, fp)
		}
	}

	return fp, nil
}

func buildStrictPQTLSConfig(localCert tls.Certificate, expectedRemoteFP string) (*tls.Config, <-chan string) {
	fpCh := make(chan string, 1)
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
		// Strictly require SecP384r1MLKEM1024 — zero fallback to 256-bit curves,
		// classical ECDHE, or ML-KEM-768.
		CurvePreferences:       []tls.CurveID{tls.SecP384r1MLKEM1024},
		Certificates:           []tls.Certificate{localCert},
		ClientAuth:             tls.RequireAnyClientCert,
		InsecureSkipVerify:     true, // Verified strictly via VerifyPeerCertificate below
		SessionTicketsDisabled: true,
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			fp, err := VerifyPeerMLDSA87(rawCerts, expectedRemoteFP)
			if err != nil {
				return err
			}
			select {
			case fpCh <- fp:
			default:
			}
			return nil
		},
	}
	return cfg, fpCh
}

func validateHandshakeState(tlsConn *tls.Conn, fpCh <-chan string) (string, error) {
	cs := tlsConn.ConnectionState()
	if cs.Version != tls.VersionTLS13 {
		return "", fmt.Errorf("pq-tls: negotiated non-TLS 1.3 version 0x%x", cs.Version)
	}
	if cs.CurveID != tls.SecP384r1MLKEM1024 {
		return "", fmt.Errorf("pq-tls: negotiated %s instead of required SecP384r1MLKEM1024", cs.CurveID)
	}
	select {
	case fp := <-fpCh:
		return fp, nil
	default:
		return "", fmt.Errorf("pq-tls: peer ML-DSA-87 fingerprint not recorded during handshake")
	}
}

// WrapClientStream upgrades an outbound libp2p stream to a mutually-authenticated
// Go TLS 1.3 session strictly requiring ML-DSA-87 certificates and
// SecP384r1MLKEM1024 key exchange. Returns the upgraded *tls.Conn and the
// verified remote ML-DSA-87 BLAKE3-256 fingerprint.
func WrapClientStream(ctx context.Context, s network.Stream, localPQCert tls.Certificate, expectedRemoteFP string) (*tls.Conn, string, error) {
	if len(localPQCert.Certificate) == 0 {
		return nil, "", fmt.Errorf("pq-tls: local ML-DSA-87 certificate is not configured")
	}
	cfg, fpCh := buildStrictPQTLSConfig(localPQCert, expectedRemoteFP)
	tlsConn := tls.Client(streamNetConn{Stream: s}, cfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = s.Reset()
		return nil, "", fmt.Errorf("pq-tls client handshake failed: %w", err)
	}
	fp, err := validateHandshakeState(tlsConn, fpCh)
	if err != nil {
		_ = tlsConn.Close()
		return nil, "", err
	}
	return tlsConn, fp, nil
}

// WrapServerStream upgrades an inbound libp2p stream to a mutually-authenticated
// Go TLS 1.3 session strictly requiring ML-DSA-87 certificates and
// SecP384r1MLKEM1024 key exchange. Returns the upgraded *tls.Conn and the
// verified remote ML-DSA-87 BLAKE3-256 fingerprint.
func WrapServerStream(ctx context.Context, s network.Stream, localPQCert tls.Certificate, expectedRemoteFP string) (*tls.Conn, string, error) {
	if len(localPQCert.Certificate) == 0 {
		return nil, "", fmt.Errorf("pq-tls: local ML-DSA-87 certificate is not configured")
	}
	cfg, fpCh := buildStrictPQTLSConfig(localPQCert, expectedRemoteFP)
	tlsConn := tls.Server(streamNetConn{Stream: s}, cfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = s.Reset()
		return nil, "", fmt.Errorf("pq-tls server handshake failed: %w", err)
	}
	fp, err := validateHandshakeState(tlsConn, fpCh)
	if err != nil {
		_ = tlsConn.Close()
		return nil, "", err
	}
	return tlsConn, fp, nil
}
