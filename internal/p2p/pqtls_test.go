package p2p

import (
	"context"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"p2p-backup/internal/crypto"
)

func TestPQTLSNegotiatesMLDSA87AndSecP384r1MLKEM1024(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	mSrv, _ := crypto.GenerateMnemonic()
	mCli, _ := crypto.GenerateMnemonic()
	idSrv, err := crypto.DeriveIdentity(mSrv, true)
	if err != nil {
		t.Fatalf("DeriveIdentity(server): %v", err)
	}
	idCli, err := crypto.DeriveIdentity(mCli, false)
	if err != nil {
		t.Fatalf("DeriveIdentity(client): %v", err)
	}

	srvRM, _ := NewServerResourceManager(4)
	srvHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(idSrv.Libp2pPrivKey),
		TLSOnlySecurity(),
		libp2p.ResourceManager(srvRM),
	)
	if err != nil {
		t.Fatalf("server host: %v", err)
	}
	defer srvHost.Close()

	srvResultCh := make(chan error, 1)
	srvHost.SetStreamHandler(ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pqConn, remoteFP, err := WrapServerStream(ctx, s, idSrv.PQTLSCert, idCli.PQKeyFingerprint)
		if err != nil {
			srvResultCh <- err
			return
		}
		defer pqConn.Close()

		if remoteFP != idCli.PQKeyFingerprint {
			srvResultCh <- io.ErrUnexpectedEOF
			return
		}
		buf := make([]byte, 5)
		if _, err := io.ReadFull(pqConn, buf); err != nil {
			srvResultCh <- err
			return
		}
		_, err = pqConn.Write([]byte("world"))
		srvResultCh <- err
	})

	cliRM, _ := NewClientResourceManager(2)
	cliHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Identity(idCli.Libp2pPrivKey),
		TLSOnlySecurity(),
		libp2p.ResourceManager(cliRM),
	)
	if err != nil {
		t.Fatalf("client host: %v", err)
	}
	defer cliHost.Close()

	if err := cliHost.Connect(ctx, peer.AddrInfo{ID: srvHost.ID(), Addrs: srvHost.Addrs()}); err != nil {
		t.Fatalf("connect: %v", err)
	}

	s, err := cliHost.NewStream(ctx, srvHost.ID(), ProtocolRPC)
	if err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	defer s.Close()

	pqConn, srvFP, err := WrapClientStream(ctx, s, idCli.PQTLSCert, idSrv.PQKeyFingerprint)
	if err != nil {
		t.Fatalf("WrapClientStream failed: %v", err)
	}
	defer pqConn.Close()

	if srvFP != idSrv.PQKeyFingerprint {
		t.Fatalf("server fingerprint mismatch: got %s, want %s", srvFP, idSrv.PQKeyFingerprint)
	}

	cs := pqConn.ConnectionState()
	if cs.Version != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3, got 0x%x", cs.Version)
	}
	if cs.CurveID != tls.SecP384r1MLKEM1024 {
		t.Fatalf("expected SecP384r1MLKEM1024, got %s", cs.CurveID)
	}

	if _, err := pqConn.Write([]byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	reply := make([]byte, 5)
	if _, err := io.ReadFull(pqConn, reply); err != nil {
		t.Fatalf("read reply: %v", err)
	}
	if string(reply) != "world" {
		t.Fatalf("unexpected reply: %q", string(reply))
	}

	if err := <-srvResultCh; err != nil {
		t.Fatalf("server handler failed: %v", err)
	}
}

func TestPQTLSRejectsDowngradesAndWrongPins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	mSrv, _ := crypto.GenerateMnemonic()
	mCli, _ := crypto.GenerateMnemonic()
	idSrv, _ := crypto.DeriveIdentity(mSrv, true)
	idCli, _ := crypto.DeriveIdentity(mCli, false)

	srvRM, _ := NewServerResourceManager(4)
	srvHost, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		libp2p.Identity(idSrv.Libp2pPrivKey),
		TLSOnlySecurity(),
		libp2p.ResourceManager(srvRM),
	)
	if err != nil {
		t.Fatalf("server host: %v", err)
	}
	defer srvHost.Close()

	srvHost.SetStreamHandler(ProtocolRPC, func(s network.Stream) {
		defer s.Close()
		pqConn, _, err := WrapServerStream(ctx, s, idSrv.PQTLSCert, "")
		if err != nil {
			return
		}
		pqConn.Close()
	})

	cliRM, _ := NewClientResourceManager(2)
	cliHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.Identity(idCli.Libp2pPrivKey),
		TLSOnlySecurity(),
		libp2p.ResourceManager(cliRM),
	)
	if err != nil {
		t.Fatalf("client host: %v", err)
	}
	defer cliHost.Close()

	if err := cliHost.Connect(ctx, peer.AddrInfo{ID: srvHost.ID(), Addrs: srvHost.Addrs()}); err != nil {
		t.Fatalf("connect: %v", err)
	}

	// 1. Wrong pinned ML-DSA-87 server fingerprint MUST be rejected.
	s1, err := cliHost.NewStream(ctx, srvHost.ID(), ProtocolRPC)
	if err != nil {
		t.Fatalf("NewStream 1: %v", err)
	}
	wrongFP := idCli.PQKeyFingerprint // Wrong key!
	if conn, _, err := WrapClientStream(ctx, s1, idCli.PQTLSCert, wrongFP); err == nil {
		conn.Close()
		t.Fatalf("expected WrapClientStream to reject mismatched server ML-DSA-87 pin")
	}

	// 2. Downgrade to ECDSA P-384 cert (non-ML-DSA-87) MUST be rejected by server.
	s2, err := cliHost.NewStream(ctx, srvHost.ID(), ProtocolRPC)
	if err != nil {
		t.Fatalf("NewStream 2: %v", err)
	}
	downgradeCertCfg := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		MaxVersion:         tls.VersionTLS13,
		CurvePreferences:   []tls.CurveID{tls.SecP384r1MLKEM1024},
		Certificates:       []tls.Certificate{idCli.TLSCert}, // Classical P-384 cert instead of ML-DSA-87
		InsecureSkipVerify: true,
	}
	tlsCli2 := tls.Client(streamNetConn{Stream: s2}, downgradeCertCfg)
	if err := tlsCli2.HandshakeContext(ctx); err == nil {
		// In TLS 1.3, server alert on bad client cert arrives on first Read.
		buf := make([]byte, 1)
		if _, rerr := tlsCli2.Read(buf); rerr == nil {
			t.Fatalf("expected server to reject classical P-384 client certificate")
		}
	}
	tlsCli2.Close()

	// 3. Downgrade to weaker ML-DSA-44 cert MUST be rejected by VerifyPeerMLDSA87.
	weakKey, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		t.Fatalf("mldsa.GenerateKey(MLDSA44): %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "weak"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	weakDER, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, weakKey.PublicKey(), weakKey)
	if err != nil {
		t.Fatalf("CreateCertificate(MLDSA44): %v", err)
	}
	if _, err := VerifyPeerMLDSA87([][]byte{weakDER}, ""); err == nil {
		t.Fatalf("expected VerifyPeerMLDSA87 to reject ML-DSA-44 certificate")
	}

	// 4. Key-exchange downgrade (client offering ONLY X25519MLKEM768 or P-384) MUST fail handshake.
	for _, weakCurve := range []tls.CurveID{tls.X25519MLKEM768, tls.CurveP384, tls.CurveP256} {
		sWeak, err := cliHost.NewStream(ctx, srvHost.ID(), ProtocolRPC)
		if err != nil {
			t.Fatalf("NewStream(%s): %v", weakCurve, err)
		}
		weakKexCfg := &tls.Config{
			MinVersion:         tls.VersionTLS13,
			MaxVersion:         tls.VersionTLS13,
			CurvePreferences:   []tls.CurveID{weakCurve},
			Certificates:       []tls.Certificate{idCli.PQTLSCert},
			InsecureSkipVerify: true,
		}
		tlsWeak := tls.Client(streamNetConn{Stream: sWeak}, weakKexCfg)
		if err := tlsWeak.HandshakeContext(ctx); err == nil {
			tlsWeak.Close()
			t.Fatalf("expected server to reject key-exchange downgrade to %s", weakCurve)
		}
		tlsWeak.Close()
	}
}
