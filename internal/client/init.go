package client

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	libp2ptls "github.com/libp2p/go-libp2p/p2p/security/tls"
	"github.com/multiformats/go-multiaddr"
	"github.com/multiformats/go-multistream"
	"gopkg.in/yaml.v3"
	"p2p-backup/internal/config"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
)

// ErrClientPendingApproval indicates the server authenticated this client and
// registered it in SQLite as 'pending' awaiting admin approval.
var ErrClientPendingApproval = errors.New("client registered as pending admin approval")

// ServerProbeResult holds the verified cryptographic identity and dial address
// discovered from a TBR server during `client init`.
type ServerProbeResult struct {
	PeerID           peer.ID
	DialAddress      string // Value to write into client.yaml server.address
	PubKeyHex        string // Verified ECDSA P-384 public key hex (expected_server_key)
	PQKeyFingerprint string // Verified ML-DSA-87 BLAKE3-256 fingerprint (expected_server_pq_key)
}

// ProbeServerIdentity resolves serverTarget (which may be a `host:port`, a
// libp2p multiaddr with `/p2p/<PeerID>`, or a bare libp2p PeerID resolved via
// the DHT), connects over TLS 1.3 + inner PQ-TLS 1.3 (ML-DSA-87 +
// SecP384r1MLKEM1024), and returns the server's cryptographic keys for
// SSH-style TOFU confirmation and pinning.
func ProbeServerIdentity(
	ctx context.Context,
	p2pHost host.Host,
	localID *crypto.DerivedIdentity,
	serverTarget string,
	bootstrapPeers []string,
	dhtProtocolPrefix string,
) (*ServerProbeResult, error) {
	target := strings.TrimSpace(serverTarget)
	if target == "" {
		return nil, fmt.Errorf("server address or PeerID is required")
	}

	var addrInfo peer.AddrInfo
	var dialAddrToSave string

	// Case 1: Full multiaddr containing /p2p/<PeerID>
	if maddr, err := multiaddr.NewMultiaddr(target); err == nil {
		if ai, pErr := peer.AddrInfoFromP2pAddr(maddr); pErr == nil {
			addrInfo = *ai
			dialAddrToSave = target
		} else {
			// Multiaddr without /p2p/ (e.g. /ip4/1.2.3.4/tcp/8080): extract host:port for TCP TLS probe
			hostPort, hpErr := multiaddrToHostPort(maddr)
			if hpErr != nil {
				return nil, fmt.Errorf("multiaddr %q missing /p2p/<PeerID> and could not derive host:port: %w", target, hpErr)
			}
			pid, err := probePeerIDOverTCP(ctx, hostPort, localID)
			if err != nil {
				return nil, fmt.Errorf("probe server at %s: %w", hostPort, err)
			}
			addrInfo = peer.AddrInfo{ID: pid, Addrs: []multiaddr.Multiaddr{maddr}}
			dialAddrToSave = fmt.Sprintf("%s/p2p/%s", maddr.String(), pid.String())
		}
	} else if pid, decErr := peer.Decode(target); decErr == nil {
		// Case 2: Bare libp2p PeerID / DHT handle
		foundInfo, err := resolvePeerViaDHT(ctx, p2pHost, pid, bootstrapPeers, dhtProtocolPrefix)
		if err != nil {
			return nil, fmt.Errorf("resolve server PeerID %s via DHT: %w", pid, err)
		}
		best := p2p.SelectBestMultiaddr(foundInfo.Addrs)
		if best == nil {
			return nil, fmt.Errorf("DHT returned no dialable addresses for %s", pid)
		}
		addrInfo = peer.AddrInfo{ID: pid, Addrs: foundInfo.Addrs}
		dialAddrToSave = fmt.Sprintf("%s/p2p/%s", best.String(), pid.String())
	} else {
		// Case 3: Plain host:port (e.g. "backup.example.com:8080" or "127.0.0.1:8080")
		hostAddr, portStr, splitErr := net.SplitHostPort(target)
		if splitErr != nil {
			return nil, fmt.Errorf("invalid server target %q: expected host:port, multiaddr, or PeerID", target)
		}
		pid, err := probePeerIDOverTCP(ctx, target, localID)
		if err != nil {
			return nil, fmt.Errorf("probe server at %s: %w", target, err)
		}
		var maddr multiaddr.Multiaddr
		if ip := net.ParseIP(hostAddr); ip != nil {
			if ip.To4() != nil {
				maddr, err = multiaddr.NewMultiaddr(fmt.Sprintf("/ip4/%s/tcp/%s", hostAddr, portStr))
			} else {
				maddr, err = multiaddr.NewMultiaddr(fmt.Sprintf("/ip6/%s/tcp/%s", hostAddr, portStr))
			}
		} else {
			maddr, err = multiaddr.NewMultiaddr(fmt.Sprintf("/dns/%s/tcp/%s", hostAddr, portStr))
		}
		if err != nil {
			return nil, fmt.Errorf("construct multiaddr for %s: %w", target, err)
		}
		addrInfo = peer.AddrInfo{ID: pid, Addrs: []multiaddr.Multiaddr{maddr}}
		dialAddrToSave = fmt.Sprintf("%s/p2p/%s", maddr.String(), pid.String())
	}

	// Connect with real libp2p (TLS 1.3 only) and extract verified ECDSA P-384 public key.
	if err := p2pHost.Connect(ctx, addrInfo); err != nil {
		return nil, fmt.Errorf("connect to server %s: %w", addrInfo.ID, err)
	}
	pubKeyHex, err := crypto.PubKeyHexForPeer(p2pHost, addrInfo.ID)
	if err != nil {
		return nil, fmt.Errorf("server did not present a valid ECDSA P-384 identity: %w", err)
	}

	// Open a PQ-TLS wrapped /tbr/rpc/2.0.0 stream to verify ML-DSA-87 + SecP384r1MLKEM1024
	// and retrieve the server's PQ key fingerprint (also triggers AuthorizeClient on the server).
	s, err := p2pHost.NewStream(ctx, addrInfo.ID, p2p.ProtocolRPC)
	if err != nil {
		return nil, fmt.Errorf("open RPC stream to server: %w", err)
	}
	defer s.Close()

	pqConn, serverPQFP, err := p2p.WrapClientStream(ctx, s, localID.PQTLSCert, "")
	if err != nil {
		return nil, fmt.Errorf("PQ-TLS handshake with server failed: %w", err)
	}
	_ = pqConn.Close()

	return &ServerProbeResult{
		PeerID:           addrInfo.ID,
		DialAddress:      dialAddrToSave,
		PubKeyHex:        pubKeyHex,
		PQKeyFingerprint: serverPQFP,
	}, nil
}

// probePeerIDOverTCP performs a libp2p multistream + TLS 1.3 handshake to learn
// the server's cryptographically signed PeerID from a plain host:port.
func probePeerIDOverTCP(ctx context.Context, hostPort string, localID *crypto.DerivedIdentity) (peer.ID, error) {
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", hostPort)
	if err != nil {
		return "", err
	}
	defer conn.Close()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	}

	if err := multistream.SelectProtoOrFail(libp2ptls.ID, conn); err != nil {
		return "", fmt.Errorf("negotiate %s: %w", libp2ptls.ID, err)
	}

	tlsID, err := libp2ptls.NewIdentity(localID.Libp2pPrivKey)
	if err != nil {
		return "", fmt.Errorf("create local libp2p TLS identity: %w", err)
	}
	tlsCfg, keyCh := tlsID.ConfigForPeer("")
	tlsConn := tls.Client(conn, tlsCfg)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return "", fmt.Errorf("libp2p TLS handshake: %w", err)
	}
	_ = tlsConn.Close()

	pubKey := <-keyCh
	if pubKey == nil {
		return "", fmt.Errorf("server did not present a libp2p public key")
	}
	return peer.IDFromPublicKey(pubKey)
}

func multiaddrToHostPort(m multiaddr.Multiaddr) (string, error) {
	var hostVal, portVal string
	for _, code := range []int{multiaddr.P_IP4, multiaddr.P_IP6, multiaddr.P_DNS, multiaddr.P_DNS4, multiaddr.P_DNS6} {
		if v, err := m.ValueForProtocol(code); err == nil {
			hostVal = v
			break
		}
	}
	if v, err := m.ValueForProtocol(multiaddr.P_TCP); err == nil {
		portVal = v
	}
	if hostVal == "" || portVal == "" {
		return "", fmt.Errorf("multiaddr must include IP/DNS and TCP port")
	}
	return net.JoinHostPort(hostVal, portVal), nil
}

func resolvePeerViaDHT(ctx context.Context, h host.Host, target peer.ID, bootstrapAddrs []string, protocolPrefix string) (peer.AddrInfo, error) {
	var seeds []peer.AddrInfo
	for _, raw := range bootstrapAddrs {
		m, err := multiaddr.NewMultiaddr(strings.TrimSpace(raw))
		if err != nil {
			continue
		}
		if ai, err := peer.AddrInfoFromP2pAddr(m); err == nil {
			seeds = append(seeds, *ai)
		}
	}
	if len(seeds) == 0 && strings.TrimSpace(protocolPrefix) == "" {
		for _, m := range dht.DefaultBootstrapPeers {
			if ai, err := peer.AddrInfoFromP2pAddr(m); err == nil {
				seeds = append(seeds, *ai)
			}
		}
	}
	if len(seeds) == 0 {
		return peer.AddrInfo{}, fmt.Errorf("at least one -bootstrap multiaddr is required to resolve a PeerID on a private DHT")
	}

	opts := []dht.Option{
		dht.Mode(dht.ModeClient),
		dht.BootstrapPeers(seeds...),
	}
	if prefix := strings.TrimSpace(protocolPrefix); prefix != "" {
		opts = append(opts, dht.ProtocolPrefix(protocol.ID(prefix)))
	}

	kademliaDHT, err := dht.New(h, opts...)
	if err != nil {
		return peer.AddrInfo{}, err
	}
	defer kademliaDHT.Close()

	for _, seed := range seeds {
		dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_ = h.Connect(dialCtx, seed)
		cancel()
	}

	if err := kademliaDHT.Bootstrap(ctx); err != nil {
		return peer.AddrInfo{}, err
	}

	// Wait briefly for Identify to complete on bootstrap peers so the Kademlia
	// routing table has at least one peer before calling FindPeer.
	rtDeadline := time.Now().Add(5 * time.Second)
	for kademliaDHT.RoutingTable().Size() == 0 && time.Now().Before(rtDeadline) {
		select {
		case <-ctx.Done():
			return peer.AddrInfo{}, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}

	return kademliaDHT.FindPeer(ctx, target)
}

// WriteClientConfig persists cfg as YAML with owner-only (0600) permissions
// and a concise header noting key-safety and exclusion tips.
func WriteClientConfig(path string, cfg *config.ClientConfig) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("marshal client config: %w", err)
	}
	header := "# TBR Zero-Knowledge P2P Backup Client Configuration\n" +
		"# Keep this file mode 0600. Back up your 24-word recovery phrase offline (no keys = no decryption).\n" +
		"# Run 'client backup --dry-run' to preview uploads and top churn directories; 'client churn' inspects backup.db.\n\n"
	out := append([]byte(header), data...)
	return os.WriteFile(path, out, 0600)
}

// RecoveryBundleInfo describes one MAC-verified client metadata recovery bundle
// (`backup.db` + `client.yaml`) available on the server.
type RecoveryBundleInfo struct {
	Version    int       // 1-based newest-first index (1 = newest)
	Hash       string    // Encrypted blob hash on server
	BundleSize int64     // Encrypted bundle size in bytes
	DBSize     int64     // Uncompressed size of backup.db inside the bundle (0 if absent)
	DBModTime  time.Time // Modification time of backup.db stored in the tar header
	Files      []string  // Filenames present inside the bundle
}

// ListClientRecoveryBundles returns all MAC-verified recovery bundles belonging
// to this client on the server, ordered newest-first (Version 1 = newest).
// Inspects the decrypted tar headers in memory so admins can spot a wiped/ransomed
// newest backup.db and pick a clean older version via `client recover --version N`.
func ListClientRecoveryBundles(ctx context.Context, rpcClient RPCClient, masterKey []byte, verbose bool) ([]RecoveryBundleInfo, error) {
	specials, err := rpcClient.ListSpecialItems(ctx)
	if err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "not trusted") || strings.Contains(lower, "pending") || strings.Contains(lower, "unauthorized") {
			return nil, ErrClientPendingApproval
		}
		return nil, fmt.Errorf("failed to list special items: %w", err)
	}

	var bundles []RecoveryBundleInfo
	ver := 0
	for i := len(specials) - 1; i >= 0; i-- {
		cand := specials[i]
		if verbose {
			log.Printf("Inspecting special recovery blob: %s (size %d)...", cand.Hash, cand.Size)
		}
		blobs, missing, dlErr := rpcClient.DownloadItems(ctx, []string{cand.Hash})
		if dlErr != nil || len(missing) > 0 || len(blobs) == 0 {
			continue
		}
		actualData := blobs[0].Data
		if len(actualData) < crypto.RecoveryMACSize {
			continue
		}
		mac := actualData[:crypto.RecoveryMACSize]
		ct := actualData[crypto.RecoveryMACSize:]
		if !crypto.VerifyRecoveryShard(masterKey, mac, ct) {
			continue
		}

		dec, decErr := crypto.Decrypt(masterKey, ct)
		if decErr != nil {
			continue
		}
		zr, zErr := zstd.NewReader(bytes.NewReader(dec))
		if zErr != nil {
			continue
		}
		ver++
		info := RecoveryBundleInfo{
			Version:    ver,
			Hash:       cand.Hash,
			BundleSize: int64(len(actualData)),
		}
		tr := tar.NewReader(zr)
		for {
			hdr, tErr := tr.Next()
			if tErr != nil {
				break
			}
			cleanName := filepath.Base(hdr.Name)
			if cleanName == "" || cleanName == "." || cleanName == ".." {
				continue
			}
			info.Files = append(info.Files, cleanName)
			if strings.HasSuffix(cleanName, ".db") {
				info.DBSize = hdr.Size
				info.DBModTime = hdr.ModTime
			}
		}
		zr.Close()
		bundles = append(bundles, info)
	}
	return bundles, nil
}

// RecoverClientBundle queries the server for this client's newest special
// recovery blob (backup.db + client.yaml), verifies its 64-byte keyed BLAKE3
// MAC, decrypts it with masterKey, and extracts all files safely into destDir.
func RecoverClientBundle(ctx context.Context, rpcClient RPCClient, masterKey []byte, destDir string, verbose bool) (recoveredDBPath, recoveredConfigPath string, recovered bool, err error) {
	return RecoverClientBundleVersion(ctx, rpcClient, masterKey, destDir, 1, "", verbose)
}

// RecoverClientBundleVersion recovers a specific historical recovery bundle:
//   - version <= 1 and hashPrefix == "": recovers the newest MAC-verified bundle.
//   - version > 1: recovers the Nth newest MAC-verified bundle (matching `recover --list`).
//   - hashPrefix != "": recovers the MAC-verified bundle whose hash starts with hashPrefix.
//
// Return semantics:
//   - err == ErrClientPendingApproval: server has not yet approved this client
//   - recovered == false, err == nil:  client is trusted, but no prior recovery blob exists
//   - recovered == true, err == nil:   files extracted into destDir
func RecoverClientBundleVersion(ctx context.Context, rpcClient RPCClient, masterKey []byte, destDir string, version int, hashPrefix string, verbose bool) (recoveredDBPath, recoveredConfigPath string, recovered bool, err error) {
	if version <= 0 {
		version = 1
	}
	hashPrefix = strings.ToLower(strings.TrimSpace(hashPrefix))

	specials, err := rpcClient.ListSpecialItems(ctx)
	if err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "not trusted") || strings.Contains(lower, "pending") || strings.Contains(lower, "unauthorized") {
			return "", "", false, ErrClientPendingApproval
		}
		return "", "", false, fmt.Errorf("failed to list special items: %w", err)
	}
	if len(specials) == 0 {
		return "", "", false, nil
	}

	// Scan candidates newest-first and count MAC-verified bundles belonging to this client.
	var verifiedCiphertext []byte
	matchedVersion := 0
	for i := len(specials) - 1; i >= 0; i-- {
		cand := specials[i]
		if hashPrefix != "" && !strings.HasPrefix(strings.ToLower(cand.Hash), hashPrefix) {
			continue
		}
		if verbose {
			log.Printf("Checking special recovery blob: %s (size %d)...", cand.Hash, cand.Size)
		}
		blobs, missing, dlErr := rpcClient.DownloadItems(ctx, []string{cand.Hash})
		if dlErr != nil || len(missing) > 0 || len(blobs) == 0 {
			continue
		}
		actualData := blobs[0].Data
		if len(actualData) < crypto.RecoveryMACSize {
			continue
		}
		mac := actualData[:crypto.RecoveryMACSize]
		ct := actualData[crypto.RecoveryMACSize:]
		if !crypto.VerifyRecoveryShard(masterKey, mac, ct) {
			continue
		}
		matchedVersion++
		if hashPrefix != "" || matchedVersion == version {
			verifiedCiphertext = ct
			break
		}
	}

	if verifiedCiphertext == nil {
		if hashPrefix != "" {
			return "", "", false, fmt.Errorf("no recovery bundle found matching hash prefix %q (run 'client recover --list' to view available versions)", hashPrefix)
		}
		if matchedVersion > 0 && version > matchedVersion {
			return "", "", false, fmt.Errorf("requested recovery version %d, but only %d recovery bundle(s) exist (run 'client recover --list')", version, matchedVersion)
		}
		return "", "", false, nil
	}

	dec, err := crypto.Decrypt(masterKey, verifiedCiphertext)
	if err != nil {
		return "", "", false, fmt.Errorf("decrypt recovery bundle: %w", err)
	}

	decoder, err := zstd.NewReader(bytes.NewReader(dec))
	if err != nil {
		return "", "", false, fmt.Errorf("zstd init: %w", err)
	}
	defer decoder.Close()

	if err := os.MkdirAll(destDir, 0755); err != nil {
		return "", "", false, fmt.Errorf("mkdir %s: %w", destDir, err)
	}

	tr := tar.NewReader(decoder)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", "", false, fmt.Errorf("tar read error: %w", err)
		}
		cleanName := filepath.Base(hdr.Name)
		if cleanName == "" || cleanName == "." || cleanName == ".." {
			continue
		}
		outPath := filepath.Join(destDir, cleanName)
		outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
		if err != nil {
			return "", "", false, fmt.Errorf("create %s: %w", outPath, err)
		}
		if _, err := io.Copy(outFile, tr); err != nil {
			outFile.Close()
			return "", "", false, fmt.Errorf("write %s: %w", outPath, err)
		}
		outFile.Close()

		if strings.HasSuffix(cleanName, ".db") {
			recoveredDBPath = outPath
		} else if strings.HasSuffix(cleanName, ".yaml") || strings.HasSuffix(cleanName, ".yml") {
			recoveredConfigPath = outPath
		}
		if verbose {
			log.Printf("Recovered file: %s", outPath)
		}
	}

	return recoveredDBPath, recoveredConfigPath, true, nil
}

// ResolveClientIdentity derives a client's cryptographic identity (P-384 + ML-DSA-87
// + private backup.db MasterKey) and chunk encryption dataKey from ClientConfig.
// It supports three modes:
//  1. Provisioned managed host (`host_key` set, optional `crypto.shared_key`) — no group mnemonic on disk.
//  2. Group/fleet recovery (`mnemonic` + `host_name` set) — derives the host's identity & group dedup key.
//  3. Standalone single-host client (`mnemonic` set, no `host_name`) — optional `crypto.shared_key`.
func ResolveClientIdentity(cfg *config.ClientConfig) (*crypto.DerivedIdentity, []byte, error) {
	if cfg == nil {
		return nil, nil, fmt.Errorf("client config is nil")
	}

	var id *crypto.DerivedIdentity
	var defaultDataKey []byte
	var err error

	switch {
	case strings.TrimSpace(cfg.HostKey) != "":
		id, err = crypto.DeriveIdentityFromHostKey(cfg.HostKey)
		if err != nil {
			return nil, nil, fmt.Errorf("derive identity from host_key: %w", err)
		}
		defaultDataKey = id.MasterKey

	case strings.TrimSpace(cfg.Mnemonic) != "" && strings.TrimSpace(cfg.HostName) != "":
		creds, cErr := crypto.DeriveHostCredentials(cfg.Mnemonic, cfg.HostName)
		if cErr != nil {
			return nil, nil, fmt.Errorf("derive host credentials for %q: %w", cfg.HostName, cErr)
		}
		id = creds.Identity
		defaultDataKey = creds.DataKey

	case strings.TrimSpace(cfg.Mnemonic) != "":
		id, err = crypto.DeriveIdentity(cfg.Mnemonic, false)
		if err != nil {
			return nil, nil, fmt.Errorf("derive identity from mnemonic: %w", err)
		}
		defaultDataKey = id.MasterKey

	default:
		return nil, nil, fmt.Errorf("client identity required: configure 'mnemonic' or 'host_key' in client.yaml (or pass -mnemonic / -host-key)")
	}

	dataKey := defaultDataKey
	if strings.TrimSpace(cfg.Crypto.SharedKey) != "" {
		dataKey, err = crypto.DeriveSharedKey(cfg.Crypto.SharedKey)
		if err != nil {
			return nil, nil, fmt.Errorf("load crypto.shared_key: %w", err)
		}
	}

	return id, dataKey, nil
}

// ProvisionHostOptions configures offline per-host credential derivation from a
// Group/Fleet Root Mnemonic (`client provision --host <name>`).
type ProvisionHostOptions struct {
	GroupMnemonic       string // 24-word group mnemonic (generated if empty)
	HostName            string // Mandatory host identifier (e.g. "web-01")
	ServerAddress       string // Optional server address to embed in generated client.yaml
	ExpectedServerKey   string // Optional server P-384 key to embed
	ExpectedServerPQKey string // Optional server ML-DSA-87 fingerprint to embed
	OutConfigPath       string // Optional path to write a ready-to-deploy 0600 client.yaml
}

// ProvisionHostResult holds the derived per-host credentials and optional config path.
type ProvisionHostResult struct {
	GroupMnemonic          string
	GeneratedGroupMnemonic bool
	Credentials            *crypto.HostCredentials
	OutConfigPath          string
}

// ProvisionHost derives unique per-host credentials (host_key + shared group dedup key)
// from a Group/Fleet Root Mnemonic without ever writing the group mnemonic to the host's config.
func ProvisionHost(opts ProvisionHostOptions) (*ProvisionHostResult, error) {
	if strings.TrimSpace(opts.HostName) == "" {
		return nil, fmt.Errorf("host name is required (e.g. --host web-01)")
	}
	mnemonic := strings.TrimSpace(opts.GroupMnemonic)
	generated := false
	if mnemonic == "" {
		var err error
		mnemonic, err = crypto.GenerateMnemonic()
		if err != nil {
			return nil, fmt.Errorf("generate group mnemonic: %w", err)
		}
		generated = true
	}

	creds, err := crypto.DeriveHostCredentials(mnemonic, opts.HostName)
	if err != nil {
		return nil, err
	}

	if opts.OutConfigPath != "" {
		enableComp := true
		excludeCaches := true
		cfg := &config.ClientConfig{
			HostName:      creds.HostID,
			HostKey:       creds.HostKeyHex,
			ExcludeCaches: &excludeCaches,
			Excludes:      config.DefaultDesktopCacheExcludes(),
		}
		cfg.Server.Address = opts.ServerAddress
		cfg.Server.ExpectedServerKey = opts.ExpectedServerKey
		cfg.Server.ExpectedServerPQKey = opts.ExpectedServerPQKey
		cfg.Crypto.SharedKey = creds.DedupKeyHex
		cfg.Crypto.BlockSizeBytes = 4 * 1024 * 1024
		cfg.Crypto.EnableCompression = &enableComp
		cfg.Pipeline.ScanThreads = 4
		cfg.Pipeline.UploadThreads = 2
		cfg.Pipeline.MaxPipelineMemMB = 400
		cfg.Pipeline.BatchUploadSize = 10
		cfg.Storage.SQLitePath = "backup.db"

		if err := WriteClientConfig(opts.OutConfigPath, cfg); err != nil {
			return nil, fmt.Errorf("write host config %s: %w", opts.OutConfigPath, err)
		}
	}

	return &ProvisionHostResult{
		GroupMnemonic:          mnemonic,
		GeneratedGroupMnemonic: generated,
		Credentials:            creds,
		OutConfigPath:          opts.OutConfigPath,
	}, nil
}

// InitOptions configures the client initialization and optional auto-recovery workflow.
type InitOptions struct {
	Mnemonic          string // If empty (and HostKey empty), a new 24-word mnemonic is generated
	HostName          string // Optional host name: derives per-host host_key + group shared_key from Mnemonic without storing Mnemonic in client.yaml
	HostKey           string // Optional pre-provisioned 64-char hex host_key
	SharedKey         string // Optional pre-provisioned 64-char hex group dedup key (used with HostKey)
	ServerTarget      string // host:port, libp2p multiaddr, or bare PeerID
	ExpectedPQKey     string // Optional pre-verified ML-DSA-87 fingerprint (skips TOFU prompt if matched)
	BootstrapPeers    []string
	DHTProtocolPrefix string
	ConfigPath        string // Destination client.yaml path
	DBPath            string // Destination backup.db path
	Verbose           bool
	// Optional guided onboarding preferences (ignored when recovering an existing client.yaml from server):
	BackupDirectories []config.BackupSource
	ExcludeCaches     *bool    // nil defaults to true
	GlobalExcludes    []string // Used when GlobalExcludesSet is true; otherwise defaults to DefaultDesktopCacheExcludes()
	GlobalExcludesSet bool
	EnableCompression *bool // nil defaults to true
	AutoPrune         bool
	KeepAll           bool
	// ConfirmTrust is called with the probed server identity before writing
	// client.yaml or trusting the server. Return true to accept and pin.
	// If nil, trust is accepted automatically (e.g. -yes mode).
	ConfirmTrust func(probe *ServerProbeResult) bool
}

// InitStatus summarizes the authorization / recovery outcome of InitClient.
type InitStatus string

const (
	InitStatusPendingApproval InitStatus = "pending"
	InitStatusAuthorized      InitStatus = "authorized"
	InitStatusRecovered       InitStatus = "recovered"
)

// InitResult reports everything produced by InitClient.
type InitResult struct {
	Mnemonic          string
	GeneratedMnemonic bool
	HostName          string
	HostKey           string
	SharedKey         string
	ClientIdentity    *crypto.DerivedIdentity
	ServerProbe       *ServerProbeResult
	Status            InitStatus
	ConfigPath        string
	DBPath            string
}

// InitClient executes the complete zero-config client onboarding / bare-metal
// recovery flow: derives (or generates) the client identity, probes & pins the
// server's P-384 + ML-DSA-87 keys, checks server authorization, auto-recovers
// backup.db + client settings if a prior special backup exists, and writes
// a pinned client.yaml (0600).
//
// When opts.HostName is set with a group mnemonic, InitClient derives the host's
// unique host_key + group shared_key and writes ONLY host_key/shared_key into
// client.yaml (never persisting the group mnemonic on the managed host).
func InitClient(ctx context.Context, opts InitOptions) (*InitResult, error) {
	if opts.ConfigPath == "" {
		opts.ConfigPath = "client.yaml"
	}
	if opts.DBPath == "" {
		opts.DBPath = "backup.db"
	}

	mnemonic := strings.TrimSpace(opts.Mnemonic)
	hostName := strings.TrimSpace(opts.HostName)
	hostKey := strings.TrimSpace(opts.HostKey)
	sharedKey := strings.TrimSpace(opts.SharedKey)
	generated := false

	var id *crypto.DerivedIdentity
	var err error
	var normHost string

	switch {
	case hostKey != "":
		id, err = crypto.DeriveIdentityFromHostKey(hostKey)
		if err != nil {
			return nil, fmt.Errorf("derive client identity from host_key: %w", err)
		}
		if hostName != "" {
			normHost, err = crypto.NormalizeHostID(hostName)
			if err != nil {
				return nil, err
			}
		}
		mnemonic = ""

	case hostName != "":
		if mnemonic == "" {
			mnemonic, err = crypto.GenerateMnemonic()
			if err != nil {
				return nil, fmt.Errorf("generate group mnemonic: %w", err)
			}
			generated = true
		}
		creds, cErr := crypto.DeriveHostCredentials(mnemonic, hostName)
		if cErr != nil {
			return nil, fmt.Errorf("derive host credentials for %q: %w", hostName, cErr)
		}
		normHost = creds.HostID
		hostKey = creds.HostKeyHex
		if sharedKey == "" {
			sharedKey = creds.DedupKeyHex
		}
		id = creds.Identity

	default:
		if mnemonic == "" {
			mnemonic, err = crypto.GenerateMnemonic()
			if err != nil {
				return nil, fmt.Errorf("generate mnemonic: %w", err)
			}
			generated = true
		}
		id, err = crypto.DeriveIdentity(mnemonic, false)
		if err != nil {
			return nil, fmt.Errorf("derive client identity from mnemonic: %w", err)
		}
	}

	rm, err := p2p.NewClientResourceManager(2)
	if err != nil {
		return nil, fmt.Errorf("init client resource manager: %w", err)
	}
	p2pHost, err := libp2p.New(
		libp2p.Identity(id.Libp2pPrivKey),
		libp2p.NoListenAddrs,
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(rm),
	)
	if err != nil {
		return nil, fmt.Errorf("start libp2p client host: %w", err)
	}
	defer p2pHost.Close()

	probe, err := ProbeServerIdentity(ctx, p2pHost, id, opts.ServerTarget, opts.BootstrapPeers, opts.DHTProtocolPrefix)
	if err != nil {
		return nil, err
	}

	if expPQ := strings.ToLower(strings.TrimSpace(opts.ExpectedPQKey)); expPQ != "" {
		if !strings.EqualFold(probe.PQKeyFingerprint, expPQ) {
			return nil, fmt.Errorf("server ML-DSA-87 fingerprint mismatch: expected %s, got %s", expPQ, probe.PQKeyFingerprint)
		}
	} else if opts.ConfirmTrust != nil {
		if !opts.ConfirmTrust(probe) {
			return nil, fmt.Errorf("server identity not trusted by user; initialization aborted")
		}
	}

	// Open a strictly pinned RPC client using the accepted server keys.
	rpcClient, err := NewCapnpRPCClient(ctx, p2pHost, probe.DialAddress, probe.PubKeyHex, probe.PQKeyFingerprint, id.PQTLSCert, opts.Verbose, false)
	if err != nil {
		return nil, fmt.Errorf("connect pinned client to server: %w", err)
	}
	defer rpcClient.Close()

	// Build baseline config with pinned server identity.
	// Managed hosts store host_key + crypto.shared_key and NEVER store the group mnemonic.
	enableComp := true
	if opts.EnableCompression != nil {
		enableComp = *opts.EnableCompression
	}
	newCfg := &config.ClientConfig{}
	if hostKey != "" {
		newCfg.HostName = normHost
		newCfg.HostKey = hostKey
		newCfg.Crypto.SharedKey = sharedKey
	} else {
		newCfg.Mnemonic = mnemonic
		if sharedKey != "" {
			newCfg.Crypto.SharedKey = sharedKey
		}
	}
	newCfg.Server.Address = probe.DialAddress
	newCfg.Server.ExpectedServerKey = probe.PubKeyHex
	newCfg.Server.ExpectedServerPQKey = probe.PQKeyFingerprint
	newCfg.Crypto.BlockSizeBytes = 4 * 1024 * 1024
	newCfg.Crypto.EnableCompression = &enableComp
	newCfg.Pipeline.ScanThreads = 4
	newCfg.Pipeline.UploadThreads = 2
	newCfg.Pipeline.MaxPipelineMemMB = 400
	newCfg.Pipeline.BatchUploadSize = 10
	excludeCaches := true
	if opts.ExcludeCaches != nil {
		excludeCaches = *opts.ExcludeCaches
	}
	newCfg.ExcludeCaches = &excludeCaches
	if opts.GlobalExcludesSet {
		newCfg.Excludes = opts.GlobalExcludes
	} else {
		newCfg.Excludes = config.DefaultDesktopCacheExcludes()
	}
	if len(opts.BackupDirectories) > 0 {
		newCfg.BackupDirectories = opts.BackupDirectories
	}
	newCfg.Retention.AutoPrune = opts.AutoPrune
	newCfg.Retention.KeepAll = opts.KeepAll
	newCfg.Storage.SQLitePath = opts.DBPath

	// Probe server authorization & auto-recover special metadata bundle if present.
	tmpDir, err := os.MkdirTemp("", "tbr-init-recover-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	recDB, recCfg, recovered, recErr := RecoverClientBundle(ctx, rpcClient, id.MasterKey, tmpDir, opts.Verbose)
	status := InitStatusAuthorized
	if recErr != nil {
		if errors.Is(recErr, ErrClientPendingApproval) {
			status = InitStatusPendingApproval
		} else {
			return nil, recErr
		}
	} else if recovered {
		status = InitStatusRecovered
		if recCfg != "" {
			if oldCfg, loadErr := config.LoadClientConfig(recCfg); loadErr == nil {
				if len(oldCfg.BackupDirectories) > 0 {
					newCfg.BackupDirectories = oldCfg.BackupDirectories
				}
				if oldCfg.ExcludeCaches != nil {
					newCfg.ExcludeCaches = oldCfg.ExcludeCaches
				}
				if len(oldCfg.Excludes) > 0 {
					newCfg.Excludes = oldCfg.Excludes
				}
				if oldCfg.Crypto.SharedKey != "" {
					newCfg.Crypto.SharedKey = oldCfg.Crypto.SharedKey
				}
				if oldCfg.Crypto.BlockSizeBytes > 0 {
					newCfg.Crypto.BlockSizeBytes = oldCfg.Crypto.BlockSizeBytes
				}
				if oldCfg.Crypto.EnableCompression != nil {
					newCfg.Crypto.EnableCompression = oldCfg.Crypto.EnableCompression
				}
				if oldCfg.Pipeline.ScanThreads > 0 {
					newCfg.Pipeline = oldCfg.Pipeline
				}
			}
		}
		if recDB != "" {
			if dir := filepath.Dir(opts.DBPath); dir != "" && dir != "." {
				_ = os.MkdirAll(dir, 0755)
			}
			dbBytes, readErr := os.ReadFile(recDB)
			if readErr != nil {
				return nil, fmt.Errorf("read recovered db: %w", readErr)
			}
			if writeErr := os.WriteFile(opts.DBPath, dbBytes, 0600); writeErr != nil {
				return nil, fmt.Errorf("write recovered db to %s: %w", opts.DBPath, writeErr)
			}
		}
	}

	if err := WriteClientConfig(opts.ConfigPath, newCfg); err != nil {
		return nil, fmt.Errorf("write %s: %w", opts.ConfigPath, err)
	}

	return &InitResult{
		Mnemonic:          mnemonic,
		GeneratedMnemonic: generated,
		HostName:          normHost,
		HostKey:           hostKey,
		SharedKey:         newCfg.Crypto.SharedKey,
		ClientIdentity:    id,
		ServerProbe:       probe,
		Status:            status,
		ConfigPath:        opts.ConfigPath,
		DBPath:            opts.DBPath,
	}, nil
}

// PairedClientOptions configures offline creation of a client.yaml pre-wired to
// a freshly initialized server (used by `server init` when setting up both
// server and client on the same machine without manual hex-key copy/paste).
type PairedClientOptions struct {
	Mnemonic            string // Optional: if empty, generates a new 24-word mnemonic
	HostName            string // When non-empty, derives per-host host_key + group shared_key (omits mnemonic from client.yaml)
	ServerAddress       string // e.g. "127.0.0.1:8080"
	ExpectedServerKey   string // Server P-384 public key hex
	ExpectedServerPQKey string // Server ML-DSA-87 fingerprint hex
	ConfigPath          string // Destination client.yaml path (default "client.yaml")
	DBPath              string // Default "backup.db"
	BackupDirectories   []config.BackupSource
	ExcludeCaches       *bool
	GlobalExcludes      []string
	GlobalExcludesSet   bool
	EnableCompression   *bool
	AutoPrune           bool
	KeepAll             bool
	Overwrite           bool
}

// PairedClientResult reports the identity and written config for a locally paired client.
type PairedClientResult struct {
	Mnemonic          string
	GeneratedMnemonic bool
	HostName          string
	ClientIdentity    *crypto.DerivedIdentity
	ConfigPath        string
}

// InitPairedClient derives (or generates) a client identity and writes a pinned
// 0600 client.yaml offline without requiring the server to be running yet.
func InitPairedClient(opts PairedClientOptions) (*PairedClientResult, error) {
	cfgPath := strings.TrimSpace(opts.ConfigPath)
	if cfgPath == "" {
		cfgPath = "client.yaml"
	}
	if !opts.Overwrite {
		if _, err := os.Stat(cfgPath); err == nil {
			return nil, fmt.Errorf("client config %q already exists (pass -force to overwrite)", cfgPath)
		}
	}
	dbPath := strings.TrimSpace(opts.DBPath)
	if dbPath == "" {
		dbPath = "backup.db"
	}

	mnemonic := strings.TrimSpace(opts.Mnemonic)
	generated := false
	if mnemonic == "" {
		var err error
		mnemonic, err = crypto.GenerateMnemonic()
		if err != nil {
			return nil, fmt.Errorf("generate client mnemonic: %w", err)
		}
		generated = true
	}

	var id *crypto.DerivedIdentity
	var normHost, hostKey, sharedKey string
	if h := strings.TrimSpace(opts.HostName); h != "" {
		creds, err := crypto.DeriveHostCredentials(mnemonic, h)
		if err != nil {
			return nil, fmt.Errorf("derive host credentials for %q: %w", h, err)
		}
		normHost = creds.HostID
		hostKey = creds.HostKeyHex
		sharedKey = creds.DedupKeyHex
		id = creds.Identity
	} else {
		var err error
		id, err = crypto.DeriveIdentity(mnemonic, false)
		if err != nil {
			return nil, fmt.Errorf("derive client identity: %w", err)
		}
	}

	enableComp := true
	if opts.EnableCompression != nil {
		enableComp = *opts.EnableCompression
	}
	excludeCaches := true
	if opts.ExcludeCaches != nil {
		excludeCaches = *opts.ExcludeCaches
	}

	cfg := &config.ClientConfig{}
	if hostKey != "" {
		cfg.HostName = normHost
		cfg.HostKey = hostKey
		cfg.Crypto.SharedKey = sharedKey
	} else {
		cfg.Mnemonic = mnemonic
	}
	cfg.Server.Address = opts.ServerAddress
	cfg.Server.ExpectedServerKey = opts.ExpectedServerKey
	cfg.Server.ExpectedServerPQKey = opts.ExpectedServerPQKey
	cfg.Crypto.BlockSizeBytes = 4 * 1024 * 1024
	cfg.Crypto.EnableCompression = &enableComp
	cfg.Pipeline.ScanThreads = 4
	cfg.Pipeline.UploadThreads = 2
	cfg.Pipeline.MaxPipelineMemMB = 400
	cfg.Pipeline.BatchUploadSize = 10
	cfg.Storage.SQLitePath = dbPath
	cfg.ExcludeCaches = &excludeCaches
	if opts.GlobalExcludesSet {
		cfg.Excludes = opts.GlobalExcludes
	} else {
		cfg.Excludes = config.DefaultDesktopCacheExcludes()
	}
	if len(opts.BackupDirectories) > 0 {
		cfg.BackupDirectories = opts.BackupDirectories
	}
	cfg.Retention.AutoPrune = opts.AutoPrune
	cfg.Retention.KeepAll = opts.KeepAll

	if err := WriteClientConfig(cfgPath, cfg); err != nil {
		return nil, fmt.Errorf("write %s: %w", cfgPath, err)
	}

	return &PairedClientResult{
		Mnemonic:          mnemonic,
		GeneratedMnemonic: generated,
		HostName:          normHost,
		ClientIdentity:    id,
		ConfigPath:        cfgPath,
	}, nil
}
