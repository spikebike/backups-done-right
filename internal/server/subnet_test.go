package server

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	"gopkg.in/yaml.v3"
	"p2p-backup/internal/config"
	"p2p-backup/internal/rpc"
)

func TestSubnetKey(t *testing.T) {
	tests := []struct {
		addr     string
		v4Bits   int
		v6Bits   int
		want     string
	}{
		// IPv4 /24 (default)
		{"/ip4/203.0.113.10/udp/8080/quic-v1", 24, 60, "203.0.113.0/24"},
		{"/ip4/203.0.113.250/tcp/8080", 24, 60, "203.0.113.0/24"},
		{"198.51.100.42:8080", 24, 60, "198.51.100.0/24"},
		{"198.51.100.99", 24, 60, "198.51.100.0/24"},
		// Custom IPv4 /16
		{"/ip4/203.0.113.10/udp/8080/quic-v1", 16, 60, "203.0.0.0/16"},
		// Private/LAN IPv4 is bucketed when v4Bits > 0, and disabled when v4Bits == 0
		{"/ip4/192.168.1.10/udp/8080/quic-v1", 24, 60, "192.168.1.0/24"},
		{"/ip4/127.0.0.1/tcp/8080", 24, 60, "127.0.0.0/24"},
		{"/ip4/203.0.113.10/udp/8080/quic-v1", 0, 60, ""},

		// IPv6 /60 (default)
		{"/ip6/2001:db8:abcd:10::1/udp/8080/quic-v1", 24, 60, "2001:db8:abcd:10::/60"},
		{"/ip6/2001:db8:abcd:1f::9/tcp/8080", 24, 60, "2001:db8:abcd:10::/60"},
		{"/ip6/2001:db8:abcd:20::1/tcp/8080", 24, 60, "2001:db8:abcd:20::/60"},
		// Custom IPv6 /48
		{"[2001:db8:1234:5::1]:8080", 24, 48, "2001:db8:1234::/48"},
		// Disabled IPv6 (v6Bits == 0)
		{"/ip6/2001:db8:abcd:10::1/udp/8080/quic-v1", 24, 0, ""},

		// IPv4-mapped IPv6 -> unmapped IPv4
		{"::ffff:203.0.113.7", 24, 60, "203.0.113.0/24"},

		// Unspecified, circuit-relay, DNS-only, empty -> ""
		{"/ip4/0.0.0.0/tcp/8080", 24, 60, ""},
		{"/ip6/::/tcp/8080", 24, 60, ""},
		{"/ip4/198.51.100.1/udp/4001/quic-v1/p2p/12D3KooWDpJ7As7BWAwRMfu1VU2WCqNjvq387JEYKDBj4kx6nXTN/p2p-circuit", 24, 60, ""},
		{"/dns4/boot1.example.org/udp/4001/quic-v1", 24, 60, ""},
		{"", 24, 60, ""},
	}

	for _, tc := range tests {
		got := SubnetKey(tc.addr, tc.v4Bits, tc.v6Bits)
		if got != tc.want {
			t.Errorf("SubnetKey(%q, %d, %d) = %q, want %q", tc.addr, tc.v4Bits, tc.v6Bits, got, tc.want)
		}
	}
}

func TestConfigPeerDiversityDefaultsAndExplicitZero(t *testing.T) {
	// 1. Omitted in YAML -> production defaults
	var defCfg config.ServerConfig
	if err := yaml.Unmarshal([]byte("network:\n  listen_address: \"0.0.0.0:8080\"\n"), &defCfg); err != nil {
		t.Fatalf("unmarshal default: %v", err)
	}
	if defCfg.EffectivePeerMinRTTMs() != config.DefaultPeerMinRTTMs {
		t.Fatalf("default peer_min_rtt_ms = %v, want %v", defCfg.EffectivePeerMinRTTMs(), config.DefaultPeerMinRTTMs)
	}
	if !defCfg.EffectivePeerPreferLowestRTT() {
		t.Fatalf("default peer_prefer_lowest_rtt = false, want true")
	}
	if defCfg.EffectivePeerSubnetIPv4Bits() != config.DefaultPeerSubnetIPv4Bits {
		t.Fatalf("default peer_subnet_ipv4_bits = %d, want %d", defCfg.EffectivePeerSubnetIPv4Bits(), config.DefaultPeerSubnetIPv4Bits)
	}
	if defCfg.EffectivePeerSubnetIPv6Bits() != config.DefaultPeerSubnetIPv6Bits {
		t.Fatalf("default peer_subnet_ipv6_bits = %d, want %d", defCfg.EffectivePeerSubnetIPv6Bits(), config.DefaultPeerSubnetIPv6Bits)
	}

	// 2. Explicit 0 / false -> cleanly disabled (e.g. for local/private network testing)
	var localCfg config.ServerConfig
	raw := `
network:
  peer_min_rtt_ms: 0
  peer_prefer_lowest_rtt: false
  peer_subnet_ipv4_bits: 0
  peer_subnet_ipv6_bits: 0
`
	if err := yaml.Unmarshal([]byte(raw), &localCfg); err != nil {
		t.Fatalf("unmarshal local: %v", err)
	}
	if localCfg.EffectivePeerMinRTTMs() != 0 {
		t.Fatalf("explicit 0 peer_min_rtt_ms = %v, want 0", localCfg.EffectivePeerMinRTTMs())
	}
	if localCfg.EffectivePeerPreferLowestRTT() {
		t.Fatalf("explicit false peer_prefer_lowest_rtt = true, want false")
	}
	if localCfg.EffectivePeerSubnetIPv4Bits() != 0 {
		t.Fatalf("explicit 0 peer_subnet_ipv4_bits = %d, want 0", localCfg.EffectivePeerSubnetIPv4Bits())
	}
	if localCfg.EffectivePeerSubnetIPv6Bits() != 0 {
		t.Fatalf("explicit 0 peer_subnet_ipv6_bits = %d, want 0", localCfg.EffectivePeerSubnetIPv6Bits())
	}
}

func TestComputeRTTEWMAAndRecordPeerRTT(t *testing.T) {
	if got := ComputeRTTEWMA(0, 12.0); got != 12.0 {
		t.Fatalf("first sample EWMA = %v, want 12.0", got)
	}
	// 0.75*12 + 0.25*20 = 14.0
	if got := ComputeRTTEWMA(12.0, 20.0); math.Abs(got-14.0) > 1e-6 {
		t.Fatalf("second sample EWMA = %v, want 14.0", got)
	}

	dir := t.TempDir()
	db, err := InitDB(filepath.Join(dir, "server.db"))
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{DB: db})
	defer eng.Wait()

	res, err := db.Exec("INSERT INTO peers (public_key, ip_address, status) VALUES ('pk1', '/ip4/203.0.113.10/tcp/8080', 'trusted')")
	if err != nil {
		t.Fatalf("insert peer: %v", err)
	}
	pid, _ := res.LastInsertId()

	if got := eng.RecordPeerRTT(context.Background(), pid, 10*time.Millisecond); math.Abs(got-10.0) > 1e-6 {
		t.Fatalf("RecordPeerRTT #1 = %v, want 10.0", got)
	}
	if got := eng.RecordPeerRTT(context.Background(), pid, 30*time.Millisecond); math.Abs(got-15.0) > 1e-6 {
		t.Fatalf("RecordPeerRTT #2 = %v, want 15.0", got)
	}
}

func TestMeasurePeerRTTLiveLoopbackPing(t *testing.T) {
	h1, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("h1: %v", err)
	}
	defer h1.Close()

	h2, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("h2: %v", err)
	}
	defer h2.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := h1.Connect(ctx, peer.AddrInfo{ID: h2.ID(), Addrs: h2.Addrs()}); err != nil {
		t.Fatalf("connect: %v", err)
	}

	eng := NewEngine(EngineConfig{P2PHost: h1})
	defer eng.Wait()

	rtt, err := eng.MeasurePeerRTT(ctx, h2.ID())
	if err != nil {
		t.Fatalf("MeasurePeerRTT: %v", err)
	}
	if rtt <= 0 || rtt > time.Second {
		t.Fatalf("unexpected loopback RTT: %v", rtt)
	}
}

func TestDHTAdoptionGatingAndManualPeerBypass(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "server.db")
	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	var mockRTT time.Duration
	eng := NewEngine(EngineConfig{
		DB:                      db,
		SQLitePath:              dbPath,
		BlobStoreDir:            filepath.Join(dir, "blobs"),
		QueueDir:                filepath.Join(dir, "queue"),
		ListenAddress:           "198.51.100.10:8080",
		AdoptionEnabled:         true,
		AdoptionChallengePieces: 1,
		PeerMinRTTMs:            4.0,
		PeerSubnetIPv4Bits:      24,
		PeerSubnetIPv6Bits:      60,
		PingPeerFunc: func(ctx context.Context, pid peer.ID) (time.Duration, error) {
			return mockRTT, nil
		},
	})
	defer eng.Wait()

	// Seed one existing trusted peer in 203.0.113.0/24 and one in 2001:db8:abcd:10::/60
	_, err = db.Exec(`INSERT INTO peers (public_key, ip_address, status, is_manual, source, adoption_status, rtt_ms)
		VALUES ('trusted-v4', '/ip4/203.0.113.5/udp/8080/quic-v1', 'trusted', 0, 'dht', 'completed', 20.0)`)
	if err != nil {
		t.Fatalf("insert trusted v4: %v", err)
	}
	_, err = db.Exec(`INSERT INTO peers (public_key, ip_address, status, is_manual, source, adoption_status, rtt_ms)
		VALUES ('trusted-v6', '/ip6/2001:db8:abcd:10::5/udp/8080/quic-v1', 'trusted', 0, 'dht', 'completed', 25.0)`)
	if err != nil {
		t.Fatalf("insert trusted v6: %v", err)
	}

	ctx := context.Background()

	// 1. DHT peer with RTT 0.8ms < 4.0ms -> rejected with clear RTT reason
	res, _ := db.Exec(`INSERT INTO peers (public_key, ip_address, status, is_manual, source, adoption_status, rtt_ms)
		VALUES ('dht-close', '/ip4/192.0.2.10/udp/8080/quic-v1', 'discovered', 0, 'dht', 'none', 0.8)`)
	closeID, _ := res.LastInsertId()
	eng.MaybeStartAdoption(ctx, closeID)

	var status, adoptStatus, reason string
	_ = db.QueryRow("SELECT status, adoption_status, rejection_reason FROM peers WHERE id = ?", closeID).Scan(&status, &adoptStatus, &reason)
	if status != "rejected" || adoptStatus != "rejected" || !strings.Contains(reason, "RTT too low") {
		t.Fatalf("close DHT peer expected rejected/RTT too low, got status=%q adopt=%q reason=%q", status, adoptStatus, reason)
	}

	// 2. DHT peer with good RTT (15ms) but same IPv4 /24 as trusted-v4 -> rejected with subnet reason
	res, _ = db.Exec(`INSERT INTO peers (public_key, ip_address, status, is_manual, source, adoption_status, rtt_ms)
		VALUES ('dht-same-v4', '/ip4/203.0.113.99/udp/8080/quic-v1', 'discovered', 0, 'dht', 'none', 15.0)`)
	sameV4ID, _ := res.LastInsertId()
	eng.MaybeStartAdoption(ctx, sameV4ID)

	_ = db.QueryRow("SELECT status, adoption_status, rejection_reason FROM peers WHERE id = ?", sameV4ID).Scan(&status, &adoptStatus, &reason)
	if status != "rejected" || !strings.Contains(reason, "Same subnet (203.0.113.0/24)") {
		t.Fatalf("same-v4 DHT peer expected Same subnet (203.0.113.0/24), got status=%q reason=%q", status, reason)
	}

	// 3. DHT peer with good RTT (15ms) but same IPv6 /60 as trusted-v6 -> rejected with /60 subnet reason
	res, _ = db.Exec(`INSERT INTO peers (public_key, ip_address, status, is_manual, source, adoption_status, rtt_ms)
		VALUES ('dht-same-v6', '/ip6/2001:db8:abcd:1f::9/udp/8080/quic-v1', 'discovered', 0, 'dht', 'none', 15.0)`)
	sameV6ID, _ := res.LastInsertId()
	eng.MaybeStartAdoption(ctx, sameV6ID)

	_ = db.QueryRow("SELECT status, adoption_status, rejection_reason FROM peers WHERE id = ?", sameV6ID).Scan(&status, &adoptStatus, &reason)
	if status != "rejected" || !strings.Contains(reason, "Same subnet (2001:db8:abcd:10::/60)") {
		t.Fatalf("same-v6 DHT peer expected Same subnet (2001:db8:abcd:10::/60), got status=%q reason=%q", status, reason)
	}

	// 4. DHT peer in same /24 as local server (198.51.100.10) -> rejected as same subnet as local server
	res, _ = db.Exec(`INSERT INTO peers (public_key, ip_address, status, is_manual, source, adoption_status, rtt_ms)
		VALUES ('dht-local-sub', '/ip4/198.51.100.99/udp/8080/quic-v1', 'discovered', 0, 'dht', 'none', 15.0)`)
	localSubID, _ := res.LastInsertId()
	eng.MaybeStartAdoption(ctx, localSubID)

	_ = db.QueryRow("SELECT status, adoption_status, rejection_reason FROM peers WHERE id = ?", localSubID).Scan(&status, &adoptStatus, &reason)
	if status != "rejected" || !strings.Contains(reason, "Same subnet as local server (198.51.100.0/24)") {
		t.Fatalf("local-subnet DHT peer expected local server subnet rejection, got status=%q reason=%q", status, reason)
	}

	// 5. Verify ListPeers RPC returns RTTMs and RejectionReason faithfully over Cap'n Proto
	eng.AdminPublicKey = "admin-pk"
	handler := NewRPCHandler(eng, "admin-pk")
	srvClient := rpc.BackupServer(capnp.NewClient(handler.NewServer()))
	defer srvClient.Release()

	fut, rel := srvClient.ListPeers(ctx, nil)
	defer rel()
	rpcRes, err := fut.Struct()
	if err != nil {
		t.Fatalf("RPC ListPeers: %v", err)
	}
	peerList, err := rpcRes.Peers()
	if err != nil {
		t.Fatalf("RPC Peers list: %v", err)
	}
	foundClose := false
	for i := 0; i < peerList.Len(); i++ {
		p := peerList.At(i)
		if int64(p.Id()) == closeID {
			foundClose = true
			rr, _ := p.RejectionReason()
			if math.Abs(p.RttMs()-0.8) > 1e-6 || !strings.Contains(rr, "RTT too low") {
				t.Fatalf("RPC PeerInfo mismatch: rtt=%.2f reason=%q", p.RttMs(), rr)
			}
		}
	}
	if !foundClose {
		t.Fatalf("close DHT peer not found in RPC ListPeers")
	}

	// 6. Manual peer with low RTT (0.3ms) and same subnet as local server -> bypasses ALL limits!
	res, _ = db.Exec(`INSERT INTO peers (public_key, ip_address, status, is_manual, source, adoption_status, rtt_ms)
		VALUES ('manual-lan', '/ip4/198.51.100.11/udp/8080/quic-v1', 'untrusted', 1, 'manual', 'none', 0.3)`)
	manualID, _ := res.LastInsertId()
	// Register an active mock PeerNode so StartAdoptionTest doesn't need a real socket; we only verify it is NOT rejected.
	eng.MaybeStartAdoption(ctx, manualID)
	_ = db.QueryRow("SELECT status, rejection_reason FROM peers WHERE id = ?", manualID).Scan(&status, &reason)
	if status == "rejected" || reason != "" {
		t.Fatalf("manual peer MUST bypass all limits, got status=%q reason=%q", status, reason)
	}

	// 7. Re-evaluation after relaxing config (e.g. operator sets peer_min_rtt_ms: 0 for testing)
	eng.PeerMinRTTMs = 0
	if gotReason := eng.EvaluateDHTAdoptionEligibility(ctx, closeID, "/ip4/192.0.2.10/udp/8080/quic-v1", 0.8); gotReason != "" {
		t.Fatalf("expected peer to be eligible once peer_min_rtt_ms=0, got %q", gotReason)
	}
}

func TestOutboundSubnetDiversityAndPreferLowestRTT(t *testing.T) {
	t.Run("SoftPreferencePicksDistinctSubnetFirstThenFallsBack", func(t *testing.T) {
		assigned := runPlacementTest(t, placementOpts{
			v4Bits: 24,
			v6Bits: 60,
		}, []placementPeer{
			{addr: "/ip4/203.0.113.10/udp/8080/quic-v1", source: "dht"}, // Peer 1 (newest, subnet A)
			{addr: "/ip4/203.0.113.20/udp/8080/quic-v1", source: "dht"}, // Peer 2 (2nd newest, SAME subnet A)
			{addr: "/ip4/198.51.100.10/udp/8080/quic-v1", source: "dht"}, // Peer 3 (oldest, DISTINCT subnet B)
		}, 2)
		if assigned[0] != 1 || assigned[1] != 3 {
			t.Fatalf("soft preference failed: expected piece 0->peer 1, piece 1->peer 3, got %v", assigned)
		}

		assigned3 := runPlacementTest(t, placementOpts{
			v4Bits: 24,
			v6Bits: 60,
		}, []placementPeer{
			{addr: "/ip4/203.0.113.10/udp/8080/quic-v1", source: "dht"},
			{addr: "/ip4/203.0.113.20/udp/8080/quic-v1", source: "dht"},
			{addr: "/ip4/198.51.100.10/udp/8080/quic-v1", source: "dht"},
		}, 3)
		if len(assigned3) != 3 {
			t.Fatalf("expected soft mode fallback to place all 3 pieces, got %v", assigned3)
		}
	})

	t.Run("StrictModeDefersDuplicateDHTSubnetButManualBypasses", func(t *testing.T) {
		assigned := runPlacementTest(t, placementOpts{
			v4Bits:        24,
			v6Bits:        60,
			requireStrict: true,
		}, []placementPeer{
			{addr: "/ip4/203.0.113.10/udp/8080/quic-v1", source: "dht"},
			{addr: "/ip4/203.0.113.20/udp/8080/quic-v1", source: "dht"},
			{addr: "/ip4/198.51.100.10/udp/8080/quic-v1", source: "dht"},
		}, 3)
		if len(assigned) != 2 || assigned[0] != 1 || assigned[1] != 3 {
			t.Fatalf("expected strict mode to place only 2 pieces on DHT peers, got %v", assigned)
		}

		// Manual peers on the same subnet bypass strict subnet diversity
		assignedManual := runPlacementTest(t, placementOpts{
			v4Bits:        24,
			v6Bits:        60,
			requireStrict: true,
		}, []placementPeer{
			{addr: "/ip4/192.168.1.10/udp/8080/quic-v1", isManual: true, source: "manual"},
			{addr: "/ip4/192.168.1.11/udp/8080/quic-v1", isManual: true, source: "manual"},
			{addr: "/ip4/192.168.1.12/udp/8080/quic-v1", isManual: true, source: "manual"},
		}, 3)
		if len(assignedManual) != 3 {
			t.Fatalf("expected all 3 manual peers to bypass strict subnet diversity, got %v", assignedManual)
		}
	})

	t.Run("DisabledSubnetBitsAllowsAllPeersEvenInStrictMode", func(t *testing.T) {
		assigned := runPlacementTest(t, placementOpts{
			v4Bits:        0,
			v6Bits:        0,
			requireStrict: true,
		}, []placementPeer{
			{addr: "/ip4/192.168.1.10/udp/8080/quic-v1", source: "dht"},
			{addr: "/ip4/192.168.1.11/udp/8080/quic-v1", source: "dht"},
			{addr: "/ip4/192.168.1.12/udp/8080/quic-v1", source: "dht"},
		}, 3)
		if len(assigned) != 3 {
			t.Fatalf("expected v4Bits=0 to allow all 3 peers, got %v", assigned)
		}
	})

	t.Run("PreferLowestRTTAboveMinimumRanksFastOffsiteFirst", func(t *testing.T) {
		assigned := runPlacementTest(t, placementOpts{
			v4Bits:          24,
			v6Bits:          60,
			minRTTMs:        4.0,
			preferLowestRTT: true,
		}, []placementPeer{
			{addr: "/ip4/198.51.100.10/udp/8080/quic-v1", isManual: true, source: "manual", rttMs: 0.5}, // Peer 1: below min RTT (manual local) -> ranked last
			{addr: "/ip4/203.0.113.10/udp/8080/quic-v1", source: "dht", rttMs: 120.0},                   // Peer 2: high RTT -> #2
			{addr: "/ip4/192.0.2.10/udp/8080/quic-v1", source: "dht", rttMs: 12.0},                      // Peer 3: lowest RTT >= 4ms -> #1!
		}, 2)
		if assigned[0] != 3 || assigned[1] != 2 {
			t.Fatalf("prefer_lowest_rtt failed: expected piece 0->peer 3 (12ms), piece 1->peer 2 (120ms), got %v", assigned)
		}
	})
}

type placementOpts struct {
	v4Bits          int
	v6Bits          int
	requireStrict   bool
	minRTTMs        float64
	preferLowestRTT bool
}

type placementPeer struct {
	addr     string
	isManual bool
	source   string
	rttMs    float64
}

func runPlacementTest(t *testing.T, opts placementOpts, peers []placementPeer, numPieces int) map[int]int64 {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "server.db")
	queueDir := filepath.Join(dir, "queue")
	blobDir := filepath.Join(dir, "blobs")
	_ = os.MkdirAll(queueDir, 0755)
	_ = os.MkdirAll(blobDir, 0755)

	db, err := InitDB(dbPath)
	if err != nil {
		t.Fatalf("InitDB: %v", err)
	}
	defer db.Close()

	eng := NewEngine(EngineConfig{
		DB:                         db,
		SQLitePath:                 dbPath,
		BlobStoreDir:               blobDir,
		QueueDir:                   queueDir,
		DataShards:                 2,
		ParityShards:               1,
		ShardSize:                  2048,
		KeepLocalCopy:              true,
		PeerMinRTTMs:               opts.minRTTMs,
		PeerPreferLowestRTT:        opts.preferLowestRTT,
		PeerSubnetIPv4Bits:         opts.v4Bits,
		PeerSubnetIPv6Bits:         opts.v6Bits,
		PeerRequireSubnetDiversity: opts.requireStrict,
	})
	defer eng.Wait()

	if _, err := db.Exec("INSERT INTO shards (id, status, size, hash, sequence, mirrored, total_pieces) VALUES (1, 'sealed', 2048, 'parenthash1', 1, 0, ?)", numPieces); err != nil {
		t.Fatalf("insert shard: %v", err)
	}

	timestamps := []string{"2026-12-11 10:03:00", "2026-12-11 10:02:00", "2026-12-11 10:01:00"}
	for i, p := range peers {
		isManualInt := 0
		if p.isManual {
			isManualInt = 1
		}
		src := p.source
		if src == "" {
			src = "manual"
		}
		if _, err := db.Exec(
			"INSERT INTO peers (id, public_key, ip_address, status, is_manual, source, rtt_ms, max_storage_size, last_seen) VALUES (?, ?, ?, 'trusted', ?, ?, ?, 100, ?)",
			i+1, "pk-"+p.addr, p.addr, isManualInt, src, p.rttMs, timestamps[i],
		); err != nil {
			t.Fatalf("insert peer %d: %v", i+1, err)
		}
		handler := NewRPCHandler(eng, "pk-"+p.addr)
		eng.RegisterActivePeer(int64(i+1), rpc.PeerNode(capnp.NewClient(handler.NewServer())))
	}

	for p := 0; p < numPieces; p++ {
		pPath := filepath.Join(queueDir, "shard_1_piece_"+string(rune('0'+p)))
		if err := os.WriteFile(pPath, make([]byte, 1024), 0644); err != nil {
			t.Fatalf("write piece %d: %v", p, err)
		}
	}

	eng.TriggerOutbound(context.Background())

	rows, err := db.Query("SELECT piece_index, peer_id FROM outbound_pieces WHERE shard_id = 1 AND status = 'uploaded'")
	if err != nil {
		t.Fatalf("query outbound_pieces: %v", err)
	}
	defer rows.Close()

	assigned := make(map[int]int64)
	for rows.Next() {
		var pieceIdx int
		var peerID int64
		if err := rows.Scan(&pieceIdx, &peerID); err == nil {
			assigned[pieceIdx] = peerID
		}
	}
	return assigned
}
