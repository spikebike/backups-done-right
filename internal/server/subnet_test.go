package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	capnp "capnproto.org/go/capnp/v3"
	"p2p-backup/internal/rpc"
)

func TestPublicSubnetKey(t *testing.T) {
	tests := []struct {
		addr string
		want string
	}{
		// Public IPv4 (multiaddr, host:port, bare IP) -> /24
		{"/ip4/203.0.113.10/udp/8080/quic-v1", "203.0.113.0/24"},
		{"/ip4/203.0.113.250/tcp/8080", "203.0.113.0/24"},
		{"198.51.100.42:8080", "198.51.100.0/24"},
		{"198.51.100.99", "198.51.100.0/24"},

		// Public IPv6 -> /48
		{"/ip6/2001:db8:abcd:1::1/udp/8080/quic-v1", "2001:db8:abcd::/48"},
		{"/ip6/2001:db8:abcd:ffff::9/tcp/8080", "2001:db8:abcd::/48"},
		{"[2001:db8:1234:5::1]:8080", "2001:db8:1234::/48"},

		// IPv4-mapped IPv6 -> unmapped IPv4 /24
		{"::ffff:203.0.113.7", "203.0.113.0/24"},

		// Exempt: loopback, RFC 1918 private, RFC 4193 ULA, link-local, unspecified, DNS-only
		{"/ip4/127.0.0.1/tcp/8080", ""},
		{"/ip6/::1/tcp/8080", ""},
		{"/ip4/192.168.1.10/udp/8080/quic-v1", ""},
		{"/ip4/10.0.5.12/tcp/8080", ""},
		{"/ip4/172.16.0.4/tcp/8080", ""},
		{"/ip6/fd12:3456:789a::1/tcp/8080", ""},
		{"/ip6/fe80::1/tcp/8080", ""},
		{"/ip4/0.0.0.0/tcp/8080", ""},
		{"/dns4/boot1.example.org/udp/4001/quic-v1", ""},
		{"", ""},
	}

	for _, tc := range tests {
		got := PublicSubnetKey(tc.addr)
		if got != tc.want {
			t.Errorf("PublicSubnetKey(%q) = %q, want %q", tc.addr, got, tc.want)
		}
	}
}

func TestOutboundSubnetDiversitySoftStrictAndLANExempt(t *testing.T) {
	t.Run("SoftPreferencePicksDistinctSubnetFirstThenFallsBack", func(t *testing.T) {
		assigned := runPlacementTest(t, false, []string{
			"/ip4/203.0.113.10/udp/8080/quic-v1", // Peer 1 (newest, subnet A)
			"/ip4/203.0.113.20/udp/8080/quic-v1", // Peer 2 (2nd newest, SAME subnet A)
			"/ip4/198.51.100.10/udp/8080/quic-v1", // Peer 3 (oldest, DISTINCT subnet B)
		}, 2)
		// Piece 0 -> Peer 1 (subnet A). Piece 1 MUST prefer Peer 3 (subnet B) over newer Peer 2 (subnet A)!
		if assigned[0] != 1 || assigned[1] != 3 {
			t.Fatalf("soft preference failed: expected piece 0->peer 1, piece 1->peer 3, got %v", assigned)
		}

		// With 3 pieces and only 2 subnets, soft mode MUST fall back to Peer 2 for piece 2
		assigned3 := runPlacementTest(t, false, []string{
			"/ip4/203.0.113.10/udp/8080/quic-v1",
			"/ip4/203.0.113.20/udp/8080/quic-v1",
			"/ip4/198.51.100.10/udp/8080/quic-v1",
		}, 3)
		if len(assigned3) != 3 {
			t.Fatalf("expected soft mode fallback to place all 3 pieces, got %v", assigned3)
		}
	})

	t.Run("StrictModeDefersDuplicatePublicSubnet", func(t *testing.T) {
		assigned := runPlacementTest(t, true, []string{
			"/ip4/203.0.113.10/udp/8080/quic-v1", // Peer 1 (subnet A)
			"/ip4/203.0.113.20/udp/8080/quic-v1", // Peer 2 (SAME subnet A)
			"/ip4/198.51.100.10/udp/8080/quic-v1", // Peer 3 (subnet B)
		}, 3)
		// Strict mode must place only 2 pieces (Peer 1 + Peer 3) and defer piece 2!
		if len(assigned) != 2 {
			t.Fatalf("expected strict mode to place only 2 pieces across 2 distinct /24s, got %v", assigned)
		}
		if assigned[0] != 1 || assigned[1] != 3 {
			t.Fatalf("unexpected strict placement: %v", assigned)
		}
	})

	t.Run("LANPeersAreExemptEvenInStrictMode", func(t *testing.T) {
		assigned := runPlacementTest(t, true, []string{
			"/ip4/192.168.1.10/udp/8080/quic-v1",
			"/ip4/192.168.1.11/udp/8080/quic-v1",
			"/ip4/192.168.1.12/udp/8080/quic-v1",
		}, 3)
		if len(assigned) != 3 {
			t.Fatalf("expected all 3 LAN peers to be exempt from strict subnet diversity, got %v", assigned)
		}
	})
}

func runPlacementTest(t *testing.T, requireStrict bool, peerAddrs []string, numPieces int) map[int]int64 {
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
		DB:                     db,
		SQLitePath:             dbPath,
		BlobStoreDir:           blobDir,
		QueueDir:               queueDir,
		DataShards:             2,
		ParityShards:           1,
		ShardSize:              2048,
		KeepLocalCopy:          true,
		RequireSubnetDiversity: requireStrict,
	})
	defer eng.Wait()

	if _, err := db.Exec("INSERT INTO shards (id, status, size, hash, sequence, mirrored, total_pieces) VALUES (1, 'sealed', 2048, 'parenthash1', 1, 0, ?)", numPieces); err != nil {
		t.Fatalf("insert shard: %v", err)
	}

	timestamps := []string{"2026-12-11 10:03:00", "2026-12-11 10:02:00", "2026-12-11 10:01:00"}
	for i, addr := range peerAddrs {
		if _, err := db.Exec(
			"INSERT INTO peers (id, public_key, ip_address, status, max_storage_size, last_seen) VALUES (?, ?, ?, 'trusted', 100, ?)",
			i+1, "pk-"+addr, addr, timestamps[i],
		); err != nil {
			t.Fatalf("insert peer %d: %v", i+1, err)
		}
		handler := NewRPCHandler(eng, "pk-"+addr)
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
