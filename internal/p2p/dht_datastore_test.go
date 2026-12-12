package p2p

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	ds "github.com/ipfs/go-datastore"
	dsq "github.com/ipfs/go-datastore/query"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

func TestSQLiteDatastoreCRUDQueryBatchAndReopen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "dht.db")

	store, err := OpenSQLiteDatastore(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLiteDatastore: %v", err)
	}

	k1 := ds.NewKey("/rt/peer1")
	k2 := ds.NewKey("/rt/peer2")
	k3 := ds.NewKey("/providers/abc")

	if err := store.Put(ctx, k1, []byte("val1")); err != nil {
		t.Fatalf("Put k1: %v", err)
	}
	if ok, err := store.Has(ctx, k1); err != nil || !ok {
		t.Fatalf("Has k1: ok=%v err=%v", ok, err)
	}
	if sz, err := store.GetSize(ctx, k1); err != nil || sz != 4 {
		t.Fatalf("GetSize k1: sz=%d err=%v", sz, err)
	}
	if _, err := store.Get(ctx, k2); err != ds.ErrNotFound {
		t.Fatalf("expected ErrNotFound for missing key, got %v", err)
	}

	// Batch put & delete
	b, err := store.Batch(ctx)
	if err != nil {
		t.Fatalf("Batch: %v", err)
	}
	_ = b.Put(ctx, k2, []byte("val2"))
	_ = b.Put(ctx, k3, []byte("prov"))
	if err := b.Commit(ctx); err != nil {
		t.Fatalf("Batch.Commit: %v", err)
	}

	// Prefix query under /rt should return exactly k1 and k2 (not k3)
	res, err := store.Query(ctx, dsq.Query{Prefix: "/rt"})
	if err != nil {
		t.Fatalf("Query(/rt): %v", err)
	}
	entries, err := res.Rest()
	if err != nil {
		t.Fatalf("Query.Rest: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 entries under /rt, got %d: %+v", len(entries), entries)
	}

	// Delete k1
	if err := store.Delete(ctx, k1); err != nil {
		t.Fatalf("Delete k1: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify persistence
	store2, err := OpenSQLiteDatastore(dbPath)
	if err != nil {
		t.Fatalf("reopen OpenSQLiteDatastore: %v", err)
	}
	defer store2.Close()

	if _, err := store2.Get(ctx, k1); err != ds.ErrNotFound {
		t.Fatalf("expected deleted k1 to remain absent after reopen, got %v", err)
	}
	got2, err := store2.Get(ctx, k2)
	if err != nil || !bytes.Equal(got2, []byte("val2")) {
		t.Fatalf("reopened k2 mismatch: got=%q err=%v", got2, err)
	}
	got3, err := store2.Get(ctx, k3)
	if err != nil || !bytes.Equal(got3, []byte("prov")) {
		t.Fatalf("reopened k3 mismatch: got=%q err=%v", got3, err)
	}
}

func TestDHTRoutingTablePersistsAcrossRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "rt_persist.db")
	const testPrefix = protocol.ID("/bdr/kad/test-persist/1.0.0")
	// go-libp2p-kad-dht saves routing table snapshots once RT size >= minRTRefreshThreshold (10).
	const numPeers = 10

	peerInfos := make([]peer.AddrInfo, 0, numPeers)
	for i := 0; i < numPeers; i++ {
		h, err := libp2p.New(
			libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
			TLSOnlySecurity(),
		)
		if err != nil {
			t.Fatalf("peer host %d: %v", i, err)
		}
		defer h.Close()

		d, err := dht.New(h, dht.Mode(dht.ModeServer), dht.ProtocolPrefix(testPrefix))
		if err != nil {
			t.Fatalf("peer dht %d: %v", i, err)
		}
		defer d.Close()

		peerInfos = append(peerInfos, peer.AddrInfo{ID: h.ID(), Addrs: h.Addrs()})
	}

	// Run 1 of Node A: connect to 10 DHT peers, verify routing table populated, then close DHT cleanly.
	ds1, err := OpenSQLiteDatastore(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLiteDatastore(1): %v", err)
	}
	hostA1, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		TLSOnlySecurity(),
	)
	if err != nil {
		t.Fatalf("hostA1: %v", err)
	}
	dhtA1, err := dht.New(
		hostA1,
		dht.Mode(dht.ModeServer),
		dht.ProtocolPrefix(testPrefix),
		dht.Datastore(ds1),
		dht.RoutingTablePersistence(time.Minute),
	)
	if err != nil {
		t.Fatalf("dhtA1: %v", err)
	}

	for _, pi := range peerInfos {
		if err := hostA1.Connect(ctx, pi); err != nil {
			t.Fatalf("hostA1 connect to %s: %v", pi.ID, err)
		}
	}
	// Wait for Identify + DHT routing table population
	deadline := time.Now().Add(5 * time.Second)
	for dhtA1.RoutingTable().Size() < numPeers && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if dhtA1.RoutingTable().Size() < numPeers {
		t.Fatalf("expected %d peers in dhtA1 routing table before shutdown, got %d", numPeers, dhtA1.RoutingTable().Size())
	}

	// Close DHT BEFORE host so RoutingTablePersistence flushes k-buckets to SQLite.
	if err := dhtA1.Close(); err != nil {
		t.Fatalf("dhtA1.Close: %v", err)
	}
	_ = hostA1.Close()
	_ = ds1.Close()

	// Run 2 of Node A: reopen SQLite datastore with ZERO bootstrap peers configured;
	// DHT must automatically load and reconnect to saved peers from SQLite!
	ds2, err := OpenSQLiteDatastore(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLiteDatastore(2): %v", err)
	}
	defer ds2.Close()

	hostA2, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
		TLSOnlySecurity(),
	)
	if err != nil {
		t.Fatalf("hostA2: %v", err)
	}
	defer hostA2.Close()

	dhtA2, err := dht.New(
		hostA2,
		dht.Mode(dht.ModeServer),
		dht.ProtocolPrefix(testPrefix),
		dht.Datastore(ds2),
		dht.RoutingTablePersistence(time.Minute),
	)
	if err != nil {
		t.Fatalf("dhtA2: %v", err)
	}
	defer dhtA2.Close()

	if err := dhtA2.Bootstrap(ctx); err != nil {
		t.Fatalf("dhtA2.Bootstrap: %v", err)
	}

	deadline = time.Now().Add(5 * time.Second)
	for dhtA2.RoutingTable().Size() == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if dhtA2.RoutingTable().Size() == 0 {
		t.Fatalf("expected dhtA2 to restore peers from persisted SQLite routing table on restart")
	}
	t.Logf("Restored %d peers from persisted SQLite DHT routing table with zero bootstrap peers", dhtA2.RoutingTable().Size())
}
