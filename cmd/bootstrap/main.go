package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	ds "github.com/ipfs/go-datastore"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/multiformats/go-multiaddr"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
)

const (
	peerSnapshotKey     = "/tbr-bootstrap/peers"
	maxSavedPeers       = 256
	persistenceInterval = time.Hour
)

type persistedPeer struct {
	ID    string   `json:"id"`
	Addrs []string `json:"addrs"`
}

func savePeerSnapshot(ctx context.Context, store *p2p.SQLiteDatastore, h host.Host, kademliaDHT *dht.IpfsDHT) (int, error) {
	if store == nil {
		return 0, nil
	}

	seen := make(map[peer.ID]struct{})
	var ids []peer.ID
	addID := func(pid peer.ID) {
		if pid == "" || pid == h.ID() {
			return
		}
		if _, ok := seen[pid]; ok {
			return
		}
		seen[pid] = struct{}{}
		ids = append(ids, pid)
	}

	// Collect from both Kademlia routing table and currently connected peers
	// so even small swarms (<10 peers) are preserved across bootstrap reboots.
	for _, pid := range kademliaDHT.RoutingTable().ListPeers() {
		addID(pid)
	}
	for _, pid := range h.Network().Peers() {
		addID(pid)
	}

	if len(ids) == 0 {
		// Don't overwrite a previously saved peer list with an empty snapshot
		// (e.g. if restarted briefly during an outage).
		return 0, nil
	}

	snapshot := make([]persistedPeer, 0, min(len(ids), maxSavedPeers))
	for _, pid := range ids {
		if len(snapshot) >= maxSavedPeers {
			break
		}
		addrs := h.Peerstore().Addrs(pid)
		var addrStrs []string
		for _, a := range addrs {
			// Skip ephemeral circuit-relay addresses
			if _, err := a.ValueForProtocol(multiaddr.P_CIRCUIT); err == nil {
				continue
			}
			addrStrs = append(addrStrs, a.String())
		}
		if len(addrStrs) == 0 {
			continue
		}
		snapshot = append(snapshot, persistedPeer{
			ID:    pid.String(),
			Addrs: addrStrs,
		})
	}

	if len(snapshot) == 0 {
		return 0, nil
	}

	encoded, err := json.Marshal(snapshot)
	if err != nil {
		return 0, err
	}
	if err := store.Put(ctx, ds.NewKey(peerSnapshotKey), encoded); err != nil {
		return 0, err
	}
	return len(snapshot), nil
}

func loadPeerSnapshot(ctx context.Context, store *p2p.SQLiteDatastore, selfID peer.ID) []peer.AddrInfo {
	if store == nil {
		return nil
	}
	raw, err := store.Get(ctx, ds.NewKey(peerSnapshotKey))
	if err != nil {
		return nil
	}

	var snapshot []persistedPeer
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		log.Printf("Warning: failed to parse saved bootstrap peer snapshot: %v", err)
		return nil
	}

	peers := make([]peer.AddrInfo, 0, len(snapshot))
	for _, sp := range snapshot {
		pid, err := peer.Decode(sp.ID)
		if err != nil || pid == selfID {
			continue
		}
		var addrs []multiaddr.Multiaddr
		for _, s := range sp.Addrs {
			if m, err := multiaddr.NewMultiaddr(s); err == nil {
				addrs = append(addrs, m)
			}
		}
		if len(addrs) > 0 {
			peers = append(peers, peer.AddrInfo{ID: pid, Addrs: addrs})
		}
	}
	return peers
}

func parseBootstrapAddrs(rawList string, selfID peer.ID) []peer.AddrInfo {
	var peers []peer.AddrInfo
	for _, raw := range strings.Split(rawList, ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		maddr, err := multiaddr.NewMultiaddr(raw)
		if err != nil {
			log.Printf("Ignoring invalid sibling bootstrap addr %q: %v", raw, err)
			continue
		}
		pi, err := peer.AddrInfoFromP2pAddr(maddr)
		if err != nil {
			log.Printf("Ignoring sibling bootstrap addr without /p2p/ %q: %v", raw, err)
			continue
		}
		if pi.ID == selfID {
			continue
		}
		peers = append(peers, *pi)
	}
	return peers
}

func main() {
	keygen := flag.Bool("keygen", false, "Generate a new 24-word mnemonic and print the bootstrap PeerID")
	mnemonicFlag := flag.String("mnemonic", "", "24-word recovery mnemonic (or set TBR_BOOTSTRAP_MNEMONIC env var)")
	port := flag.String("port", "4001", "TCP/UDP port to listen on (IPv4 and IPv6)")
	protocolPrefix := flag.String("protocol-prefix", "/tbr/kad/1.0.0", "Private Kademlia DHT protocol prefix")
	stateDB := flag.String("state-db", "bootstrap_state.db", "SQLite path to persist Kademlia routing table & provider records across restarts (empty to disable)")
	enableRelay := flag.Bool("relay", true, "Enable AutoNAT + signaling-only Circuit Relay v2 NAT introductions (128 KiB / 2 min limit) for DCUtR hole punching")
	bootstrapAddrs := flag.String("bootstrap", "", "Optional comma-separated multiaddrs of sibling bootstrap nodes")
	statsInterval := flag.Duration("stats-interval", time.Hour, "Interval for logging DHT swarm statistics and saving peer table")
	verbose := flag.Bool("v", false, "Log new peers, NAT introductions (reservations/connects), and DHT routing table updates")
	flag.Parse()

	if *keygen {
		m, err := crypto.GenerateMnemonic()
		if err != nil {
			log.Fatalf("Failed to generate mnemonic: %v", err)
		}
		id, err := crypto.DeriveIdentity(m, true)
		if err != nil {
			log.Fatalf("Failed to derive identity: %v", err)
		}
		pid, err := peer.IDFromPrivateKey(id.Libp2pPrivKey)
		if err != nil {
			log.Fatalf("Failed to derive PeerID: %v", err)
		}
		fmt.Println("=== NEW TBR BOOTSTRAP IDENTITY GENERATED ===")
		fmt.Printf("Mnemonic: %s\n\n", m)
		fmt.Printf("Peer ID: %s\n", pid.String())
		fmt.Printf("Example DNS multiaddr (IPv4 QUIC): /dns4/boot1.example.org/udp/%s/quic-v1/p2p/%s\n", *port, pid.String())
		fmt.Printf("Example DNS multiaddr (IPv6 QUIC): /dns6/boot1.example.org/udp/%s/quic-v1/p2p/%s\n", *port, pid.String())
		fmt.Println("============================================")
		return
	}

	mnemonic := strings.TrimSpace(*mnemonicFlag)
	if mnemonic == "" {
		mnemonic = strings.TrimSpace(os.Getenv("TBR_BOOTSTRAP_MNEMONIC"))
	}
	if mnemonic == "" {
		log.Fatal("Mnemonic is required: pass -mnemonic or set TBR_BOOTSTRAP_MNEMONIC (run with -keygen to generate one)")
	}

	id, err := crypto.DeriveIdentity(mnemonic, true)
	if err != nil {
		log.Fatalf("Failed to derive identity: %v", err)
	}

	rm, err := p2p.NewServerResourceManager(16)
	if err != nil {
		log.Fatalf("Failed to initialize resource manager: %v", err)
	}

	listenAddrs := []string{
		fmt.Sprintf("/ip4/0.0.0.0/tcp/%s", *port),
		fmt.Sprintf("/ip4/0.0.0.0/udp/%s/quic-v1", *port),
		fmt.Sprintf("/ip6/::/tcp/%s", *port),
		fmt.Sprintf("/ip6/::/udp/%s/quic-v1", *port),
	}

	opts := []libp2p.Option{
		libp2p.ListenAddrStrings(listenAddrs...),
		libp2p.Identity(id.Libp2pPrivKey),
		p2p.TLSOnlySecurity(),
		libp2p.ResourceManager(rm),
	}
	var relayOpts []relay.Option
	if *verbose {
		relayOpts = append(relayOpts, relay.WithACL(&p2p.LoggingRelayACL{
			OnReserve: func(p peer.ID, addr multiaddr.Multiaddr) {
				log.Printf("NAT intro reservation: peer=%s addr=%s", p.String(), addr.String())
			},
			OnConnect: func(src peer.ID, srcAddr multiaddr.Multiaddr, dest peer.ID) {
				log.Printf("NAT introduction: src=%s (%s) -> dest=%s", src.String(), srcAddr.String(), dest.String())
			},
		}))
	}
	opts = append(opts, p2p.BootstrapNATOptions(*enableRelay, relayOpts...)...)

	h, err := libp2p.New(opts...)
	if err != nil {
		log.Fatalf("Failed to start libp2p host: %v", err)
	}
	defer h.Close()

	// Track and optionally log each new peer seen when launched with -v.
	var seenMu sync.Mutex
	seenPeers := make(map[peer.ID]struct{})
	h.Network().Notify(&network.NotifyBundle{
		ConnectedF: func(n network.Network, conn network.Conn) {
			pid := conn.RemotePeer()
			seenMu.Lock()
			_, alreadySeen := seenPeers[pid]
			if !alreadySeen {
				seenPeers[pid] = struct{}{}
			}
			totalSeen := len(seenPeers)
			seenMu.Unlock()

			if *verbose && !alreadySeen {
				log.Printf("New peer seen: %s via %s (total_seen=%d, connected=%d)", pid.String(), conn.RemoteMultiaddr().String(), totalSeen, len(n.Peers()))
			}
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var dhtDS *p2p.SQLiteDatastore
	dhtOpts := []dht.Option{
		dht.Mode(dht.ModeServer),
	}
	if prefix := strings.TrimSpace(*protocolPrefix); prefix != "" {
		dhtOpts = append(dhtOpts, dht.ProtocolPrefix(protocol.ID(prefix)))
	}

	if dbPath := strings.TrimSpace(*stateDB); dbPath != "" {
		dhtDS, err = p2p.OpenSQLiteDatastore(dbPath)
		if err != nil {
			log.Fatalf("Failed to open DHT state database %q: %v", dbPath, err)
		}
		defer dhtDS.Close()
		dhtOpts = append(dhtOpts,
			dht.Datastore(dhtDS),
			dht.RoutingTablePersistence(persistenceInterval),
		)
		log.Printf("DHT state persistence enabled (db=%s, interval=%s)", dbPath, persistenceInterval)
	}

	siblingPeers := parseBootstrapAddrs(*bootstrapAddrs, h.ID())
	savedPeers := loadPeerSnapshot(ctx, dhtDS, h.ID())

	// Combine sibling bootstrap nodes + persisted peer snapshot so the bootstrap
	// node immediately rejoins the existing DHT after a reboot (preventing splits
	// even when the swarm has fewer than 10 peers).
	collectSeeds := func() []peer.AddrInfo {
		byID := make(map[peer.ID]peer.AddrInfo)
		add := func(pi peer.AddrInfo) {
			if pi.ID == "" || pi.ID == h.ID() || len(pi.Addrs) == 0 {
				return
			}
			if cur, ok := byID[pi.ID]; ok {
				cur.Addrs = append(cur.Addrs, pi.Addrs...)
				byID[pi.ID] = cur
			} else {
				byID[pi.ID] = pi
			}
		}
		for _, pi := range siblingPeers {
			add(pi)
		}
		for _, pi := range savedPeers {
			add(pi)
		}
		out := make([]peer.AddrInfo, 0, len(byID))
		for _, pi := range byID {
			out = append(out, pi)
		}
		return out
	}

	dhtOpts = append(dhtOpts, dht.BootstrapPeersFunc(collectSeeds))

	// Note: defer order is LIFO, so kademliaDHT.Close() runs BEFORE dhtDS.Close()
	// and h.Close(), allowing RoutingTablePersistence to flush cleanly on shutdown.
	kademliaDHT, err := dht.New(h, dhtOpts...)
	if err != nil {
		log.Fatalf("Failed to start Kademlia DHT server: %v", err)
	}
	defer kademliaDHT.Close()

	if *verbose {
		rt := kademliaDHT.RoutingTable()
		prevAdded := rt.PeerAdded
		rt.PeerAdded = func(pid peer.ID) {
			if prevAdded != nil {
				prevAdded(pid)
			}
			log.Printf("DHT routing table peer added: %s", pid.String())
		}
		prevRemoved := rt.PeerRemoved
		rt.PeerRemoved = func(pid peer.ID) {
			if prevRemoved != nil {
				prevRemoved(pid)
			}
			log.Printf("DHT routing table peer removed: %s", pid.String())
		}
	}

	if err := kademliaDHT.Bootstrap(ctx); err != nil {
		log.Fatalf("Failed to bootstrap DHT: %v", err)
	}

	// Proactively dial sibling bootstrap peers and saved peers from SQLite on boot
	// so we rejoin the live DHT immediately rather than waiting for peers to redial us.
	initialSeeds := collectSeeds()
	if len(initialSeeds) > 0 {
		log.Printf("Reconnecting to %d seed/persisted peers on startup...", len(initialSeeds))
		var wg sync.WaitGroup
		for _, pi := range initialSeeds {
			wg.Add(1)
			go func(target peer.AddrInfo) {
				defer wg.Done()
				dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
				defer dialCancel()
				if err := h.Connect(dialCtx, target); err != nil {
					if *verbose {
						log.Printf("Startup dial to %s failed: %v", target.ID, err)
					}
				} else if *verbose {
					log.Printf("Reconnected to persisted/sibling peer on startup: %s", target.ID)
				}
			}(pi)
		}
		wg.Wait()
	}

	log.Printf("TBR Bootstrap Node started (protocol_prefix=%q, nat_intro_relay=%t, verbose=%t)", *protocolPrefix, *enableRelay, *verbose)
	log.Printf("Peer ID: %s", h.ID().String())
	for _, addr := range h.Addrs() {
		log.Printf("  - %s/p2p/%s", addr.String(), h.ID().String())
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	ticker := time.NewTicker(*statsInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			rtSize := kademliaDHT.RoutingTable().Size()
			connected := len(h.Network().Peers())
			savedCount, saveErr := savePeerSnapshot(ctx, dhtDS, h, kademliaDHT)
			if saveErr != nil {
				log.Printf("Warning: failed to save hourly peer snapshot: %v", saveErr)
			}
			if netSize, err := kademliaDHT.NetworkSize(); err == nil {
				log.Printf("Bootstrap Stats: connected_peers=%d routing_table=%d estimated_dht_network_size=%d saved_peers=%d", connected, rtSize, netSize, savedCount)
			} else {
				log.Printf("Bootstrap Stats: connected_peers=%d routing_table=%d saved_peers=%d", connected, rtSize, savedCount)
			}
		case sig := <-sigCh:
			log.Printf("Received %v, flushing DHT peer table and shutting down TBR bootstrap node...", sig)
			if savedCount, err := savePeerSnapshot(ctx, dhtDS, h, kademliaDHT); err != nil {
				log.Printf("Warning: failed to save peer snapshot on shutdown: %v", err)
			} else if savedCount > 0 {
				log.Printf("Saved %d peers to SQLite before shutdown.", savedCount)
			}
			return
		}
	}
}
