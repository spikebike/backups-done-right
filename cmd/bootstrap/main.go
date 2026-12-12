package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/multiformats/go-multiaddr"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
)

func main() {
	keygen := flag.Bool("keygen", false, "Generate a new 24-word mnemonic and print the bootstrap PeerID")
	mnemonicFlag := flag.String("mnemonic", "", "24-word recovery mnemonic (or set BDR_BOOTSTRAP_MNEMONIC env var)")
	port := flag.String("port", "4001", "TCP/UDP port to listen on (IPv4 and IPv6)")
	protocolPrefix := flag.String("protocol-prefix", "/bdr/kad/1.0.0", "Private Kademlia DHT protocol prefix")
	stateDB := flag.String("state-db", "bootstrap_state.db", "SQLite path to persist Kademlia routing table & provider records across restarts (empty to disable)")
	enableRelay := flag.Bool("relay", true, "Enable limited Circuit Relay v2 for DCUtR UDP hole punching")
	bootstrapAddrs := flag.String("bootstrap", "", "Optional comma-separated multiaddrs of sibling bootstrap nodes")
	statsInterval := flag.Duration("stats-interval", time.Hour, "Interval for logging DHT swarm statistics")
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
		fmt.Println("=== NEW BDR BOOTSTRAP IDENTITY GENERATED ===")
		fmt.Printf("Mnemonic: %s\n\n", m)
		fmt.Printf("Peer ID: %s\n", pid.String())
		fmt.Printf("Example DNS multiaddr (IPv4 QUIC): /dns4/boot1.example.org/udp/%s/quic-v1/p2p/%s\n", *port, pid.String())
		fmt.Printf("Example DNS multiaddr (IPv6 QUIC): /dns6/boot1.example.org/udp/%s/quic-v1/p2p/%s\n", *port, pid.String())
		fmt.Println("============================================")
		return
	}

	mnemonic := strings.TrimSpace(*mnemonicFlag)
	if mnemonic == "" {
		mnemonic = strings.TrimSpace(os.Getenv("BDR_BOOTSTRAP_MNEMONIC"))
	}
	if mnemonic == "" {
		log.Fatal("Mnemonic is required: pass -mnemonic or set BDR_BOOTSTRAP_MNEMONIC (run with -keygen to generate one)")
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
	if *enableRelay {
		opts = append(opts, libp2p.EnableRelay())
	}

	h, err := libp2p.New(opts...)
	if err != nil {
		log.Fatalf("Failed to start libp2p host: %v", err)
	}
	defer h.Close()

	dhtOpts := []dht.Option{
		dht.Mode(dht.ModeServer),
	}
	if prefix := strings.TrimSpace(*protocolPrefix); prefix != "" {
		dhtOpts = append(dhtOpts, dht.ProtocolPrefix(protocol.ID(prefix)))
	}

	if dbPath := strings.TrimSpace(*stateDB); dbPath != "" {
		dhtDS, err := p2p.OpenSQLiteDatastore(dbPath)
		if err != nil {
			log.Fatalf("Failed to open DHT state database %q: %v", dbPath, err)
		}
		defer dhtDS.Close()
		dhtOpts = append(dhtOpts,
			dht.Datastore(dhtDS),
			dht.RoutingTablePersistence(5*time.Minute),
		)
		log.Printf("DHT state persistence enabled (db=%s)", dbPath)
	}

	// Note: defer order is LIFO, so kademliaDHT.Close() runs BEFORE dhtDS.Close()
	// and h.Close(), allowing RoutingTablePersistence to flush cleanly on shutdown.
	kademliaDHT, err := dht.New(h, dhtOpts...)
	if err != nil {
		log.Fatalf("Failed to start Kademlia DHT server: %v", err)
	}
	defer kademliaDHT.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := kademliaDHT.Bootstrap(ctx); err != nil {
		log.Fatalf("Failed to bootstrap DHT: %v", err)
	}

	if *bootstrapAddrs != "" {
		for _, raw := range strings.Split(*bootstrapAddrs, ",") {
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
			dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
			if err := h.Connect(dialCtx, *pi); err != nil {
				log.Printf("Warning: failed to connect to sibling bootstrap peer %s: %v", pi.ID, err)
			} else {
				log.Printf("Connected to sibling bootstrap peer: %s", pi.ID)
			}
			dialCancel()
		}
	}

	log.Printf("BDR Bootstrap Node started (protocol_prefix=%q, relay=%t)", *protocolPrefix, *enableRelay)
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
			if netSize, err := kademliaDHT.NetworkSize(); err == nil {
				log.Printf("Bootstrap Stats: connected_peers=%d routing_table=%d estimated_dht_network_size=%d", connected, rtSize, netSize)
			} else {
				log.Printf("Bootstrap Stats: connected_peers=%d routing_table=%d", connected, rtSize)
			}
		case sig := <-sigCh:
			log.Printf("Received %v, shutting down BDR bootstrap node...", sig)
			return
		}
	}
}
