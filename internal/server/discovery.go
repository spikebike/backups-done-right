package server

import (
	"context"
	"log"
	"strings"
	"time"

	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/discovery"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/discovery/routing"
	discoveryutil "github.com/libp2p/go-libp2p/p2p/discovery/util"
	"github.com/multiformats/go-multiaddr"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
)

const (
	DiscoveryServiceTag    = "tbr-v1.0"
	DiscoveryFindLimit     = 1000
	SwarmEstimateInterval  = time.Hour
	DHTPersistenceInterval = time.Hour
)

// StartDiscoveryWorker initializes the DHT (public IPFS DHT by default, or an
// isolated private DHT when DHTProtocolPrefix is configured) and periodically
// advertises, discovers peers, and logs an hourly TBR swarm size estimate.
func (e *Engine) StartDiscoveryWorker(ctx context.Context) {
	privatePrefix := strings.TrimSpace(e.DHTProtocolPrefix)
	isPrivate := privatePrefix != ""

	var dhtOpts []dht.Option
	// 1. Initialize DHT
	// We use ModeAuto so that nodes with public IPs (like VPS) can become
	// DHT servers and participate in the routing table, making them much
	// easier to find. Nodes behind NAT will remain in client mode.
	dhtOpts = append(dhtOpts, dht.Mode(dht.ModeAuto))
	if isPrivate {
		dhtOpts = append(dhtOpts, dht.ProtocolPrefix(protocol.ID(privatePrefix)))
	}

	// Persist Kademlia routing table k-buckets and provider records in SQLite so
	// restarts immediately reconnect to saved peers instead of starting cold.
	if e.DB != nil {
		if dhtDS, dsErr := p2p.NewSQLiteDatastore(e.DB, false); dsErr == nil {
			dhtOpts = append(dhtOpts,
				dht.Datastore(dhtDS),
				dht.RoutingTablePersistence(DHTPersistenceInterval),
			)
		} else {
			log.Printf("DiscoveryWorker: warning: failed to initialize persistent DHT datastore: %v", dsErr)
		}
	}

	// Seed DHT bootstrapping with configured bootstrap peers AND recently-seen TBR
	// peers from SQLite so nodes can still rejoin a private DHT even if bootstrap
	// servers are temporarily unreachable.
	dhtOpts = append(dhtOpts, dht.BootstrapPeersFunc(func() []peer.AddrInfo {
		return e.collectBootstrapPeers(isPrivate)
	}))

	kademliaDHT, err := dht.New(e.Host, dhtOpts...)
	if err != nil {
		log.Printf("DiscoveryWorker: failed to create DHT: %v", err)
		return
	}

	// 2. Bootstrap the DHT
	if err = kademliaDHT.Bootstrap(ctx); err != nil {
		log.Printf("DiscoveryWorker: failed to bootstrap DHT: %v", err)
		_ = kademliaDHT.Close()
		return
	}

	// 3. Log private mode & proactively connect to bootstrap peers
	if isPrivate {
		log.Printf("DiscoveryWorker: Starting in PRIVATE DHT mode (protocol_prefix=%s, bootstrap_peers=%d)", privatePrefix, len(e.BootstrapPeers))
		if len(e.BootstrapPeers) == 0 {
			log.Printf("DiscoveryWorker: WARNING: private DHT mode enabled with no bootstrap_peers configured (relying on persisted routing table / known DB peers)")
		}
	}

	for _, pi := range e.collectBootstrapPeers(isPrivate) {
		// Connect with a short timeout to prevent blocking everything
		dialCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if err := e.Host.Connect(dialCtx, pi); err == nil {
			if e.Verbose {
				log.Printf("DiscoveryWorker: Connected to bootstrap node: %s", pi.ID)
			}
		}
		cancel()
	}

	// Share DHT globally for peer tracking fallbacks
	e.DHT = kademliaDHT

	routingDiscovery := routing.NewRoutingDiscovery(kademliaDHT)

	// 4. Periodically Advertise ourselves, find others, and log hourly swarm estimates
	go func() {
		defer kademliaDHT.Close()
		// Wait briefly to warm up the DHT routing table before announcing ourselves
		// (30s in production, capped to DiscoveryInterval for accelerated tests).
		warmup := 30 * time.Second
		if e.DiscoveryInterval > 0 && e.DiscoveryInterval < warmup {
			warmup = e.DiscoveryInterval
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(warmup):
		}

		var lastEstimateLog time.Time

		for {
			// Advertise our presence
			discoveryutil.Advertise(ctx, routingDiscovery, DiscoveryServiceTag)

			if e.Verbose {
				rtSize := kademliaDHT.RoutingTable().Size()
				log.Printf("DiscoveryWorker: Announced our presence to the DHT (%s). Routing Table size: %d", DiscoveryServiceTag, rtSize)
			}

			// Find others (raise default cap of 100 to DiscoveryFindLimit for accurate population tracking)
			peerChan, err := routingDiscovery.FindPeers(ctx, DiscoveryServiceTag, discovery.Limit(DiscoveryFindLimit))
			if err != nil {
				log.Printf("DiscoveryWorker: failed to find peers: %v", err)
			} else {
				foundSelf := false
				uniquePeers := map[peer.ID]struct{}{e.Host.ID(): {}}
				for p := range peerChan {
					if p.ID == e.Host.ID() {
						foundSelf = true
						continue
					}
					if _, dup := uniquePeers[p.ID]; dup {
						continue
					}
					uniquePeers[p.ID] = struct{}{}

					// Attempt to connect to discovered peers and trigger a handshake.
					if err := e.RegisterAndHandshakeDHT(ctx, p); err == nil {
						if e.Verbose {
							log.Printf("DiscoveryWorker: Successfully connected and handshaked with discovered peer: %s", p.ID.String())
						}
					}
				}

				foundOthers := len(uniquePeers) - 1
				if e.Verbose {
					log.Printf("DiscoveryWorker: Scan complete. Found self: %t, Found unique others: %d", foundSelf, foundOthers)
				}

				// Always log an hourly TBR swarm population estimate (independent of -v)
				// so operators can track growth toward the private-DHT transition threshold.
				if lastEstimateLog.IsZero() || time.Since(lastEstimateLog) >= SwarmEstimateInterval {
					var knownDBPeers int
					if e.DB != nil {
						_ = e.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM peers").Scan(&knownDBPeers)
					}
					rtSize := kademliaDHT.RoutingTable().Size()
					if isPrivate {
						netSize, nsErr := kademliaDHT.NetworkSize()
						if nsErr == nil {
							log.Printf("DiscoveryWorker: [Hourly Swarm Estimate] mode=private prefix=%s tag=%s estimated_tbr_peers=%d (found_others=%d, known_db_peers=%d, dht_routing_table=%d, dht_network_size=%d)",
								privatePrefix, DiscoveryServiceTag, len(uniquePeers), foundOthers, knownDBPeers, rtSize, netSize)
						} else {
							log.Printf("DiscoveryWorker: [Hourly Swarm Estimate] mode=private prefix=%s tag=%s estimated_tbr_peers=%d (found_others=%d, known_db_peers=%d, dht_routing_table=%d)",
								privatePrefix, DiscoveryServiceTag, len(uniquePeers), foundOthers, knownDBPeers, rtSize)
						}
					} else {
						log.Printf("DiscoveryWorker: [Hourly Swarm Estimate] mode=public tag=%s estimated_tbr_peers=%d (found_others=%d, known_db_peers=%d, dht_routing_table=%d)",
							DiscoveryServiceTag, len(uniquePeers), foundOthers, knownDBPeers, rtSize)
					}
					lastEstimateLog = time.Now()
				}
			}

			// 5. Retry known peers from database (manually added or previous acquaintances)
			e.retryKnownPeers(ctx)

			discInterval := e.DiscoveryInterval
			if discInterval <= 0 {
				discInterval = 15 * time.Minute
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(discInterval):
				// Re-discovery cycle
			}
		}
	}()
}

func (e *Engine) retryKnownPeers(ctx context.Context) {
	// Query peers that haven't been seen recently or are not currently connected,
	// prioritizing manually added or data-bearing peers (and enabling reborn
	// peers in recovery mode to be discovered and dialed via the DHT).
	rows, err := e.DB.QueryContext(ctx, "SELECT id, ip_address, public_key, first_seen, is_manual, current_shards FROM peers WHERE status NOT IN ('blocked', 'rejected')")
	if err != nil {
		log.Printf("DiscoveryWorker: failed to query known peers for retry: %v", err)
		return
	}
	defer rows.Close()

	type retryPeer struct {
		id            int64
		addrStr       string
		pubKeyHex     string
		firstSeenStr  string
		isManual      int
		currentShards int
	}
	var candidates []retryPeer
	for rows.Next() {
		var c retryPeer
		if err := rows.Scan(&c.id, &c.addrStr, &c.pubKeyHex, &c.firstSeenStr, &c.isManual, &c.currentShards); err == nil {
			candidates = append(candidates, c)
		}
	}
	rows.Close()

	for _, c := range candidates {
		id, addrStr, pubKeyHex, firstSeenStr, isManual, currentShards := c.id, c.addrStr, c.pubKeyHex, c.firstSeenStr, c.isManual, c.currentShards

		pid, err := crypto.PeerIDFromPubKeyHex(pubKeyHex)
		if err != nil {
			continue
		}
		if e.Host.Network().Connectedness(pid) == network.Connected {
			continue
		}

		maddr, err := multiaddr.NewMultiaddr(addrStr)
		if err != nil {
			continue
		}

		peerInfo := peer.AddrInfo{
			ID:    pid,
			Addrs: []multiaddr.Multiaddr{maddr},
		}

		// Attempt to connect to last known address
		if err := e.Host.Connect(ctx, peerInfo); err != nil {
			// If dial fails, and they are essential (manual or data-bearing), try the DHT fallback
			if (isManual == 1 || currentShards > 0) && e.DHT != nil {
				if e.Verbose {
					log.Printf("DiscoveryWorker: Essential peer %s not reachable at %s, searching DHT...", pubKeyHex, addrStr)
				}
				newInfo, dhtErr := e.DHT.FindPeer(ctx, pid)
				if dhtErr == nil && len(newInfo.Addrs) > 0 {
					// Found! Prefer direct public addr, then /p2p-circuit NAT intro addr.
					best := p2p.SelectBestMultiaddr(newInfo.Addrs)
					if best == nil {
						continue
					}
					newAddr := best.String()
					if e.Verbose {
						log.Printf("DiscoveryWorker: Found new address for peer %s: %s", pubKeyHex, newAddr)
					}
					_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET ip_address = ? WHERE id = ?", newAddr, id)

					// Re-dial with full info from DHT and open /tbr/rpc/2.0.0 so a
					// recovering peer receives our PeerNode capability for AttemptRescue.
					if err := e.Host.Connect(ctx, newInfo); err == nil {
						if e.Verbose {
							log.Printf("DiscoveryWorker: Successfully connected to moved peer %s via DHT", pubKeyHex)
						}
						_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET last_seen = CURRENT_TIMESTAMP, offline_since = NULL WHERE id = ?", id)
						if cli, dialErr := e.GetOrDialPeer(ctx, id); dialErr == nil {
							cli.Close()
						}
						continue
					}
				}
			}

			// Failed both direct and DHT fallbacks. Check for 72-hour eviction.
			firstSeen, _ := time.Parse("2006-01-02 15:04:05", firstSeenStr)
			if !firstSeen.IsZero() && time.Since(firstSeen) > 72*time.Hour {
				log.Printf("DiscoveryWorker: Evicting peer %s after 72 hours of failed connection attempts", pubKeyHex)
				_, _ = e.DB.ExecContext(ctx, "DELETE FROM peers WHERE id = ?", id)
			}
			continue
		}

		// Success! Mark as seen and open RPC channel if needed.
		if e.Verbose {
			log.Printf("DiscoveryWorker: Successfully reconnected to known peer %s", pubKeyHex)
		}
		_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET last_seen = CURRENT_TIMESTAMP, offline_since = NULL WHERE id = ?", id)
		if cli, dialErr := e.GetOrDialPeer(ctx, id); dialErr == nil {
			cli.Close()
		}
	}
}

// collectBootstrapPeers returns deduplicated AddrInfos from configured
// bootstrap_peers (plus default IPFS bootstrappers in public mode) and recent
// non-blocked peers from TBR's SQLite peers table.
func (e *Engine) collectBootstrapPeers(isPrivate bool) []peer.AddrInfo {
	byID := make(map[peer.ID]peer.AddrInfo)
	addAddrInfo := func(pi peer.AddrInfo) {
		if pi.ID == "" || (e.Host != nil && pi.ID == e.Host.ID()) || len(pi.Addrs) == 0 {
			return
		}
		if existing, ok := byID[pi.ID]; ok {
			existing.Addrs = append(existing.Addrs, pi.Addrs...)
			byID[pi.ID] = existing
		} else {
			byID[pi.ID] = pi
		}
	}

	if !isPrivate {
		for _, addr := range dht.DefaultBootstrapPeers {
			if pi, err := peer.AddrInfoFromP2pAddr(addr); err == nil {
				addAddrInfo(*pi)
			}
		}
	}

	for _, addrStr := range e.BootstrapPeers {
		maddr, err := multiaddr.NewMultiaddr(addrStr)
		if err != nil {
			continue
		}
		if pi, err := peer.AddrInfoFromP2pAddr(maddr); err == nil {
			addAddrInfo(*pi)
		}
	}

	// Include up to 32 most recently seen non-blocked TBR peers from SQLite as
	// resilient fallback bootstrappers if primary bootstrap nodes are offline.
	if e.DB != nil {
		rows, err := e.DB.Query(`
			SELECT ip_address, public_key
			FROM peers
			WHERE status NOT IN ('blocked', 'rejected') AND ip_address != ''
			ORDER BY last_seen DESC
			LIMIT 32
		`)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var addrStr, pubKeyHex string
				if err := rows.Scan(&addrStr, &pubKeyHex); err != nil {
					continue
				}
				pid, err := crypto.PeerIDFromPubKeyHex(pubKeyHex)
				if err != nil {
					continue
				}
				maddr, err := multiaddr.NewMultiaddr(addrStr)
				if err != nil {
					continue
				}
				addAddrInfo(peer.AddrInfo{ID: pid, Addrs: []multiaddr.Multiaddr{maddr}})
			}
		}
	}

	result := make([]peer.AddrInfo, 0, len(byID))
	for _, pi := range byID {
		result = append(result, pi)
	}
	return result
}
