package p2p

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/host/autorelay"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

// NATIntroductionRelayLimit returns strict signaling-only Circuit Relay v2
// limits (128 KiB per direction, 2 minutes max) — enough for TLS 1.3 + DCUtR
// UDP hole-punch coordination while guaranteeing bulk 256MB backup shards
// cannot be proxied through a bootstrap or helper node.
func NATIntroductionRelayLimit() *relay.RelayLimit {
	return &relay.RelayLimit{
		Duration: 2 * time.Minute,
		Data:     128 * 1024, // 128 KiB per direction (signaling / hole-punch intro only)
	}
}

// LoggingRelayACL implements relay.ACLFilter, allowing all signaling-only NAT
// introduction requests while invoking optional callbacks for observability.
type LoggingRelayACL struct {
	OnReserve func(p peer.ID, addr multiaddr.Multiaddr)
	OnConnect func(src peer.ID, srcAddr multiaddr.Multiaddr, dest peer.ID)
}

func (a *LoggingRelayACL) AllowReserve(p peer.ID, addr multiaddr.Multiaddr) bool {
	if a != nil && a.OnReserve != nil {
		a.OnReserve(p, addr)
	}
	return true
}

func (a *LoggingRelayACL) AllowConnect(src peer.ID, srcAddr multiaddr.Multiaddr, dest peer.ID) bool {
	if a != nil && a.OnConnect != nil {
		a.OnConnect(src, srcAddr, dest)
	}
	return true
}

// BootstrapNATOptions returns libp2p options for a publicly reachable TBR
// bootstrap node acting as an AutoNAT oracle and signaling-only Circuit Relay
// v2 NAT introducer for peers behind NATs. Extra relayOpts (such as
// relay.WithACL for verbose logging) are appended to EnableRelayService.
func BootstrapNATOptions(enableRelayService bool, relayOpts ...relay.Option) []libp2p.Option {
	opts := []libp2p.Option{
		libp2p.ForceReachabilityPublic(), // Public VPS: activate AutoNAT & Relay v2 immediately
		libp2p.EnableNATService(),        // AutoNAT: help NAT'd peers detect their reachability
		libp2p.EnableHolePunching(),      // DCUtR hole punching
	}
	if enableRelayService {
		allRelayOpts := append([]relay.Option{relay.WithLimit(NATIntroductionRelayLimit())}, relayOpts...)
		opts = append(opts,
			libp2p.EnableRelay(),
			libp2p.EnableRelayService(allRelayOpts...),
		)
	}
	return opts
}

// HostRef holds a libp2p host pointer populated right after libp2p.New so
// callbacks like AutoRelay's PeerSource can safely read connected peers.
type HostRef struct {
	ptr atomic.Pointer[host.Host]
}

// Set stores the created libp2p host.
func (r *HostRef) Set(h host.Host) {
	r.ptr.Store(&h)
}

// Get returns the stored libp2p host (or nil before Set is called).
func (r *HostRef) Get() host.Host {
	p := r.ptr.Load()
	if p == nil {
		return nil
	}
	return *p
}

// ServerNATOptions returns libp2p NAT traversal options for a TBR backup
// server:
//   - AutoNAT service + signaling-only Relay v2 service (auto-enabled only if
//     this server is detected to be publicly reachable)
//   - AutoRelay backed by configured bootstrap_peers AND connected swarm peers
//     (so NAT'd servers reserve signaling slots and advertise /p2p-circuit addrs)
//   - DCUtR UDP hole punching (EnableHolePunching)
//   - Optional UPnP / NAT-PMP port mapping
func ServerNATOptions(hostRef *HostRef, bootstrapAddrs []string, enableUPnP bool) []libp2p.Option {
	var staticRelays []peer.AddrInfo
	for _, raw := range bootstrapAddrs {
		maddr, err := multiaddr.NewMultiaddr(raw)
		if err != nil {
			continue
		}
		if pi, err := peer.AddrInfoFromP2pAddr(maddr); err == nil {
			staticRelays = append(staticRelays, *pi)
		}
	}

	peerSource := func(ctx context.Context, numPeers int) <-chan peer.AddrInfo {
		ch := make(chan peer.AddrInfo)
		go func() {
			defer close(ch)
			sent := 0
			seen := make(map[peer.ID]struct{})

			emit := func(pi peer.AddrInfo) bool {
				if pi.ID == "" || len(pi.Addrs) == 0 {
					return true
				}
				if h := hostRef.Get(); h != nil && pi.ID == h.ID() {
					return true
				}
				if _, ok := seen[pi.ID]; ok {
					return true
				}
				seen[pi.ID] = struct{}{}
				select {
				case ch <- pi:
					sent++
					return sent < numPeers
				case <-ctx.Done():
					return false
				}
			}

			// 1. Prefer configured bootstrap/introducer nodes first.
			for _, pi := range staticRelays {
				if !emit(pi) {
					return
				}
			}

			// 2. Also offer currently connected swarm peers (e.g. publicly reachable
			// TBR servers running Relay v2) so NAT introductions still work even if
			// bootstrap servers are temporarily offline.
			if h := hostRef.Get(); h != nil {
				for _, pid := range h.Network().Peers() {
					pi := h.Peerstore().PeerInfo(pid)
					if !emit(pi) {
						return
					}
				}
			}
		}()
		return ch
	}

	opts := []libp2p.Option{
		libp2p.EnableRelay(),
		libp2p.EnableNATService(),
		libp2p.EnableRelayService(relay.WithLimit(NATIntroductionRelayLimit())),
		libp2p.EnableAutoRelayWithPeerSource(
			peerSource,
			autorelay.WithMinCandidates(1),
			autorelay.WithNumRelays(2),
			autorelay.WithBootDelay(10*time.Second),
		),
		libp2p.EnableHolePunching(),
	}
	if enableUPnP {
		opts = append(opts, libp2p.NATPortMap())
	}
	return opts
}

// hasDirectConn reports whether h currently holds at least one non-limited
// (direct, non-relayed) connection to p.
func hasDirectConn(h host.Host, p peer.ID) bool {
	for _, c := range h.Network().ConnsToPeer(p) {
		if !c.Stat().Limited {
			return true
		}
	}
	return false
}

// WaitForDirectConnection checks if h already has a direct (non-limited)
// connection to p. If only a limited Circuit Relay v2 introduction connection
// is active, it waits up to maxWait for DCUtR hole punching (or reverse direct
// dial) to establish a direct connection before opening TBR RPC/data streams.
// Returns true if a direct connection is available.
func WaitForDirectConnection(ctx context.Context, h host.Host, p peer.ID, maxWait time.Duration) bool {
	if h == nil {
		return false
	}
	if hasDirectConn(h, p) {
		return true
	}
	if len(h.Network().ConnsToPeer(p)) == 0 || maxWait <= 0 {
		return false
	}

	directReady := make(chan struct{}, 1)
	notif := &network.NotifyBundle{
		ConnectedF: func(_ network.Network, conn network.Conn) {
			if conn.RemotePeer() == p && !conn.Stat().Limited {
				select {
				case directReady <- struct{}{}:
				default:
				}
			}
		},
	}
	h.Network().Notify(notif)
	defer h.Network().StopNotify(notif)

	// Re-check after registering the notifier to avoid a race.
	if hasDirectConn(h, p) {
		return true
	}

	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	select {
	case <-directReady:
		return true
	case <-timer.C:
		return hasDirectConn(h, p)
	case <-ctx.Done():
		return false
	}
}

func isCircuitMultiaddr(a multiaddr.Multiaddr) bool {
	if a == nil {
		return false
	}
	_, err := a.ValueForProtocol(multiaddr.P_CIRCUIT)
	return err == nil
}

// SelectBestMultiaddr picks the best dialable address from a peer's advertised
// multiaddrs using TBR's default TCP-preferred transport policy.
func SelectBestMultiaddr(addrs []multiaddr.Multiaddr) multiaddr.Multiaddr {
	return SelectBestMultiaddrWithPreference(addrs, true)
}

// SelectBestMultiaddrWithPreference picks the best dialable address from a
// peer's advertised multiaddrs:
//  1. A direct publicly routable address matching the preferred transport (TCP or QUIC)
//  2. Any other direct publicly routable address
//  3. A /p2p-circuit NAT introduction address (for NAT'd peers)
//  4. A direct private/loopback address matching the preferred transport
//  5. Fallback to the first non-nil address
func SelectBestMultiaddrWithPreference(addrs []multiaddr.Multiaddr, preferTCP bool) multiaddr.Multiaddr {
	matchesPreferred := func(a multiaddr.Multiaddr) bool {
		if preferTCP {
			return isTCPMultiaddr(a)
		}
		return isQUICMultiaddr(a)
	}

	var pubFallback, circuit, privPreferred, privFallback multiaddr.Multiaddr
	for _, a := range addrs {
		if a == nil {
			continue
		}
		if isCircuitMultiaddr(a) {
			if circuit == nil {
				circuit = a
			}
			continue
		}
		if manet.IsPublicAddr(a) {
			if matchesPreferred(a) {
				return a
			}
			if pubFallback == nil {
				pubFallback = a
			}
			continue
		}
		if matchesPreferred(a) && privPreferred == nil {
			privPreferred = a
		}
		if privFallback == nil {
			privFallback = a
		}
	}
	if pubFallback != nil {
		return pubFallback
	}
	if circuit != nil {
		return circuit
	}
	if privPreferred != nil {
		return privPreferred
	}
	return privFallback
}
