package p2p

import (
	"fmt"
	"net"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	"github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

const (
	// TransportTCP prefers TCP (+ TLS 1.3 + yamux 16 MiB windows) for direct
	// connections and bulk /tbr/stream/2.0.0 transfers, falling back to QUIC
	// automatically if TCP is unreachable or for NAT hole punching.
	TransportTCP = "tcp"
	// TransportQUIC prefers QUIC (UDP) over TCP using libp2p's DefaultDialRanker.
	TransportQUIC = "quic"

	privateFallbackDelay = 30 * time.Millisecond
	publicFallbackDelay  = 250 * time.Millisecond
	relayFallbackDelay   = 500 * time.Millisecond
)

// NormalizePreferredTransport normalizes a configured transport preference to
// "tcp" (default) or "quic".
func NormalizePreferredTransport(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case TransportQUIC:
		return TransportQUIC
	default:
		return TransportTCP
	}
}

// PreferTCP reports whether the configured transport preference favors TCP over QUIC.
func PreferTCP(preferredTransport string) bool {
	return NormalizePreferredTransport(preferredTransport) != TransportQUIC
}

// DefaultMaxConcurrentStreams returns a CPU-scaled default concurrency level
// for /tbr/stream/2.0.0 transfers when network.max_concurrent_streams is unset.
func DefaultMaxConcurrentStreams() int {
	n := runtime.NumCPU()
	if n < 8 {
		return 8
	}
	if n > 32 {
		return 32
	}
	return n
}

// DialRankerOption returns the libp2p swarm option configuring dial transport
// preference ("tcp" prefers TCP with automatic QUIC fallback; "quic" uses
// libp2p's QUIC-first DefaultDialRanker).
func DialRankerOption(preferredTransport string) libp2p.Option {
	if PreferTCP(preferredTransport) {
		return libp2p.SwarmOpts(swarm.WithDialRanker(PreferTCPDialRanker))
	}
	return libp2p.SwarmOpts(swarm.WithDialRanker(swarm.DefaultDialRanker))
}

func isTCPMultiaddr(a multiaddr.Multiaddr) bool {
	if a == nil {
		return false
	}
	_, err := a.ValueForProtocol(multiaddr.P_TCP)
	return err == nil
}

func isQUICMultiaddr(a multiaddr.Multiaddr) bool {
	if a == nil {
		return false
	}
	if _, err := a.ValueForProtocol(multiaddr.P_QUIC_V1); err == nil {
		return true
	}
	_, err := a.ValueForProtocol(multiaddr.P_QUIC)
	return err == nil
}

func isIPv6Multiaddr(a multiaddr.Multiaddr) bool {
	if a == nil {
		return false
	}
	_, err := a.ValueForProtocol(multiaddr.P_IP6)
	return err == nil
}

func multiaddrPort(a multiaddr.Multiaddr) int {
	if p, err := a.ValueForProtocol(multiaddr.P_TCP); err == nil {
		if n, err := strconv.Atoi(p); err == nil {
			return n
		}
	}
	if p, err := a.ValueForProtocol(multiaddr.P_UDP); err == nil {
		if n, err := strconv.Atoi(p); err == nil {
			return n
		}
	}
	return 65536
}

// PreferTCPDialRanker ranks outgoing libp2p dial attempts so direct TCP
// connections are dialed first (for maximum bulk throughput over kernel TCP +
// hardware AES-GCM TLS on 10G–200G Ethernet/IPoIB and low CPU overhead on home
// links), while keeping QUIC as an automatic fallback (30ms private / 250ms
// public) and preserving Circuit Relay v2 NAT introductions (500ms fallback
// when direct addrs exist, immediate when only relay addrs exist).
func PreferTCPDialRanker(addrs []multiaddr.Multiaddr) []network.AddrDelay {
	var privateAddrs, publicAddrs, relayAddrs []multiaddr.Multiaddr
	for _, a := range addrs {
		if a == nil {
			continue
		}
		if isCircuitMultiaddr(a) {
			relayAddrs = append(relayAddrs, a)
		} else if manet.IsPrivateAddr(a) || manet.IsIPLoopback(a) {
			privateAddrs = append(privateAddrs, a)
		} else {
			publicAddrs = append(publicAddrs, a)
		}
	}

	var out []network.AddrDelay
	out = append(out, rankDirectGroupPreferTCP(privateAddrs, privateFallbackDelay)...)
	out = append(out, rankDirectGroupPreferTCP(publicAddrs, publicFallbackDelay)...)

	hasDirect := len(privateAddrs) > 0 || len(publicAddrs) > 0
	for _, r := range relayAddrs {
		d := time.Duration(0)
		if hasDirect {
			d = relayFallbackDelay
		}
		out = append(out, network.AddrDelay{Addr: r, Delay: d})
	}
	return out
}

func rankDirectGroupPreferTCP(addrs []multiaddr.Multiaddr, fallbackDelay time.Duration) []network.AddrDelay {
	if len(addrs) == 0 {
		return nil
	}
	var tcpAddrs, quicAddrs, otherAddrs []multiaddr.Multiaddr
	for _, a := range addrs {
		switch {
		case isTCPMultiaddr(a):
			tcpAddrs = append(tcpAddrs, a)
		case isQUICMultiaddr(a):
			quicAddrs = append(quicAddrs, a)
		default:
			otherAddrs = append(otherAddrs, a)
		}
	}

	sortByFamilyAndPort := func(list []multiaddr.Multiaddr) {
		sort.SliceStable(list, func(i, j int) bool {
			v6i, v6j := isIPv6Multiaddr(list[i]), isIPv6Multiaddr(list[j])
			if v6i != v6j {
				return v6i // Prefer IPv6 first (Happy Eyeballs)
			}
			return multiaddrPort(list[i]) < multiaddrPort(list[j])
		})
	}
	sortByFamilyAndPort(tcpAddrs)
	sortByFamilyAndPort(quicAddrs)

	var out []network.AddrDelay
	appendRanked := func(list []multiaddr.Multiaddr, baseDelay time.Duration) {
		for idx, a := range list {
			d := baseDelay
			if idx > 0 {
				d += fallbackDelay
			}
			out = append(out, network.AddrDelay{Addr: a, Delay: d})
		}
	}

	if len(tcpAddrs) > 0 {
		appendRanked(tcpAddrs, 0)
		appendRanked(quicAddrs, fallbackDelay)
	} else {
		// No TCP addresses present: dial QUIC immediately with zero added latency.
		appendRanked(quicAddrs, 0)
	}

	otherDelay := time.Duration(0)
	if len(tcpAddrs) > 0 || len(quicAddrs) > 0 {
		otherDelay = time.Second
	}
	for _, a := range otherAddrs {
		out = append(out, network.AddrDelay{Addr: a, Delay: otherDelay})
	}
	return out
}

// ParseDialAddrs parses either an explicit multiaddr or a bare host:port string
// (IPv4, IPv6, or DNS hostname) into one or more dialable multiaddrs.
// For bare host:port inputs, both TCP and QUIC multiaddrs are returned in
// preferred transport order so libp2p can use the preferred transport with
// seamless fallback.
func ParseDialAddrs(addrStr string, preferTCP bool) ([]multiaddr.Multiaddr, error) {
	if maddr, err := multiaddr.NewMultiaddr(addrStr); err == nil {
		return []multiaddr.Multiaddr{maddr}, nil
	}

	hostAddr, portStr, err := net.SplitHostPort(addrStr)
	if err != nil {
		return nil, fmt.Errorf("invalid address format %q: %w", addrStr, err)
	}

	proto := "dns"
	if ip := net.ParseIP(hostAddr); ip != nil {
		if ip.To4() != nil {
			proto = "ip4"
			hostAddr = ip.To4().String()
		} else {
			proto = "ip6"
			hostAddr = ip.String()
		}
	}

	tcpAddr, err := multiaddr.NewMultiaddr(fmt.Sprintf("/%s/%s/tcp/%s", proto, hostAddr, portStr))
	if err != nil {
		return nil, fmt.Errorf("invalid tcp multiaddr for %q: %w", addrStr, err)
	}
	quicAddr, err := multiaddr.NewMultiaddr(fmt.Sprintf("/%s/%s/udp/%s/quic-v1", proto, hostAddr, portStr))
	if err != nil {
		return nil, fmt.Errorf("invalid quic multiaddr for %q: %w", addrStr, err)
	}

	if preferTCP {
		return []multiaddr.Multiaddr{tcpAddr, quicAddr}, nil
	}
	return []multiaddr.Multiaddr{quicAddr, tcpAddr}, nil
}
