package server

import (
	"net"
	"net/netip"
	"strings"

	"github.com/multiformats/go-multiaddr"
)

// PublicSubnetKey returns a canonical subnet bucket for Sybil/diversity
// placement ("a.b.c.0/24" for public IPv4, "xxxx:xxxx:xxxx::/48" for public
// IPv6). Loopback, RFC 1918 / RFC 4193 private, link-local, unspecified, or
// unparseable addresses return "" (exempt) so local/LAN/Docker testing is
// never blocked.
func PublicSubnetKey(addrStr string) string {
	ip, ok := extractIPFromAddr(addrStr)
	if !ok {
		return ""
	}
	ip = ip.Unmap()
	if !ip.IsValid() || ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
		return ""
	}
	if ip.Is4() {
		return netip.PrefixFrom(ip, 24).Masked().String()
	}
	return netip.PrefixFrom(ip, 48).Masked().String()
}

func extractIPFromAddr(addrStr string) (netip.Addr, bool) {
	trimmed := strings.TrimSpace(addrStr)
	if trimmed == "" {
		return netip.Addr{}, false
	}

	// 1. Try libp2p multiaddr (/ip4/... or /ip6/...)
	if strings.HasPrefix(trimmed, "/") {
		if maddr, err := multiaddr.NewMultiaddr(trimmed); err == nil {
			if v4, err := maddr.ValueForProtocol(multiaddr.P_IP4); err == nil {
				if ip, err := netip.ParseAddr(v4); err == nil {
					return ip, true
				}
			}
			if v6, err := maddr.ValueForProtocol(multiaddr.P_IP6); err == nil {
				if ip, err := netip.ParseAddr(v6); err == nil {
					return ip, true
				}
			}
		}
		return netip.Addr{}, false
	}

	// 2. Try host:port
	if host, _, err := net.SplitHostPort(trimmed); err == nil {
		if ip, err := netip.ParseAddr(host); err == nil {
			return ip, true
		}
	}

	// 3. Try bare IP
	if ip, err := netip.ParseAddr(trimmed); err == nil {
		return ip, true
	}

	return netip.Addr{}, false
}
