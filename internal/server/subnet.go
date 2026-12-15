package server

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	"github.com/multiformats/go-multiaddr"
)

const (
	// PeerRTTEWMAAlpha controls exponential smoothing for ongoing ChallengePiece RTT updates.
	PeerRTTEWMAAlpha = 0.25

	// PeerPingSampleCount is the number of libp2p ping samples collected on initial
	// measurement; the minimum valid sample is used so transient jitter/GC pauses
	// cannot let a nearby peer bypass peer_min_rtt_ms.
	PeerPingSampleCount = 3

	// PeerPingTimeout bounds the total duration of initial libp2p ping sampling.
	PeerPingTimeout = 3 * time.Second
)

// SubnetKey returns a canonical CIDR bucket for peer subnet diversity using the
// configured IPv4 and IPv6 prefix lengths (e.g. "203.0.113.0/24" or
// "2001:db8:abcd:10::/60").
//
// Passing 0 (or negative) for ipv4Bits or ipv6Bits disables subnet bucketing for
// that address family. Unspecified addresses (0.0.0.0, ::), circuit-relay
// addresses (/p2p-circuit, whose IP belongs to the relay rather than the peer),
// DNS-only multiaddrs, and unparseable strings return "".
func SubnetKey(addrStr string, ipv4Bits, ipv6Bits int) string {
	ip, ok := extractIPFromAddr(addrStr)
	if !ok {
		return ""
	}
	ip = ip.Unmap()
	if !ip.IsValid() || ip.IsUnspecified() {
		return ""
	}
	if ip.Is4() {
		if ipv4Bits <= 0 {
			return ""
		}
		if ipv4Bits > 32 {
			ipv4Bits = 32
		}
		return netip.PrefixFrom(ip, ipv4Bits).Masked().String()
	}
	if ipv6Bits <= 0 {
		return ""
	}
	if ipv6Bits > 128 {
		ipv6Bits = 128
	}
	return netip.PrefixFrom(ip, ipv6Bits).Masked().String()
}

func extractIPFromAddr(addrStr string) (netip.Addr, bool) {
	trimmed := strings.TrimSpace(addrStr)
	if trimmed == "" {
		return netip.Addr{}, false
	}

	// 1. Try libp2p multiaddr (/ip4/... or /ip6/...).
	// Ignore /p2p-circuit addresses because their IP belongs to the relay node, not the target peer.
	if strings.HasPrefix(trimmed, "/") {
		if maddr, err := multiaddr.NewMultiaddr(trimmed); err == nil {
			if _, err := maddr.ValueForProtocol(multiaddr.P_CIRCUIT); err == nil {
				return netip.Addr{}, false
			}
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

// ComputeRTTEWMA updates an EWMA RTT estimate (in milliseconds) with a new sample.
func ComputeRTTEWMA(currentMs, sampleMs float64) float64 {
	if sampleMs <= 0 {
		return currentMs
	}
	if currentMs <= 0 {
		return sampleMs
	}
	return (1-PeerRTTEWMAAlpha)*currentMs + PeerRTTEWMAAlpha*sampleMs
}

// MeasurePeerRTT measures the round-trip latency to pid using libp2p's built-in
// ping protocol (/ipfs/ping/1.0.0), returning the minimum of up to
// PeerPingSampleCount samples. If Engine.PingPeerFunc is set (e.g. in tests),
// it is invoked instead.
func (e *Engine) MeasurePeerRTT(ctx context.Context, pid peer.ID) (time.Duration, error) {
	if e.PingPeerFunc != nil {
		return e.PingPeerFunc(ctx, pid)
	}
	if e.Host == nil {
		return 0, fmt.Errorf("p2p host not initialized")
	}

	pingCtx, cancel := context.WithTimeout(ctx, PeerPingTimeout)
	defer cancel()

	resCh := ping.Ping(pingCtx, e.Host, pid)
	var minRTT time.Duration
	var lastErr error
	samples := 0

	for samples < PeerPingSampleCount {
		select {
		case <-pingCtx.Done():
			if samples > 0 {
				return minRTT, nil
			}
			if lastErr != nil {
				return 0, lastErr
			}
			return 0, pingCtx.Err()
		case res, ok := <-resCh:
			if !ok {
				if samples > 0 {
					return minRTT, nil
				}
				if lastErr != nil {
					return 0, lastErr
				}
				return 0, fmt.Errorf("ping stream closed without samples")
			}
			if res.Error != nil {
				lastErr = res.Error
				if samples > 0 {
					return minRTT, nil
				}
				return 0, res.Error
			}
			if res.RTT > 0 {
				if samples == 0 || res.RTT < minRTT {
					minRTT = res.RTT
				}
				samples++
			}
		}
	}

	return minRTT, nil
}

// RecordPeerRTT updates peers.rtt_ms with a new RTT duration sample via EWMA
// and returns the updated value in milliseconds.
func (e *Engine) RecordPeerRTT(ctx context.Context, peerID int64, rtt time.Duration) float64 {
	if e.DB == nil || peerID <= 0 || rtt <= 0 {
		return 0
	}
	sampleMs := float64(rtt) / float64(time.Millisecond)
	var currentMs float64
	_ = e.DB.QueryRowContext(ctx, "SELECT rtt_ms FROM peers WHERE id = ?", peerID).Scan(&currentMs)
	updatedMs := ComputeRTTEWMA(currentMs, sampleMs)
	_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET rtt_ms = ? WHERE id = ?", updatedMs, peerID)
	return updatedMs
}

// localSubnets returns the set of subnet buckets belonging to this server's own
// non-unspecified addresses so DHT adoption never adopts a peer on the same subnet
// as the local server itself.
func (e *Engine) localSubnets() map[string]bool {
	subnets := make(map[string]bool)
	if e.PeerSubnetIPv4Bits <= 0 && e.PeerSubnetIPv6Bits <= 0 {
		return subnets
	}
	if e.Host != nil {
		for _, addr := range e.Host.Addrs() {
			if key := SubnetKey(addr.String(), e.PeerSubnetIPv4Bits, e.PeerSubnetIPv6Bits); key != "" {
				subnets[key] = true
			}
		}
	}
	if e.ListenAddress != "" {
		if key := SubnetKey(e.ListenAddress, e.PeerSubnetIPv4Bits, e.PeerSubnetIPv6Bits); key != "" {
			subnets[key] = true
		}
	}
	return subnets
}

// bestObservedPeerAddr returns the direct remote multiaddr from an active
// libp2p connection to pid when fallbackAddr has no extractable IP (e.g. a
// /p2p-circuit or DNS multiaddr).
func (e *Engine) bestObservedPeerAddr(pid peer.ID, fallbackAddr string) string {
	if SubnetKey(fallbackAddr, max(e.PeerSubnetIPv4Bits, 24), max(e.PeerSubnetIPv6Bits, 60)) != "" {
		return fallbackAddr
	}
	if e.Host != nil && pid != "" {
		for _, conn := range e.Host.Network().ConnsToPeer(pid) {
			remote := conn.RemoteMultiaddr()
			if remote == nil {
				continue
			}
			if _, err := remote.ValueForProtocol(multiaddr.P_CIRCUIT); err == nil {
				continue
			}
			if _, ok := extractIPFromAddr(remote.String()); ok {
				return remote.String()
			}
		}
	}
	return fallbackAddr
}

// EvaluateDHTAdoptionEligibility checks whether a DHT-discovered peer satisfies
// the configured peer_min_rtt_ms and peer_subnet_ipv4_bits / peer_subnet_ipv6_bits
// off-site diversity rules. Returns "" if eligible, or a human-readable rejection
// reason suitable for `client listpeers`.
//
// Manually added peers bypass this check entirely in MaybeStartAdoption.
func (e *Engine) EvaluateDHTAdoptionEligibility(ctx context.Context, peerID int64, ipAddr string, rttMs float64) string {
	if e.PeerMinRTTMs > 0 {
		if rttMs <= 0 {
			return "Ping failed (unable to measure RTT)"
		}
		if rttMs < e.PeerMinRTTMs {
			return fmt.Sprintf("RTT too low (%.1fms < %.1fms)", rttMs, e.PeerMinRTTMs)
		}
	}

	if e.PeerSubnetIPv4Bits > 0 || e.PeerSubnetIPv6Bits > 0 {
		subnet := SubnetKey(ipAddr, e.PeerSubnetIPv4Bits, e.PeerSubnetIPv6Bits)
		if subnet != "" {
			if e.localSubnets()[subnet] {
				return fmt.Sprintf("Same subnet as local server (%s)", subnet)
			}
			if e.DB != nil {
				rows, err := e.DB.QueryContext(ctx, `
					SELECT ip_address
					FROM peers
					WHERE id != ?
					  AND (status = 'trusted' OR adoption_status = 'testing')
				`, peerID)
				if err == nil {
					defer rows.Close()
					for rows.Next() {
						var existingAddr string
						if err := rows.Scan(&existingAddr); err == nil {
							if SubnetKey(existingAddr, e.PeerSubnetIPv4Bits, e.PeerSubnetIPv6Bits) == subnet {
								return fmt.Sprintf("Same subnet (%s)", subnet)
							}
						}
					}
				}
			}
		}
	}

	return ""
}
