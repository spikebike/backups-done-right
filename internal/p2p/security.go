package p2p

import (
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/protocol"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	libp2ptls "github.com/libp2p/go-libp2p/p2p/security/tls"
)

const (
	// ProtocolRPC is the PQ-TLS-wrapped Cap'n Proto control-plane protocol ID.
	ProtocolRPC protocol.ID = "/bdr/rpc/2.0.0"
	// ProtocolStream is the PQ-TLS-wrapped raw binary data-plane protocol ID.
	ProtocolStream protocol.ID = "/bdr/stream/2.0.0"

	// MaxRPCMessageSize caps Cap'n Proto control-plane messages (and TraverseLimit)
	// at 8 MiB. All bulk data (client uploads/downloads and peer shard pushes/pulls)
	// runs over /bdr/stream/2.0.0 rather than Cap'n Proto.
	MaxRPCMessageSize = 8 * 1024 * 1024
)

// TLSOnlySecurity returns a libp2p option that enables only TLS 1.3
// (/tls/1.0.0) and disables Noise, preventing active downgrades to classical
// X25519 on TCP connections so Go's hybrid post-quantum TLS 1.3 key exchange
// is used on both TCP and QUIC transports.
func TLSOnlySecurity() libp2p.Option {
	return libp2p.Security(libp2ptls.ID, libp2ptls.New)
}

// NewServerResourceManager builds a bounded libp2p ResourceManager sized for
// a BDR server node, replacing rcmgr.InfiniteLimits to mitigate DoS and Sybil
// resource exhaustion while preserving headroom for DHT and bulk shard streams.
func NewServerResourceManager(maxConcurrentStreams int) (network.ResourceManager, error) {
	if maxConcurrentStreams <= 0 {
		maxConcurrentStreams = 4
	}

	// Copy defaults so we never mutate the package-level DefaultLimits.
	limits := rcmgr.DefaultLimits
	libp2p.SetDefaultServiceLimits(&limits)

	// Bound per-peer resource consumption so a single abusive peer cannot
	// exhaust connections, streams, or memory.
	peerStreamCap := max(maxConcurrentStreams*2, 16)
	limits.PeerBaseLimit = rcmgr.BaseLimit{
		ConnsInbound:    4,
		ConnsOutbound:   4,
		Conns:           6,
		StreamsInbound:  max(peerStreamCap*4, 64),
		StreamsOutbound: max(peerStreamCap*4, 64),
		Streams:         max(peerStreamCap*6, 128),
		Memory:          128 << 20, // 128 MiB per peer base
		FD:              4,
	}
	limits.PeerLimitIncrease = rcmgr.BaseLimitIncrease{
		StreamsInbound:  16,
		StreamsOutbound: 16,
		Streams:         32,
		Memory:          32 << 20, // +32 MiB per extra GiB allocated to libp2p
		FDFraction:      1.0 / 64,
	}

	// Control plane (/bdr/rpc/1.0.0): lightweight persistent RPC streams.
	limits.AddProtocolLimit(
		ProtocolRPC,
		rcmgr.BaseLimit{
			StreamsInbound:  128,
			StreamsOutbound: 128,
			Streams:         256,
			Memory:          64 << 20,
		},
		rcmgr.BaseLimitIncrease{
			StreamsInbound:  64,
			StreamsOutbound: 64,
			Streams:         128,
			Memory:          32 << 20,
		},
	)
	limits.AddProtocolPeerLimit(
		ProtocolRPC,
		rcmgr.BaseLimit{
			StreamsInbound:  4,
			StreamsOutbound: 4,
			Streams:         8,
			Memory:          16 << 20,
		},
		rcmgr.BaseLimitIncrease{},
	)

	// Data plane (/bdr/stream/1.0.0): bulk piece transfers, gated by the
	// server's streamSemaphore with extra headroom for bursts/cleanup.
	globalDataStreams := max(maxConcurrentStreams*4, 32)
	peerDataStreams := max(maxConcurrentStreams, 8)
	limits.AddProtocolLimit(
		ProtocolStream,
		rcmgr.BaseLimit{
			StreamsInbound:  globalDataStreams,
			StreamsOutbound: globalDataStreams,
			Streams:         globalDataStreams * 2,
			Memory:          256 << 20,
		},
		rcmgr.BaseLimitIncrease{
			StreamsInbound:  16,
			StreamsOutbound: 16,
			Streams:         32,
			Memory:          128 << 20,
		},
	)
	limits.AddProtocolPeerLimit(
		ProtocolStream,
		rcmgr.BaseLimit{
			StreamsInbound:  peerDataStreams,
			StreamsOutbound: peerDataStreams,
			Streams:         peerDataStreams * 2,
			Memory:          64 << 20,
		},
		rcmgr.BaseLimitIncrease{},
	)

	// Allow individual bulk streams enough buffer headroom (32 MiB).
	limits.StreamBaseLimit.Memory = 32 << 20

	concrete := limits.AutoScale()
	return rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(concrete))
}

// NewClientResourceManager builds a tightly bounded libp2p ResourceManager for
// a non-listening BDR client that only dials its configured backup server.
func NewClientResourceManager(uploadThreads int) (network.ResourceManager, error) {
	if uploadThreads <= 0 {
		uploadThreads = 2
	}

	outboundStreams := max(uploadThreads*8, 64)
	totalStreams := outboundStreams + 16
	const clientMem int64 = 256 << 20 // 256 MiB transport buffer budget
	const clientFD = 64

	limits := rcmgr.DefaultLimits
	libp2p.SetDefaultServiceLimits(&limits)
	limits.SystemBaseLimit = rcmgr.BaseLimit{
		ConnsInbound:    0,
		ConnsOutbound:   16,
		Conns:           16,
		StreamsInbound:  16,
		StreamsOutbound: outboundStreams,
		Streams:         totalStreams,
		Memory:          clientMem,
		FD:              clientFD,
	}
	limits.SystemLimitIncrease = rcmgr.BaseLimitIncrease{}

	limits.TransientBaseLimit = rcmgr.BaseLimit{
		ConnsInbound:    0,
		ConnsOutbound:   8,
		Conns:           8,
		StreamsInbound:  8,
		StreamsOutbound: 32,
		Streams:         32,
		Memory:          32 << 20,
		FD:              16,
	}
	limits.TransientLimitIncrease = rcmgr.BaseLimitIncrease{}

	limits.PeerBaseLimit = rcmgr.BaseLimit{
		ConnsInbound:    0,
		ConnsOutbound:   4,
		Conns:           4,
		StreamsInbound:  16,
		StreamsOutbound: outboundStreams,
		Streams:         totalStreams,
		Memory:          clientMem,
		FD:              8,
	}
	limits.PeerLimitIncrease = rcmgr.BaseLimitIncrease{}
	limits.StreamBaseLimit.Memory = 32 << 20

	concrete := limits.Scale(clientMem, clientFD)
	return rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(concrete))
}
