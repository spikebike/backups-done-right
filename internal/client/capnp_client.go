package client

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	capnprpc "capnproto.org/go/capnp/v3/rpc"
	"capnproto.org/go/capnp/v3/rpc/transport"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"lukechampine.com/blake3"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
)

type customCodec struct {
	decoder *capnp.Decoder
	encoder *capnp.Encoder
	closer  func() error
}

func (c *customCodec) Encode(m *capnp.Message) error {
	return c.encoder.Encode(m)
}
func (c *customCodec) Decode() (*capnp.Message, error) {
	msg, err := c.decoder.Decode()
	if err != nil {
		return nil, err
	}
	msg.TraverseLimit = p2p.MaxRPCMessageSize
	return msg, nil
}
func (c *customCodec) Close() error {
	return c.closer()
}

type persistentDataStream struct {
	raw    network.Stream
	pqConn *tls.Conn
}

func (p *persistentDataStream) close() {
	if p == nil {
		return
	}
	if p.pqConn != nil {
		_ = p.pqConn.Close()
	}
	if p.raw != nil {
		_ = p.raw.Close()
	}
}

type CapnpRPCClient struct {
	stream              io.ReadWriteCloser
	rpcConn             *capnprpc.Conn
	clientStub          rpc.BackupServer
	p2pHost             host.Host
	serverID            peer.ID
	localPQCert         tls.Certificate
	expectedServerPQKey string

	streamPoolMu     sync.Mutex
	streamPool       []*persistentDataStream
	streamPoolClosed bool
	streamPoolMax    int
	uploadBufPool    sync.Pool
	downloadBufPool  sync.Pool
	streamHandshakes atomic.Int64
}

// StreamHandshakes returns the total number of PQ-TLS /tbr/stream/2.0.0
// handshakes opened across pooled upload and download operations.
func (c *CapnpRPCClient) StreamHandshakes() int64 {
	return c.streamHandshakes.Load()
}

// UploadHandshakes returns the number of PQ-TLS /tbr/stream/2.0.0 handshakes
// opened by the unified stream pool over this client's lifetime.
func (c *CapnpRPCClient) UploadHandshakes() int64 {
	return c.streamHandshakes.Load()
}

func NewCapnpRPCClient(ctx context.Context, p2pHost host.Host, serverAddrStr string, expectedServerPubKeyHex string, expectedServerPQKey string, localPQCert tls.Certificate, verbose bool, extraVerbose bool) (*CapnpRPCClient, error) {
	if expectedServerPQKey == "" {
		return nil, fmt.Errorf("expected_server_pq_key is mandatory to enforce ML-DSA-87 server pinning")
	}
	serverPID, err := crypto.PeerIDFromPubKeyHex(expectedServerPubKeyHex)
	if err != nil {
		return nil, fmt.Errorf("invalid server public key: %w", err)
	}

	dialAddrs, err := p2p.ParseDialAddrs(serverAddrStr, true)
	if err != nil {
		return nil, fmt.Errorf("invalid server address format: %w", err)
	}

	addrInfo := peer.AddrInfo{
		ID:    serverPID,
		Addrs: dialAddrs,
	}

	if err := p2pHost.Connect(ctx, addrInfo); err != nil {
		return nil, fmt.Errorf("failed to connect to server: %w", err)
	}

	stream, err := p2pHost.NewStream(ctx, serverPID, p2p.ProtocolRPC)
	if err != nil {
		return nil, fmt.Errorf("failed to open RPC stream: %w", err)
	}

	// Upgrade stream to strict inner PQ-TLS 1.3 (ML-DSA-87 pinned + SecP384r1MLKEM1024 only)
	pqConn, _, err := p2p.WrapClientStream(ctx, stream, localPQCert, expectedServerPQKey)
	if err != nil {
		_ = stream.Close()
		return nil, fmt.Errorf("PQ-TLS handshake failed: %w", err)
	}

	if verbose {
		log.Printf("Connected to Server %s at %s (P-384 + ML-DSA-87 / SecP384r1MLKEM1024)\n", serverPID.String(), serverAddrStr)
	}

	decoder := capnp.NewDecoder(pqConn)
	decoder.MaxMessageSize = p2p.MaxRPCMessageSize // 8 MiB control-plane limit (bulk transfers use /tbr/stream/2.0.0)
	encoder := capnp.NewEncoder(pqConn)

	codec := &customCodec{
		decoder: decoder,
		encoder: encoder,
		closer:  pqConn.Close,
	}

	rpcConn := capnprpc.NewConn(transport.New(codec), nil)
	clientStub := rpc.BackupServer(rpcConn.Bootstrap(ctx))

	return &CapnpRPCClient{
		stream:              pqConn,
		rpcConn:             rpcConn,
		clientStub:          clientStub,
		p2pHost:             p2pHost,
		serverID:            serverPID,
		localPQCert:         localPQCert,
		expectedServerPQKey: expectedServerPQKey,
		streamPoolMax:       32,
		uploadBufPool: sync.Pool{
			New: func() any {
				return make([]byte, 4*1024*1024)
			},
		},
		downloadBufPool: sync.Pool{
			New: func() any {
				return make([]byte, defaultBlockSize+cipherOverhead+1024)
			},
		},
	}, nil
}

func (c *CapnpRPCClient) OfferItems(ctx context.Context, items []rpc.Metadata) (rpc.UploadPlan, error) {
	req, release := c.clientStub.OfferItems(ctx, func(p rpc.BackupServer_offerItems_Params) error {
		capnpItems, err := p.NewItems(int32(len(items)))
		if err != nil {
			return err
		}
		for i, item := range items {
			cm, err := rpc.MetadataToCapnp(p.Segment(), item)
			if err != nil {
				return err
			}
			capnpItems.Set(i, cm)
		}
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return rpc.UploadPlan{}, fmt.Errorf("failed to read OfferItems results: %w", err)
	}

	neededList, err := res.NeededIndices()
	if err != nil {
		return rpc.UploadPlan{}, fmt.Errorf("failed to read needed indices: %w", err)
	}

	var plan rpc.UploadPlan
	plan.NeededIndices = make([]int32, neededList.Len())
	for i := 0; i < neededList.Len(); i++ {
		plan.NeededIndices[i] = int32(neededList.At(i))
	}

	return plan, nil
}

func (c *CapnpRPCClient) DeleteItems(ctx context.Context, hashes []string) error {
	req, release := c.clientStub.DeleteItems(ctx, func(p rpc.BackupServer_deleteItems_Params) error {
		capnpHashes, err := p.NewChecksums(int32(len(hashes)))
		if err != nil {
			return err
		}
		for i, h := range hashes {
			hashBytes, _ := hex.DecodeString(h)
			capnpHashes.Set(i, hashBytes)
		}
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return fmt.Errorf("failed to read DeleteItems results: %w", err)
	}

	if !res.Success() {
		errMsg, _ := res.Error()
		return fmt.Errorf("server rejected delete: %s", errMsg)
	}

	return nil
}

func (c *CapnpRPCClient) ListAllItems(ctx context.Context) ([]string, error) {
	req, release := c.clientStub.ListAllItems(ctx, func(p rpc.BackupServer_listAllItems_Params) error {
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return nil, fmt.Errorf("failed to read ListAllItems results: %w", err)
	}

	capnpHashes, err := res.Checksums()
	if err != nil {
		return nil, fmt.Errorf("failed to read checksums list: %w", err)
	}

	var hashes []string
	for i := 0; i < capnpHashes.Len(); i++ {
		hashBytes, _ := capnpHashes.At(i)
		hashes = append(hashes, hex.EncodeToString(hashBytes))
	}

	return hashes, nil
}

func (c *CapnpRPCClient) acquireStream(ctx context.Context) (*persistentDataStream, bool, error) {
	c.streamPoolMu.Lock()
	if !c.streamPoolClosed && len(c.streamPool) > 0 {
		last := len(c.streamPool) - 1
		ps := c.streamPool[last]
		c.streamPool[last] = nil
		c.streamPool = c.streamPool[:last]
		c.streamPoolMu.Unlock()
		return ps, true, nil
	}
	c.streamPoolMu.Unlock()

	s, err := c.p2pHost.NewStream(ctx, c.serverID, p2p.ProtocolStream)
	if err != nil {
		return nil, false, fmt.Errorf("failed to open unified stream: %w", err)
	}

	pqConn, _, err := p2p.WrapClientStream(ctx, s, c.localPQCert, c.expectedServerPQKey)
	if err != nil {
		_ = s.Close()
		return nil, false, fmt.Errorf("PQ-TLS handshake failed for data stream: %w", err)
	}
	c.streamHandshakes.Add(1)
	return &persistentDataStream{raw: s, pqConn: pqConn}, false, nil
}

func (c *CapnpRPCClient) releaseStream(ps *persistentDataStream) {
	if ps == nil {
		return
	}
	_ = ps.pqConn.SetDeadline(time.Time{})
	c.streamPoolMu.Lock()
	if c.streamPoolClosed || (c.streamPoolMax > 0 && len(c.streamPool) >= c.streamPoolMax) {
		c.streamPoolMu.Unlock()
		ps.close()
		return
	}
	c.streamPool = append(c.streamPool, ps)
	c.streamPoolMu.Unlock()
}

func (c *CapnpRPCClient) sendUploadBatch(ctx context.Context, ps *persistentDataStream, items []rpc.StreamItem, buf []byte) (byte, error) {
	if deadline, ok := ctx.Deadline(); ok {
		_ = ps.pqConn.SetDeadline(deadline)
	} else {
		_ = ps.pqConn.SetDeadline(time.Time{})
	}

	sender := rpc.NewStreamSender(ps.pqConn)
	if err := sender.SendBatchWithOptions(ctx, items, buf, rpc.BatchFlagKeepAlive); err != nil {
		return 0, err
	}

	var ack [1]byte
	if _, err := io.ReadFull(ps.pqConn, ack[:]); err != nil {
		return 0, fmt.Errorf("failed to read server ACK: %w", err)
	}
	return ack[0], nil
}

func snapshotItemOffsets(items []rpc.StreamItem) ([]int64, bool) {
	offsets := make([]int64, len(items))
	for i, it := range items {
		if it.Header.Size == 0 || it.Data == nil {
			continue
		}
		seeker, ok := it.Data.(io.Seeker)
		if !ok {
			return nil, false
		}
		pos, err := seeker.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, false
		}
		offsets[i] = pos
	}
	return offsets, true
}

func rewindItemOffsets(items []rpc.StreamItem, offsets []int64) bool {
	for i, it := range items {
		if it.Header.Size == 0 || it.Data == nil {
			continue
		}
		seeker, ok := it.Data.(io.Seeker)
		if !ok {
			return false
		}
		if _, err := seeker.Seek(offsets[i], io.SeekStart); err != nil {
			return false
		}
	}
	return true
}

func (c *CapnpRPCClient) UploadItemsStreamed(ctx context.Context, items []rpc.StreamItem) error {
	if c.p2pHost == nil {
		return fmt.Errorf("raw data stream unavailable (no libp2p host)")
	}

	buf := c.uploadBufPool.Get().([]byte)
	defer c.uploadBufPool.Put(buf)

	for attempt := 0; attempt < 2; attempt++ {
		ps, reused, err := c.acquireStream(ctx)
		if err != nil {
			return err
		}

		var offsets []int64
		var canRewind bool
		if reused && attempt == 0 {
			offsets, canRewind = snapshotItemOffsets(items)
		}

		status, sendErr := c.sendUploadBatch(ctx, ps, items, buf)
		if sendErr != nil {
			ps.close()
			// If a pooled keep-alive stream was closed by the server (e.g., idle timeout)
			// and all item readers are seekable, rewind and retry once on a fresh stream.
			if reused && attempt == 0 && canRewind && ctx.Err() == nil && rewindItemOffsets(items, offsets) {
				continue
			}
			return sendErr
		}
		if status != 0 {
			ps.close()
			return fmt.Errorf("server batch processing failed (status %d)", status)
		}

		c.releaseStream(ps)
		return nil
	}
	return fmt.Errorf("upload batch failed after retry")
}

func (c *CapnpRPCClient) AddPeer(ctx context.Context, address string) error {
	req, release := c.clientStub.AddPeer(ctx, func(p rpc.BackupServer_addPeer_Params) error {
		if err := p.SetAddress(address); err != nil {
			return err
		}
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return fmt.Errorf("failed to read AddPeer results: %w", err)
	}

	if !res.Success() {
		errMsg, _ := res.Error()
		return fmt.Errorf("server rejected AddPeer: %s", errMsg)
	}
	return nil
}

func (c *CapnpRPCClient) UpdatePeer(ctx context.Context, id int64, status string, maxGB uint64) error {
	req, release := c.clientStub.UpdatePeer(ctx, func(p rpc.BackupServer_updatePeer_Params) error {
		p.SetId(uint64(id))
		if err := p.SetStatus(status); err != nil {
			return err
		}
		p.SetMaxStorageSize(maxGB * 1024 * 1024 * 1024)
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return fmt.Errorf("failed to read UpdatePeer results: %w", err)
	}

	if !res.Success() {
		errMsg, _ := res.Error()
		return fmt.Errorf("server rejected UpdatePeer: %s", errMsg)
	}
	return nil
}

func (c *CapnpRPCClient) ListPeers(ctx context.Context) ([]PeerMeta, error) {
	req, release := c.clientStub.ListPeers(ctx, func(p rpc.BackupServer_listPeers_Params) error {
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return nil, fmt.Errorf("failed to read ListPeers results: %w", err)
	}

	capnpPeers, err := res.Peers()
	if err != nil {
		return nil, fmt.Errorf("failed to read peers list: %w", err)
	}

	var peers []PeerMeta
	for i := 0; i < capnpPeers.Len(); i++ {
		cp := capnpPeers.At(i)
		addr, _ := cp.Address()
		pubKey, _ := cp.PublicKey()
		status, _ := cp.Status()
		firstSeen, _ := cp.FirstSeen()
		lastSeen, _ := cp.LastSeen()
		contact, _ := cp.ContactInfo()
		source, _ := cp.Source()
		rejectionReason, _ := cp.RejectionReason()
		peers = append(peers, PeerMeta{
			ID:                  int64(cp.Id()),
			IPAddress:           addr,
			PublicKey:           pubKey,
			Status:              status,
			StorageLimitGB:      int(cp.MaxStorageSize()),
			CurrentStorageSize:  int64(cp.CurrentStorageSize()),
			OutboundStorageSize: int64(cp.OutboundStorageSize()),
			InboundBytes:        int64(cp.InboundBytes()),
			OutboundBytes:       int64(cp.OutboundBytes()),
			ContactInfo:         contact,
			Source:              source,
			TotalShards:         cp.TotalShards(),
			CurrentShards:       cp.CurrentShards(),
			FirstSeen:           firstSeen,
			LastSeen:            lastSeen,
			ChallengesMade:      cp.ChallengesMade(),
			ChallengesPassed:    cp.ChallengesPassed(),
			ConnectionsOk:       cp.ConnectionsOk(),
			IntegrityAttempts:   cp.IntegrityAttempts(),
			RTTMs:                 cp.RttMs(),
			RejectionReason:       rejectionReason,
			AvailableStorageBytes: cp.AvailableStorageBytes(),
		})
	}
	return peers, nil
}

func (c *CapnpRPCClient) ListSpecialItems(ctx context.Context) ([]rpc.Metadata, error) {
	req, release := c.clientStub.ListSpecialItems(ctx, nil)
	defer release()

	res, err := req.Struct()
	if err != nil {
		return nil, fmt.Errorf("failed to read ListSpecialItems results: %w", err)
	}

	capnpItems, err := res.Items()
	if err != nil {
		return nil, err
	}

	var items []rpc.Metadata
	for i := 0; i < capnpItems.Len(); i++ {
		items = append(items, rpc.MetadataFromCapnp(capnpItems.At(i)))
	}
	return items, nil
}

func (c *CapnpRPCClient) GetStatus(ctx context.Context) (rpc.StatusInfo, error) {
	req, release := c.clientStub.GetStatus(ctx, func(p rpc.BackupServer_getStatus_Params) error {
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return rpc.StatusInfo{}, fmt.Errorf("failed to read GetStatus results: %w", err)
	}

	status, err := res.Status()
	if err != nil {
		return rpc.StatusInfo{}, fmt.Errorf("failed to get status struct: %w", err)
	}

	return rpc.StatusInfo{
		UptimeSeconds:             status.UptimeSeconds(),
		TotalShards:               status.TotalShards(),
		FullyReplicatedShards:     status.FullyReplicatedShards(),
		PartiallyReplicatedShards: status.PartiallyReplicatedShards(),
		UnreplicatedShards:        status.UnreplicatedShards(),
		HostedPeerShards:          status.HostedPeerShards(),
		QueuedBytes:               status.QueuedBytes(),
		ShardTargetBytes:          status.ShardTargetBytes(),
		AutoSealRemainingSeconds:  status.AutoSealRemainingSeconds(),
		AutoSealReason:            status.AutoSealReason(),
		TrustedPeers:              status.TrustedPeers(),
		AdoptingPeers:             status.AdoptingPeers(),
		RejectedPeers:             status.RejectedPeers(),
		RequiredPeers:             status.RequiredPeers(),
		StorageNeededBytes:        status.StorageNeededBytes(),
	}, nil
}

// DownloadItems retrieves client blobs over a pooled keep-alive PQ-TLS
// /tbr/stream/2.0.0 transport rather than Cap'n Proto RPC so restores have
// zero RPC framing overhead, reuse ML-DSA-87/ML-KEM-1024 sessions across
// batches, and work cleanly with an 8 MiB Cap'n Proto message cap.
func (c *CapnpRPCClient) DownloadItems(ctx context.Context, hashes []string) ([]rpc.ItemData, []string, error) {
	var foundItems []rpc.ItemData
	missing, err := c.downloadItemsCore(ctx, hashes, false, func(hash string, data []byte) error {
		foundItems = append(foundItems, rpc.ItemData{
			Meta: rpc.Metadata{
				Hash: hash,
				Size: int64(len(data)),
				Type: 0,
			},
			Data: data,
		})
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return foundItems, missing, nil
}

// DownloadItemsStreamed retrieves client blobs over a pooled keep-alive PQ-TLS
// /tbr/stream/2.0.0 stream and invokes onBlob for each verified blob using a
// pooled read buffer (zero per-chunk heap allocation for normal chunk sizes).
// The data slice passed to onBlob is only valid for the duration of the call.
func (c *CapnpRPCClient) DownloadItemsStreamed(ctx context.Context, hashes []string, onBlob func(hash string, data []byte) error) ([]string, error) {
	return c.downloadItemsCore(ctx, hashes, true, onBlob)
}

func (c *CapnpRPCClient) downloadItemsCore(ctx context.Context, hashes []string, usePooledBuf bool, onBlob func(hash string, data []byte) error) ([]string, error) {
	if len(hashes) == 0 {
		return nil, nil
	}
	if c.p2pHost == nil {
		return nil, fmt.Errorf("raw data stream unavailable (no libp2p host)")
	}

	reqItems := make([]rpc.StreamItem, 0, len(hashes))
	for _, h := range hashes {
		hashBytes, err := hex.DecodeString(h)
		if err != nil || len(hashBytes) != 32 {
			return nil, fmt.Errorf("invalid checksum hash %q", h)
		}
		item := rpc.StreamItem{
			Header: rpc.StreamItemHeader{
				OpCode: rpc.OpCodePull,
				Flags:  rpc.FlagTypeClientBlob,
				Size:   0,
			},
		}
		copy(item.Header.Hash[:], hashBytes)
		reqItems = append(reqItems, item)
	}

	var readBuf []byte
	if usePooledBuf {
		readBuf = c.downloadBufPool.Get().([]byte)
		defer c.downloadBufPool.Put(readBuf)
	}

	for attempt := 0; attempt < 2; attempt++ {
		ps, reused, err := c.acquireStream(ctx)
		if err != nil {
			return nil, err
		}

		if deadline, ok := ctx.Deadline(); ok {
			_ = ps.pqConn.SetDeadline(deadline)
		} else {
			_ = ps.pqConn.SetDeadline(time.Time{})
		}

		sender := rpc.NewStreamSender(ps.pqConn)
		if sendErr := sender.SendBatchWithOptions(ctx, reqItems, nil, rpc.BatchFlagKeepAlive); sendErr != nil {
			ps.close()
			if reused && attempt == 0 && ctx.Err() == nil {
				continue
			}
			return nil, fmt.Errorf("failed to send download request batch: %w", sendErr)
		}

		foundSet := make(map[string]struct{}, len(hashes))
		var deliveredAny bool
		var callbackErr error
		var checksumErr error

		receiver := rpc.NewStreamReceiver(ps.pqConn)
		recvErr := receiver.ReceiveBatch(ctx, func(header rpc.StreamItemHeader, r io.Reader) error {
			var data []byte
			if usePooledBuf && header.Size <= uint64(len(readBuf)) {
				data = readBuf[:header.Size]
			} else {
				data = make([]byte, header.Size)
			}
			if _, err := io.ReadFull(r, data); err != nil {
				return fmt.Errorf("failed reading blob %s (%d bytes): %w", hex.EncodeToString(header.Hash[:]), header.Size, err)
			}
			actualHash := blake3.Sum256(data)
			if actualHash != header.Hash {
				checksumErr = fmt.Errorf("downloaded item %s failed checksum validation", hex.EncodeToString(header.Hash[:]))
				return checksumErr
			}
			expectedHash := hex.EncodeToString(header.Hash[:])
			foundSet[expectedHash] = struct{}{}
			deliveredAny = true
			if err := onBlob(expectedHash, data); err != nil {
				callbackErr = err
				return err
			}
			return nil
		})
		if recvErr != nil {
			ps.close()
			if callbackErr != nil {
				return nil, callbackErr
			}
			if checksumErr != nil {
				return nil, checksumErr
			}
			// If a pooled keep-alive stream was closed by the server (e.g., idle
			// timeout) before any blob was delivered, retry once on a fresh stream.
			if reused && attempt == 0 && !deliveredAny && ctx.Err() == nil {
				continue
			}
			return nil, fmt.Errorf("failed to receive download response batch: %w", recvErr)
		}

		var ack [1]byte
		if _, ackErr := io.ReadFull(ps.pqConn, ack[:]); ackErr != nil {
			ps.close()
			if reused && attempt == 0 && !deliveredAny && ctx.Err() == nil {
				continue
			}
			return nil, fmt.Errorf("failed to read server download ACK: %w", ackErr)
		}
		if ack[0] != 0 {
			ps.close()
			return nil, fmt.Errorf("server download batch failed (status %d)", ack[0])
		}

		c.releaseStream(ps)

		var missingHashes []string
		for _, h := range hashes {
			if _, ok := foundSet[h]; !ok {
				missingHashes = append(missingHashes, h)
			}
		}
		return missingHashes, nil
	}

	return nil, fmt.Errorf("download batch failed after retry")
}

func (c *CapnpRPCClient) ListClients(ctx context.Context) ([]ClientMeta, error) {
	req, release := c.clientStub.ListClients(ctx, nil)
	defer release()

	res, err := req.Struct()
	if err != nil {
		return nil, fmt.Errorf("failed to read ListClients results: %w", err)
	}

	capnpClients, err := res.Clients()
	if err != nil {
		return nil, err
	}

	var clients []ClientMeta
	for i := 0; i < capnpClients.Len(); i++ {
		cc := capnpClients.At(i)
		pk, _ := cc.PublicKey()
		status, _ := cc.Status()
		ls, _ := cc.LastSeen()
		clients = append(clients, ClientMeta{
			ID:                 cc.Id(),
			PublicKey:          pk,
			Status:             status,
			LastSeen:           ls,
			MaxStorageSize:     cc.MaxStorageSize(),
			CurrentStorageSize: cc.CurrentStorageSize(),
		})
	}

	return clients, nil
}

func (c *CapnpRPCClient) AddClient(ctx context.Context, publicKey string, status string, maxGB uint64) error {
	req, release := c.clientStub.AddClient(ctx, func(p rpc.BackupServer_addClient_Params) error {
		p.SetPublicKey(publicKey)
		p.SetStatus(status)
		p.SetMaxStorageSize(maxGB * 1024 * 1024 * 1024)
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return fmt.Errorf("failed to read AddClient results: %w", err)
	}

	if !res.Success() {
		errMsg, _ := res.Error()
		return fmt.Errorf("server rejected AddClient: %s", errMsg)
	}

	return nil
}

func (c *CapnpRPCClient) UpdateClient(ctx context.Context, id uint64, status string, maxGB uint64) error {
	req, release := c.clientStub.UpdateClient(ctx, func(p rpc.BackupServer_updateClient_Params) error {
		p.SetId(id)
		p.SetStatus(status)
		p.SetMaxStorageSize(maxGB * 1024 * 1024 * 1024)
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return fmt.Errorf("failed to read UpdateClient results: %w", err)
	}

	if !res.Success() {
		errMsg, _ := res.Error()
		return fmt.Errorf("server rejected update: %s", errMsg)
	}

	return nil
}

// UndeleteClient cancels soft-deletions for client id (within sinceSeconds, or
// all retained soft-deleted blobs when sinceSeconds == 0) and returns the number
// of restored blobs. Requires server admin privileges.
func (c *CapnpRPCClient) UndeleteClient(ctx context.Context, id uint64, sinceSeconds int64) (int64, error) {
	if sinceSeconds < 0 {
		sinceSeconds = 0
	}
	req, release := c.clientStub.UpdateClient(ctx, func(p rpc.BackupServer_updateClient_Params) error {
		p.SetId(id)
		p.SetStatus("undelete")
		p.SetMaxStorageSize(uint64(sinceSeconds))
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return 0, fmt.Errorf("failed to read UndeleteClient results: %w", err)
	}

	msg, _ := res.Error()
	if !res.Success() {
		return 0, fmt.Errorf("server rejected undelete: %s", msg)
	}
	count, _ := strconv.ParseInt(strings.TrimSpace(msg), 10, 64)
	return count, nil
}

// PurgeClient blocks client id and soft-deletes all of its owned blobs
// (including special metadata bundles), preserving deduplicated blobs still
// owned by other clients. Blobs remain recoverable via UndeleteClient during
// keep_deleted_minutes before GC reclaims their shards. Requires server admin
// privileges.
func (c *CapnpRPCClient) PurgeClient(ctx context.Context, id uint64) (int64, error) {
	req, release := c.clientStub.UpdateClient(ctx, func(p rpc.BackupServer_updateClient_Params) error {
		p.SetId(id)
		p.SetStatus("purge")
		p.SetMaxStorageSize(0)
		return nil
	})
	defer release()

	res, err := req.Struct()
	if err != nil {
		return 0, fmt.Errorf("failed to read PurgeClient results: %w", err)
	}

	msg, _ := res.Error()
	if !res.Success() {
		return 0, fmt.Errorf("server rejected purge: %s", msg)
	}
	count, _ := strconv.ParseInt(strings.TrimSpace(msg), 10, 64)
	return count, nil
}

// SealActiveShard requests the server to immediately seal its currently open
// partial shard so it is erasure-coded and replicated off-site without waiting
// to fill a full shard or hit the idle auto-seal timer. Returns the sealed
// shard ID (0 if no partial open shard had data).
func (c *CapnpRPCClient) SealActiveShard(ctx context.Context) (int64, error) {
	req, release := c.clientStub.SealActiveShard(ctx, nil)
	defer release()

	res, err := req.Struct()
	if err != nil {
		return 0, fmt.Errorf("failed to read SealActiveShard results: %w", err)
	}
	return int64(res.ShardId()), nil
}

func (c *CapnpRPCClient) Close() error {
	c.streamPoolMu.Lock()
	c.streamPoolClosed = true
	pooled := c.streamPool
	c.streamPool = nil
	c.streamPoolMu.Unlock()
	for _, ps := range pooled {
		ps.close()
	}

	c.clientStub.Release()
	if err := c.rpcConn.Close(); err != nil {
		c.stream.Close()
		return err
	}
	return c.stream.Close()
}
