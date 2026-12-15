package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"lukechampine.com/blake3"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
)

type PendingStreamMeta struct {
	PeerID          int64
	IsSpecial       bool
	PieceIndex      int
	ParentShardHash string
	SequenceNumber  uint64
	TotalPieces     int
	Size            uint64
}

// HandleUnifiedStream processes incoming PQ-TLS-wrapped raw data streams for /tbr/stream/2.0.0.
func (e *Engine) HandleUnifiedStream(s network.Stream) {
	peerID := s.Conn().RemotePeer()
	defer s.Close()

	pubKeyHex, err := crypto.PubKeyHexForStream(e.Host, s)
	if err != nil {
		log.Printf("UnifiedStream: failed to extract P-384 pubkey from peer %s: %v", peerID, err)
		return
	}

	ctx := context.Background()

	// Upgrade stream to strict inner PQ-TLS 1.3 (ML-DSA-87 + SecP384r1MLKEM1024 only)
	pinnedPQ := e.GetPinnedPQKey(ctx, pubKeyHex)
	pqConn, remotePQFP, err := p2p.WrapServerStream(ctx, s, e.PQTLSCert, pinnedPQ)
	if err != nil {
		log.Printf("UnifiedStream: PQ-TLS handshake failed from peer %s: %v", peerID, err)
		return
	}
	defer pqConn.Close()

	if err := e.VerifyOrBindPQKey(ctx, pubKeyHex, remotePQFP); err != nil {
		log.Printf("UnifiedStream: PQ key binding rejected for peer %s: %v", peerID, err)
		return
	}

	receiver := rpc.NewStreamReceiver(pqConn)
	idleTimeout := e.StreamIdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = 60 * time.Second
	}

	// Loop over batches on the same already-handshaked PQ-TLS session when the
	// caller sets BatchFlagKeepAlive. One-shot callers (flags == 0) exit after
	// a single batch, and idle keep-alive streams do NOT hold streamSemaphore.
	for batchNum := 0; ; batchNum++ {
		if batchNum > 0 {
			_ = pqConn.SetReadDeadline(time.Now().Add(idleTimeout))
		}
		batchHdr, hdrErr := receiver.ReadBatchHeader()
		if hdrErr != nil {
			if batchNum > 0 {
				// Clean client close or idle timeout on keep-alive stream.
				return
			}
			if !errors.Is(hdrErr, io.EOF) {
				log.Printf("UnifiedStream: failed to read batch header from %s: %v", peerID, hdrErr)
				_, _ = pqConn.Write([]byte{1})
			}
			return
		}
		if batchNum > 0 {
			_ = pqConn.SetReadDeadline(time.Time{})
		}

		keepAlive := e.handleUnifiedBatch(ctx, peerID, pubKeyHex, pqConn, receiver, batchHdr)
		if !keepAlive {
			return
		}
	}
}

func (e *Engine) handleUnifiedBatch(ctx context.Context, peerID peer.ID, pubKeyHex string, pqConn *tls.Conn, receiver *rpc.StreamReceiver, batchHdr rpc.BatchHeader) bool {
	// Acquire concurrency semaphore slot only while actively processing a batch.
	e.streamSemaphore <- struct{}{}
	defer func() { <-e.streamSemaphore }()

	if e.Verbose {
		log.Printf("UnifiedStream: receiving batch (%d items) from %s", batchHdr.Count, peerID)
	}

	var responseItems []rpc.StreamItem
	var openFiles []io.ReadCloser
	var clientPullHashes []string
	var sawPull bool
	var totalInboundBytes uint64
	var totalOutboundBytes uint64

	defer func() {
		for _, f := range openFiles {
			f.Close()
		}
	}()

	err := receiver.ReceiveBatchItems(ctx, batchHdr, func(header rpc.StreamItemHeader, r io.Reader) error {
		checksumHex := hex.EncodeToString(header.Hash[:])

		switch header.OpCode {
		case rpc.OpCodePush:
			err := e.handleIncomingPush(r, pubKeyHex, checksumHex, header.Size, header.Flags)
			if err == nil {
				totalInboundBytes += header.Size
			}
			return err
		case rpc.OpCodePull:
			sawPull = true
			if header.Flags == rpc.FlagTypeClientBlob {
				clientPullHashes = append(clientPullHashes, checksumHex)
				return nil
			}
			// Peer shard pull: load file from BlobStore
			key := "peer_" + checksumHex
			f, err := e.BlobStore.Get(ctx, key)
			if err != nil {
				return fmt.Errorf("pull item %s missing: %w", checksumHex, err)
			}

			// We need the size, use Stat
			size, err := e.BlobStore.Stat(ctx, key)
			if err != nil {
				f.Close()
				return fmt.Errorf("pull item %s stat failed: %w", checksumHex, err)
			}

			openFiles = append(openFiles, f)

			item := rpc.StreamItem{
				Header: rpc.StreamItemHeader{
					OpCode: rpc.OpCodePush, // Response is a push from us
					Flags:  rpc.FlagTypePeerShard,
					Size:   uint64(size),
				},
				Data: f,
			}
			copy(item.Header.Hash[:], header.Hash[:])
			responseItems = append(responseItems, item)
			return nil
		default:
			return fmt.Errorf("unknown OpCode %d", header.OpCode)
		}
	})

	// Resolve batched client blob pulls in one GetItemsForClient call (enforcing
	// per-client blob_owners isolation while supporting local shards + RS reconstruction).
	if err == nil && len(clientPullHashes) > 0 {
		if authErr := e.authorizeClientRead(ctx, pubKeyHex); authErr != nil {
			err = authErr
		} else {
			found, _, getErr := e.GetItemsForClient(ctx, pubKeyHex, clientPullHashes)
			if getErr != nil {
				err = fmt.Errorf("client blob pull failed: %w", getErr)
			} else {
				for _, item := range found {
					hashBytes, decErr := hex.DecodeString(item.Meta.Hash)
					if decErr != nil || len(hashBytes) != 32 {
						continue
					}
					si := rpc.StreamItem{
						Header: rpc.StreamItemHeader{
							OpCode: rpc.OpCodePush,
							Flags:  rpc.FlagTypeClientBlob,
							Size:   uint64(len(item.Data)),
						},
						Data: bytes.NewReader(item.Data),
					}
					copy(si.Header.Hash[:], hashBytes)
					responseItems = append(responseItems, si)
				}
			}
		}
	}

	var status byte = 0
	if err != nil {
		log.Printf("UnifiedStream: batch processing failed for %s: %v", peerID, err)
		status = 1 // Generic error
		if strings.Contains(err.Error(), "checksum mismatch") {
			status = 2
		} else if strings.Contains(err.Error(), "quota") || strings.Contains(err.Error(), "limit") || strings.Contains(err.Error(), "not trusted") {
			status = 3
		}
	}

	// For successful pulls, always send the response batch (even if empty when all requested items are missing).
	if sawPull && err == nil {
		sender := rpc.NewStreamSender(pqConn)
		buf := e.StreamBufferPool.Get().([]byte)
		defer e.StreamBufferPool.Put(buf)

		if sendErr := sender.SendBatchWithBuffer(ctx, responseItems, buf); sendErr != nil {
			log.Printf("UnifiedStream: failed to send response batch to %s: %v", peerID, sendErr)
			status = 1
		} else {
			for _, item := range responseItems {
				if item.Header.Flags == rpc.FlagTypePeerShard {
					totalOutboundBytes += item.Header.Size
				}
			}
		}
	}

	// Always send a final status byte if it's a push (no response batch needed an ACK)
	// or if we had an error.
	_, ackErr := pqConn.Write([]byte{status})

	if totalInboundBytes > 0 {
		_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET inbound_bytes = inbound_bytes + ? WHERE public_key = ?", totalInboundBytes, pubKeyHex)
	}
	if totalOutboundBytes > 0 {
		_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET outbound_bytes = outbound_bytes + ? WHERE public_key = ?", totalOutboundBytes, pubKeyHex)
	}

	return ackErr == nil && status == 0 && (batchHdr.Reserved&rpc.BatchFlagKeepAlive) != 0
}

// authorizeClientRead verifies that pubKeyHex is an authorized trusted client
// (or admin) allowed to pull client blobs for restore, without blocking reads
// when the client's upload storage quota is full.
func (e *Engine) authorizeClientRead(ctx context.Context, pubKeyHex string) error {
	if pubKeyHex == "insecure-local-client" {
		return nil
	}
	if e.AdminPublicKey != "" && pubKeyHex == e.AdminPublicKey {
		return nil
	}
	status, _, _, err := e.AuthorizeClient(ctx, pubKeyHex)
	if err != nil {
		return err
	}
	if status != "trusted" {
		return fmt.Errorf("client %s is not trusted (status: %s)", pubKeyHex[:min(16, len(pubKeyHex))], status)
	}
	return nil
}

func (e *Engine) handleIncomingPush(s io.Reader, pubKeyHex, headerHashHex string, size uint64, flags byte) error {
	itemType := flags & rpc.FlagTypeMask
	hasTrailingHash := flags&rpc.FlagTrailingHash != 0

	// 1. Quota & Auth Check (if applicable)
	if itemType == rpc.FlagTypeClientBlob {
		if err := e.AuthorizeAndCheckQuota(context.Background(), pubKeyHex, int64(size)); err != nil {
			return fmt.Errorf("auth/quota check failed: %w", err)
		}
	}

	buf := e.StreamBufferPool.Get().([]byte)
	defer e.StreamBufferPool.Put(buf)

	// FAST PATH: In-memory buffering for Client Blobs (usually 4MB) to eliminate double Disk I/O
	if itemType == rpc.FlagTypeClientBlob && !hasTrailingHash && size <= uint64(len(buf)) {
		written, err := io.ReadFull(s, buf[:size])
		if err != nil && err != io.ErrUnexpectedEOF {
			return fmt.Errorf("stream read failed: %w", err)
		}
		if uint64(written) != size {
			return fmt.Errorf("incomplete transfer: got %d, expected %d", written, size)
		}

		hasher := blake3.New(32, nil)
		hasher.Write(buf[:size])
		actualHash := hex.EncodeToString(hasher.Sum(nil))
		if actualHash != headerHashHex {
			return fmt.Errorf("checksum mismatch: got %s, expected %s", actualHash, headerHashHex)
		}

		r := bytes.NewReader(buf[:size])
		return e.IngestItemsStreamed(context.Background(), pubKeyHex, headerHashHex, size, r)
	}

	// Stream to temporary file (Peer Shards and oversized Client Blobs)
	if err := os.MkdirAll(e.SpoolDir, 0755); err != nil {
		return fmt.Errorf("failed to create spool dir: %w", err)
	}
	tmpPath := filepath.Join(e.SpoolDir, fmt.Sprintf("tmp_%s", headerHashHex))
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("failed to create tmp file: %w", err)
	}

	hasher := blake3.New(32, nil)
	tee := io.TeeReader(s, hasher)

	written, err := io.CopyBuffer(f, io.LimitReader(tee, int64(size)), buf)
	f.Close()
	if err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("stream copy failed: %w", err)
	}

	if uint64(written) != size {
		os.Remove(tmpPath)
		return fmt.Errorf("incomplete transfer: got %d, expected %d", written, size)
	}

	expectedHash := headerHashHex
	if hasTrailingHash {
		var footer [32]byte
		if _, err := io.ReadFull(s, footer[:]); err != nil {
			os.Remove(tmpPath)
			return fmt.Errorf("failed to read trailing hash: %w", err)
		}
		expectedHash = hex.EncodeToString(footer[:])
	}

	actualHash := hex.EncodeToString(hasher.Sum(nil))
	if actualHash != expectedHash {
		os.Remove(tmpPath)
		return fmt.Errorf("checksum mismatch: got %s, expected %s", actualHash, expectedHash)
	}

	// 3. Routing based on type
	if itemType == rpc.FlagTypePeerShard {
		return e.finalizePeerShard(pubKeyHex, headerHashHex, actualHash, size, tmpPath)
	} else if itemType == rpc.FlagTypeClientBlob {
		return e.finalizeClientBlob(pubKeyHex, actualHash, size, tmpPath)
	}

	os.Remove(tmpPath)
	return fmt.Errorf("unknown flags 0x%02x", flags)
}

func (e *Engine) finalizePeerShard(callerPubKeyHex, pendingKeyHex, contentHashHex string, size uint64, tmpPath string) error {
	metaVal, ok := e.pendingInboundStreams.LoadAndDelete(pendingKeyHex)
	if !ok {
		os.Remove(tmpPath)
		return fmt.Errorf("no pending metadata for shard %s", pendingKeyHex)
	}
	meta := metaVal.(PendingStreamMeta)

	ctx := context.Background()
	if callerPubKeyHex != "" {
		callerID, err := e.GetPeerIDByPubKey(ctx, callerPubKeyHex)
		if err != nil || callerID != meta.PeerID {
			os.Remove(tmpPath)
			return fmt.Errorf("pending shard metadata peer mismatch for %s", pendingKeyHex)
		}
	}
	if meta.Size > 0 && meta.Size != size {
		os.Remove(tmpPath)
		return fmt.Errorf("shard size mismatch for %s: expected %d, got %d", pendingKeyHex, meta.Size, size)
	}

	if err := e.BlobStore.PutFile(ctx, "peer_"+contentHashHex, tmpPath, int64(size)); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to put shard in blob store: %w", err)
	}

	tx, err := e.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx,
		`INSERT INTO hosted_shards (hash, size, peer_id, is_special, piece_index, parent_shard_hash, sequence, total_pieces, ref_count)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
		 ON CONFLICT(hash, peer_id) DO UPDATE SET ref_count = ref_count + 1`,
		contentHashHex, size, meta.PeerID, meta.IsSpecial, meta.PieceIndex, meta.ParentShardHash, meta.SequenceNumber, meta.TotalPieces)

	if err != nil {
		return err
	}

	rowsAffected, _ := res.RowsAffected()
	if rowsAffected > 0 {
		_, err = tx.ExecContext(ctx, "UPDATE peers SET current_storage_size = current_storage_size + ?, total_shards = total_shards + 1, current_shards = current_shards + 1 WHERE id = ?", size, meta.PeerID)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (e *Engine) finalizeClientBlob(pubKeyHex, checksumHex string, size uint64, tmpPath string) error {
	// Re-open tmp file as reader for IngestBlobsStreamed
	f, err := os.Open(tmpPath)
	if err != nil {
		return err
	}
	defer f.Close()

	if err := e.IngestItemsStreamed(context.Background(), pubKeyHex, checksumHex, size, f); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("IngestItemsStreamed failed: %w", err)
	}

	f.Close()
	os.Remove(tmpPath)
	return nil
}


// PushPieceBatched opens a raw stream to a peer and pushes a batch of items.
func (e *Engine) PushPieceBatched(ctx context.Context, peerID int64, items []rpc.StreamItem) error {
	if e.Host == nil {
		return nil
	}

	client, err := e.GetOrDialPeer(ctx, peerID)
	if err != nil {
		return err
	}
	defer client.Close()

	var pubKeyHex string
	err = e.DB.QueryRowContext(ctx, "SELECT public_key FROM peers WHERE id = ?", peerID).Scan(&pubKeyHex)
	if err != nil {
		return err
	}
	pid, err := crypto.PeerIDFromPubKeyHex(pubKeyHex)
	if err != nil {
		return err
	}

	stream, err := e.Host.NewStream(ctx, pid, p2p.ProtocolStream)
	if err != nil {
		return err
	}
	defer stream.Close()

	// Upgrade stream to strict inner PQ-TLS 1.3 (ML-DSA-87 + SecP384r1MLKEM1024 only)
	pinnedPQ := e.GetPinnedPQKey(ctx, pubKeyHex)
	pqConn, remotePQFP, err := p2p.WrapClientStream(ctx, stream, e.PQTLSCert, pinnedPQ)
	if err != nil {
		return fmt.Errorf("PQ-TLS handshake failed for push stream: %w", err)
	}
	defer pqConn.Close()
	if err := e.VerifyOrBindPQKey(ctx, pubKeyHex, remotePQFP); err != nil {
		return fmt.Errorf("PQ key binding rejected for push stream: %w", err)
	}

	throttledStream := e.NewThrottledStream(ctx, pqConn)
	sender := rpc.NewStreamSender(throttledStream)

	buf := e.StreamBufferPool.Get().([]byte)
	defer e.StreamBufferPool.Put(buf)

	if err := sender.SendBatchWithBuffer(ctx, items, buf); err != nil {
		return err
	}

	// Read Status Byte
	ack := make([]byte, 1)
	if _, err := io.ReadFull(throttledStream, ack); err != nil {
		return fmt.Errorf("failed to read response status: %w", err)
	}

	if ack[0] != 0 {
		return fmt.Errorf("remote batch processing failed (status %d)", ack[0])
	}

	var totalOutboundBytes uint64
	for _, item := range items {
		totalOutboundBytes += item.Header.Size
	}
	if totalOutboundBytes > 0 {
		_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET outbound_bytes = outbound_bytes + ? WHERE public_key = ?", totalOutboundBytes, pubKeyHex)
	}

	return nil
}

// PullPiece opens a raw stream to a peer and pulls the file data, writing it to out.
func (e *Engine) PullPiece(ctx context.Context, peerID int64, checksumHex string, out io.Writer) error {
	if e.Host == nil {
		return fmt.Errorf("raw data stream unavailable (no libp2p host)")
	}

	client, err := e.GetOrDialPeer(ctx, peerID)
	if err != nil {
		return fmt.Errorf("failed to dial peer: %w", err)
	}
	defer client.Close()

	var pubKeyHex string
	err = e.DB.QueryRowContext(ctx, "SELECT public_key FROM peers WHERE id = ?", peerID).Scan(&pubKeyHex)
	if err != nil {
		return err
	}
	pid, err := crypto.PeerIDFromPubKeyHex(pubKeyHex)
	if err != nil {
		return err
	}

	return e.PullPieceRaw(ctx, pid, checksumHex, out)
}

// PullPieceRaw opens a PQ-TLS-wrapped raw stream to a specific libp2p peer and pulls the data, writing it to out.
func (e *Engine) PullPieceRaw(ctx context.Context, pid peer.ID, checksumHex string, out io.Writer) error {
	stream, err := e.Host.NewStream(ctx, pid, p2p.ProtocolStream)
	if err != nil {
		return fmt.Errorf("failed to open data stream: %w", err)
	}
	defer stream.Close()

	pubKeyHex, err := crypto.PubKeyHexForStream(e.Host, stream)
	if err != nil {
		return fmt.Errorf("failed to extract P-384 pubkey for pull stream: %w", err)
	}
	pinnedPQ := e.GetPinnedPQKey(ctx, pubKeyHex)
	pqConn, remotePQFP, err := p2p.WrapClientStream(ctx, stream, e.PQTLSCert, pinnedPQ)
	if err != nil {
		return fmt.Errorf("PQ-TLS handshake failed for pull stream: %w", err)
	}
	defer pqConn.Close()
	if err := e.VerifyOrBindPQKey(ctx, pubKeyHex, remotePQFP); err != nil {
		return fmt.Errorf("PQ key binding rejected for pull stream: %w", err)
	}

	// Apply bandwidth throttling
	throttledStream := e.NewThrottledStream(ctx, pqConn)

	// Single-item batch for Pull
	sender := rpc.NewStreamSender(throttledStream)
	checksumBytes, _ := hex.DecodeString(checksumHex)
	item := rpc.StreamItem{
		Header: rpc.StreamItemHeader{
			OpCode: rpc.OpCodePull,
			Flags:  rpc.FlagTypePeerShard,
			Size:   0, // Pull request has no data
		},
		Data: bytes.NewReader(nil),
	}
	copy(item.Header.Hash[:], checksumBytes)

	if err := sender.SendBatch(ctx, []rpc.StreamItem{item}); err != nil {
		return fmt.Errorf("failed to send pull request: %w", err)
	}

	// Read batch response back
	receiver := rpc.NewStreamReceiver(throttledStream)
	var totalInboundBytes uint64
	err = receiver.ReceiveBatch(ctx, func(header rpc.StreamItemHeader, r io.Reader) error {
		// Verify hash
		receivedHash := hex.EncodeToString(header.Hash[:])
		if receivedHash != checksumHex {
			return fmt.Errorf("checksum mismatch in response: expected %s, got %s", checksumHex, receivedHash)
		}

		hasher := blake3.New(32, nil)
		tee := io.TeeReader(r, hasher)

		buf := e.StreamBufferPool.Get().([]byte)
		defer e.StreamBufferPool.Put(buf)

		_, err := io.CopyBuffer(out, tee, buf)
		if err != nil {
			return err
		}

		actualHash := hex.EncodeToString(hasher.Sum(nil))
		if actualHash != checksumHex {
			return fmt.Errorf("payload checksum mismatch: expected %s, got %s", checksumHex, actualHash)
		}

		totalInboundBytes += header.Size
		return nil
	})

	if err != nil {
		return fmt.Errorf("failed to receive pull response batch: %w", err)
	}

	// Read Status Byte
	ack := make([]byte, 1)
	if _, err := io.ReadFull(throttledStream, ack); err != nil {
		return fmt.Errorf("failed to read response status: %w", err)
	}

	if ack[0] != 0 {
		return fmt.Errorf("remote pull processing failed (status %d)", ack[0])
	}

	if totalInboundBytes > 0 {
		pubKeyHex, _ := crypto.PubKeyHexForPeer(e.Host, pid)
		_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET inbound_bytes = inbound_bytes + ? WHERE public_key = ?", totalInboundBytes, pubKeyHex)
	}

	return nil
}
