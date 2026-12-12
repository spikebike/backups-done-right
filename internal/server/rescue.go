package server

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/klauspost/compress/zstd"
	"github.com/libp2p/go-libp2p/core/peer"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/rpc"
)

// AttemptRescue attempts to recover the server database from a peer that has a mirrored copy of the special metadata shard.
func (e *Engine) AttemptRescue(ctx context.Context, peer rpc.PeerNode, pid peer.ID, destDir string) error {
	if e.Verbose {
		log.Println("RESCUE: Attempting to recover database from peer...")
	}

	// 1. Get special pieces from peer
	req, release := peer.ListSpecialItems(ctx, nil)
	defer release()
	res, err := req.Struct()
	if err != nil {
		return fmt.Errorf("list special items: %w", err)
	}
	items, _ := res.Items()
	if items.Len() == 0 {
		return fmt.Errorf("no special pieces found on peer")
	}

	// 2. Identify the newest mirrored shard
	var highestSeq uint64
	var targetPiece rpc.Metadata
	found := false
	for i := 0; i < items.Len(); i++ {
		s := rpc.MetadataFromCapnp(items.At(i))
		if s.IsSpecial && (s.SequenceNumber > highestSeq || !found) {
			highestSeq = s.SequenceNumber
			targetPiece = s
			found = true
		}
	}

	if !found {
		return fmt.Errorf("no special mirrored shards found")
	}

	// 3. Download the piece
	hashHex := targetPiece.Hash

	buf := new(bytes.Buffer)
	err = e.PullPieceRaw(ctx, pid, hashHex, buf)
	if err != nil {
		return fmt.Errorf("pull piece direct: %w", err)
	}
	data := buf.Bytes()

	if e.Verbose {
		log.Printf("RESCUE: Downloaded %d bytes from peer", len(data))
	}

	// Unwrap per-peer XChaCha20 stream encryption using our MasterKey + the peer's public key
	// and the piece metadata returned by ListSpecialItems (works with zero local DB).
	if e.peerEncryptionEnabled() {
		peerPubKeyHex, err := crypto.PubKeyHexForPeer(e.Host, pid)
		if err != nil {
			return fmt.Errorf("extract peer public key for rescue decryption: %w", err)
		}
		if err := XORPeerPieceBytes(data, e.MasterKey, peerPubKeyHex, targetPiece.ParentShardHash, targetPiece.SequenceNumber, targetPiece.PieceIndex); err != nil {
			return fmt.Errorf("per-peer rescue decryption failed: %w", err)
		}
	}

	// 3.5 Verify keyed BLAKE3 MAC (first 64 bytes).
	// Check untrimmed data first (self_backup pads before encryption so no trailing
	// zeros exist); only fall back to trimming trailing zeros for legacy zero-padded shards.
	verifyMAC := func(candidate []byte) ([]byte, bool) {
		if len(candidate) < crypto.RecoveryMACSize {
			return nil, false
		}
		mac := candidate[:crypto.RecoveryMACSize]
		ct := candidate[crypto.RecoveryMACSize:]
		if crypto.VerifyRecoveryShard(e.MasterKey, mac, ct) {
			return ct, true
		}
		return nil, false
	}

	ciphertext, ok := verifyMAC(data)
	if !ok {
		trimmed := data
		for len(trimmed) > 0 && trimmed[len(trimmed)-1] == 0 {
			trimmed = trimmed[:len(trimmed)-1]
		}
		ciphertext, ok = verifyMAC(trimmed)
	}
	if !ok {
		return fmt.Errorf("recovery shard MAC verification failed (corruption or malicious peer)")
	}

	// 4. Decrypt Bundle
	decryptedBundle, err := crypto.Decrypt(e.MasterKey, ciphertext)
	if err != nil {
		return fmt.Errorf("bundle decryption failed (wrong mnemonic or corruption): %w", err)
	}

	// 5. Unpack Bundle
	decoder, err := zstd.NewReader(bytes.NewReader(decryptedBundle))
	if err != nil {
		return fmt.Errorf("zstd init failed: %w", err)
	}
	defer decoder.Close()

	tr := tar.NewReader(decoder)

	if err := os.MkdirAll(destDir, 0755); err != nil {
		return fmt.Errorf("failed to create destination dir: %w", err)
	}

	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("tar read error: %w", err)
		}

		cleanName := filepath.Base(hdr.Name)
		if cleanName == "" || cleanName == "." || cleanName == ".." {
			continue
		}
		outPath := filepath.Join(destDir, cleanName)
		perm := os.FileMode(0644)
		if cleanName == "server.yaml" || cleanName == "server.db" {
			perm = 0600
		}
		outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
		if err != nil {
			return fmt.Errorf("failed to create recovered file %s: %w", outPath, err)
		}
		
		if _, err := io.Copy(outFile, tr); err != nil {
			outFile.Close()
			return fmt.Errorf("failed to write data to %s: %w", outPath, err)
		}
		outFile.Close()
		
		if e.Verbose {
			log.Printf("RESCUE: Recovered file: %s", outPath)
		}
	}

	// Generate add_recovered_peers.sh script
	peersJSONPath := filepath.Join(destDir, "peers.json")
	if peersData, err := os.ReadFile(peersJSONPath); err == nil {
		scriptPath := filepath.Join(destDir, "add_recovered_peers.sh")
		scriptContent := "#!/bin/bash\necho 'Adding recovered peers...'\n"
		
		var discoveryList []PeerDiscoveryInfo
		if err := json.Unmarshal(peersData, &discoveryList); err == nil {
			for _, p := range discoveryList {
				if len(p.Endpoints) > 0 {
					scriptContent += fmt.Sprintf("./client addpeer %s\n", p.Endpoints[0])
				}
			}
			os.WriteFile(scriptPath, []byte(scriptContent), 0755)
			if e.Verbose {
				log.Printf("RESCUE: Generated peer recovery script at %s", scriptPath)
			}
		}
	}

	if e.Verbose {
		log.Printf("RESCUE: SUCCESS! Recovered bundle to %s", destDir)
	}
	return nil
}
