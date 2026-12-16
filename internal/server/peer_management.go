package server

import (
	"context"
	crypto_rand "crypto/rand"
	"crypto/x509"
	"database/sql"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"sort"
	"time"

	capnp "capnproto.org/go/capnp/v3"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"lukechampine.com/blake3"
	"p2p-backup/internal/config"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
)

// SyncPeers registers or updates the configured peers in the database.
func (e *Engine) SyncPeers(peers []config.PeerConfig) error {
	for _, p := range peers {
		if p.TLSPublicKey == "" {
			continue
		}

		expectedCertPEM, err := os.ReadFile(p.TLSPublicKey)
		if err != nil {
			log.Printf("SyncPeers: Failed to read peer %s public key file: %v", p.Name, err)
			continue
		}

		block, _ := pem.Decode(expectedCertPEM)
		if block == nil {
			log.Printf("SyncPeers: Failed to decode PEM block from %s", p.TLSPublicKey)
			continue
		}

		var peerKey []byte
		if block.Type == "CERTIFICATE" {
			cert, err := x509.ParseCertificate(block.Bytes)
			if err == nil {
				peerKey, _ = x509.MarshalPKIXPublicKey(cert.PublicKey)
			}
		} else if block.Type == "PUBLIC KEY" {
			peerKey = block.Bytes
		}

		if len(peerKey) == 0 {
			log.Printf("SyncPeers: Failed to extract public key for peer %s", p.Name)
			continue
		}

		pubKeyHex := hex.EncodeToString(peerKey)

		// SQLite UPSERT
		query := `
			INSERT INTO peers (ip_address, public_key, max_storage_size)
			VALUES (?, ?, ?)
			ON CONFLICT(public_key) DO UPDATE SET 
				ip_address=excluded.ip_address,
				max_storage_size=excluded.max_storage_size
		`
		_, err = e.DB.Exec(query, p.Address, pubKeyHex, p.StorageLimitGB)
		if err != nil {
			return fmt.Errorf("failed to sync peer %s to DB: %w", p.Name, err)
		}
	}

	if e.Verbose {
		log.Printf("Successfully synchronized %d peers to database", len(peers))
	}
	return nil
}

func (e *Engine) AddPeer(ctx context.Context, address string) error {
	maddr, err := multiaddr.NewMultiaddr(address)
	if err != nil {
		return fmt.Errorf("invalid multiaddress format %s: %w", address, err)
	}

	addrInfo, err := peer.AddrInfoFromP2pAddr(maddr)
	if err != nil {
		return fmt.Errorf("multiaddress must include /p2p/ PeerID component: %w", err)
	}

	// Resolve the peer's public key. For non-inline keys (e.g., ECDSA P-384),
	// we establish the TLS 1.3 connection first so libp2p populates Peerstore.
	pubKeyHex, err := crypto.PubKeyHexForPeer(e.Host, addrInfo.ID)
	if err != nil && e.Host != nil {
		if connErr := e.Host.Connect(ctx, *addrInfo); connErr != nil {
			return fmt.Errorf("failed to connect to peer %s to obtain public key: %w", addrInfo.ID, connErr)
		}
		pubKeyHex, err = crypto.PubKeyHexForPeer(e.Host, addrInfo.ID)
	}
	if err != nil {
		return fmt.Errorf("failed to resolve public key for peer %s: %w", addrInfo.ID, err)
	}

	// 1. Validate and register in database first (Resilient Registration)
	// Store the base address without the peer ID for cleaner dialing later
	baseAddr, _ := multiaddr.SplitFunc(maddr, func(c multiaddr.Component) bool {
		return c.Protocol().Code == multiaddr.P_P2P
	})

	query := `
		INSERT INTO peers (ip_address, public_key, status, first_seen, last_seen, is_manual, source, rejection_reason)
		VALUES (?, ?, 'untrusted', CURRENT_TIMESTAMP, NULL, 1, 'manual', '')
		ON CONFLICT(public_key) DO UPDATE SET 
			ip_address=excluded.ip_address,
			is_manual=1,
			source='manual',
			status=CASE WHEN peers.status = 'rejected' THEN 'untrusted' ELSE peers.status END,
			adoption_status=CASE WHEN peers.adoption_status = 'rejected' THEN 'none' ELSE peers.adoption_status END,
			rejection_reason=''
	`
	_, err = e.DB.ExecContext(ctx, query, baseAddr.String(), pubKeyHex)
	if err != nil {
		return fmt.Errorf("failed to register peer in database: %w", err)
	}

	// 2. Fetch the internal ID to use for the RPC dialer
	var internalID int64
	err = e.DB.QueryRowContext(ctx, "SELECT id FROM peers WHERE public_key = ?", pubKeyHex).Scan(&internalID)
	if err != nil {
		return fmt.Errorf("failed to retrieve peer id: %w", err)
	}

	// 3. Proactively trigger a handshake (Announce)
	// GetOrDialPeer will connect, announce us, and receive their announce (updating contact_info)
	client, err := e.GetOrDialPeer(ctx, internalID)
	if err != nil {
		log.Printf("AddPeer: Registered peer %s, but handshake failed: %v. Metadata will update later.", pubKeyHex, err)
		return nil
	}
	client.Close() // Release the ref since we don't need it immediately

	// Best-effort RTT measurement for display and lowest-RTT placement ranking
	// (manual peers always bypass all RTT/subnet rejection limits).
	if rtt, pingErr := e.MeasurePeerRTT(ctx, addrInfo.ID); pingErr == nil && rtt > 0 {
		e.RecordPeerRTT(ctx, internalID, rtt)
	}

	// 4. Trigger Automatic Adoption if enabled
	e.MaybeStartAdoption(ctx, internalID)


	return nil
}

// RegisterAndHandshakeDHT is called by the DiscoveryWorker when a new peer is found on the DHT.
// It registers the peer with 'source=dht' and triggers a handshake to get their metadata.
func (e *Engine) RegisterAndHandshakeDHT(ctx context.Context, info peer.AddrInfo) error {
	// Resolve the peer's public key (connecting first if the key isn't inlined in PeerID, e.g. P-384).
	pubKeyHex, err := crypto.PubKeyHexForPeer(e.Host, info.ID)
	if err != nil && e.Host != nil {
		if connErr := e.Host.Connect(ctx, info); connErr != nil {
			return connErr
		}
		pubKeyHex, err = crypto.PubKeyHexForPeer(e.Host, info.ID)
	}
	if err != nil {
		return err
	}

	// 1. Initial registration as 'discovered'/'dht'
	// We use e.AnnouncePeer logic but we don't have contact info yet.
	// Note: e.AnnouncePeer uses ON CONFLICT DO UPDATE, which is exactly what we want.
	if e.Host != nil && len(info.Addrs) > 0 {
		// Keep all advertised transports (TCP + QUIC + circuit) in Peerstore so
		// libp2p's dial ranker can pick the preferred transport with fallback.
		e.Host.Peerstore().AddAddrs(info.ID, info.Addrs, time.Hour)
	}
	addrStr := ""
	if best := p2p.SelectBestMultiaddrWithPreference(info.Addrs, e.PreferTCP()); best != nil {
		addrStr = best.String()
	}
	if addrStr == "" {
		return fmt.Errorf("no address for discovered peer %s", info.ID)
	}

	peerID, err := e.AnnouncePeer(ctx, pubKeyHex, addrStr, "", "dht")
	if err != nil {
		return err
	}

	// 2. Trigger handshake to get their actual metadata (contact_info)
	// GetOrDialPeer will call Announce, and they will Announce back.
	client, err := e.GetOrDialPeer(ctx, peerID)
	if err != nil {
		return err
	}
	defer client.Close()

	// 3. Measure RTT via libp2p ping before evaluating automatic DHT adoption.
	if rtt, pingErr := e.MeasurePeerRTT(ctx, info.ID); pingErr == nil && rtt > 0 {
		e.RecordPeerRTT(ctx, peerID, rtt)
	}

	// 4. Trigger Automatic Adoption if enabled
	e.MaybeStartAdoption(ctx, peerID)

	return nil
}

// MaybeStartAdoption checks if adoption is enabled and the peer hasn't been tested yet,
// enforces off-site RTT and subnet diversity gates for DHT-discovered peers (manual peers
// bypass all limitations), and starts the adoption test in a background goroutine.
// Safe to call from multiple places concurrently — uses an atomic DB update to prevent duplicate tests.
func (e *Engine) MaybeStartAdoption(ctx context.Context, peerID int64) {
	if !e.AdoptionEnabled || e.AdoptionChallengePieces <= 0 {
		return
	}

	var (
		isManual       int
		source         string
		ipAddr         string
		pubKeyHex      string
		rttMs          float64
		availBytes     int64
		status         string
		adoptionStatus string
	)
	err := e.DB.QueryRowContext(ctx, `
		SELECT is_manual, source, ip_address, public_key, rtt_ms, available_storage_bytes, status, adoption_status
		FROM peers
		WHERE id = ?
	`, peerID).Scan(&isManual, &source, &ipAddr, &pubKeyHex, &rttMs, &availBytes, &status, &adoptionStatus)
	if err != nil {
		return
	}
	if status == "trusted" || status == "blocked" || adoptionStatus == "testing" || adoptionStatus == "completed" {
		return
	}

	// Only apply off-site RTT, subnet diversity, and full-storage gates to automatic
	// DHT adoption; manually added peers bypass all limitations.
	if isManual == 0 && source == "dht" {
		if availBytes < 0 {
			reason := "Peer storage full (0 B available)"
			_, _ = e.DB.ExecContext(ctx, `
				UPDATE peers
				SET status = 'rejected',
				    adoption_status = 'rejected',
				    rejection_reason = ?
				WHERE id = ? AND adoption_status IN ('none', 'rejected')
			`, reason, peerID)
			log.Printf("Adoption: Rejecting DHT peer %d (%s): %s", peerID, ipAddr, reason)
			return
		}
		var pid peer.ID
		if p, perr := crypto.PeerIDFromPubKeyHex(pubKeyHex); perr == nil {
			pid = p
		}
		if rttMs <= 0 && e.PeerMinRTTMs > 0 && (e.PingPeerFunc != nil || (e.Host != nil && pid != "")) {
			if rtt, pingErr := e.MeasurePeerRTT(ctx, pid); pingErr == nil && rtt > 0 {
				rttMs = e.RecordPeerRTT(ctx, peerID, rtt)
			}
		}
		effectiveAddr := e.bestObservedPeerAddr(pid, ipAddr)
		if reason := e.EvaluateDHTAdoptionEligibility(ctx, peerID, effectiveAddr, rttMs); reason != "" {
			_, _ = e.DB.ExecContext(ctx, `
				UPDATE peers
				SET status = 'rejected',
				    adoption_status = 'rejected',
				    rejection_reason = ?
				WHERE id = ? AND adoption_status IN ('none', 'rejected')
			`, reason, peerID)
			log.Printf("Adoption: Rejecting DHT peer %d (%s): %s", peerID, effectiveAddr, reason)
			return
		}
	}

	// Atomic claim: only one goroutine can transition from 'none'/'rejected' to 'testing'
	res, err := e.DB.ExecContext(ctx, `
		UPDATE peers
		SET adoption_status = 'testing',
		    status = CASE WHEN status = 'rejected' THEN 'discovered' ELSE status END,
		    rejection_reason = ''
		WHERE id = ? AND adoption_status IN ('none', 'rejected')
	`, peerID)
	if err != nil {
		return
	}
	rows, _ := res.RowsAffected()
	if rows == 0 {
		return // Already claimed by another goroutine
	}

	go func() {
		// Push any pending mirrored shards (e.g. self-backup/recovery) to the new peer
		// BEFORE starting the adoption test, so challenge data is available immediately.
		e.syncMirroredShards(context.Background())

		if err := e.StartAdoptionTest(context.Background(), peerID); err != nil {
			log.Printf("Adoption: Failed to start test for peer %d: %v", peerID, err)
			// Revert status on failure so it can be retried
			e.DB.ExecContext(context.Background(), "UPDATE peers SET adoption_status = 'none' WHERE id = ? AND adoption_status = 'testing'", peerID)
		}
	}()
}

func (e *Engine) StartAdoptionTest(ctx context.Context, peerID int64) error {
	if e.Verbose {
		log.Printf("Adoption: Starting test for peer %d (%d pieces)...", peerID, e.AdoptionChallengePieces)
	}

	// Status was already set to 'testing' by MaybeStartAdoption, no need to set it again.

	pieceSize := e.PieceSize()

	// Clear any leftover adoption challenges from prior attempts
	_, _ = e.DB.ExecContext(ctx, "DELETE FROM adoption_challenges WHERE peer_id = ?", peerID)

	for i := 0; i < e.AdoptionChallengePieces; i++ {
		// Generate random data stream and calculate hash on the fly
		hasher := blake3.New(32, nil)
		// We use a repeatable but unique seed for this piece
		seed := make([]byte, 32)
		crypto_rand.Read(seed)

		// Create a reader that generates random data
		randomReader := &randomDataStream{
			total:  pieceSize,
			seed:   seed,
			hasher: hasher,
		}

		var streamItems []rpc.StreamItem
		streamItems = append(streamItems, rpc.StreamItem{
			Header: rpc.StreamItemHeader{
				OpCode: rpc.OpCodePush,
				Flags:  rpc.FlagTypePeerShard,
				Size:   uint64(pieceSize),
			},
			Data: randomReader,
		})

		// Pre-hash the deterministic test piece while capturing random 32-byte
		// Proof-of-Storage samples for intermediate surprise adoption challenges.
		preHasher := blake3.New(32, nil)
		sampler := newAdoptionChallengeSampler(pieceSize, AdoptionChallengesPerPiece)
		preReader := &randomDataStream{total: pieceSize, seed: seed, hasher: io.MultiWriter(preHasher, sampler)}
		_, _ = io.Copy(io.Discard, preReader)
		hashHex := hex.EncodeToString(preHasher.Sum(nil))
		hashBytes, _ := hex.DecodeString(hashHex)
		copy(streamItems[0].Header.Hash[:], hashBytes)

		// RESET the reader for the actual upload
		randomReader.reset()

		if e.Verbose {
			log.Printf("Adoption: Uploading test piece %d/%d (hash=%s) to peer %d", i+1, e.AdoptionChallengePieces, hashHex[:12], peerID)
		}

		client, err := e.GetOrDialPeer(ctx, peerID)
		if err != nil {
			e.DB.ExecContext(ctx, "UPDATE peers SET adoption_status = 'failed' WHERE id = ?", peerID)
			return fmt.Errorf("failed to dial peer for adoption: %w", err)
		}

		meta := []rpc.Metadata{
			{
				Hash:       hashHex,
				Size:       pieceSize,
				Type:       1, // 1 = PeerShard
				IsSpecial:  false,
				PieceIndex: 0,
			},
		}

		if err := client.PrepareUpload(ctx, meta); err != nil {
			client.Close()
			e.DB.ExecContext(ctx, "UPDATE peers SET adoption_status = 'failed' WHERE id = ?", peerID)
			return fmt.Errorf("failed to prepare upload for adoption piece: %w", err)
		}
		client.Close()

		// Update outbound_storage_size for the peer BEFORE the upload starts so it reflects in the UI immediately
		_, err = e.DB.ExecContext(ctx, "UPDATE peers SET outbound_storage_size = outbound_storage_size + ? WHERE id = ?", pieceSize, peerID)
		if err != nil {
			log.Printf("Adoption: Failed to update outbound_storage_size for peer %d: %v", peerID, err)
		}

		err = e.PushPieceBatched(ctx, peerID, streamItems)
		if err != nil {
			e.DB.ExecContext(ctx, "UPDATE peers SET adoption_status = 'failed' WHERE id = ?", peerID)
			e.DB.ExecContext(ctx, "UPDATE peers SET outbound_storage_size = MAX(0, outbound_storage_size - ?) WHERE id = ?", pieceSize, peerID)
			return fmt.Errorf("failed to upload adoption piece: %w", err)
		}

		// Record the piece in adoption_tests and its surprise challenge samples
		_, err = e.DB.ExecContext(ctx, "INSERT OR REPLACE INTO adoption_tests (hash, size, peer_id) VALUES (?, ?, ?)", hashHex, pieceSize, peerID)
		if err != nil {
			return err
		}
		for _, sample := range sampler.samples {
			if len(sample.data) == 32 {
				_, _ = e.DB.ExecContext(ctx,
					"INSERT INTO adoption_challenges (peer_id, piece_hash, offset, expected_data) VALUES (?, ?, ?, ?)",
					peerID, hashHex, sample.offset, sample.data)
			}
		}
	}

	totalStages := e.AdoptionStages
	if totalStages <= 0 {
		totalStages = DefaultAdoptionStages
	}
	firstDelay := NextAdoptionCheckDelayDuration(e.EffectiveAdoptionPeriod(), 0, totalStages)
	nextCheckAt := formatSQLiteTime(time.Now().UTC().Add(firstDelay))
	_, _ = e.DB.ExecContext(ctx, `
		UPDATE peers
		SET adoption_start_at = CURRENT_TIMESTAMP,
		    adoption_stage = 0,
		    adoption_total_stages = ?,
		    adoption_next_check_at = ?
		WHERE id = ?
	`, totalStages, nextCheckAt, peerID)

	if e.Verbose {
		log.Printf("Adoption: Peer %d scheduled for %d-stage randomized verification (stage 0 check in %s)", peerID, totalStages, firstDelay.Round(time.Second))
	}

	return nil
}

type adoptionSample struct {
	offset int64
	data   []byte
}

// adoptionChallengeSampler captures 32-byte windows at pre-selected crypto-random
// offsets while a test piece streams through io.MultiWriter, avoiding extra disk I/O.
type adoptionChallengeSampler struct {
	pos     int64
	samples []adoptionSample
}

func newAdoptionChallengeSampler(pieceSize int64, count int) *adoptionChallengeSampler {
	if pieceSize < 32 || count <= 0 {
		return &adoptionChallengeSampler{}
	}
	maxOffset := pieceSize - 32
	samples := make([]adoptionSample, 0, count)
	for i := 0; i < count; i++ {
		off := cryptoRandInt64Range(0, maxOffset)
		samples = append(samples, adoptionSample{
			offset: off,
			data:   make([]byte, 0, 32),
		})
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i].offset < samples[j].offset })
	return &adoptionChallengeSampler{samples: samples}
}

func (s *adoptionChallengeSampler) Write(p []byte) (int, error) {
	chunkStart := s.pos
	chunkEnd := s.pos + int64(len(p))
	for i := range s.samples {
		sample := &s.samples[i]
		if len(sample.data) >= 32 {
			continue
		}
		sampleStart := sample.offset + int64(len(sample.data))
		sampleEnd := sample.offset + 32
		if sampleEnd <= chunkStart || sampleStart >= chunkEnd {
			continue
		}
		lo := max(chunkStart, sampleStart)
		hi := min(chunkEnd, sampleEnd)
		sample.data = append(sample.data, p[lo-chunkStart:hi-chunkStart]...)
	}
	s.pos = chunkEnd
	return len(p), nil
}

type randomDataStream struct {
	total  int64
	read   int64
	seed   []byte
	hasher io.Writer
	source *rand.Rand
}

func (s *randomDataStream) Read(p []byte) (n int, err error) {
	if s.read >= s.total {
		return 0, io.EOF
	}
	if s.source == nil {
		s.reset()
	}

	remaining := s.total - s.read
	toRead := len(p)
	if int64(toRead) > remaining {
		toRead = int(remaining)
	}

	n, _ = s.source.Read(p[:toRead])
	if s.hasher != nil {
		s.hasher.Write(p[:n])
	}
	s.read += int64(n)
	return n, nil
}

func (s *randomDataStream) reset() {
	var seedInt64 int64
	for i := 0; i < 8 && i < len(s.seed); i++ {
		seedInt64 = (seedInt64 << 8) | int64(s.seed[i])
	}
	s.source = rand.New(rand.NewSource(seedInt64))
	s.read = 0
}



// AddOrUpdatePeer registers a peer based on handshake data without dialing out.
func (e *Engine) AddOrUpdatePeer(ctx context.Context, address, pubKeyHex string) (int64, error) {
	// Use ON CONFLICT to update last_seen, but only set ip_address if it's currently empty or unknown.
	// In this simple implementation, we'll check if the peer exists first to avoid overwriting a good port with an ephemeral one.
	var id int64
	var existingAddr string
	err := e.DB.QueryRowContext(ctx, "SELECT id, ip_address FROM peers WHERE public_key = ?", pubKeyHex).Scan(&id, &existingAddr)

	if err == sql.ErrNoRows {
		// New peer, we have to use what we have (even if the port is ephemeral)
		res, err := e.DB.ExecContext(ctx, "INSERT INTO peers (ip_address, public_key, status) VALUES (?, ?, 'untrusted')", address, pubKeyHex)
		if err != nil {
			return 0, err
		}
		return res.LastInsertId()
	} else if err != nil {
		return 0, err
	}

	// Existing peer: update last_seen but preserve the address if it looks like a real listener (not ephemeral)
	// For now, we just never overwrite the address once we have one.
	_, err = e.DB.ExecContext(ctx, "UPDATE peers SET last_seen = CURRENT_TIMESTAMP WHERE id = ?", id)
	return id, err
}

func (e *Engine) UpdatePeer(ctx context.Context, id int64, status string, maxStorageBytes int64) error {
	_, err := e.DB.ExecContext(ctx, "UPDATE peers SET status = ?, max_storage_size = ?, rejection_reason = CASE WHEN ? != 'rejected' THEN '' ELSE rejection_reason END WHERE id = ?", status, maxStorageBytes/(1024*1024*1024), status, id)
	return err
}

// GetPeerIDByPubKey returns the database ID for a peer public key.
func (e *Engine) GetPeerIDByPubKey(ctx context.Context, pubKeyHex string) (int64, error) {
	var id int64
	err := e.DB.QueryRowContext(ctx, "SELECT id FROM peers WHERE public_key = ?", pubKeyHex).Scan(&id)
	return id, err
}

// AnnouncePeer registers or updates a peer based on their self-reported listener address.
func (e *Engine) AnnouncePeer(ctx context.Context, pubKeyHex, listenAddress, contactInfo, source string) (int64, error) {
	if pubKeyHex == "" || listenAddress == "" || pubKeyHex == "insecure-local-client" {
		return 0, nil
	}

	status := "discovered"
	isManual := 0
	if source == "manual" {
		status = "untrusted"
		isManual = 1
	}

	// Dynamic registration or update.
	// Logic: If it's a new peer, it defaults to the appropriate status and the provided source.
	// If it already exists, we preserve the existing source (so 'manual' stays 'manual').
	pqKey := e.GetPinnedPQKey(ctx, pubKeyHex)
	_, err := e.DB.ExecContext(ctx, `
		INSERT INTO peers (ip_address, public_key, pq_public_key, status, contact_info, source, is_manual)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(public_key) DO UPDATE SET 
			ip_address=excluded.ip_address,
			contact_info=excluded.contact_info,
			pq_public_key=CASE WHEN peers.pq_public_key = '' THEN excluded.pq_public_key ELSE peers.pq_public_key END,
			offline_since=NULL,
			last_seen=CURRENT_TIMESTAMP
	`, listenAddress, pubKeyHex, pqKey, status, contactInfo, source, isManual)

	if err != nil {
		return 0, fmt.Errorf("failed to announce peer: %w", err)
	}

	return e.GetPeerIDByPubKey(ctx, pubKeyHex)
}

// RecordPeerAvailableStorage stores a peer's advertised available storage bytes
// (0 = unknown/uncapped, -1 = full, >0 = advertised headroom bytes).
func (e *Engine) RecordPeerAvailableStorage(ctx context.Context, peerID int64, availableBytes int64) {
	if e.DB == nil || peerID <= 0 {
		return
	}
	_, _ = e.DB.ExecContext(ctx, "UPDATE peers SET available_storage_bytes = ? WHERE id = ?", availableBytes, peerID)
}

type PeerDBInfo struct {
	ID                  int64
	Address             string
	PublicKey           string
	Status              string
	FirstSeen           string
	LastSeen            string
	MaxStorageSize      int64
	CurrentStorageSize  int64
	OutboundStorageSize int64
	InboundBytes        int64
	OutboundBytes       int64
	ContactInfo         string
	Source              string
	IsManual            bool
	TotalShards         uint64
	CurrentShards       uint64
	ChallengesMade      uint32
	ChallengesPassed    uint32
	ConnectionsOk       uint32
	IntegrityAttempts   uint32
	RTTMs                 float64
	RejectionReason       string
	AvailableStorageBytes int64
}

func (e *Engine) ListPeers(ctx context.Context) ([]PeerDBInfo, error) {
	// Query all peers from the registry.
	// We include peers we dial out to AND peers that dial in to us.
	rows, err := e.DB.QueryContext(ctx, "SELECT id, ip_address, public_key, status, first_seen, COALESCE(last_seen, ''), max_storage_size, current_storage_size, outbound_storage_size, inbound_bytes, outbound_bytes, contact_info, total_shards, current_shards, is_manual, source, rtt_ms, rejection_reason, available_storage_bytes FROM peers ORDER BY last_seen DESC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var peers []PeerDBInfo
	for rows.Next() {
		var p PeerDBInfo
		if err := rows.Scan(&p.ID, &p.Address, &p.PublicKey, &p.Status, &p.FirstSeen, &p.LastSeen, &p.MaxStorageSize, &p.CurrentStorageSize, &p.OutboundStorageSize, &p.InboundBytes, &p.OutboundBytes, &p.ContactInfo, &p.TotalShards, &p.CurrentShards, &p.IsManual, &p.Source, &p.RTTMs, &p.RejectionReason, &p.AvailableStorageBytes); err != nil {
			return nil, err
		}
		peers = append(peers, p)
	}
	rows.Close()

	// Compute 7-day challenge stats per peer
	for i := range peers {
		var total, reachable, passed, integrityAttempts int
		err := e.DB.QueryRowContext(ctx, `
			SELECT 
				COUNT(*),
				SUM(CASE WHEN status IN ('ok', 'pass', 'fail') THEN 1 ELSE 0 END),
				SUM(CASE WHEN status = 'pass' THEN 1 ELSE 0 END),
				SUM(CASE WHEN status IN ('pass', 'fail') THEN 1 ELSE 0 END)
			FROM challenge_results
			WHERE peer_id = ? AND timestamp >= datetime('now', '-7 days')
		`, peers[i].ID).Scan(&total, &reachable, &passed, &integrityAttempts)
		if err == nil {
			peers[i].ChallengesMade = uint32(total)
			peers[i].ConnectionsOk = uint32(reachable)
			peers[i].ChallengesPassed = uint32(passed)
			peers[i].IntegrityAttempts = uint32(integrityAttempts)
		}
	}

	return peers, nil
}

func (e *Engine) RegisterActivePeer(peerID int64, peerNode rpc.PeerNode) {
	e.ActivePeersMu.Lock()
	defer e.ActivePeersMu.Unlock()
	e.ActivePeers[peerID] = peerNode
}

func (e *Engine) GetActivePeer(peerID int64) rpc.PeerNode {
	e.ActivePeersMu.RLock()
	defer e.ActivePeersMu.RUnlock()
	return e.ActivePeers[peerID]
}

func (e *Engine) RemoveActivePeer(peerID int64) {
	e.ActivePeersMu.Lock()
	defer e.ActivePeersMu.Unlock()
	delete(e.ActivePeers, peerID)
}

// GetOrDialPeer returns an active RPC client for a peer, dialing them if necessary.
func (e *Engine) GetOrDialPeer(ctx context.Context, peerID int64) (*CapnpPeerClient, error) {
	stub := e.GetActivePeer(peerID)
	if stub.IsValid() {
		return NewPeerClientFromStub(stub.AddRef()), nil
	}

	// Lookup in DB
	var address, pubKeyHex string
	err := e.DB.QueryRowContext(ctx, "SELECT ip_address, public_key FROM peers WHERE id = ?", peerID).Scan(&address, &pubKeyHex)
	if err != nil {
		return nil, fmt.Errorf("peer %d not found in database: %w", peerID, err)
	}

	// Dial using libp2p, exposing a PeerNode handler scoped to this remote peer's
	// verified public key (so if the remote peer is in recovery mode and calls
	// ListSpecialItems on our bootstrap capability, it receives its own recovery shards).
	peerScopedNode := rpc.PeerNode(capnp.NewClient(NewRPCHandler(e, pubKeyHex).NewServer()))
	client, err := NewCapnpPeerClient(ctx, e, address, pubKeyHex, peerScopedNode)
	peerScopedNode.Release()
	if err != nil {
		return nil, fmt.Errorf("failed to dial peer %d at %s: %w", peerID, address, err)
	}
	client.Permanent = true // We manage this in the background goroutine

	// Register it so others can reuse this connection
	e.RegisterActivePeer(peerID, client.clientStub.AddRef())

	// Announce our own listener address and available storage headroom so they can dial us back.
	if e.ListenAddress != "" {
		cbHandler := NewRPCHandler(e, pubKeyHex)
		cbNode := rpc.PeerNode(capnp.NewClient(cbHandler.NewServer()))
		myAvail := e.AdvertisedAvailableStorage(ctx, pubKeyHex)
		if err := client.Announce(ctx, e.ListenAddress, e.ContactInfo, myAvail, cbNode); err != nil {
			log.Printf("Warning: failed to auto-announce to peer %d: %v", peerID, err)
		}
		cbNode.Release()
	}

	// Setup cleanup when connection drops
	go func(pid int64, c *CapnpPeerClient) {
		<-c.rpcConn.Done()
		e.RemoveActivePeer(pid)
		c.ForceClose()
	}(peerID, client)

	return client, nil
}
