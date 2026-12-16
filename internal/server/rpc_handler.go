package server

import (
	"context"
	"encoding/hex"
	"fmt"
	"time"

	"capnproto.org/go/capnp/v3"
	capnpserver "capnproto.org/go/capnp/v3/server"
	"p2p-backup/internal/rpc"
)

// RPCHandler manages RPC calls from both clients (BackupServer) and other nodes (PeerNode).
type RPCHandler struct {
	engine       *Engine
	clientPubKey string
}

func NewRPCHandler(engine *Engine, clientPubKey string) *RPCHandler {
	return &RPCHandler{engine: engine, clientPubKey: clientPubKey}
}

func (h *RPCHandler) NewServer() *capnpserver.Server {
	methods := rpc.BackupServer_Methods(nil, &backupServerAdapter{h})
	methods = rpc.PeerNode_Methods(methods, &peerNodeAdapter{h})
	return capnpserver.New(methods, h, nil)
}

// --- Internal Helpers for Code Weight Reduction ---

func (h *RPCHandler) decodeMetadataList(list rpc.TransferMetadata_List) []rpc.Metadata {
	var metas []rpc.Metadata
	for i := 0; i < list.Len(); i++ {
		metas = append(metas, rpc.MetadataFromCapnp(list.At(i)))
	}
	return metas
}

func (h *RPCHandler) encodeMetadataList(seg *capnp.Segment, items []rpc.Metadata) (rpc.TransferMetadata_List, error) {
	list, err := rpc.NewTransferMetadata_List(seg, int32(len(items)))
	if err != nil {
		return rpc.TransferMetadata_List{}, err
	}
	for i, item := range items {
		cm, err := rpc.MetadataToCapnp(seg, item)
		if err != nil {
			return rpc.TransferMetadata_List{}, err
		}
		if err := list.Set(i, cm); err != nil {
			return rpc.TransferMetadata_List{}, err
		}
	}
	return list, nil
}

func (h *RPCHandler) decodeChecksumList(list capnp.DataList) []string {
	var hashes []string
	for i := 0; i < list.Len(); i++ {
		hashBytes, _ := list.At(i)
		hashes = append(hashes, hex.EncodeToString(hashBytes))
	}
	return hashes
}

func (h *RPCHandler) encodeChecksumList(seg *capnp.Segment, hashes []string) (capnp.DataList, error) {
	list, err := capnp.NewDataList(seg, int32(len(hashes)))
	if err != nil {
		return capnp.DataList{}, err
	}
	for i, hash := range hashes {
		hashBytes, _ := hex.DecodeString(hash)
		list.Set(i, hashBytes)
	}
	return list, nil
}

// --- Adapters ---

type backupServerAdapter struct{ *RPCHandler }
type peerNodeAdapter struct{ *RPCHandler }

// --- BackupServer Implementation ---

func (a *backupServerAdapter) OfferItems(ctx context.Context, call rpc.BackupServer_offerItems) error {
	list, _ := call.Args().Items()
	plan, err := a.engine.OfferItems(ctx, a.clientPubKey, a.decodeMetadataList(list))
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	indices, _ := res.NewNeededIndices(int32(len(plan.NeededIndices)))
	for i, idx := range plan.NeededIndices {
		indices.Set(i, uint32(idx))
	}
	return nil
}

func (a *backupServerAdapter) UploadItems(ctx context.Context, call rpc.BackupServer_uploadItems) error {
	capnpItems, _ := call.Args().Items()
	var items []rpc.ItemData
	for i := 0; i < capnpItems.Len(); i++ {
		ci := capnpItems.At(i)
		meta, _ := ci.Meta()
		data, _ := ci.Data()
		items = append(items, rpc.ItemData{Meta: rpc.MetadataFromCapnp(meta), Data: data})
	}
	err := a.engine.UploadItems(ctx, a.clientPubKey, items)
	res, _ := call.AllocResults()
	res.SetSuccess(err == nil)
	if err != nil {
		res.SetError(err.Error())
	}
	return nil
}

func (a *backupServerAdapter) ListSpecialItems(ctx context.Context, call rpc.BackupServer_listSpecialItems) error {
	if err := a.engine.authorizeClientRead(ctx, a.clientPubKey); err != nil {
		return err
	}
	items, err := a.engine.ListSpecialItems(ctx, a.clientPubKey)
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	list, err := a.encodeMetadataList(res.Segment(), items)
	if err == nil {
		res.SetItems(list)
	}
	return err
}

func (a *backupServerAdapter) DownloadItems(ctx context.Context, call rpc.BackupServer_downloadItems) error {
	if err := a.engine.authorizeClientRead(ctx, a.clientPubKey); err != nil {
		return err
	}
	list, _ := call.Args().Checksums()
	hashes := a.decodeChecksumList(list)
	found, missing, err := a.engine.GetItems(ctx, hashes)
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	itemList, _ := res.NewItems(int32(len(found)))
	for i, item := range found {
		ci := itemList.At(i)
		cm, _ := rpc.MetadataToCapnp(ci.Segment(), item.Meta)
		ci.SetMeta(cm)
		ci.SetData(item.Data)
	}
	missingList, _ := a.encodeChecksumList(res.Segment(), missing)
	res.SetMissing(missingList)
	return nil
}

func (a *backupServerAdapter) GetStatus(ctx context.Context, call rpc.BackupServer_getStatus) error {
	if err := a.engine.RequireAdmin(a.clientPubKey); err != nil {
		return err
	}
	status, err := a.engine.GetStatus(ctx)
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	s, _ := res.NewStatus()
	s.SetUptimeSeconds(status.UptimeSeconds)
	s.SetTotalShards(status.TotalShards)
	s.SetFullyReplicatedShards(status.FullyReplicatedShards)
	s.SetPartiallyReplicatedShards(status.PartiallyReplicatedShards)
	s.SetUnreplicatedShards(status.UnreplicatedShards)
	s.SetHostedPeerShards(status.HostedPeerShards)
	s.SetQueuedBytes(status.QueuedBytes)
	s.SetShardTargetBytes(status.ShardTargetBytes)
	s.SetAutoSealRemainingSeconds(status.AutoSealRemainingSeconds)
	s.SetAutoSealReason(status.AutoSealReason)
	s.SetTrustedPeers(status.TrustedPeers)
	s.SetAdoptingPeers(status.AdoptingPeers)
	s.SetRejectedPeers(status.RejectedPeers)
	s.SetRequiredPeers(status.RequiredPeers)
	s.SetStorageNeededBytes(status.StorageNeededBytes)
	return nil
}

func (a *backupServerAdapter) DeleteItems(ctx context.Context, call rpc.BackupServer_deleteItems) error {
	if err := a.engine.authorizeClientRead(ctx, a.clientPubKey); err != nil {
		return err
	}
	list, _ := call.Args().Checksums()
	hashes := a.decodeChecksumList(list)
	err := a.engine.DeleteItems(ctx, a.clientPubKey, hashes)
	res, _ := call.AllocResults()
	res.SetSuccess(err == nil)
	if err != nil {
		_ = res.SetError(err.Error())
	}
	return nil
}

func (a *backupServerAdapter) ListAllItems(ctx context.Context, call rpc.BackupServer_listAllItems) error {
	if err := a.engine.authorizeClientRead(ctx, a.clientPubKey); err != nil {
		return err
	}
	hashes, err := a.engine.ListAllItems(ctx, a.clientPubKey)
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	list, err := a.encodeChecksumList(res.Segment(), hashes)
	if err == nil {
		res.SetChecksums(list)
	}
	return err
}

func (a *backupServerAdapter) AddPeer(ctx context.Context, call rpc.BackupServer_addPeer) error {
	res, _ := call.AllocResults()
	if err := a.engine.RequireAdmin(a.clientPubKey); err != nil {
		res.SetSuccess(false)
		_ = res.SetError(err.Error())
		return nil
	}
	addr, _ := call.Args().Address()
	err := a.engine.AddPeer(ctx, addr)
	res.SetSuccess(err == nil)
	if err != nil {
		_ = res.SetError(err.Error())
	}
	return nil
}

func (a *backupServerAdapter) UpdatePeer(ctx context.Context, call rpc.BackupServer_updatePeer) error {
	res, _ := call.AllocResults()
	if err := a.engine.RequireAdmin(a.clientPubKey); err != nil {
		res.SetSuccess(false)
		_ = res.SetError(err.Error())
		return nil
	}
	args := call.Args()
	status, _ := args.Status()
	err := a.engine.UpdatePeer(ctx, int64(args.Id()), status, int64(args.MaxStorageSize()))
	res.SetSuccess(err == nil)
	if err != nil {
		_ = res.SetError(err.Error())
	}
	return nil
}

func (a *backupServerAdapter) ListPeers(ctx context.Context, call rpc.BackupServer_listPeers) error {
	if err := a.engine.RequireAdmin(a.clientPubKey); err != nil {
		return err
	}
	peers, err := a.engine.ListPeers(ctx)
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	list, _ := res.NewPeers(int32(len(peers)))
	for i, p := range peers {
		cp := list.At(i)
		cp.SetId(uint64(p.ID))
		cp.SetAddress(p.Address)
		cp.SetPublicKey(p.PublicKey)
		cp.SetStatus(p.Status)
		cp.SetFirstSeen(p.FirstSeen)
		cp.SetLastSeen(p.LastSeen)
		cp.SetMaxStorageSize(uint64(p.MaxStorageSize))
		cp.SetCurrentStorageSize(uint64(p.CurrentStorageSize))
		cp.SetOutboundStorageSize(uint64(p.OutboundStorageSize))
		cp.SetInboundBytes(uint64(p.InboundBytes))
		cp.SetOutboundBytes(uint64(p.OutboundBytes))
		cp.SetContactInfo(p.ContactInfo)
		cp.SetChallengesMade(p.ChallengesMade)
		cp.SetChallengesPassed(p.ChallengesPassed)
		cp.SetConnectionsOk(p.ConnectionsOk)
		cp.SetIntegrityAttempts(p.IntegrityAttempts)
		cp.SetTotalShards(p.TotalShards)
		cp.SetCurrentShards(p.CurrentShards)
		cp.SetSource(p.Source)
		cp.SetRttMs(p.RTTMs)
		cp.SetRejectionReason(p.RejectionReason)
		cp.SetAvailableStorageBytes(p.AvailableStorageBytes)
	}
	return nil
}

func (a *backupServerAdapter) ListClients(ctx context.Context, call rpc.BackupServer_listClients) error {
	if err := a.engine.RequireAdmin(a.clientPubKey); err != nil {
		return err
	}
	clients, err := a.engine.ListClients(ctx)
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	list, _ := res.NewClients(int32(len(clients)))
	for i, c := range clients {
		cc := list.At(i)
		cc.SetId(c.ID)
		cc.SetPublicKey(c.PublicKey)
		cc.SetStatus(c.Status)
		cc.SetLastSeen(c.LastSeen)
		cc.SetMaxStorageSize(c.MaxStorageSize)
		cc.SetCurrentStorageSize(c.CurrentStorageSize)
	}
	return nil
}

func (a *backupServerAdapter) UpdateClient(ctx context.Context, call rpc.BackupServer_updateClient) error {
	status, _ := call.Args().Status()
	res, _ := call.AllocResults()
	if status == "undelete" {
		restored, err := a.engine.UndeleteClientBlobs(ctx, a.clientPubKey, call.Args().Id(), int64(call.Args().MaxStorageSize()))
		res.SetSuccess(err == nil)
		if err != nil {
			_ = res.SetError(err.Error())
		} else {
			_ = res.SetError(fmt.Sprintf("%d", restored))
		}
		return nil
	}
	if status == "purge" {
		purged, err := a.engine.PurgeClientBlobs(ctx, a.clientPubKey, call.Args().Id())
		res.SetSuccess(err == nil)
		if err != nil {
			_ = res.SetError(err.Error())
		} else {
			_ = res.SetError(fmt.Sprintf("%d", purged))
		}
		return nil
	}
	err := a.engine.UpdateClient(ctx, a.clientPubKey, call.Args().Id(), status, call.Args().MaxStorageSize())
	res.SetSuccess(err == nil)
	if err != nil {
		_ = res.SetError(err.Error())
	}
	return nil
}

func (a *backupServerAdapter) AddClient(ctx context.Context, call rpc.BackupServer_addClient) error {
	pk, _ := call.Args().PublicKey()
	status, _ := call.Args().Status()
	err := a.engine.AddClient(ctx, a.clientPubKey, pk, status, call.Args().MaxStorageSize())
	res, _ := call.AllocResults()
	res.SetSuccess(err == nil)
	if err != nil {
		_ = res.SetError(err.Error())
	}
	return nil
}

func (a *backupServerAdapter) SealActiveShard(ctx context.Context, call rpc.BackupServer_sealActiveShard) error {
	if err := a.engine.authorizeClientRead(ctx, a.clientPubKey); err != nil {
		return err
	}
	shardID, err := a.engine.SealActiveShard(ctx)
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	res.SetShardId(uint64(shardID))
	return nil
}

// --- PeerNode Implementation ---

func (a *peerNodeAdapter) OfferItems(ctx context.Context, call rpc.PeerNode_offerItems) error {
	list, _ := call.Args().Items()
	plan, err := a.engine.OfferItems(ctx, a.clientPubKey, a.decodeMetadataList(list))
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	neededList, _ := res.NewNeededIndices(int32(len(plan.NeededIndices)))
	for i, idx := range plan.NeededIndices {
		neededList.Set(i, uint32(idx))
	}
	return nil
}

func (a *peerNodeAdapter) PrepareUpload(ctx context.Context, call rpc.PeerNode_prepareUpload) error {
	list, _ := call.Args().Items()
	err := a.engine.PreparePeerUpload(ctx, a.clientPubKey, a.decodeMetadataList(list))
	res, _ := call.AllocResults()
	res.SetSuccess(err == nil)
	return nil
}

func (a *peerNodeAdapter) ChallengePiece(ctx context.Context, call rpc.PeerNode_challengePiece) error {
	checksum, _ := call.Args().Checksum()
	data, err := a.engine.ChallengePiece(ctx, a.clientPubKey, checksum, call.Args().Offset())
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	res.SetData(data)
	return nil
}

func (a *peerNodeAdapter) ReleasePiece(ctx context.Context, call rpc.PeerNode_releasePiece) error {
	checksum, _ := call.Args().Checksum()
	err := a.engine.ReleasePiece(ctx, checksum, a.clientPubKey)
	res, _ := call.AllocResults()
	res.SetSuccess(err == nil)
	return nil
}

func (a *peerNodeAdapter) ListSpecialItems(ctx context.Context, call rpc.PeerNode_listSpecialItems) error {
	items, err := a.engine.ListSpecialItems(ctx, a.clientPubKey)
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	list, err := a.encodeMetadataList(res.Segment(), items)
	if err == nil {
		res.SetItems(list)
	}
	return err
}

func (a *peerNodeAdapter) Announce(ctx context.Context, call rpc.PeerNode_announce) error {
	args := call.Args()
	addr, _ := args.ListenAddress()
	contact, _ := args.ContactInfo()
	availBytes := args.AvailableStorageBytes()
	// Incoming unsolicited peers default to source="dht" (is_manual=0) so they
	// undergo adoption and the graduated trust ramp; ON CONFLICT preserves
	// existing is_manual=1 / source="manual" for user-added peers.
	peerID, err := a.engine.AnnouncePeer(ctx, a.clientPubKey, addr, contact, "dht")
	if err == nil && peerID > 0 {
		a.engine.RecordPeerAvailableStorage(ctx, peerID, availBytes)

		callback := args.Callback()
		if callback.IsValid() {
			a.engine.RegisterActivePeer(peerID, callback.AddRef())

			// 2. Reciprocal Announce: Tell the initiator who WE are and our available storage headroom.
			// We call this synchronously so the initiator's database is updated
			// before this RPC returns success. We use a short timeout to prevent deadlocks.
			myAvail := a.engine.AdvertisedAvailableStorage(ctx, a.clientPubKey)
			subCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, announceRel := callback.Announce(subCtx, func(p rpc.PeerNode_announce_Params) error {
				p.SetListenAddress(a.engine.ListenAddress)
				p.SetContactInfo(a.engine.ContactInfo)
				p.SetAvailableStorageBytes(myAvail)
				return nil
			})
			if announceRel != nil {
				announceRel()
			}
		}

		// 3. Trigger Automatic Adoption for incoming peer if enabled
		a.engine.MaybeStartAdoption(ctx, peerID)

		// 4. Audit pieces this peer should be hosting so if it just recovered
		// from a hardware wipe, all lost pieces are immediately re-replicated.
		go a.engine.AuditPeerPieces(context.Background(), peerID)
	}
	res, _ := call.AllocResults()
	res.SetSuccess(err == nil)
	return nil
}

func (a *peerNodeAdapter) DownloadItems(ctx context.Context, call rpc.PeerNode_downloadItems) error {
	list, _ := call.Args().Checksums()
	hashes := a.decodeChecksumList(list)
	found, missing, err := a.engine.GetHostedItems(ctx, hashes)
	if err != nil {
		return err
	}
	res, _ := call.AllocResults()
	itemList, _ := res.NewItems(int32(len(found)))
	for i, item := range found {
		ci := itemList.At(i)
		cm, _ := rpc.MetadataToCapnp(ci.Segment(), item.Meta)
		ci.SetMeta(cm)
		ci.SetData(item.Data)
	}
	missingList, _ := a.encodeChecksumList(res.Segment(), missing)
	res.SetMissing(missingList)
	return nil
}

func (a *peerNodeAdapter) NegotiateContract(ctx context.Context, call rpc.PeerNode_negotiateContract) error {
	args := call.Args()
	accepted, agreedQuota, agreedDur := a.engine.HandleNegotiateContract(
		ctx,
		a.clientPubKey,
		args.ProposedQuotaBytes(),
		args.ProposedDurationSeconds(),
		args.Renew(),
	)
	res, _ := call.AllocResults()
	res.SetAccepted(accepted)
	res.SetAgreedQuotaBytes(agreedQuota)
	res.SetAgreedDurationSeconds(agreedDur)
	return nil
}

