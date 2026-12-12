package swarmtest

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// PeerRelationSnapshot describes how one node views a remote peer in its SQLite DB.
type PeerRelationSnapshot struct {
	RemoteName     string
	Status         string
	Source         string
	IsManual       bool
	AdoptionStatus string
	AdoptionStage  int
	AdoptionTotal  int
	TrustTier      int
	PassStreak     int
	FailCount      int
	OutboundPieces int
}

// NodeSnapshot captures one peer node's live storage, replication, and peer state.
type NodeSnapshot struct {
	Name              string
	Role              string // "trusted", "untrusted", "killed"
	Alive             bool
	SealedShards      int
	FullyReplicated   int
	UploadedPieces    int
	NeededPieces      int
	HostedPeerPieces  int
	TrustedPeersCount int
	TestingPeersCount int
	Relations         []PeerRelationSnapshot
}

// SwarmSnapshot is a point-in-time view across the entire test swarm.
type SwarmSnapshot struct {
	Elapsed time.Duration
	Phase   string
	Nodes   []NodeSnapshot
}

// Snapshot reads every node's live SQLite DB to produce a consistent swarm-wide summary.
func (c *Cluster) Snapshot(ctx context.Context, phase string) SwarmSnapshot {
	c.mu.RLock()
	nodes := make([]*PeerNode, len(c.Nodes))
	copy(nodes, c.Nodes)
	pubKeyToName := make(map[string]string, len(c.Nodes))
	for _, n := range c.Nodes {
		pubKeyToName[n.Identity.PubKeyHex] = n.Name
	}
	c.mu.RUnlock()

	neededPerShard := c.Cfg.TotalPiecesPerShard()
	snap := SwarmSnapshot{
		Elapsed: time.Since(c.StartTime),
		Phase:   phase,
		Nodes:   make([]NodeSnapshot, 0, len(nodes)),
	}

	for _, n := range nodes {
		ns := NodeSnapshot{
			Name:  n.Name,
			Role:  n.Role,
			Alive: n.IsAlive(),
		}
		if !ns.Alive || n.DB == nil {
			ns.Role = "KILLED"
			snap.Nodes = append(snap.Nodes, ns)
			continue
		}

		// Sealed non-mirrored shards & replication progress
		rows, err := n.DB.QueryContext(ctx, `
			SELECT s.id,
			       (SELECT COUNT(*) FROM outbound_pieces op WHERE op.shard_id = s.id AND op.status = 'uploaded') AS uploaded
			FROM shards s
			WHERE s.status = 'sealed' AND s.mirrored = 0
		`)
		if err == nil {
			for rows.Next() {
				var sid int64
				var uploaded int
				if err := rows.Scan(&sid, &uploaded); err == nil {
					ns.SealedShards++
					ns.UploadedPieces += uploaded
					ns.NeededPieces += neededPerShard
					if uploaded >= neededPerShard {
						ns.FullyReplicated++
					}
				}
			}
			rows.Close()
		}

		_ = n.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM hosted_shards").Scan(&ns.HostedPeerPieces)

		pRows, err := n.DB.QueryContext(ctx, `
			SELECT p.public_key, p.status, p.source, p.is_manual, p.adoption_status,
			       p.adoption_stage, p.adoption_total_stages, p.trust_tier,
			       p.challenge_pass_streak, p.challenge_fail_count,
			       (SELECT COUNT(*) FROM outbound_pieces op WHERE op.peer_id = p.id AND op.status = 'uploaded') AS out_pcs
			FROM peers p
			ORDER BY p.id
		`)
		if err == nil {
			for pRows.Next() {
				var pubKey string
				var r PeerRelationSnapshot
				var isMan int
				if err := pRows.Scan(
					&pubKey, &r.Status, &r.Source, &isMan, &r.AdoptionStatus,
					&r.AdoptionStage, &r.AdoptionTotal, &r.TrustTier,
					&r.PassStreak, &r.FailCount, &r.OutboundPieces,
				); err == nil {
					r.IsManual = isMan == 1
					if name, ok := pubKeyToName[pubKey]; ok {
						r.RemoteName = name
					} else {
						r.RemoteName = pubKey[:min(8, len(pubKey))]
					}
					if r.Status == "trusted" {
						ns.TrustedPeersCount++
					}
					if r.AdoptionStatus == "testing" {
						ns.TestingPeersCount++
					}
					ns.Relations = append(ns.Relations, r)
				}
			}
			pRows.Close()
		}
		sort.Slice(ns.Relations, func(i, j int) bool {
			return ns.Relations[i].RemoteName < ns.Relations[j].RemoteName
		})

		snap.Nodes = append(snap.Nodes, ns)
	}
	return snap
}

// PrintTable renders a compact, human-readable live swarm dashboard to w.
func (s SwarmSnapshot) PrintTable(w io.Writer) {
	mins := int(s.Elapsed.Minutes())
	secs := int(s.Elapsed.Seconds()) % 60
	fmt.Fprintf(w, "\n=== [T+%02d:%02d] %s ===\n", mins, secs, s.Phase)
	fmt.Fprintf(w, "%-6s %-9s %-7s %-8s %-11s %-7s %-11s %s\n",
		"NODE", "ROLE", "SHARDS", "FULL_REP", "OUT_PCS", "HOSTED", "PEERS(T/A)", "PEER_TRUST_STATE")
	fmt.Fprintf(w, "%s\n", strings.Repeat("-", 104))
	for _, n := range s.Nodes {
		if !n.Alive {
			fmt.Fprintf(w, "%-6s %-9s %-7s %-8s %-11s %-7s %-11s %s\n",
				n.Name, "KILLED", "-", "-", "-", "-", "-", "(offline)")
			continue
		}
		var relParts []string
		for _, r := range n.Relations {
			switch {
			case r.IsManual:
				relParts = append(relParts, fmt.Sprintf("%s:M(%d)", r.RemoteName, r.OutboundPieces))
			case r.AdoptionStatus == "testing":
				relParts = append(relParts, fmt.Sprintf("%s:test(%d/%d)", r.RemoteName, r.AdoptionStage, r.AdoptionTotal))
			case r.Status == "trusted":
				relParts = append(relParts, fmt.Sprintf("%s:T%d(s=%d,p=%d)", r.RemoteName, r.TrustTier, r.PassStreak, r.OutboundPieces))
			default:
				relParts = append(relParts, fmt.Sprintf("%s:%s", r.RemoteName, r.Status))
			}
		}
		fmt.Fprintf(w, "%-6s %-9s %-7d %d/%-6d %d/%-9d %-7d %d/%-9d %s\n",
			n.Name,
			n.Role,
			n.SealedShards,
			n.FullyReplicated, n.SealedShards,
			n.UploadedPieces, n.NeededPieces,
			n.HostedPeerPieces,
			n.TrustedPeersCount, n.TestingPeersCount,
			strings.Join(relParts, " "),
		)
	}
}
