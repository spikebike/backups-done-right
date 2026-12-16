package server

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// RequireAdmin enforces fail-closed admin authorization. If admin_public_key is
// not configured on the server, all admin RPCs are rejected.
func (e *Engine) RequireAdmin(callerPubKey string) error {
	if e.AdminPublicKey == "" {
		return fmt.Errorf("unauthorized: admin_public_key is not configured on server")
	}
	if callerPubKey != e.AdminPublicKey {
		return fmt.Errorf("unauthorized: admin privileges required")
	}
	return nil
}

// SyncAllowedClients registers every public key listed under allowed_clients in
// server.yaml as a trusted client (defaulting to unlimited quota 0, while
// preserving any explicitly configured max_storage_size).
func (e *Engine) SyncAllowedClients(ctx context.Context, allowedKeys []string) error {
	for _, raw := range allowedKeys {
		pk := strings.TrimSpace(raw)
		if pk == "" {
			continue
		}
		_, err := e.DB.ExecContext(ctx, `
			INSERT INTO clients (public_key, status, max_storage_size)
			VALUES (?, 'trusted', 0)
			ON CONFLICT(public_key) DO UPDATE SET
				status = 'trusted'
		`, pk)
		if err != nil {
			return fmt.Errorf("failed to sync allowed client %s: %w", pk[:min(16, len(pk))], err)
		}
	}
	return nil
}

// AuthorizeClient registers a client connection and returns its status and quota.
func (e *Engine) AuthorizeClient(ctx context.Context, pubKeyHex string) (status string, quotaBytes int64, currentSize int64, err error) {
	// Auto-register if new. If it's the admin, trust it immediately with unlimited quota (0).
	defaultStatus := "pending"
	defaultQuota := int64(0)
	if e.AdminPublicKey != "" && pubKeyHex == e.AdminPublicKey {
		defaultStatus = "trusted"
	}

	pqKey := e.GetPinnedPQKey(ctx, pubKeyHex)
	_, err = e.DB.ExecContext(ctx, "INSERT OR IGNORE INTO clients (public_key, pq_public_key, status, max_storage_size) VALUES (?, ?, ?, ?)", pubKeyHex, pqKey, defaultStatus, defaultQuota)
	if err != nil {
		return "", 0, 0, fmt.Errorf("failed to register client: %w", err)
	}
	if pqKey != "" {
		_, _ = e.DB.ExecContext(ctx, "UPDATE clients SET pq_public_key = ? WHERE public_key = ? AND pq_public_key = ''", pqKey, pubKeyHex)
	}
	_, _ = e.DB.ExecContext(ctx, "UPDATE clients SET last_seen = CURRENT_TIMESTAMP WHERE public_key = ?", pubKeyHex)

	err = e.DB.QueryRowContext(ctx, "SELECT status, max_storage_size, current_storage_size FROM clients WHERE public_key = ?", pubKeyHex).Scan(&status, &quotaBytes, &currentSize)
	if err == sql.ErrNoRows {
		return "", 0, 0, nil
	} else if err != nil {
		return "", 0, 0, fmt.Errorf("failed to query client status: %w", err)
	}

	return status, quotaBytes, currentSize, nil
}

// UpdateClient changes a client's status and quota. Only the configured Admin can do this.
func (e *Engine) UpdateClient(ctx context.Context, callerPubKey string, id uint64, status string, maxStorageBytes uint64) error {
	if err := e.RequireAdmin(callerPubKey); err != nil {
		return err
	}

	if id == 0 {
		return fmt.Errorf("invalid client ID")
	}

	_, err := e.DB.ExecContext(ctx, "UPDATE clients SET status = ?, max_storage_size = ? WHERE id = ?", status, maxStorageBytes, id)
	return err
}

// AddClient manually adds a client by their public key. Only the configured Admin can do this.
func (e *Engine) AddClient(ctx context.Context, callerPubKey string, clientPubKey string, status string, maxStorageBytes uint64) error {
	if err := e.RequireAdmin(callerPubKey); err != nil {
		return err
	}

	_, err := e.DB.ExecContext(ctx, `
		INSERT INTO clients (public_key, status, max_storage_size)
		VALUES (?, ?, ?)
		ON CONFLICT(public_key) DO UPDATE SET 
			status=excluded.status,
			max_storage_size=excluded.max_storage_size
	`, clientPubKey, status, maxStorageBytes)
	return err
}

type ClientDBInfo struct {
	ID                 uint64
	PublicKey          string
	Status             string
	LastSeen           string
	MaxStorageSize     uint64
	CurrentStorageSize uint64
}

func (e *Engine) ListClients(ctx context.Context) ([]ClientDBInfo, error) {
	// Query clients that are NOT also in the peers table.
	// This separates management of the Swarm (peers) from management of Users (clients).
	query := `
		SELECT c.id, c.public_key, c.status, c.last_seen, c.max_storage_size, c.current_storage_size 
		FROM clients c
		LEFT JOIN peers p ON c.public_key = p.public_key
		WHERE p.id IS NULL
		ORDER BY c.last_seen DESC
	`
	rows, err := e.DB.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var clients []ClientDBInfo
	for rows.Next() {
		var c ClientDBInfo
		if err := rows.Scan(&c.ID, &c.PublicKey, &c.Status, &c.LastSeen, &c.MaxStorageSize, &c.CurrentStorageSize); err != nil {
			return nil, err
		}
		clients = append(clients, c)
	}
	return clients, nil
}
