package server

import (
	"database/sql"
	"fmt"
	"log"

	_ "modernc.org/sqlite"
)

// InitDB initializes the server-side SQLite database.
func InitDB(dbPath string) (*sql.DB, error) {
	// Enable WAL mode, busy timeout, synchronous=NORMAL on every pooled connection,
	// and IMMEDIATE write transactions so concurrent readers+writers (e.g. continuous
	// per-peer OutboundWorker uploads alongside QueueDir scans) wait on busy_timeout
	// instead of hitting SQLITE_BUSY_SNAPSHOT on deferred read->write upgrades.
	dsn := fmt.Sprintf("%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	// Create tables if they don't exist
	// We track blobs to avoid duplicate uploads (deduplication).
	query := `
	CREATE TABLE IF NOT EXISTS shards (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		status TEXT NOT NULL DEFAULT 'open', -- 'open' or 'sealed'
		size INTEGER NOT NULL DEFAULT 0,
		mirrored BOOLEAN NOT NULL DEFAULT 0,
		hash TEXT NOT NULL DEFAULT '',
		sequence INTEGER NOT NULL DEFAULT 0,
		total_pieces INTEGER NOT NULL DEFAULT 0,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS blobs (
		hash TEXT PRIMARY KEY,
		size INTEGER NOT NULL,
		special BOOLEAN NOT NULL DEFAULT 0,
		ref_count INTEGER NOT NULL DEFAULT 1,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		deleted_at DATETIME
	);

	CREATE TABLE IF NOT EXISTS blob_owners (
		blob_hash TEXT NOT NULL,
		client_id INTEGER NOT NULL,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		deleted_at DATETIME,
		PRIMARY KEY (blob_hash, client_id),
		FOREIGN KEY(blob_hash) REFERENCES blobs(hash) ON DELETE CASCADE
	);

	CREATE TABLE IF NOT EXISTS blob_locations (
		blob_hash TEXT NOT NULL,
		shard_id INTEGER NOT NULL,
		offset INTEGER NOT NULL,
		length INTEGER NOT NULL,
		sequence INTEGER NOT NULL,
		FOREIGN KEY(blob_hash) REFERENCES blobs(hash),
		FOREIGN KEY(shard_id) REFERENCES shards(id)
	);

	CREATE INDEX IF NOT EXISTS idx_blob_locations_hash ON blob_locations(blob_hash);

	CREATE TABLE IF NOT EXISTS peers (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		ip_address TEXT NOT NULL,
		public_key TEXT UNIQUE NOT NULL,
		pq_public_key TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'untrusted',
		first_seen DATETIME DEFAULT CURRENT_TIMESTAMP,
		last_seen DATETIME, -- Nullable to distinguish from 'never seen'
		max_storage_size INTEGER NOT NULL DEFAULT 0,
		current_storage_size INTEGER NOT NULL DEFAULT 0,
		outbound_storage_size INTEGER NOT NULL DEFAULT 0,
		contact_info TEXT NOT NULL DEFAULT '',
		total_shards INTEGER NOT NULL DEFAULT 0,
		current_shards INTEGER NOT NULL DEFAULT 0,
		is_manual INTEGER NOT NULL DEFAULT 0, -- 1 if explicitly added by user
		source TEXT NOT NULL DEFAULT 'manual', -- 'manual' or 'dht'
		rtt_ms REAL NOT NULL DEFAULT 0,
		rejection_reason TEXT NOT NULL DEFAULT '',
		available_storage_bytes INTEGER NOT NULL DEFAULT 0
	);

	CREATE TABLE IF NOT EXISTS clients (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		public_key TEXT UNIQUE NOT NULL,
		pq_public_key TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'pending',
		max_storage_size INTEGER NOT NULL DEFAULT 0, -- In bytes
		current_storage_size INTEGER NOT NULL DEFAULT 0,
		last_seen DATETIME DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS hosted_shards (
		hash TEXT NOT NULL,
		size INTEGER NOT NULL,
		peer_id INTEGER NOT NULL DEFAULT 0,
		is_special INTEGER NOT NULL DEFAULT 0,
		piece_index INTEGER NOT NULL DEFAULT 0,
		parent_shard_hash TEXT NOT NULL DEFAULT '',
		sequence INTEGER NOT NULL DEFAULT 0,
		total_pieces INTEGER NOT NULL DEFAULT 0,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		ref_count INTEGER NOT NULL DEFAULT 1,
		PRIMARY KEY (hash, peer_id)
	);

	CREATE INDEX IF NOT EXISTS idx_hosted_shards_special ON hosted_shards(peer_id, is_special);
	
	CREATE TABLE IF NOT EXISTS adoption_tests (
		hash TEXT PRIMARY KEY,
		size INTEGER NOT NULL,
		peer_id INTEGER NOT NULL,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS adoption_challenges (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		peer_id INTEGER NOT NULL,
		piece_hash TEXT NOT NULL,
		offset INTEGER NOT NULL,
		expected_data BLOB NOT NULL,
		used INTEGER NOT NULL DEFAULT 0,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		FOREIGN KEY(peer_id) REFERENCES peers(id)
	);

	CREATE TABLE IF NOT EXISTS outbound_pieces (
		shard_id INTEGER NOT NULL,
		piece_index INTEGER NOT NULL,
		peer_id INTEGER NOT NULL,
		status TEXT NOT NULL DEFAULT 'pending',
		piece_hash TEXT NOT NULL DEFAULT '',
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		FOREIGN KEY(shard_id) REFERENCES shards(id),
		FOREIGN KEY(peer_id) REFERENCES peers(id),
		UNIQUE(shard_id, piece_index, peer_id)
	);

	CREATE TABLE IF NOT EXISTS piece_challenges (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		shard_id INTEGER NOT NULL,
		piece_index INTEGER NOT NULL,
		peer_id INTEGER NOT NULL,
		piece_hash TEXT NOT NULL,
		offset INTEGER NOT NULL,
		expected_data BLOB NOT NULL,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		FOREIGN KEY(shard_id) REFERENCES shards(id),
		FOREIGN KEY(peer_id) REFERENCES peers(id)
	);

	CREATE TABLE IF NOT EXISTS challenge_results (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		peer_id INTEGER NOT NULL,
		shard_id INTEGER NOT NULL,
		piece_index INTEGER NOT NULL,
		status TEXT NOT NULL,
		timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
		FOREIGN KEY(peer_id) REFERENCES peers(id),
		FOREIGN KEY(shard_id) REFERENCES shards(id)
	);

	CREATE TABLE IF NOT EXISTS peer_contracts (
		peer_id INTEGER PRIMARY KEY,
		quota_bytes INTEGER NOT NULL DEFAULT 0,
		duration_seconds INTEGER NOT NULL DEFAULT 86400,
		started_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		expires_at DATETIME NOT NULL,
		status TEXT NOT NULL DEFAULT 'active', -- 'active', 'non_renewing', 'expired'
		renewals INTEGER NOT NULL DEFAULT 0,
		decoy_threshold INTEGER NOT NULL DEFAULT 0,
		FOREIGN KEY(peer_id) REFERENCES peers(id) ON DELETE CASCADE
	);

	CREATE TABLE IF NOT EXISTS decoy_pieces (
		piece_hash TEXT PRIMARY KEY,
		peer_id INTEGER NOT NULL,
		seed BLOB NOT NULL,
		size INTEGER NOT NULL,
		created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		FOREIGN KEY(peer_id) REFERENCES peers(id) ON DELETE CASCADE
	);
	`

	if _, err := db.Exec(query); err != nil {
		return nil, fmt.Errorf("failed to create tables: %w", err)
	}

	// Migrate hosted_shards to composite primary key and/or add ref_count if needed
	var hasRefCount int
	_ = db.QueryRow("SELECT COUNT(*) FROM pragma_table_info('hosted_shards') WHERE name = 'ref_count'").Scan(&hasRefCount)
	var pkCount int
	_ = db.QueryRow("SELECT COUNT(*) FROM pragma_table_info('hosted_shards') WHERE pk > 0").Scan(&pkCount)

	if pkCount == 1 || hasRefCount == 0 {
		log.Println("Migrating hosted_shards schema (Composite PK + RefCount)...")
		migrationQuery := `
			CREATE TABLE hosted_shards_new (
				hash TEXT NOT NULL,
				size INTEGER NOT NULL,
				peer_id INTEGER NOT NULL DEFAULT 0,
				is_special INTEGER NOT NULL DEFAULT 0,
				piece_index INTEGER NOT NULL DEFAULT 0,
				parent_shard_hash TEXT NOT NULL DEFAULT '',
				sequence INTEGER NOT NULL DEFAULT 0,
				total_pieces INTEGER NOT NULL DEFAULT 0,
				created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
				ref_count INTEGER NOT NULL DEFAULT 1,
				PRIMARY KEY (hash, peer_id)
			);
			INSERT INTO hosted_shards_new (hash, size, peer_id, is_special, piece_index, parent_shard_hash, sequence, total_pieces, created_at)
			SELECT hash, size, peer_id, is_special, piece_index, parent_shard_hash, sequence, total_pieces, created_at FROM hosted_shards;
			DROP TABLE hosted_shards;
			ALTER TABLE hosted_shards_new RENAME TO hosted_shards;
			CREATE INDEX IF NOT EXISTS idx_hosted_shards_special ON hosted_shards(peer_id, is_special);
		`
		if _, err := db.Exec(migrationQuery); err != nil {
			log.Printf("Migration failed: %v", err)
		} else {
			log.Println("Migration successful.")
		}
	}

	// Migrate legacy blob_owners (client_public_key TEXT -> client_id INTEGER) to avoid
	// storing 240-char P-384 hex keys twice per chunk (composite PK + secondary index).
	var hasLegacyOwnerPK int
	_ = db.QueryRow("SELECT COUNT(*) FROM pragma_table_info('blob_owners') WHERE name = 'client_public_key'").Scan(&hasLegacyOwnerPK)
	if hasLegacyOwnerPK > 0 {
		log.Println("Migrating blob_owners schema (client_public_key -> client_id)...")
		_, _ = db.Exec("ALTER TABLE blob_owners ADD COLUMN deleted_at DATETIME")
		ownerMig := `
			CREATE TABLE blob_owners_new (
				blob_hash TEXT NOT NULL,
				client_id INTEGER NOT NULL,
				created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
				deleted_at DATETIME,
				PRIMARY KEY (blob_hash, client_id),
				FOREIGN KEY(blob_hash) REFERENCES blobs(hash) ON DELETE CASCADE
			);
			INSERT OR IGNORE INTO blob_owners_new (blob_hash, client_id, created_at, deleted_at)
			SELECT bo.blob_hash,
			       CASE
			           WHEN bo.client_public_key = 'system-self-backup' THEN 0
			           WHEN bo.client_public_key = 'insecure-local-client' THEN -1
			           ELSE c.id
			       END,
			       bo.created_at,
			       bo.deleted_at
			FROM blob_owners bo
			LEFT JOIN clients c ON c.public_key = bo.client_public_key
			WHERE bo.client_public_key IN ('system-self-backup', 'insecure-local-client') OR c.id IS NOT NULL;
			DROP TABLE blob_owners;
			ALTER TABLE blob_owners_new RENAME TO blob_owners;
			CREATE INDEX IF NOT EXISTS idx_blob_owners_client ON blob_owners(client_id);
		`
		if _, err := db.Exec(ownerMig); err != nil {
			log.Printf("blob_owners migration failed: %v", err)
		} else {
			log.Println("blob_owners migration successful.")
		}
	}

	// Ensure index exists after any legacy blob_owners migration completes.
	_, _ = db.Exec("CREATE INDEX IF NOT EXISTS idx_blob_owners_client ON blob_owners(client_id)")

	// Ensure columns exist for legacy databases.
	_, _ = db.Exec("ALTER TABLE blob_locations ADD COLUMN piece_index INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN status TEXT NOT NULL DEFAULT 'untrusted'")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN outbound_storage_size INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN inbound_bytes INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN outbound_bytes INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN first_seen DATETIME DEFAULT CURRENT_TIMESTAMP")
	_, _ = db.Exec("ALTER TABLE piece_challenges ADD COLUMN piece_hash TEXT NOT NULL DEFAULT ''")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN contact_info TEXT NOT NULL DEFAULT ''")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN total_shards INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN current_shards INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN is_manual INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN adoption_status TEXT NOT NULL DEFAULT 'none'")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN adoption_start_at DATETIME")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN adoption_stage INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN adoption_total_stages INTEGER NOT NULL DEFAULT 3")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN adoption_next_check_at DATETIME")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN trust_tier INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN trusted_since DATETIME")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN challenge_pass_streak INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN challenge_pass_count INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN challenge_fail_count INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN last_challenge_pass_at DATETIME")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN offline_since DATETIME")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN pq_public_key TEXT NOT NULL DEFAULT ''")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN rtt_ms REAL NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN rejection_reason TEXT NOT NULL DEFAULT ''")
	_, _ = db.Exec("ALTER TABLE peers ADD COLUMN available_storage_bytes INTEGER NOT NULL DEFAULT 0")
	_, _ = db.Exec("ALTER TABLE clients ADD COLUMN pq_public_key TEXT NOT NULL DEFAULT ''")
	_, _ = db.Exec("ALTER TABLE blob_owners ADD COLUMN deleted_at DATETIME")
	_, _ = db.Exec("ALTER TABLE outbound_pieces ADD COLUMN piece_hash TEXT NOT NULL DEFAULT ''")
	_, _ = db.Exec(`
		UPDATE outbound_pieces
		SET piece_hash = COALESCE((
			SELECT pc.piece_hash FROM piece_challenges pc
			WHERE pc.shard_id = outbound_pieces.shard_id
			  AND pc.piece_index = outbound_pieces.piece_index
			  AND pc.peer_id = outbound_pieces.peer_id
			LIMIT 1
		), '')
		WHERE piece_hash = '' OR piece_hash IS NULL
	`)
	_, _ = db.Exec("UPDATE peers SET source = 'manual' WHERE is_manual = 1")
	_, _ = db.Exec("UPDATE peers SET source = 'dht' WHERE is_manual = 0 AND last_seen IS NOT NULL")
	
	// Phase 7 migration: Remove isolated adoption tracking hashes from hosted_shards cleanly.
	_, _ = db.Exec("DELETE FROM hosted_shards WHERE is_special = 2")

	log.Println("Server database initialized successfully")
	return db, nil
}
