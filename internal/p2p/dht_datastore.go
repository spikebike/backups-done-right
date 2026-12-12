package p2p

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"

	ds "github.com/ipfs/go-datastore"
	dsq "github.com/ipfs/go-datastore/query"
	_ "modernc.org/sqlite"
)

// SQLiteDatastore implements github.com/ipfs/go-datastore.Batching on top of
// SQLite so go-libp2p-kad-dht can persist its Kademlia k-bucket routing table
// and provider records across restarts with zero extra dependencies.
type SQLiteDatastore struct {
	db      *sql.DB
	ownsDB  bool
	closeMu sync.Mutex
	closed  bool
}

var _ ds.Batching = (*SQLiteDatastore)(nil)

// OpenSQLiteDatastore opens (or creates) a standalone SQLite database file for
// DHT state persistence (used by cmd/bootstrap). Closing the returned
// datastore closes the underlying SQLite connection.
func OpenSQLiteDatastore(dbPath string) (*SQLiteDatastore, error) {
	dsn := fmt.Sprintf("%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open DHT state db %q: %w", dbPath, err)
	}
	_, _ = db.Exec("PRAGMA synchronous = NORMAL")
	return NewSQLiteDatastore(db, true)
}

// NewSQLiteDatastore creates a DHT datastore backed by an existing *sql.DB
// (storing entries in a dedicated dht_datastore table). Set ownsDB=false when
// sharing a database owned by another component (e.g. server_state.db).
func NewSQLiteDatastore(db *sql.DB, ownsDB bool) (*SQLiteDatastore, error) {
	if db == nil {
		return nil, fmt.Errorf("nil sql.DB")
	}
	_, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS dht_datastore (
			key TEXT PRIMARY KEY,
			value BLOB NOT NULL
		)
	`)
	if err != nil {
		if ownsDB {
			_ = db.Close()
		}
		return nil, fmt.Errorf("create dht_datastore table: %w", err)
	}
	return &SQLiteDatastore{db: db, ownsDB: ownsDB}, nil
}

func (s *SQLiteDatastore) Get(ctx context.Context, key ds.Key) ([]byte, error) {
	var val []byte
	err := s.db.QueryRowContext(ctx, "SELECT value FROM dht_datastore WHERE key = ?", key.String()).Scan(&val)
	if err == sql.ErrNoRows {
		return nil, ds.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return val, nil
}

func (s *SQLiteDatastore) Has(ctx context.Context, key ds.Key) (bool, error) {
	var exists int
	err := s.db.QueryRowContext(ctx, "SELECT 1 FROM dht_datastore WHERE key = ?", key.String()).Scan(&exists)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *SQLiteDatastore) GetSize(ctx context.Context, key ds.Key) (int, error) {
	var size int
	err := s.db.QueryRowContext(ctx, "SELECT LENGTH(value) FROM dht_datastore WHERE key = ?", key.String()).Scan(&size)
	if err == sql.ErrNoRows {
		return -1, ds.ErrNotFound
	}
	if err != nil {
		return -1, err
	}
	return size, nil
}

func escapeLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

func (s *SQLiteDatastore) Query(ctx context.Context, q dsq.Query) (dsq.Results, error) {
	var rows *sql.Rows
	var err error

	prefix := strings.TrimRight(q.Prefix, "/")
	if prefix != "" && !strings.HasPrefix(prefix, "/") {
		prefix = "/" + prefix
	}

	if q.KeysOnly {
		if prefix != "" {
			rows, err = s.db.QueryContext(ctx,
				`SELECT key FROM dht_datastore WHERE key = ? OR key LIKE ? ESCAPE '\'`,
				prefix, escapeLike(prefix+"/")+"%",
			)
		} else {
			rows, err = s.db.QueryContext(ctx, "SELECT key FROM dht_datastore")
		}
	} else {
		if prefix != "" {
			rows, err = s.db.QueryContext(ctx,
				`SELECT key, value FROM dht_datastore WHERE key = ? OR key LIKE ? ESCAPE '\'`,
				prefix, escapeLike(prefix+"/")+"%",
			)
		} else {
			rows, err = s.db.QueryContext(ctx, "SELECT key, value FROM dht_datastore")
		}
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []dsq.Entry
	for rows.Next() {
		var k string
		var v []byte
		if q.KeysOnly {
			if err := rows.Scan(&k); err != nil {
				return nil, err
			}
			entries = append(entries, dsq.Entry{Key: k})
		} else {
			if err := rows.Scan(&k, &v); err != nil {
				return nil, err
			}
			valCopy := make([]byte, len(v))
			copy(valCopy, v)
			entries = append(entries, dsq.Entry{Key: k, Value: valCopy, Size: len(valCopy)})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	res := dsq.ResultsWithEntries(q, entries)
	return dsq.NaiveQueryApply(q, res), nil
}

func (s *SQLiteDatastore) Put(ctx context.Context, key ds.Key, value []byte) error {
	if value == nil {
		value = []byte{}
	}
	_, err := s.db.ExecContext(ctx,
		"INSERT INTO dht_datastore (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
		key.String(), value,
	)
	return err
}

func (s *SQLiteDatastore) Delete(ctx context.Context, key ds.Key) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM dht_datastore WHERE key = ?", key.String())
	return err
}

func (s *SQLiteDatastore) Sync(_ context.Context, _ ds.Key) error {
	return nil
}

func (s *SQLiteDatastore) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.ownsDB {
		return s.db.Close()
	}
	return nil
}

func (s *SQLiteDatastore) Batch(_ context.Context) (ds.Batch, error) {
	return &sqliteBatch{ds: s}, nil
}

type batchOp struct {
	key    string
	value  []byte
	delete bool
}

type sqliteBatch struct {
	ds  *SQLiteDatastore
	mu  sync.Mutex
	ops []batchOp
}

func (b *sqliteBatch) Put(_ context.Context, key ds.Key, value []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	valCopy := make([]byte, len(value))
	copy(valCopy, value)
	b.ops = append(b.ops, batchOp{key: key.String(), value: valCopy})
	return nil
}

func (b *sqliteBatch) Delete(_ context.Context, key ds.Key) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ops = append(b.ops, batchOp{key: key.String(), delete: true})
	return nil
}

func (b *sqliteBatch) Commit(ctx context.Context) error {
	b.mu.Lock()
	ops := b.ops
	b.ops = nil
	b.mu.Unlock()

	if len(ops) == 0 {
		return nil
	}

	tx, err := b.ds.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, op := range ops {
		if op.delete {
			if _, err := tx.ExecContext(ctx, "DELETE FROM dht_datastore WHERE key = ?", op.key); err != nil {
				return err
			}
		} else {
			if _, err := tx.ExecContext(ctx,
				"INSERT INTO dht_datastore (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
				op.key, op.value,
			); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}
