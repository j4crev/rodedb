// Package rodedb provides pure-Go (`CGO_ENABLED=0`) bindings for embedding
// rodeDB via its shared C ABI library (`librodedb.so` / `librodedb.dylib`).
package rodedb

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
)

const (
	rcOK         int32 = 0
	rcErr        int32 = -1
	rcInvalidArg int32 = -2
	rcConflict   int32 = -3
)

// ErrConflict is returned when an interactive SSI transaction conflicts with a
// concurrent commit and can be retried.
var ErrConflict = errors.New("rodedb: SSI transaction conflict")

// ErrClosed is returned when an operation is attempted on a closed DB or Tx.
var ErrClosed = errors.New("rodedb: database or transaction is closed")

// Options configures an embedded rodeDB store. Zero-valued fields use rodeDB defaults.
type Options struct {
	// LibPath optionally overrides the path to librodedb.so / librodedb.dylib.
	LibPath string `json:"-"`

	// MemoryLimitBytes caps the SIEVE page cache in bytes (default: 64 MiB).
	MemoryLimitBytes uint64 `json:"memory_limit_bytes,omitempty"`
	// CheckpointWALBytes triggers an automatic CoW checkpoint when the WAL reaches this size (default: 16 MiB).
	CheckpointWALBytes uint64 `json:"checkpoint_wal_bytes,omitempty"`
	// MaxDirtyPages caps dirty buffered pages before spilling to data.rode.
	MaxDirtyPages uint64 `json:"max_dirty_pages,omitempty"`
	// MaxGroupCommitBatch caps concurrent writer commits merged into one fsync (default: 256).
	MaxGroupCommitBatch uint64 `json:"max_group_commit_batch,omitempty"`
}

// QueryResult holds the columns, JSON rows, affected count, physical plan, and
// commit/read sequence returned by a SQL query or DML statement.
type QueryResult struct {
	Columns      []string          `json:"columns"`
	Rows         []json.RawMessage `json:"rows"`
	RowsAffected uint64            `json:"rows_affected"`
	Plan         string            `json:"plan"`
	Seq          uint64            `json:"seq,omitempty"`
}

// DecodeRows unmarshals every row in QueryResult into dst (which must be a pointer
// to a slice, such as &[]MyRow{}).
func (r QueryResult) DecodeRows(dst any) error {
	raw, err := json.Marshal(r.Rows)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, dst)
}

// CacheStats reports SIEVE buffer pool counters.
type CacheStats struct {
	Hits      uint64 `json:"hits"`
	Misses    uint64 `json:"misses"`
	Evictions uint64 `json:"evictions"`
	Entries   uint64 `json:"entries"`
	Capacity  uint64 `json:"capacity"`
}

// Stats reports storage engine and buffer pool metrics.
type Stats struct {
	CommittedSeq         uint64     `json:"committed_seq"`
	CheckpointGen        uint64     `json:"checkpoint_gen"`
	DurableCheckpointSeq uint64     `json:"durable_checkpoint_seq"`
	EntryCount           uint64     `json:"entry_count"`
	NextPageID           uint64     `json:"next_page_id"`
	FreePages            uint64     `json:"free_pages"`
	PendingRetirePages   uint64     `json:"pending_retire_pages"`
	ActiveSnapshots      uint64     `json:"active_snapshots"`
	DirtyPages           uint64     `json:"dirty_pages"`
	Cache                CacheStats `json:"cache"`
}

// DB is an open embedded rodeDB store safe for concurrent use across goroutines.
type DB struct {
	ffi    *ffiFuncs
	mu     sync.RWMutex
	handle uintptr
}

// Open opens or creates a rodeDB store at dir.
func Open(dir string, opts *Options) (*DB, error) {
	if opts == nil {
		opts = &Options{}
	}
	ffi, err := loadFFI(opts.LibPath)
	if err != nil {
		return nil, err
	}

	cfg := struct {
		Dir                 string `json:"dir"`
		MemoryLimitBytes    uint64 `json:"memory_limit_bytes,omitempty"`
		CheckpointWALBytes  uint64 `json:"checkpoint_wal_bytes,omitempty"`
		MaxDirtyPages       uint64 `json:"max_dirty_pages,omitempty"`
		MaxGroupCommitBatch uint64 `json:"max_group_commit_batch,omitempty"`
	}{
		Dir:                 dir,
		MemoryLimitBytes:    opts.MemoryLimitBytes,
		CheckpointWALBytes:  opts.CheckpointWALBytes,
		MaxDirtyPages:       opts.MaxDirtyPages,
		MaxGroupCommitBatch: opts.MaxGroupCommitBatch,
	}
	cfgBytes, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}

	cfgPtr, cfgLen := bytesPtrLen(cfgBytes)
	var errPtr *byte
	var errLen uintptr
	handle := ffi.open(cfgPtr, cfgLen, &errPtr, &errLen)
	runtime.KeepAlive(cfgBytes)
	if handle == 0 {
		msg := string(takeBuf(ffi, errPtr, errLen))
		if msg == "" {
			msg = "unknown open error"
		}
		return nil, fmt.Errorf("rodedb: open %q: %s", dir, msg)
	}

	return &DB{ffi: ffi, handle: handle}, nil
}

// Close cleanly checkpoints and closes the database. Safe to call multiple times.
func (db *DB) Close() error {
	db.mu.Lock()
	h := db.handle
	db.handle = 0
	db.mu.Unlock()
	if h == 0 {
		return nil
	}

	var errPtr *byte
	var errLen uintptr
	rc := db.ffi.close(h, &errPtr, &errLen)
	if rc != rcOK {
		msg := string(takeBuf(db.ffi, errPtr, errLen))
		return fmt.Errorf("rodedb: close: %s", msg)
	}
	return nil
}

// ExecDDL executes a SQL DDL script (CREATE TABLE, ALTER TABLE ADD COLUMN, CREATE INDEX).
func (db *DB) ExecDDL(sql string) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return ErrClosed
	}

	sqlBytes := []byte(sql)
	sqlPtr, sqlLen := bytesPtrLen(sqlBytes)
	var errPtr *byte
	var errLen uintptr
	rc := db.ffi.execDDL(db.handle, sqlPtr, sqlLen, &errPtr, &errLen)
	runtime.KeepAlive(sqlBytes)
	if rc != rcOK {
		msg := string(takeBuf(db.ffi, errPtr, errLen))
		return fmt.Errorf("rodedb: exec_ddl: %s", msg)
	}
	return nil
}

// Query executes a SQL query or DML statement inside an auto-retrying SSI transaction.
func (db *DB) Query(sql string, params ...any) (QueryResult, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return QueryResult{}, ErrClosed
	}

	sqlBytes := []byte(sql)
	var paramsBytes []byte
	if len(params) > 0 {
		var err error
		paramsBytes, err = json.Marshal(params)
		if err != nil {
			return QueryResult{}, fmt.Errorf("rodedb: marshal params: %w", err)
		}
	}

	sqlPtr, sqlLen := bytesPtrLen(sqlBytes)
	paramsPtr, paramsLen := bytesPtrLen(paramsBytes)
	var outPtr *byte
	var outLen uintptr
	rc := db.ffi.query(db.handle, sqlPtr, sqlLen, paramsPtr, paramsLen, &outPtr, &outLen)
	runtime.KeepAlive(sqlBytes)
	runtime.KeepAlive(paramsBytes)

	raw := takeBuf(db.ffi, outPtr, outLen)
	if rc != rcOK {
		return QueryResult{}, rcError(rc, string(raw))
	}

	var res QueryResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return QueryResult{}, fmt.Errorf("rodedb: decode query result: %w", err)
	}
	return res, nil
}

// Exec is an alias for Query for DML statements (INSERT, UPDATE, DELETE).
func (db *DB) Exec(sql string, params ...any) (QueryResult, error) {
	return db.Query(sql, params...)
}

// Checkpoint forces a CoW superblock checkpoint and WAL rotation.
func (db *DB) Checkpoint() (uint64, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return 0, ErrClosed
	}

	var seq uint64
	var errPtr *byte
	var errLen uintptr
	rc := db.ffi.checkpoint(db.handle, &seq, &errPtr, &errLen)
	if rc != rcOK {
		msg := string(takeBuf(db.ffi, errPtr, errLen))
		return 0, fmt.Errorf("rodedb: checkpoint: %s", msg)
	}
	return seq, nil
}

// Stats returns storage engine and SIEVE buffer pool metrics.
func (db *DB) Stats() (Stats, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return Stats{}, ErrClosed
	}

	var outPtr *byte
	var outLen uintptr
	rc := db.ffi.stats(db.handle, &outPtr, &outLen)
	raw := takeBuf(db.ffi, outPtr, outLen)
	if rc != rcOK {
		return Stats{}, fmt.Errorf("rodedb: stats: %s", string(raw))
	}

	var st Stats
	if err := json.Unmarshal(raw, &st); err != nil {
		return Stats{}, fmt.Errorf("rodedb: decode stats: %w", err)
	}
	return st, nil
}

// Tx is an open interactive Serializable Snapshot Isolation (SSI) transaction
// or write-capable CoW shadow overlay.
type Tx struct {
	db     *DB
	txID   uint64
	closed bool
}

// Begin starts an interactive SSI transaction.
func (db *DB) Begin() (*Tx, error) {
	return db.begin(false)
}

// BeginShadow starts an isolated write-capable CoW shadow overlay whose writes
// are visible within the transaction and discarded on Commit or Rollback.
func (db *DB) BeginShadow() (*Tx, error) {
	return db.begin(true)
}

func (db *DB) begin(shadow bool) (*Tx, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return nil, ErrClosed
	}

	var shadowFlag uint32
	if shadow {
		shadowFlag = 1
	}
	var txID uint64
	var errPtr *byte
	var errLen uintptr
	rc := db.ffi.txBegin(db.handle, shadowFlag, &txID, &errPtr, &errLen)
	if rc != rcOK {
		msg := string(takeBuf(db.ffi, errPtr, errLen))
		return nil, fmt.Errorf("rodedb: tx_begin: %s", msg)
	}
	return &Tx{db: db, txID: txID}, nil
}

// Query executes a SQL query or DML statement inside the transaction.
func (tx *Tx) Query(sql string, params ...any) (QueryResult, error) {
	if tx.closed {
		return QueryResult{}, ErrClosed
	}
	tx.db.mu.RLock()
	defer tx.db.mu.RUnlock()
	if tx.db.handle == 0 {
		return QueryResult{}, ErrClosed
	}

	sqlBytes := []byte(sql)
	var paramsBytes []byte
	if len(params) > 0 {
		var err error
		paramsBytes, err = json.Marshal(params)
		if err != nil {
			return QueryResult{}, fmt.Errorf("rodedb: marshal params: %w", err)
		}
	}

	sqlPtr, sqlLen := bytesPtrLen(sqlBytes)
	paramsPtr, paramsLen := bytesPtrLen(paramsBytes)
	var outPtr *byte
	var outLen uintptr
	rc := tx.db.ffi.txQuery(tx.db.handle, tx.txID, sqlPtr, sqlLen, paramsPtr, paramsLen, &outPtr, &outLen)
	runtime.KeepAlive(sqlBytes)
	runtime.KeepAlive(paramsBytes)

	raw := takeBuf(tx.db.ffi, outPtr, outLen)
	if rc != rcOK {
		return QueryResult{}, rcError(rc, string(raw))
	}

	var res QueryResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return QueryResult{}, fmt.Errorf("rodedb: decode tx query result: %w", err)
	}
	return res, nil
}

// Exec is an alias for Query inside a transaction.
func (tx *Tx) Exec(sql string, params ...any) (QueryResult, error) {
	return tx.Query(sql, params...)
}

// Commit validates SSI predicates and commits the transaction.
// Returns ErrConflict (wrapped) if a concurrent commit invalidated the read set.
func (tx *Tx) Commit() (uint64, error) {
	if tx.closed {
		return 0, ErrClosed
	}
	tx.closed = true

	tx.db.mu.RLock()
	defer tx.db.mu.RUnlock()
	if tx.db.handle == 0 {
		return 0, ErrClosed
	}

	var seq uint64
	var errPtr *byte
	var errLen uintptr
	rc := tx.db.ffi.txCommit(tx.db.handle, tx.txID, &seq, &errPtr, &errLen)
	if rc != rcOK {
		msg := string(takeBuf(tx.db.ffi, errPtr, errLen))
		return 0, rcError(rc, msg)
	}
	return seq, nil
}

// Rollback drops an uncommitted transaction. Safe to call after Commit or Rollback.
func (tx *Tx) Rollback() error {
	if tx.closed {
		return nil
	}
	tx.closed = true

	tx.db.mu.RLock()
	defer tx.db.mu.RUnlock()
	if tx.db.handle == 0 {
		return nil
	}
	tx.db.ffi.txRollback(tx.db.handle, tx.txID)
	return nil
}

// Transact runs fn inside an interactive SSI transaction, automatically retrying
// up to 16 times on ErrConflict, committing on nil error, and rolling back on
// error or panic.
func (db *DB) Transact(fn func(tx *Tx) error) (uint64, error) {
	return db.TransactWithRetries(16, fn)
}

// TransactWithRetries is like Transact with a custom retry limit for ErrConflict.
func (db *DB) TransactWithRetries(maxRetries int, fn func(tx *Tx) error) (uint64, error) {
	for attempt := 0; attempt <= maxRetries; attempt++ {
		tx, err := db.Begin()
		if err != nil {
			return 0, err
		}

		panicked := true
		func() {
			defer func() {
				if panicked {
					_ = tx.Rollback()
				}
			}()
			err = fn(tx)
			panicked = false
		}()
		if err != nil {
			_ = tx.Rollback()
			return 0, err
		}

		seq, commitErr := tx.Commit()
		if commitErr == nil {
			return seq, nil
		}
		if errors.Is(commitErr, ErrConflict) && attempt < maxRetries {
			continue
		}
		return 0, commitErr
	}
	return 0, ErrConflict
}

func rcError(rc int32, msg string) error {
	if rc == rcConflict {
		if msg == "" {
			return ErrConflict
		}
		return fmt.Errorf("%w: %s", ErrConflict, msg)
	}
	if rc == rcInvalidArg {
		return fmt.Errorf("rodedb: invalid argument: %s", msg)
	}
	return fmt.Errorf("rodedb: %s", msg)
}
