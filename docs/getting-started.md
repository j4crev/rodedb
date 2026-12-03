# Getting Started

This guide walks through opening a `rodedb` database, defining schemas, running SQL and transactional Rust API queries, tuning memory/checkpoints, and writing deterministic crash tests with `SimDir`.

## Installation

Add `rodedb` to your `Cargo.toml` (Rust edition 2024, `#![forbid(unsafe_code)]`, only two runtime dependencies: `arc-swap` and `crc32c`):

```toml
[dependencies]
rodedb = { path = "../rodedb" } # or version from crates.io once published
```

---

## Opening a `Store`

Use [`Store::open`](../src/store.rs) for local filesystem persistence (`FileDir`), or [`Store::open_dir`](../src/store.rs) for any custom [`Dir`](../src/disk.rs) implementation (such as the in-memory deterministic [`SimDir`](../src/disk.rs)):

```rust
use rodedb::{EngineOptions, Store};

fn main() -> rodedb::Result<()> {
    let opts = EngineOptions {
        memory_limit_bytes: 128 * 1024 * 1024, // 128 MiB SIEVE page cache
        checkpoint_wal_bytes: 16 * 1024 * 1024, // auto-checkpoint every 16 MiB WAL
        max_dirty_pages: None,                  // defaults to memory_limit / (2 * 16 KiB)
        max_group_commit_batch: 256,            // max concurrent writers per fsync
    };

    let store = Store::open("data/my-app", opts)?;

    // ... use store ...

    // Optional clean shutdown: writes a final CoW checkpoint so the next open is instant.
    // Dropping `store` without calling `close()` is still crash-safe via WAL replay.
    store.close()?;
    Ok(())
}
```

### `EngineOptions` Reference

| Field | Default | Meaning |
|---|---|---|
| `memory_limit_bytes` | `64 MiB` | Hard budget for the SIEVE buffer pool holding decoded 16 KiB pages. Datasets larger than this budget spill transparently to `data.rode`. |
| `checkpoint_wal_bytes` | `16 MiB` | Automatically flushes dirty CoW pages, atomically flips the dual superblock, and rotates the WAL once the active WAL file reaches this size. |
| `max_dirty_pages` | `memory_limit / 32 KiB` | Spills dirty uncommitted-to-superblock pages to `data.rode` before a checkpoint so write bursts never exceed RAM. |
| `max_group_commit_batch` | `256` | Maximum number of concurrent writer commits coalesced into a single WAL `fsync`. |

> **Single-process ownership:** `FileDir::open` acquires an exclusive `LOCK` file in the directory. One owning process (or Raft node) opens a given directory at a time; inside that process, `Store` is `Send + Sync` (wrap in `Arc<Store<_>>` to share across threads).

---

## Defining Schemas

You can define tables and indexes using **SQL DDL** (`Store::exec_ddl`) or the **programmatic Rust builder** (`TableBuilder` / `ColumnDef`). Both persist identically into the transactional catalog.

### Option A: SQL DDL (recommended)

```rust
store.exec_ddl(
    "CREATE TABLE IF NOT EXISTS orders (
        id UINT PRIMARY KEY,
        org_id UINT NOT NULL,
        status TEXT NOT NULL,
        total_cents INT NOT NULL,
        meta JSONB NOT NULL,
        created_at TIMESTAMP NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_orders_org_time
        ON orders (org_id ASC, created_at DESC);",
)?;
```

### Option B: Programmatic Rust API

```rust
use rodedb::{ColumnDef, ColumnType, SortDir, TableBuilder, Value};

store.create_table(
    TableBuilder::new("orders")
        .column(ColumnDef::new("id", ColumnType::UInt))
        .column(ColumnDef::new("org_id", ColumnType::UInt))
        .column(ColumnDef::new("status", ColumnType::Text))
        .column(ColumnDef::new("total_cents", ColumnType::Int))
        .column(ColumnDef::new("meta", ColumnType::Json))
        .column(ColumnDef::new("created_at", ColumnType::Timestamp))
        .primary_key(&[("id", SortDir::Asc)]),
)?;

store.create_index(
    "orders",
    "idx_orders_org_time",
    &[("org_id", SortDir::Asc), ("created_at", SortDir::Desc)],
    false, // unique = false
)?;
```

### Column Types & `Value` Mapping

| SQL Type | `ColumnType` | Rust `Value` variant |
|---|---|---|
| `INT` / `BIGINT` / `INTEGER` | `ColumnType::Int` | `Value::Int(i64)` |
| `UINT` / `UBIGINT` | `ColumnType::UInt` | `Value::UInt(u64)` |
| `FLOAT` / `DOUBLE` / `REAL` | `ColumnType::Float` | `Value::Float(f64)` |
| `BOOL` / `BOOLEAN` | `ColumnType::Bool` | `Value::Bool(bool)` |
| `TEXT` / `VARCHAR` / `STRING` | `ColumnType::Text` | `Value::Text(String)` |
| `BYTES` / `BLOB` | `ColumnType::Bytes` | `Value::Bytes(Vec<u8>)` |
| `TIMESTAMP` | `ColumnType::Timestamp` | `Value::Timestamp(i64)` (epoch ms/µs) |
| `JSONB` / `JSON` | `ColumnType::Json` | `Value::Json(JsonValue)` |
| Nullable values | `nullable: true` | `Value::Null` |

### Online Schema Evolution (Zero Table Rewrite)

Adding a nullable or defaulted column is an `O(1)` metadata update that increments the table's `u16` `schema_epoch`:

```rust
// Via SQL:
store.exec_ddl("ALTER TABLE orders ADD COLUMN priority INT DEFAULT 0")?;

// Or programmatically:
store.add_column(
    "orders",
    ColumnDef::new("priority", ColumnType::Int).with_default(Value::Int(0)),
)?;
```

Existing rows on disk are not rewritten; they lazily coerce to the default value on read and upgrade naturally if later updated.

---

## Querying & Mutating Data

### Single-Statement SQL

`Store::query_sql` and `Store::exec_sql` run a single statement inside an implicit Serializable Snapshot Isolation (SSI) transaction, using positional parameters (`$1`, `$2`, ...) and caching the compiled physical plan automatically:

```rust
use std::collections::BTreeMap;
use rodedb::{JsonValue, Value};

let mut meta = BTreeMap::new();
meta.insert("channel".into(), JsonValue::String("web".into()));

// INSERT with positional parameters
let (ins, commit_seq, _read_set) = store.exec_sql(
    "INSERT INTO orders (id, org_id, status, total_cents, meta, created_at)
     VALUES ($1, $2, $3, $4, $5, $6)
     RETURNING id, status",
    &[
        Value::UInt(1001),
        Value::UInt(42),
        Value::Text("open".into()),
        Value::Int(2499),
        Value::Json(JsonValue::Object(meta)),
        Value::Timestamp(1_700_000_000_000),
    ],
)?;
assert_eq!(ins.rows_affected, 1);

// Indexed SELECT with JSONB extraction
let (res, _seq, read_set) = store.query_sql(
    "SELECT id, total_cents, meta->>'channel' AS channel
     FROM orders
     WHERE org_id = $1
     ORDER BY created_at DESC
     LIMIT 20",
    &[Value::UInt(42)],
)?;
for row in &res.rows {
    println!("order={:?} total={:?} channel={:?}", row[0], row[1], row[2]);
}
```

### Multi-Statement Interactive ACID Transactions (`Store::transact`)

`Store::transact` runs a closure against a pinned MVCC snapshot with read-your-own-writes and **Serializable Snapshot Isolation (SSI)**. If a concurrent commit intersects the transaction's `ReadSet` (write skew or phantom read), `transact` automatically retries the closure against a fresh snapshot (up to 16 times by default; use `transact_with_retries` to customize):

```rust
let ((from_bal, to_bal), seq, _rs) = store.transact(|tx| {
    let from = tx.query_sql("SELECT balance FROM accounts WHERE id = $1", &[Value::UInt(1)])?;
    let cur = match from.rows.first().and_then(|r| r.first()) {
        Some(Value::Int(v)) => *v,
        _ => return Err(rodedb::Error::Schema("account 1 missing".into())),
    };
    if cur < 100 {
        return Err(rodedb::Error::Schema("insufficient funds".into()));
    }

    tx.query_sql(
        "UPDATE accounts SET balance = balance - $1 WHERE id = $2",
        &[Value::Int(100), Value::UInt(1)],
    )?;
    tx.query_sql(
        "UPDATE accounts SET balance = balance + $1 WHERE id = $2",
        &[Value::Int(100), Value::UInt(2)],
    )?;

    let to = tx.query_sql("SELECT balance FROM accounts WHERE id = $1", &[Value::UInt(2)])?;
    let to_cur = match to.rows[0][0] {
        Value::Int(v) => v,
        _ => 0,
    };
    Ok((cur - 100, to_cur))
})?;
```

### Direct Key/Index `Tx` API (Zero SQL Overhead)

When you don't need SQL parsing at all, `Tx` exposes direct primary-key, range, and secondary-index operations with the exact same SSI validation and `ReadSet` tracking:

```rust
use std::ops::Bound;

let (rows, _seq, _rs) = store.transact(|tx| {
    // Point lookup
    let maybe_row = tx.get("orders", &[Value::UInt(1001)])?;

    // Partial update by column name
    tx.patch(
        "orders",
        &[Value::UInt(1001)],
        &[("status", Value::Text("paid".into()))],
    )?;

    // Secondary-index prefix lookup
    let org_orders = tx.find_by_index_prefix(
        "orders",
        "idx_orders_org_time",
        &[Value::UInt(42)],
        Some(50),
    )?;

    // Secondary-index ordered range scan (`Bound<&[Value]>`)
    let start_key = [Value::UInt(42), Value::Timestamp(1_700_000_000_000)];
    let end_key = [Value::UInt(42)];
    let recent = tx.scan_index_range(
        "orders",
        "idx_orders_org_time",
        Bound::Included(&start_key[..]),
        Bound::Included(&end_key[..]),
        Some(20),
    )?;

    // Primary-key range scan
    let _pk_slice = tx.scan_table("orders", Bound::Unbounded, Bound::Unbounded, Some(10))?;

    // Delete by primary key
    let _deleted = tx.delete("orders", &[Value::UInt(9999)])?;

    Ok((maybe_row, org_orders, recent))
})?;
```

For manual transaction control (for example, to inspect `Error::Conflict` yourself or drop to roll back):

```rust
let mut tx = store.begin();
tx.query_sql("UPDATE orders SET status = 'shipped' WHERE id = $1", &[Value::UInt(1001)])?;
let (seq, read_set) = tx.commit()?; // or simply drop `tx` to roll back
```

---

## Runtime Metrics & Manual Checkpoints

```rust
// Force an immediate CoW superblock checkpoint + WAL rotation:
let ckpt_seq = store.checkpoint()?;

// Inspect engine and SIEVE buffer pool statistics:
let stats = store.stats()?;
println!(
    "seq={} entries={} pages={} free={} cache_hits={} cache_misses={} evictions={}",
    stats.committed_seq,
    stats.entry_count,
    stats.next_page_id,
    stats.free_pages,
    stats.cache.hits,
    stats.cache.misses,
    stats.cache.evictions,
);
```

---

## Deterministic Testing with `SimDir`

Every `rodedb` feature runs identically over the seeded in-memory [`SimDir`](../src/disk.rs) backend—zero temp directories, deterministic execution, and built-in power-loss / torn-write simulation:

```rust
use rodedb::{EngineOptions, SimDir, Store, Value};

#[test]
fn survives_simulated_power_loss() {
    let dir = SimDir::new(42);
    let store = Store::open_dir(dir.clone(), EngineOptions::default()).unwrap();
    store
        .exec_ddl("CREATE TABLE kv (k TEXT PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    store
        .exec_sql("INSERT INTO kv (k, v) VALUES ('alpha', 1)", &[])
        .unwrap();

    // Simulate a sudden power loss (drops unflushed writes, optionally injects torn sectors)
    let crashed_dir = dir.crash_snapshot(99, true);

    // Reopen against the crashed disk image — committed WAL records recover cleanly!
    let recovered = Store::open_dir(crashed_dir, EngineOptions::default()).unwrap();
    let (res, _, _) = recovered
        .query_sql("SELECT v FROM kv WHERE k = $1", &[Value::Text("alpha".into())])
        .unwrap();
    assert_eq!(res.rows, vec![vec![Value::Int(1)]]);
}
```

You can also inject write failures after `N` writes with `dir.set_fail_after(Some(n))` and inspect simulated I/O counters with `dir.stats()`.

---

## Next Steps

- [SQL Dialect, Planner & Offline Verification](sql-and-schema.md)
- [Native BM25 Full-Text & Quantized Vector Search](search.md)
- [Architecture, Storage Format & Guarantees](architecture.md)
- [Replication, Change Feeds, Shadow Overlays & `bebox` Integration](replication-and-bebox.md)
