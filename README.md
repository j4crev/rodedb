# rodeDB

**R**elational **O**n-**D**isk **E**mbedded **D**ata**B**ase for larger-than-RAM transactional, document, and search workloads.

rodeDB lives directly inside your Rust process (or inside [`bebox`](../bebox) across TypeScript, WebAssembly, Native, and Worker handlers) with no separate database server boundary, written in 100% safe Rust (`#![forbid(unsafe_code)]`) with only two runtime dependencies (`arc-swap` and `crc32c`).

Early-stage software; evaluate carefully before trusting it with critical production data. Before v1.0.0, there could be breaking changes at any time.

### Core embedded library

- **CoW paged storage engine (`Engine`):** 16 KiB CRC32C-checksummed Copy-on-Write B+-trees, overflow chains, dual-superblock atomic checkpoints, bounded **SIEVE** buffer pool (`memory_limit_bytes`), epoch-tagged freelist recycling (zero `VACUUM`), wait-free MVCC snapshots, and group-committed logical WAL over a sans-I/O `Dir`/`Disk` trait (`FileDir` + deterministic crash-injecting `SimDir`)
- **Relational + JSONB store (`Store` / `Tx`):** Typed columns with memcomparable keys (`ASC`/`DESC`), native binary JSONB, `O(1)` online additive schema epochs (`ALTER TABLE ADD COLUMN` with zero table rewrite), composite `UNIQUE`/non-unique indexes with live backfill, Serializable Snapshot Isolation (SSI) precision predicate OCC, write-capable shadow overlays, transactional watermarks, and live change feeds
- **Strict SQL compiler & static analyzer (`sql`):** Zero-dependency SQL parser, offline catalog binder (`catalog_from_sql`), index-aware rule planner (`EXPLAIN`, `ORDER BY` elimination, hash/nested-loop joins, CTEs, aggregates, JSONB `->`/`->>`, `ON CONFLICT ... DO UPDATE`, `RETURNING`), schema `plan --diff` (`diff_catalogs`), and prepared plan cache
- **Native built-in search (`search`):** CoW-paged **BM25 full-text indexes** (`MATCH`, `BM25(...)`) and **Int8-quantized vector indexes** (`NEAR`, `DISTANCE(...)`, `COSINE`/`L2`/`DOT`, filtered hybrid search) maintained atomically inside the same B+-tree
- **Sans-I/O replication seam (`repl`):** Deterministic `ReplicationFrame` prepare/apply and CoW snapshot streaming ready for Raft consensus (including Single-Cluster Mode `RaftPayload::MultiCommit` alongside [`dimedb`](../dimedb) inside `bebox`)

## How it works

1. **CoW paged B+-trees + bounded SIEVE cache:** All tables, secondary indexes, full-text postings, and quantized vectors live in fixed 16 KiB Copy-on-Write pages (`data.rode`). Hot pages stay decoded in a scan-resistant SIEVE buffer pool capped by `memory_limit_bytes`; cold pages spill cleanly to disk. Readers pin an `Arc` snapshot wait-free without ever blocking writers.
2. **Relational-document hybrid with online schema epochs:** Each row carries a `u16` `schema_epoch`, typed relational columns encoded into sort-preserving memcomparable keys, and native binary JSONB. Adding nullable or defaulted columns is an `O(1)` metadata update with no table lock or rewrite.
3. **Precision predicate OCC (SSI) + logical row-delta WAL:** Transactions execute optimistically against a pinned snapshot, buffering writes in a local overlay and tracking exact `RowKey` and `IndexRangeDep` read-sets. At commit, a serial validator rejects write skew and phantoms (`Error::Conflict`), writes deterministic logical `RowDelta`s to the group-committed WAL, and broadcasts exact touched keys to subscribers.
4. **Strict SQL with offline static verification:** A predictable rule-based planner picks primary lookups, composite index range scans (with `ORDER BY` elimination), BM25 scans, or vector scans—and validates schemas, query types, breaking diffs, and unindexed full-table scans completely offline without opening a database file.

See [docs/architecture.md](docs/architecture.md) for the execution diagram, on-disk page format, recovery semantics, and hard limits.

## When rodeDB fits, and when it doesn't

Figures are from local NVMe benchmarks with datasets >6× larger than the SIEVE RAM budget, plus 10,000 deterministic `SimDir` crash-recovery cycles.

| Shines when | Don't use it when |
|---|---|
| Datasets are (or will grow) larger than RAM and need a hard `memory_limit_bytes` cap (535k reads/s at 0.6 µs p50 and 93.5% SIEVE hit rate on an 80/20 >6× RAM workload; 30.9k rows/s bulk ingest at 3.03× WAF) | All hot state fits in RAM and you want 300k–600k+ tx/s strictly serialized invariants with built-in `request_id` idempotency—use [`dimedb`](../dimedb) for that (or pair both in `bebox`) |
| You want relational tables, JSONB documents, composite indexes, joins, aggregations, BM25 full-text search, and filtered vector search in one embedded ACID engine | You need a full PostgreSQL-compatible SQL dialect (stored procedures, triggers, views, window functions, or complex cost-based multi-way join optimizers) |
| One owning process controls the directory (or a small Raft cluster replicates `ReplicationFrame`s via the sans-I/O replication seam) | Multiple independent OS processes must read/write the same database files directly, or write throughput must scale horizontally beyond one leader |
| You need Serializable Snapshot Isolation (SSI) with non-blocking MVCC readers, exact range-level cache invalidation (`ReadSet`), write-capable CoW shadow overlays, and zero `VACUUM` pauses | Writes are overwhelmingly unbatched single-thread `fsync`s (8-thread NVMe group commit reaches 7,962 random 512 B tx/s; single-threaded sync commits are bounded by disk `fsync` latency) |
| You want deterministic crash testing (`SimDir` verified across 10,000 torn-write/power-loss cycles with 0 corruption) and instant reopen after checkpoint (0.14 ms) | You need a standalone network server, wire protocol, or built-in TLS/auth in the database crate itself (those live in `bebox` or your own service layer) |

## Quick start

No separate server or CLI installation required.

**1. Add `rodedb` to `Cargo.toml`:**

```toml
[dependencies]
rodedb = { path = "../rodedb" }
```

**2. Open a `Store`, declare tables/indexes, and run ACID SQL + BM25/Vector search:**

```rust
use rodedb::{EngineOptions, JsonValue, Store, Value};

fn main() -> rodedb::Result<()> {
    let store = Store::open("data/demo", EngineOptions::default())?;

    // 1. Declarative SQL DDL (relational + JSONB + composite, BM25, and vector indexes)
    store.exec_ddl(
        "CREATE TABLE IF NOT EXISTS docs (
            id UINT PRIMARY KEY,
            org_id UINT NOT NULL,
            title TEXT NOT NULL,
            body TEXT NOT NULL,
            embedding JSONB NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_docs_org ON docs (org_id ASC);
        CREATE FULLTEXT INDEX IF NOT EXISTS idx_docs_body ON docs (body);
        CREATE VECTOR INDEX IF NOT EXISTS idx_docs_emb
            ON docs (embedding) DIMENSIONS 4 METRIC COSINE;",
    )?;

    let vec4 = |xs: [f64; 4]| {
        Value::Json(JsonValue::Array(xs.into_iter().map(JsonValue::Float).collect()))
    };

    // 2. Interactive Serializable Snapshot Isolation (SSI) transaction with auto-retry
    store.transact(|tx| {
        tx.query_sql(
            "INSERT INTO docs (id, org_id, title, body, embedding)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (id) DO UPDATE SET body = excluded.body",
            &[
                Value::UInt(1),
                Value::UInt(42),
                Value::Text("Storage".into()),
                Value::Text("Rust embedded database with CoW B-tree pages".into()),
                vec4([1.0, 0.0, 0.0, 0.0]),
            ],
        )?;
        tx.query_sql(
            "INSERT INTO docs (id, org_id, title, body, embedding)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (id) DO UPDATE SET body = excluded.body",
            &[
                Value::UInt(2),
                Value::UInt(42),
                Value::Text("Search".into()),
                Value::Text("Rust database engine with BM25 and quantized vector search".into()),
                vec4([0.7, 0.7, 0.0, 0.0]),
            ],
        )?;
        Ok(())
    })?;

    // 3. Native BM25 Full-Text search (ranked descending)
    let (fts, _seq, _read_set) = store.query_sql(
        "SELECT id, title, BM25(body, $1) AS score
         FROM docs
         WHERE body MATCH $1
         ORDER BY score DESC
         LIMIT 5",
        &[Value::Text("rust database".into())],
    )?;
    assert_eq!(fts.rows.len(), 2);

    // 4. Filtered hybrid Int8-quantized Vector search (B+-tree org_id filter + NEAR)
    let (nearest, _, _) = store.query_sql(
        "SELECT id, title, DISTANCE(embedding, $1) AS dist
         FROM docs
         WHERE org_id = $2 AND embedding NEAR $1
         LIMIT 1",
        &[vec4([0.99, 0.05, 0.0, 0.0]), Value::UInt(42)],
    )?;
    assert_eq!(nearest.rows[0][0], Value::UInt(1));

    // Clean shutdown writes a final CoW checkpoint for instant reopen (dropping is also crash-safe)
    store.close()?;
    Ok(())
}
```

- **Zero-SQL direct Rust API:** Use `tx.get`, `tx.put`, `tx.patch`, `tx.delete`, `tx.scan_table`, `tx.find_by_index_prefix`, and `tx.scan_index_range` when you want to skip SQL parsing altogether ([docs/getting-started.md](docs/getting-started.md#direct-keyindex-tx-api-zero-sql-overhead)).
- **Offline CI verification:** Validate schemas, check breaking DDL diffs, and catch unindexed full-table scans without opening a DB via `catalog_from_sql`, `diff_catalogs`, and `prepare_query` ([docs/sql-and-schema.md](docs/sql-and-schema.md#offline-static-verification-plan---diff--codegen-metadata)).
- **Deterministic simulation:** Swap `Store::open(...)` for `Store::open_dir(SimDir::new(seed), opts)` to run zero-disk tests with torn-write and power-loss fault injection ([docs/getting-started.md](docs/getting-started.md#deterministic-testing-with-simdir)).

## Documentation

| Topic | Guide |
|---|---|
| Opening a `Store`, `EngineOptions`, schemas, SQL & direct `Tx` API, `SimDir` testing | [docs/getting-started.md](docs/getting-started.md) |
| SQL dialect, JSONB operators, `EXPLAIN`, index planner, offline `plan --diff` & codegen | [docs/sql-and-schema.md](docs/sql-and-schema.md) |
| Native CoW-paged BM25 full-text (`MATCH`) & Int8-quantized vector (`NEAR`) hybrid search | [docs/search.md](docs/search.md) |
| Storage format, 16 KiB CoW pages, SIEVE pool, SSI OCC, crash guarantees & benchmarks | [docs/architecture.md](docs/architecture.md) |
| Live change feeds, shadow overlays, watermarks, Raft replication seam & `bebox` integration | [docs/replication-and-bebox.md](docs/replication-and-bebox.md) |
| Design principles & completed Phases 1–4 roadmap | [roadmap.md](roadmap.md) |

## License

[MIT](LICENSE)
