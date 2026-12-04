# rodeDB

`rodeDB` (**R**elational **O**n-**D**isk **E**mbedded **D**ata**B**ase) is an embedded SQL, JSON document, and search database written in 100% safe Rust. It runs directly inside your Rust, Node.js/Bun, Python, or Go process (or inside [`bebox`](https://github.com/j4crev/bebox) for clustered multi-language backends) with no separate database server to deploy or manage.

## The basics

- **Handles datasets larger than RAM:** Data lives on disk while frequently accessed pages stay cached in memory within a configurable RAM limit (`memory_limit_bytes`), so your dataset can grow well past available memory.
- **SQL tables and JSON documents together:** Mix typed relational columns with flexible `JSONB` fields in the same table, create secondary indexes, run joins and aggregations, and add new columns online without rewriting existing rows.
- **Built-in full-text and vector search:** Create keyword (`FULLTEXT` / `BM25`) and semantic (`VECTOR` / `NEAR`) search indexes right in SQL alongside your regular columns—no separate search service or vector database required.
- **Non-blocking ACID transactions:** Reads never block writes and writes never block reads. Interactive transactions (`store.transact(...)`) isolate concurrent changes and automatically retry on write conflicts.
- **Easy to test:** Query with parameterized SQL or use direct Rust key/index methods when you want to skip SQL parsing. In tests, swap the disk path for an in-memory `SimDir` to run fast, deterministic tests—including simulated power loss—without touching the filesystem.
- **When to use it:** Best when one owning process (or a small cluster via `bebox`) manages an on-disk dataset needing SQL, JSON documents, or search. For ultra-fast in-memory balances and counters with built-in request-ID deduplication, see [`dimeDB`](https://github.com/j4crev/dimedb) (or pair both in `bebox`).

## Quick start

### 1. Add `rodedb` to `Cargo.toml`

```toml
[dependencies]
rodedb = { path = "../rodedb" } # or version from crates.io once published
```

### 2. Open a store, define tables, and query

```rust
use rodedb::{EngineOptions, JsonValue, Store, Value};

fn main() -> rodedb::Result<()> {
    let store = Store::open("data/demo", EngineOptions::default())?;

    // 1. Create a table with relational columns, JSONB, and search indexes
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

    // 2. Insert or update rows inside an ACID transaction
    store.transact(|tx| {
        tx.query_sql(
            "INSERT INTO docs (id, org_id, title, body, embedding)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (id) DO UPDATE SET body = excluded.body",
            &[
                Value::UInt(1),
                Value::UInt(42),
                Value::Text("Storage".into()),
                Value::Text("Embedded Rust database for datasets larger than memory".into()),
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
                Value::Text("Rust database with keyword and vector search built in".into()),
                vec4([0.7, 0.7, 0.0, 0.0]),
            ],
        )?;
        Ok(())
    })?;

    // 3. Full-text search ranked by BM25 relevance
    let (fts, _, _) = store.query_sql(
        "SELECT id, title, BM25(body, $1) AS score
         FROM docs
         WHERE body MATCH $1
         ORDER BY score DESC
         LIMIT 5",
        &[Value::Text("rust database".into())],
    )?;
    assert_eq!(fts.rows.len(), 2);

    // 4. Filtered vector similarity search
    let (nearest, _, _) = store.query_sql(
        "SELECT id, title, DISTANCE(embedding, $1) AS dist
         FROM docs
         WHERE org_id = $2 AND embedding NEAR $1
         LIMIT 1",
        &[vec4([0.99, 0.05, 0.0, 0.0]), Value::UInt(42)],
    )?;
    assert_eq!(nearest.rows[0][0], Value::UInt(1));

    store.close()?;
    Ok(())
}
```

### Node.js / Bun, Python, and Go

Embed `rodeDB` directly in other languages using prebuilt Linux and macOS binaries (no Rust toolchain required):

- **JavaScript / TypeScript (Node 18+ & Bun):** `npm install @rodedb/rodedb` (or `bun add @rodedb/rodedb`) — [guide](docs/bindings.md#nodejs--bun-rodedbrodedb)
- **Python (3.9+):** `pip install rodedb` (or `uv add rodedb`) — [guide](docs/bindings.md#python-rodedb)
- **Go (`CGO_ENABLED=0`) & C FFI:** `go get github.com/j4crev/rodedb/bindings/go@latest` — [guide](docs/bindings.md#go-cgo_enabled0--shared-c-abi-librodedb)

## CLI

Install the optional `rodedb` CLI (SQL shell, query/script runner, offline `check`/`diff`/`plan`, `stats`, `checkpoint`, and `export`) on Linux or macOS:

```sh
curl -fsSL https://raw.githubusercontent.com/j4crev/rodedb/main/install.sh | sh
```

See the **[CLI Guide](docs/cli.md)** for full command usage and installer verification options.

## Documentation

- **[Getting Started](docs/getting-started.md)** — Opening a `Store`, memory settings, defining schemas, SQL vs. direct Rust API, and testing with `SimDir`.
- **[Language Bindings](docs/bindings.md)** — Using `rodeDB` in Node.js/Bun, Python, Go (`CGO_ENABLED=0`), and C.
- **[CLI Guide](docs/cli.md)** — Installing `rodedb`, running SQL and interactive shells, offline schema `check`/`diff`/`plan`, and exporting data.
- **[SQL & Schema Guide](docs/sql-and-schema.md)** — Supported SQL syntax, `JSONB` operators, indexing, `EXPLAIN`, and offline schema checks.
- **[Full-Text & Vector Search](docs/search.md)** — Creating and querying `BM25` keyword indexes, `NEAR` vector indexes, and hybrid filters.
- **[Change Feeds, Replication & bebox](docs/replication-and-bebox.md)** — Live subscriptions, shadow overlays, replication hooks, and `bebox` integration.
- **[Architecture](docs/architecture.md)** — On-disk storage, page caching, concurrency control, crash recovery, and benchmarks.
- **[Roadmap](roadmap.md)** — Design goals and completed milestones.

## License

Licensed under the [MIT License](LICENSE).
