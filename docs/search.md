# Native Full-Text (BM25) & Vector Search

`rodedb` maintains both **BM25 Full-Text Search** and **Int8-Quantized Vector Search** indexes inside the **same Copy-on-Write B+-tree** as your relational tables.

Because search indexes live in the same transactional page tree:
- **Zero sync lag:** Inserts, updates, and deletes update postings and quantized vectors atomically inside the same ACID transaction.
- **Zero sidecar services:** No Elasticsearch, Meilisearch, Qdrant, or Pinecone cluster to deploy or keep in sync.
- **Exact crash recovery & Raft replication:** Search index mutations travel in the exact same logical WAL and `ReplicationFrame`s as table rows.
- **Bounded RAM:** Search postings and quantized vectors spill transparently through the same SIEVE page cache.

---

## BM25 Full-Text Search

### 1. Declare a `FULLTEXT` Index

```sql
CREATE TABLE articles (
    id UINT PRIMARY KEY,
    title TEXT NOT NULL,
    body TEXT NOT NULL
);

CREATE FULLTEXT INDEX idx_articles_body ON articles (body);
```

> Adding a `FULLTEXT` index to an existing table atomically backfills all existing rows.

### 2. Query with `MATCH` and `BM25(...)`

- `body MATCH $1` filters to documents containing matching terms and drives the planner to select `ScanPlan::FullTextSearch`, returning rows pre-ranked by BM25 relevance descending.
- `BM25(body, $1)` evaluates the BM25 score (`k1 = 1.2`, `b = 0.75`) as a `Value::Float` column so you can project it or combine it with custom `ORDER BY` expressions.

```rust
use rodedb::Value;

let (res, _seq, read_set) = store.query_sql(
    "SELECT id, title, BM25(body, $1) AS score
     FROM articles
     WHERE body MATCH $1
     ORDER BY score DESC
     LIMIT 10",
    &[Value::Text("rust embedded database".into())],
)?;
```

### Tokenization & Maintenance

- Text is lowercased, split on non-alphanumeric boundaries, stopword-filtered, and lightly stemmed so common inflections match cleanly.
- Updating or deleting a row removes its previous term postings and document-length entry and adjusts corpus statistics (`doc_count`, `total_tokens`) transactionally.

### Surgical `ReadSet` Invalidation for Search

`MATCH` queries record only the **queried term-prefix posting ranges** and matched primary keys in `ReadSet` (not global corpus metadata). That means inserting an unrelated document (e.g., an article about `"sourdough pasta"`) does **not** invalidate a cached search for `"rust database"`, while inserting, editing, or deleting any document containing `"rust"` or `"database"` invalidates it immediately.

---

## Int8-Quantized Vector Search

### 1. Declare a `VECTOR` Index

Vectors are stored in a `JSONB` column (as a JSON array of numbers) and indexed with a fixed dimension count and distance metric (`COSINE`, `L2`, or `DOT`):

```sql
CREATE TABLE chunks (
    id UINT PRIMARY KEY,
    org_id UINT NOT NULL,
    body TEXT NOT NULL,
    embedding JSONB NOT NULL
);

CREATE INDEX idx_chunks_org ON chunks (org_id ASC);
CREATE VECTOR INDEX idx_chunks_emb
    ON chunks (embedding) DIMENSIONS 4 METRIC COSINE;
```

Each vector is scalar-quantized to compact signed `i8` components (`min`/`scale` metadata + `dim` bytes), reducing on-disk and cache footprint by ~4× vs. raw `f32` while preserving top-k nearest-neighbor ordering.

### 2. Pure Nearest-Neighbor Search (`NEAR` & `DISTANCE`)

```rust
use rodedb::{JsonValue, Value};

fn vec_val(xs: &[f64]) -> Value {
    Value::Json(JsonValue::Array(
        xs.iter().copied().map(JsonValue::Float).collect(),
    ))
}

let query_vec = vec_val(&[0.99, 0.05, 0.0, 0.0]);
let (top5, _, _) = store.query_sql(
    "SELECT id, body, DISTANCE(embedding, $1) AS dist
     FROM chunks
     WHERE embedding NEAR $1
     LIMIT 5",
    &[query_vec],
)?;
```

- `embedding NEAR $1` selects `ScanPlan::VectorSearch`, returning rows ordered by ascending distance (`Cosine` distance `1 - cos_sim`, squared `L2` distance, or negative `Dot` product so smaller is always closer).
- `DISTANCE(embedding, $1)` returns the exact `f64` distance in the projection list.

### 3. Filtered Hybrid Search (B+-Tree Predicate + Vector Ranking)

Combine any relational or secondary-index predicate (such as multi-tenant `org_id = $2` or status/time filters) with `NEAR` in one SQL query:

```rust
let (hybrid, _, _) = store.query_sql(
    "SELECT id, body, DISTANCE(embedding, $1) AS dist
     FROM chunks
     WHERE org_id = $2 AND embedding NEAR $1
     LIMIT 5",
    &[vec_val(&[0.99, 0.05, 0.0, 0.0]), Value::UInt(42)],
)?;
```

Because `org_id` and `embedding` live in the same MVCC snapshot, filtered hybrid queries never suffer from "post-filter starvation" or stale tenant leaks across separate databases.

---

## Programmatic Search API (`Tx`)

If you prefer Rust calls over SQL, `Tx` exposes both search primitives directly:

```rust
let (hits, _seq, _rs) = store.transact(|tx| {
    // Returns Vec<(Row, f64 /* bm25 score */)> sorted by score descending
    let fts_hits = tx.search_fulltext("articles", "idx_articles_body", "rust cow", Some(10))?;

    // Returns Vec<(Row, f64 /* distance */)> sorted by distance ascending
    let vec_hits = tx.search_vector("chunks", "idx_chunks_emb", &[0.99, 0.05, 0.0, 0.0], Some(5))?;

    Ok((fts_hits, vec_hits))
})?;
```
