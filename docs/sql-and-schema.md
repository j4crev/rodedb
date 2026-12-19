# SQL Dialect, Planner & Offline Verification

`rodedb` includes a zero-dependency recursive-descent SQL parser, an offline schema/query binder, a predictable rule-based index-aware planner, and an SSI physical executor.

Instead of implementing legacy SQL-92 quirks and opaque cost-based optimizers, `rodedb` targets the clean, high-leverage SQL subset that modern applications actually use—and makes execution plans inspectable and verifiable at compile/CI time without opening a live database.

---

## Supported DDL

### `CREATE TABLE`

```sql
CREATE TABLE IF NOT EXISTS users (
    id UINT PRIMARY KEY,
    org_id UINT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL DEFAULT 'member',
    profile JSONB,
    created_at TIMESTAMP NOT NULL
);
```

Composite primary keys with explicit sort directions:

```sql
CREATE TABLE events (
    tenant_id UINT NOT NULL,
    ts TIMESTAMP NOT NULL,
    seq UINT NOT NULL,
    payload JSONB NOT NULL,
    PRIMARY KEY (tenant_id ASC, ts DESC, seq ASC)
);
```

### `ALTER TABLE ... ADD COLUMN`

Online `O(1)` metadata-only evolution (bumps `schema_epoch`, zero table rewrite):

```sql
ALTER TABLE users ADD COLUMN plan TEXT DEFAULT 'free';
ALTER TABLE users ADD COLUMN deleted_at TIMESTAMP; -- nullable by default
```

### `CREATE INDEX`

```sql
-- Composite B+-tree index with per-column ASC / DESC direction
CREATE INDEX IF NOT EXISTS idx_events_tenant_ts
    ON events (tenant_id ASC, ts DESC);

-- Unique secondary index (enforced atomically under SSI)
CREATE UNIQUE INDEX idx_users_org_email
    ON users (org_id ASC, email ASC);

-- CoW-paged BM25 Full-Text index
CREATE FULLTEXT INDEX idx_articles_body ON articles (body);

-- CoW-paged Int8-quantized Vector index (COSINE | L2 | DOT)
CREATE VECTOR INDEX idx_chunks_emb
    ON chunks (embedding) DIMENSIONS 384 METRIC COSINE;
```

---

## Supported DML & Queries

### `SELECT`

- Projections with aliases (`AS`), arithmetic (`+`, `-`, `*`, `/`, `%`), string/JSONB operators, `CASE WHEN ... THEN ... ELSE ... END`, and `DISTINCT`
- `WITH cte AS (SELECT ...) SELECT ...` (Common Table Expressions)
- `INNER JOIN` and `LEFT [OUTER] JOIN` (indexed right tables compile to `IndexNestedLoop` for surgical lookups and SSI/`ReadSet` invalidation; CTEs and unindexed equi-joins compile to `HashJoin`, general predicates to `NestedLoop`)
- `WHERE` predicates: `=`, `!=` / `<>`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `NOT`, `IS NULL`, `IS NOT NULL`, `BETWEEN ... AND ...`, `IN (...)`, `LIKE`, `ILIKE`, `MATCH` (BM25), `NEAR` (vector)
- `GROUP BY`, `HAVING`, and aggregates: `COUNT(*)`, `COUNT(expr)`, `SUM(expr)`, `MIN(expr)`, `MAX(expr)`, `AVG(expr)`
- `ORDER BY expr [ASC | DESC], ...` (eliminated automatically when satisfied by the chosen index)
- `LIMIT n [OFFSET m]`
- Positional bind parameters: `$1`, `$2`, ...

### JSONB Operators

JSONB columns support nested field and array-element traversal directly in `SELECT`, `WHERE`, `GROUP BY`, and `ORDER BY`:

- `col -> 'key'` or `col -> 0` — returns a `Value::Json(...)` value
- `col ->> 'key'` — extracts the field as `Value::Text(...)` (or `Value::Null` if absent)
- Chaining works naturally: `profile->'billing'->>'tier' = 'pro'`

```sql
SELECT id, profile->'billing'->>'tier' AS tier
FROM users
WHERE profile->>'country' = $1
ORDER BY id ASC
LIMIT 25;
```

### `INSERT` & Upserts (`ON CONFLICT`)

```sql
-- Multi-row insert with RETURNING
INSERT INTO users (id, org_id, email, created_at)
VALUES ($1, $2, $3, $4), ($5, $6, $7, $8)
RETURNING id, email;

-- Upsert: ignore conflict
INSERT INTO users (id, org_id, email, created_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (id) DO NOTHING;

-- Upsert: update using `excluded.<col>`
INSERT INTO users (id, org_id, email, role, created_at)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (id) DO UPDATE SET
    email = excluded.email,
    role = excluded.role
RETURNING id, role;
```

### `UPDATE` & `DELETE`

```sql
UPDATE orders
SET status = 'paid'
WHERE org_id = $1 AND status = 'open'
RETURNING id, total_cents;

DELETE FROM orders
WHERE id = $1
RETURNING id;
```

---

## Index-Aware Rule Planner & `EXPLAIN`

`rodedb` uses a deterministic rule-based planner so query plans do not flap unpredictably as table statistics drift. Prefix any query with `EXPLAIN` to inspect the exact chosen access path:

```rust
let (exp, _, _) = store.query_sql(
    "EXPLAIN SELECT id, total_cents FROM orders
     WHERE org_id = $1 AND created_at >= $2
     ORDER BY created_at DESC LIMIT 10",
    &[],
)?;
println!("{}", exp.rows[0][0]);
// e.g. "Scan: IndexScan(orders.idx_orders_org_time, eq=1, range=true, order_eliminated=true) -> Limit"
```

### Physical `ScanPlan` Access Paths

| Plan | Triggered when | `ReadSet` recorded |
|---|---|---|
| `PrimaryPointLookup` | Equality on all primary key columns | Exact primary key (`RowKey`) |
| `IndexScan` | Leading equality prefix + optional range bound on `"PRIMARY"` or any composite secondary index (supports both `ASC` and `DESC` bounds and `ORDER BY` elimination) | Exact `IndexRangeDep` (tightened to the last returned key when truncated by `LIMIT`) |
| `FullTextSearch` | `col MATCH expr` on a `FULLTEXT`-indexed column | Term posting key ranges + matched primary keys |
| `VectorSearch` | `col NEAR expr` on a `VECTOR`-indexed column (or combined with a B+-tree filter for hybrid search) | Vector index range + matched primary keys |
| `FullTableScan` | No matching index predicate | Full table key range + emits `PlanWarning::UnindexedFullScan` |

---

## Prepared Plan Cache

`Store::query_sql` automatically caches compiled `PreparedQuery` plans keyed by `(catalog_version, sql)`. Any DDL operation increments `catalog_version`, invalidating stale plans immediately.

You can also pre-compile a query explicitly and execute it repeatedly across transactions:

```rust
let prepared = store.prepare_sql(
    "SELECT id, total_cents FROM orders WHERE org_id = $1 ORDER BY created_at DESC LIMIT $2",
)?;

store.transact(|tx| {
    let res = tx.query_prepared(&prepared, &[Value::UInt(42), Value::Int(10)])?;
    Ok(res.rows.len())
})?;
```

---

## Offline Static Verification, `plan --diff` & Codegen Metadata

All schema binding, query validation, plan-warning detection, and schema diffing work **completely offline** without opening a database file—ideal for build scripts, CI gates, and `bebox check` / `plan --diff`:

```rust
use rodedb::{
    DiffSeverity, PlanWarning, catalog_from_sql, diff_catalogs, prepare_query,
};

// 1. Compile schema scripts offline into `Catalog`s
let old_cat = catalog_from_sql(
    "CREATE TABLE orders (id UINT PRIMARY KEY, org_id UINT NOT NULL, total INT NOT NULL);
     CREATE INDEX idx_org ON orders (org_id ASC);",
)?;
let new_cat = catalog_from_sql(
    "CREATE TABLE orders (
        id UINT PRIMARY KEY,
        org_id UINT NOT NULL,
        total INT NOT NULL,
        note TEXT DEFAULT ''
     );
     CREATE INDEX idx_org ON orders (org_id ASC);
     CREATE INDEX idx_total ON orders (total DESC);",
)?;

// 2. Classify schema changes (`Additive`, `IndexBuild`, `Breaking`)
let diffs = diff_catalogs(&old_cat, &new_cat);
for entry in &diffs {
    // `note` -> DiffSeverity::Additive (online schema_epoch)
    // `idx_total` -> DiffSeverity::IndexBuild
    // Dropped table/column or type change -> DiffSeverity::Breaking
    println!("{:?} on {}: {}", entry.severity, entry.table, entry.description);
}

// 3. Statically validate SQL queries & catch unindexed full-table scans before deploy!
let q = prepare_query(&old_cat, "SELECT id FROM orders WHERE total > $1")?;
assert!(q.warnings.iter().any(|w| matches!(
    w,
    PlanWarning::UnindexedFullScan { table, .. } if table == "orders"
)));

// 4. Export static column/parameter types for codegen (`boxc` Tier 0 fusion, SDKs)
let spec = q.codegen_spec();
println!("outputs={:?} params={:?}", spec.output_columns, spec.param_types);
```
