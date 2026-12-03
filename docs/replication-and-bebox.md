# Replication, Change Feeds, Shadow Overlays & `bebox` Integration

`rodedb` has **zero dependency on `bebox` or `dimedb`**, yet its logical row-delta WAL and precision `ReadSet`s unlock four higher-level capabilities directly out of the box:

1. **Live change feeds & surgical cache invalidation**
2. **Write-capable CoW shadow overlays**
3. **Transactional named watermarks (crash-safe projections/ETL)**
4. **Sans-I/O Raft replication frames & CoW snapshot streaming** (including Single-Cluster Mode with `dimedb-consensus` inside `bebox`)

---

## 1. Live Change Feeds & Surgical Cache Invalidation

Subscribe to every committed transaction with `Store::subscribe_changes()`. Each `StoreChangeEvent` carries the logical row changes (`RowChangeKind::Put` / `Delete`) AND the exact raw B+-tree keys touched (`touched_raw_keys`) across primary tables, secondary indexes, FTS postings, and vector entries.

Pair that with `ReadSet::intersects_change(&event)` to build **range-exact HTTP or application cache invalidation**:

```rust
use std::collections::BTreeMap;
use rodedb::{JsonValue, Value};

let sub = store.subscribe_changes();
let empty_json = Value::Json(JsonValue::Object(BTreeMap::new()));

// Run a cached query for tenant 42 and keep its `ReadSet`:
let (_res, _seq, rs_org42) = store.query_sql(
    "SELECT id, total_cents FROM orders WHERE org_id = $1 ORDER BY created_at DESC LIMIT 10",
    &[Value::UInt(42)],
)?;

// Mutation for tenant 99 -> does NOT intersect tenant 42's IndexRangeDep!
store.exec_sql(
    "INSERT INTO orders (id, org_id, status, total_cents, meta, created_at)
     VALUES (2001, 99, 'open', 500, $1, 1700000001000)",
    &[empty_json.clone()],
)?;
let ev_other = sub.recv().unwrap();
assert!(!rs_org42.intersects_change(&ev_other)); // keep org 42 cached!

// Mutation for tenant 42 -> DOES intersect!
store.exec_sql(
    "INSERT INTO orders (id, org_id, status, total_cents, meta, created_at)
     VALUES (2002, 42, 'open', 900, $1, 1700000002000)",
    &[empty_json],
)?;
let ev_same = sub.recv().unwrap();
assert!(rs_org42.intersects_change(&ev_same)); // invalidate org 42 immediately!
```

`ChangeSubscription` supports both blocking `sub.recv()` and non-blocking `sub.try_recv()`.

---

## 2. Write-Capable CoW Shadow Overlays

`Store::begin_shadow()` opens a full read-your-own-writes transaction backed by an isolated in-memory overlay over a live MVCC snapshot. You can run arbitrary `INSERT`, `UPDATE`, `DELETE`, `SELECT`, BM25, and vector queries—testing a new code version against live production state—and discard the overlay cleanly via `finish_shadow()` without ever mutating the live database:

```rust
let mut shadow = store.begin_shadow();
shadow.query_sql("INSERT INTO orders (id, org_id, total_cents) VALUES (9999, 42, 1234)", &[])?;

// Shadow sees its own write immediately:
let seen = shadow.query_sql("SELECT total_cents FROM orders WHERE id = 9999", &[])?;
assert_eq!(seen.rows.len(), 1);

// Discard overlay (returns the accumulated ReadSet; live store is 100% untouched):
let _shadow_rs = shadow.finish_shadow();
```

---

## 3. Transactional Named Watermarks

When projecting an external event stream (such as `dimedb`'s change feed or a Kafka/webhook cursor) into `rodedb`, store your progress watermark **inside the same ACID transaction** as the projected rows:

```rust
let last_seq = store.get_watermark("upstream_seq")?;

store.transact(|tx| {
    if tx.get_watermark("upstream_seq")? >= event_seq {
        return Ok(()); // already applied (idempotent on crash replay)
    }
    tx.query_sql(
        "INSERT INTO accounts_proj (id, data) VALUES ($1, $2)
         ON CONFLICT (id) DO UPDATE SET data = excluded.data",
        &[key_val.clone(), row_json.clone()],
    )?;
    tx.set_watermark("upstream_seq", event_seq);
    Ok(())
})?;
```

If the process crashes at any point, either both the projected row and watermark commit together, or neither does—resuming cleanly from `get_watermark(...) + 1` on restart.

---

## 4. Sans-I/O Replication Seam (Raft / Log Shipping)

`rodedb` never embeds networking or Raft directly. Instead, it exposes a deterministic **prepare → replicate → apply** state-machine seam (`src/repl.rs`):

- **Leader prepares a deterministic `ReplicationFrame` (`RODERP01`):**
  - DML/multi-statement tx: `let (frame_bytes, read_set) = tx.prepare_replication_frame()?;`
  - DDL script: `let frame_bytes = store.prepare_ddl_frame("CREATE INDEX ...")?;`
  - Neither call commits locally yet—it emits the exact raw `RowDelta`s (+ updated catalog if DDL), so followers never re-parse SQL or diverge on non-deterministic expressions.
- **All nodes (leader + followers) apply on Raft commit:**
  - `store.apply_replication_frame(raft_index, &frame_bytes)?;`
  - Strictly idempotent: `raft_index <= store.last_applied_raft_index()?` is a safe no-op.
- **Snapshot catch-up (`InstallSnapshot`):**
  - Leader exports: `let snap_bytes = leader.export_snapshot_bytes()?;`
  - Lagging follower installs: `let applied_raft_idx = follower.install_snapshot_bytes(&snap_bytes)?;`

```rust
// Leader: prepare frame (does not commit locally yet)
let mut tx = leader.begin();
tx.query_sql("INSERT INTO items (id, name) VALUES ($1, $2)", &[Value::UInt(1), Value::Text("bolt".into())])?;
let (frame_bytes, _rs) = tx.prepare_replication_frame()?;

// Consensus layer replicates `frame_bytes` at `raft_index = 42`...

// Every replica (leader + followers) applies identically:
leader.apply_replication_frame(42, &frame_bytes)?;
follower.apply_replication_frame(42, &frame_bytes)?;
assert_eq!(follower.last_applied_raft_index()?, 42);
```

---

## 5. Using `rodedb` Inside `bebox`

In `bebox`, `rodedb` powers the declarative `[store]` section alongside `[db]` (`dimedb`):

```toml
[app]
name = "shop"
version = 1

[db]
dir = "data/ledger"
preset = "ledger"

[store]
dir = "data/store"
memory_limit_mb = 128
schema = "schema.sql" # or inline `schema_sql = """..."""`

# Declarative live projection from dimedb -> rodedb (with atomic `dimedb_applied_seq` watermark)
[[store.projection]]
from_db_table = "accounts"
into_table = "accounts_proj"
key_column = "id"
row_column = "data"

# Reactive Server-Sent Events (SSE) backed by rodedb's live change feed
[[stream]]
path = "/events/orders"
store_table = "orders"
```

### Calling `ctx.store` From Handlers (TypeScript / Wasm / Native / Workers)

All execution tiers expose `ctx.store.query`, `ctx.store.exec`, and interactive `ctx.store.tx`:

```ts
export function listOrgOrders(req: HandlerRequest, ctx: BeboxContext) {
  // Automatically tracks `StoreRangeDep` into bebox's `ReadSetCache`!
  const res = ctx.store.query(
    "SELECT id, total_cents FROM orders WHERE org_id = $1 ORDER BY created_at DESC LIMIT 20",
    [Number(req.params.org)],
  );
  return { status: 200, json: { rows: res.rows } };
}

export function createOrder(req: HandlerRequest, ctx: BeboxContext) {
  const out = ctx.store.tx((tx) => {
    tx.query(
      "INSERT INTO orders (id, org_id, total_cents) VALUES ($1, $2, $3)",
      [req.body.id, req.body.org_id, req.body.total_cents],
    );
    return { created: req.body.id };
  });
  return { status: 201, json: out };
}
```

### Single-Cluster Mode (`RaftPayload::MultiCommit`)

When `bebox` runs both `[db]` (`dimedb`) and `[store]` (`rodedb`) in a Raft cluster, both engines share **one `dimedb-consensus` Raft log** via `RaftPayload::MultiCommit { batch, app_blob }`. A `dimedb` invariant check (e.g. debiting a wallet) and a `rodedb` relational/search write (e.g. inserting an order and updating its BM25 index) commit in **one Raft quorum round and one `fsync`** with zero 2PC coordinator.
