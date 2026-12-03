# `rodedb` — Relational On-Disk Embedded Database Roadmap

**`rodedb`** (**R**elational **O**n-**D**isk **E**mbedded) is a pure-Rust (`#![forbid(unsafe_code)]`), deterministic-I/O, larger-than-RAM embedded general-purpose database designed both as a standalone library and as the disk-backed companion to `dimedb` inside `bebox`.

---

## Identity & Relationship to `dimedb` and `bebox`

- **`dimedb`** owns **hot, RAM-resident transactional state machines**: strict serialized invariants, pre-declared commands, conservation rules, holds, quotas, and `SystemDb` state at 500k+ tx/s.
- **`rodedb`** owns **larger-than-RAM general-purpose application state**: relational tables + JSONB documents, interactive ACID transactions, composite range queries, joins, aggregations, full-text search (BM25), and vector search—bounded by a configurable RAM budget.
- **Standalone crate boundary:** `rodedb` has **zero dependency on `bebox`**. It exposes pure, narrow interfaces (sans-I/O `Dir`/`Disk`, committed `RowDeltaBatch` + `ReadPredicate`s, static schema/query verification, and a deterministic `prepare`/`apply` state-machine seam) so `bebox` can embed it cleanly while `rodedb` remains independently usable in any Rust application.

---

## Core Architecture: The Four Primitives

Rather than porting decades of legacy RDBMS complexity (mutable heap pages, 2PL lock managers, `VACUUM`, SQL-92 edge cases, bushy cost-based optimizers), `rodedb` builds general-purpose capability out of four cohesive primitives:

### Primitive 1: CoW Paged B+-Trees + Bounded SIEVE Buffer Pool over Sans-I/O `Dir`/`Disk`
- **Sans-I/O storage trait:** All persistence flows through a minimal `Dir`/`Disk` abstraction (`read_at`, `write_at`, `flush`, `rename`, `sync`, `zero_range`, matching `dimedb::disk::{Dir, Disk}`). Production runs on local NVMe (`FileDir`); deterministic simulation (`SimDir`) runs the exact same engine in memory with seeded crash/torn-write fault injection.
- **Fixed-size checksummed pages:** Data and indexes live in fixed 16 KiB Copy-on-Write pages with CRC32C checksums and optional LZ4 block compression.
- **Bounded RAM via SIEVE cache:** Hot internal and leaf pages stay decoded in a lock-free SIEVE buffer pool capped by `memory_limit` (e.g. `512MiB`, `2GiB`); cold pages spill cleanly to disk.
- **Wait-free MVCC with zero `VACUUM`:** Every reader pins an `Arc<StoreSnapshot>` `(root_page_id, commit_seq)` via a single atomic increment—readers never block writers, and writers never block readers. Superseded CoW page IDs enter an epoch-tagged freelist bitmap and are recycled immediately once the oldest active reader snapshot drops.

### Primitive 2: Relational-Document Hybrid Model, Online Schema Epochs & Built-In Search
- **Typed columns + native JSONB:** Tables store typed relational columns (encoded into compact, sort-preserving memcomparable keys for range scans, joins, and `GROUP BY`) alongside native binary JSONB document columns for evolving/nested product fields.
- **Zero-copy online schema epochs:** Every row header carries a `u16` `schema_epoch`. Adding nullable/defaulted columns or JSON paths updates metadata in `O(1)` time with zero table locks and no full-table rewrite; older rows lazily coerce on read and upgrade naturally on CoW rewrite.
- **Transactionally maintained modern indexes inside the same CoW tree family:**
  1. **Composite B+-Tree Indexes:** Multi-column equality, prefix/range predicates, `ORDER BY`, and `UNIQUE` constraints.
  2. **BM25 Full-Text Search Indexes:** Inverted roaring-bitmap / block-max WAND postings pages for native text search without Elasticsearch or Meilisearch.
  3. **Quantized Vector Indexes:** Disk-friendly int8/binary-quantized HNSW or IVF-PQ pages for hybrid RAG and AI/MCP workloads.

### Primitive 3: Logical Row-Delta WAL & Precision Predicate OCC
Borrowing `dimedb`'s core insight—**log committed row mutations, never SQL statements**:
- **Optimistic interactive transactions:** Single queries and multi-statement `tx` closures execute against a pinned `StoreSnapshot(S)`, buffering writes in a local `WriteBatch` and recording a **Predicate Read-Set** consisting of:
  - exact primary keys read (`RowKey`), and
  - index key-range intervals scanned (`IndexRangeDep { table, index, start, end }`).
- **Precision OCC validation at commit:** A fast serial validator checks whether any commit in `(S, head_seq]` wrote a row whose old or new index keys intersect the transaction's `ReadSet` (Serializable Snapshot Isolation). If clean, the engine emits a deterministic **Logical Row-Delta Batch** (`Put`, `Patch`, `Delete`) to the group-committed WAL, updates the CoW trees/indexes, and publishes `S'`. On conflict, in-process closures retry cleanly against `S'`.
- **Three emergent capabilities unlocked by one mechanism:**
  1. **Deterministic Raft Replication:** Followers never re-parse SQL or re-execute joins/FTS queries (and never diverge on `NOW()` / `RANDOM()` / unordered `LIMIT`); they apply committed logical row-delta batches directly to their CoW trees.
  2. **Surgical Range-Exact HTTP Cache Invalidation:** `bebox`'s `ReadSetCache` indexes cached responses by `IndexRangeDep`. A cached `GET /orgs/42/orders?status=open` is invalidated *only* when a committed delta touches `(orders, idx_org_status, [42, "open"])`—never when another org writes to `orders`.
  3. **Write-Capable CoW Shadow Execution:** Staged/shadowed code can run full read-your-own-writes transactions against an isolated in-memory CoW `WriteBatch` overlay and discard it on completion without mutating live state.

### Primitive 4: Strict SQL Subset, Compile-Time Verification & Tier 0 `boxc` Fusion
- **Focused modern SQL dialect:** Support the clean, high-leverage 20% of SQL (`SELECT`, `INNER`/`LEFT JOIN`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`/cursor pagination, CTEs, `INSERT ... ON CONFLICT`, `UPDATE`, `DELETE`, `MATCH` for BM25, `NEAR` for vectors) compiled through a predictable, index-aware rule planner (index lookup/range scan, nested-loop & hash join, streaming/hash aggregation).
- **Static build-time safety gates (`check` & `plan --diff`):** Because schema lives declaratively (`schema.sql` / `bebox.toml`), `rodedb`'s analyzer validates query syntax, column/parameter types, and index coverage *without a live database*:
  - Rejects breaking DDL or type mismatches before deploy.
  - Flags newly introduced unindexed full-table scans in `plan --diff` unless explicitly acknowledged.
- **Tier 0 `boxc` fusion:** Static queries compile at build time into pre-bound physical execution plans and typed Rust row decoders—eliminating runtime SQL parsing and dynamic JSON overhead on hot routes.

---

## Cross-Engine Coordination with `dimedb` (`bebox` Integration)

### Single-Cluster Mode (Shared Raft Log)
When `bebox` runs both `[db]` (`dimedb`) and `[store]` (`rodedb`) in a Raft cluster, both engines share **one `dimedb-consensus` Raft group** rather than running two independent clusters with distributed 2PC:
- `rodedb` exposes a deterministic, sans-I/O `StateMachine` seam (`prepare_commit` on the leader → produces an opaque deterministic `RowDeltaBatch` payload; `apply_committed(seq, payload)` on all nodes).
- `bebox` multiplexes `dimedb` writes and `rodedb` `RowDeltaBatch`es as typed frames inside one Raft log (`RaftPayload::MultiCommit { db_writes, store_batch }`).
- **Result:** One Raft quorum round and one `fsync` commit a `dimedb` invariant check (e.g. debit wallet) and a `rodedb` relational/document write (e.g. insert rich order + update FTS index) **atomically across the entire cluster (`RPO = 0`)**, with unified leader election, `ReadIndex`, and encrypted X25519 + ChaCha20-Poly1305 peer transport.

### Declarative `dimedb` → `rodedb` Projections
For read-heavy history, reporting, and search over hot `dimedb` state without slowing down `dimedb`'s hot path:
- A background in-process projector subscribes to `dimedb`'s durable change feed and applies updates into target `rodedb` tables while atomically persisting a `dimedb_applied_seq: u64` watermark inside the same `rodedb` commit batch.
- Crash recovery resumes seamlessly from `dimedb_applied_seq + 1` with zero dual-write application code.

---

## Phased Build Plan

We build iteratively, testing each phase under deterministic `SimDir` fault injection and microbenchmarks before locking in the next layer.

### Phase 1 — Paged CoW Storage, Buffer Pool & Group-Committed WAL (~5k LoC)
**Goal:** Crash-safe, larger-than-RAM transactional key-value B+-tree engine over sans-I/O `Dir`/`Disk`.
- [x] Define `rodedb` crate layout (`#![forbid(unsafe_code)]`, Rust edition 2024) and sans-I/O `Dir`/`Disk` trait + `FileDir` + deterministic `SimDir` fault-injection harness (torn writes, dropped flushes, power-loss replay).
- [x] Implement 16 KiB CoW page format (header, CRC32C, slotted leaf/internal nodes, overflow chains) and dual-superblock atomic root commit.
- [x] Implement bounded **SIEVE** buffer pool (`memory_limit`) with zero-copy decoded page frames and eviction metrics.
- [x] Implement epoch-tagged CoW page allocator & freelist bitmap (instant space reuse once active `Arc<StoreSnapshot>`s drop).
- [x] Implement group-committed logical `RowDeltaBatch` WAL + crash recovery + periodic CoW superblock checkpointing (bounded WAL replay on reopen).
- [x] **Phase 1 validation & pivot check:** 10,000 deterministic crash-recovery fuzz cycles (0 corruption across 63,917 commits & 2,500 injected I/O faults) + >6× RAM benchmarks (core storage & crash-recovery tests in `tests/storage.rs`).
  - *Pivot finding & fix:* Initial pure CoW hit `89–95×` WAF and `31.5×` SAF due to intra-batch and ephemeral post-checkpoint page churn. Adding intra-batch in-place CoW reuse + immediate ephemeral-page reclamation (`dirty` drop before spill) cut bulk ingest to **`3.03×` WAF / `1.97×` SAF** (30.9k rows/s NVMe), random 512 B updates to **`34.24×` WAF** (near the 16 KiB/512 B theoretical floor; **7,962 tx/s** 8-thread NVMe group commit), and 80/20 reads to **535k reads/s** (0.6 µs p50, 93.5% SIEVE hit rate, 0.14 ms reopen). **Decision:** Keep CoW paged B+-trees (no LSM/delta-leaf pivot needed) and proceed to Phase 2.

### Phase 2 — Schema Epochs, Composite Indexes, JSONB & Predicate OCC (~4k LoC)
**Goal:** Relational + document tables, composite indexes, interactive Serializable OCC transactions, and exact change/predicate feeds.
- [x] Design memcomparable binary key codec (`i64`, `u64`, `f64`, `bool`, `String`, `Bytes`, `Timestamp`, `Null`, composite tuples, `ASC`/`DESC`).
- [x] Implement versioned row codec (`schema_epoch: u16` + typed columns + native binary JSONB) and `O(1)` online additive schema evolution.
- [x] Implement transactional secondary composite B+-tree indexes (`UNIQUE` + non-unique) maintained atomically with primary table mutations (plus atomic live backfill on `create_index`).
- [x] Implement interactive `Tx` API (`get`, `scan_table`, `find_by_index_prefix`, `scan_index_range`, `put`, `patch`, `delete`) with `WriteBatch` read-your-own-writes overlay (also usable as discardable shadow overlay via `begin_shadow`).
- [x] Implement **Predicate Read-Set** tracking (`ReadSet` exact keys + limit-tightened `IndexRangeDep`) and serial OCC conflict validator (SSI) with automatic in-process retry helper (`Store::transact`).
- [x] Expose committed `StoreChangeEvent` stream (`subscribe_changes`) + `ReadSet::intersects_change` ready for `bebox` `ReadSetCache` and `[[stream]]` SSE.
- [x] **Phase 2 validation:** Deterministic concurrency & serializability tests (write-skew, phantom-read, unique-index race, concurrent bank conservation, concurrent DDL invalidation, shadow overlay, crash recovery, and tenant/limit range-invalidation precision suites in `tests/relational_ssi.rs`).

### Phase 3 — Strict SQL Compiler, Query Executor & Static Analyzer (~5k LoC)
**Goal:** Ergonomic SQL interface, predictable index-aware query execution, and build-time query/DDL verification.
- [x] Implement zero-dep recursive-descent SQL lexer & Pratt expression parser (strict subset: DDL `CREATE TABLE`/`ALTER TABLE ADD COLUMN`/`CREATE [UNIQUE] INDEX`, `SELECT`, `INNER`/`LEFT JOIN`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`/`OFFSET`, `DISTINCT`, `WITH` CTEs, `INSERT ... ON CONFLICT DO NOTHING / DO UPDATE`, `UPDATE`, `DELETE`, `RETURNING`, `EXPLAIN`, JSONB `->` / `->>`, `BETWEEN`, `IN`, `LIKE`/`ILIKE`, `CASE`).
- [x] Build offline schema catalog compiler (`catalog_from_sql`) & static query binder/type-checker (`prepare_query` — runs offline without opening a DB file; catches column/table/ambiguity errors with `line:col` diagnostics).
- [x] Build rule-based index-aware planner (`PrimaryPointLookup`, `IndexScan` with `ASC`/`DESC` range-bound direction handling and `ORDER BY` elimination, `FullTableScan`, `HashJoin` + `NestedLoop` joins, `GROUP BY` aggregates, and `IndexRangeDep` emitted directly from chosen index bounds).
- [x] Build schema & query `plan --diff` analyzer (`diff_catalogs` classifying `Additive` / `IndexBuild` / `Breaking` and `PlanWarning::UnindexedFullScan` flagging unindexed table scans).
- [x] Add `Store` prepared plan cache (`prepare_sql`, `query_sql`, `exec_sql`, `exec_ddl`) + `QueryCodegenSpec` metadata hooks for `boxc` Tier 0 static query fusion.
- [x] **Phase 3 validation:** SQL logic, join/CTE/aggregate, JSONB/NULL, offline diff/codegen, plan-regression `EXPLAIN`, surgical SQL `ReadSet` invalidation, and interactive SQL SSI/shadow test suite (`tests/sql.rs`).

### Phase 4 — Single-Cluster Raft, `bebox` Integration, Projections & Native Search (~4k LoC)
**Goal:** Production clustering, atomic `dimedb` + `rodedb` commits in `bebox`, and native BM25 + vector search.
- [x] Expose sans-I/O replication seam (`prepare_replication_frame` / `prepare_ddl_frame` / `apply_replication_frame` / `export_snapshot_bytes` / `install_snapshot_bytes` in `src/repl.rs`) and integrate into `dimedb-consensus` for **Single-Cluster Mode** (`RaftPayload::MultiCommit`).
- [x] Wire `rodedb` into `bebox` (`[store]` in `bebox.toml`, `BoxHost` `store_*` ops across Tier 1A Wasm / Tier 1B QuickJS / Tier 2 Native / Tier 3 Workers via `dispatch_host_op`, surgical `ReadSetCache` `StoreRangeDep` invalidation, `[[stream]]` SSE via `store_table`, write-capable shadow overlays, and `bebox-sim`).
- [x] Implement declarative `[[store.projection]]` (`dimedb` change feed → `rodedb` tables with transactional `dimedb_applied_seq` watermark via `get_watermark` / `set_watermark`).
- [x] Implement CoW-paged **BM25 Full-Text Index** (`CREATE FULLTEXT INDEX`, `MATCH` operator, `BM25(...)` scoring, tokenizer/stemming, postings stored in the same CoW B+-tree with surgical term-range `ReadSet` invalidation).
- [x] Implement CoW-paged **Quantized Vector Index** (`CREATE VECTOR INDEX ... DIMENSIONS N METRIC COSINE|L2|DOT`, Int8 scalar quantization, `NEAR` operator, `DISTANCE(...)` scoring, filtered hybrid search combining B+-tree predicates + vector distance).
- [x] **Phase 4 validation:** Standalone `rodedb` search & replication tests (`tests/search_and_repl.rs`) + 3-node deterministic `SimCluster` & `SimBox` end-to-end tests (`bebox/crates/bebox-sim/tests/rodedb.rs` covering partitions, leader failover, atomic `dimedb`+`rodedb` `MultiCommit` convergence, `[[store.projection]]` watermark catch-up, surgical HTTP cache invalidation, BM25/vector HTTP search, and write-capable shadow overlays).

---

## Explicit Non-Goals (What `rodedb` Refuses to Do)

- **No network protocol or standalone server daemon in core:** Just like `dimedb`, core `rodedb` is an in-process Rust library; HTTP/TLS/MCP/clustering live in `bebox` or optional wrapper crates.
- **No legacy SQL baggage:** No stored procedures (PL/pgSQL), triggers, cursors, views-with-rules, implicit type-coercion quirks, or 10-way dynamic-programming join optimizers.
- **No multi-process direct file sharing:** One owning process (or Raft cluster) owns the directory via exclusive `LOCK`, avoiding OS file-lock complexity and enabling wait-free CoW snapshots.
- **No replacement of `dimedb`:** Sub-microsecond in-memory business invariants and at-most-once state machines stay in `dimedb`.
