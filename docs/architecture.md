# Architecture, Storage Format & Guarantees

`rodedb` is built out of four cohesive primitives—CoW paged B+-trees over a bounded SIEVE pool, relational/JSONB online schema epochs, logical row-delta WAL with precision predicate OCC (SSI), and a strict SQL compiler—entirely in safe Rust (`#![forbid(unsafe_code)]`) with only two runtime dependencies (`arc-swap` and `crc32c`).

---

## Execution & Storage Architecture

```text
  Store::query_sql / transact / begin                 StoreSnapshot (wait-free MVCC)
                  │                                                 │
                  ▼                                                 ▼
  ┌──────────────────────────────────┐               ┌──────────────────────────────┐
  │ Interactive Tx (per-caller)      │               │ ArcSwap<PublishedState>      │
  │  1. pin StoreSnapshot(read_seq)  ├──────────────►│  (root_page, seq, count)     │
  │  2. execute SQL / index scans    │               └──────────────▲───────────────┘
  │  3. buffer writes in overlay     │                              │
  │  4. record exact ReadSet         │                              │ publish new root
  └───────────────┬──────────────────┘                              │
                  │ commit (SSI OCC validation)                     │
                  ▼                                                 │
  ┌──────────────────────────────────┐                              │
  │ Commit Validator (serial)        │                              │
  │  • check (read_seq, head] deltas │                              │
  │    against ReadSet keys & ranges │                              │
  │  • Error::Conflict on intersect  │                              │
  └───────────────┬──────────────────┘                              │
                  │ logical RowDeltaBatch                           │
                  ▼                                                 │
  ┌──────────────────────────────────┐     append + fsync           │
  │ Group-Commit Writer Thread       ├────────────────────► wal-NNNNNN.log
  │  1. merge concurrent commits     │                              │
  │  2. apply deltas to CoW B+-tree  ├──────────────────────────────┘
  │  3. reuse dirty CoW pages in-tx  │
  │  4. spill/checkpoint on budget   ├────────────────────► data.rode (16 KiB CoW pages
  │  5. recycle unpinned freelist    │                                 + dual superblock)
  │  6. broadcast StoreChangeEvent   ├────────────────────► ChangeSubscription (SSE / cache)
  └──────────────────────────────────┘
                  ▲
                  │ bounded by `memory_limit_bytes`
  ┌───────────────┴──────────────────┐
  │ SIEVE Page Buffer Pool           │  (scan-resistant eviction, zero-copy decoded frames)
  └──────────────────────────────────┘
```

---

## On-Disk File Layout

A `rodedb` directory contains:

| File | Purpose |
|---|---|
| `LOCK` | Exclusive advisory lock acquired by `FileDir::open` to prevent multi-process corruption. |
| `data.rode` | Fixed 16 KiB (`PAGE_SIZE = 16,384`) Copy-on-Write page file. Page `0` and page `1` are alternating CRC32C-checksummed **superblocks** (`RODESB01`); pages `>= 2` are `Leaf`, `Internal`, `Freelist`, and `Overflow` pages. |
| `wal-NNNNNN.log` | Sequential group-committed **logical `RowDeltaBatch`** WAL segments (`Put` / `Delete` raw B+-tree deltas, CRC32C-framed). Rotated and pruned automatically after each atomic superblock checkpoint. |

### 16 KiB Page Header

Every page in `data.rode` begins with a self-verifying 32-byte header:
- `[0..4]` magic (`RDPG`)
- `[4..8]` `crc32c` over bytes `[8..16384]`
- `[8]` `PageKind` (`1=Superblock`, `2=Leaf`, `3=Internal`, `4=Freelist`, `5=Overflow`)
- `[9]` reserved flags
- `[10..12]` `item_count` (`u16`)
- `[12..16]` `payload_len` (`u32`)
- `[16..24]` `page_id` (`u64`, verified against expected offset on read)
- `[24..32]` `lsn_seq` (`u64`, commit sequence that allocated this CoW page)

### Dual-Superblock Atomic Checkpoints

1. Dirty CoW pages (and any new freelist pages) are written to unused page slots in `data.rode` and `fsync`'d.
2. The alternating superblock slot (`gen % 2`, either page `0` or page `1`) is written with the new `(root_page_id, checkpoint_seq, checkpoint_gen, freelist_head, entry_count)` and `fsync`'d.
3. Because the previous superblock slot remains intact until step 2 finishes, a power cut at any byte leaves a valid, CRC32C-verified superblock.
4. On reopen, `Engine` loads the highest-generation valid superblock and replays only WAL records with `seq > durable_checkpoint_seq`—stopping cleanly at any torn/partial trailing WAL record.

---

## Bounded RAM (SIEVE), CoW Reuse & Zero `VACUUM`

- **SIEVE buffer pool (`src/cache.rs`):** Hot pages stay decoded in RAM up to `memory_limit_bytes`. Unlike LRU, SIEVE gives newly faulted pages a single visited bit and evicts cold scan pages quickly, keeping hot B+-tree internal nodes and active working sets resident during full table scans.
- **Wait-free MVCC snapshots (`StoreSnapshot`):** Readers pin `(root_page, seq)` via an atomic read of `ArcSwap<PublishedState>` and register `seq` in the epoch tracker. Readers never block writers, and writers never block readers.
- **Epoch-tagged freelist (`src/alloc.rs`):** When a page is superseded by CoW, its `PageId` is retired with the current `seq`. Once the oldest active reader snapshot advances past that `seq` AND the page is no longer referenced by the durable superblock, the allocator recycles it immediately—no background `VACUUM` pause and no unbounded file growth.
- **Intra-batch & ephemeral page reuse:** Pages allocated within the current uncheckpointed batch (and not pinned by any reader) are modified in place or immediately reclaimed before spill, keeping write amplification and space amplification low even under sustained bulk ingest.

---

## Key Encoding & Namespaces

All relational data, secondary indexes, catalog metadata, watermarks, full-text postings, and quantized vectors share one ordered B+-tree keyspace separated by a 1-byte namespace prefix (`src/key.rs`):

- `0x00` — Metadata (`catalog`, `raft_idx`, named watermarks `wm:<name>`)
- `0x01` — Primary table rows (`table_id` + memcomparable primary-key tuple)
- `0x02` — Secondary B+-tree indexes (`table_id` + `index_id` + indexed columns + primary-key tie-breaker)
- `0x03` — BM25 Full-Text index (`meta`, `doclen`, `term -> pk` postings)
- `0x04` — Int8-Quantized Vector index (`table_id` + `index_id` + `pk`)

Every scalar type (`Int`, `UInt`, `Float`, `Bool`, `Text`, `Bytes`, `Timestamp`, `Null`) encodes into a sort-preserving **memcomparable** byte sequence (with bit-inversion for `DESC` columns), so composite index prefix and range scans compare raw byte slices directly.

---

## Serializable Snapshot Isolation (SSI) & Precision OCC

Every `Tx` executes optimistically against its pinned snapshot `read_seq`, buffering mutations in a local overlay and tracking a precise `ReadSet`:
- **Exact point keys** (`RowKey`) for `get`, `PrimaryPointLookup`, and matched search rows.
- **Exact byte-range intervals** (`IndexRangeDep`) for primary/secondary index scans, `FULLTEXT` term prefixes, and `VECTOR` scans—tightened to the last returned key when truncated by `LIMIT`.

At `commit()`:
1. The serial validator checks all committed transactions in `(read_seq, head_seq]` (stored in a bounded commit history ring buffer).
2. If any committed raw key falls inside the transaction's `ReadSet` (or if DDL bumped `catalog_version`, or `read_seq` fell behind the history window), `commit()` returns `Error::Conflict`.
3. Disjoint tenants/ranges never block each other. `Store::transact` automatically retries on `Error::Conflict`.

---

## Validation & Measured Performance

Numbers below are from local NVMe storage benchmarks (>6× RAM working set) and deterministic `SimDir` crash-recovery fuzzing:

| Benchmark / Test | Result |
|---|---|
| **Deterministic crash-recovery fuzzer** (`SimDir`) | **10,000 / 10,000** crash cycles, **63,917** commits, **2,500** injected torn writes & I/O faults, **0 corruption** |
| **>6× RAM bulk ingest** (NVMe, bounded SIEVE cache) | **30.9k rows/s**, **3.03×** write amplification (WAF), **1.97×** space amplification (SAF) |
| **8-thread group-commit random 512 B updates** (NVMe) | **7,962 tx/s**, **34.24×** WAF (near 16 KiB / 512 B page floor) |
| **80/20 hot/cold reads** (>6× RAM dataset) | **535k reads/s**, **0.6 µs** p50 latency, **93.5%** SIEVE hit rate |
| **Reopen after checkpoint** | **0.14 ms** |

Run the deterministic storage, crash-recovery, SSI, SQL, and search test suites with:

```sh
cargo test --release
```

---

## Hard Limits & Low-Level KV Engine

| Constant | Value | Notes |
|---|---|---|
| `PAGE_SIZE` | `16,384` bytes (16 KiB) | Fixed on-disk and cache page size |
| `MAX_KEY_SIZE` | `2,048` bytes (2 KiB) | Ensures internal B+-tree nodes hold ≥ 6 separators |
| `MAX_INLINE_VALUE_SIZE` | `3,072` bytes (3 KiB) | Larger values automatically spill to linked `Overflow` pages |
| `MAX_VALUE_SIZE` | `64 MiB` | Maximum single row/value size |

### Using the Low-Level KV `Engine` Directly

If you only need a crash-safe, larger-than-RAM ordered byte-slice key-value store (without relational schemas or SQL), use [`Engine`](../src/engine.rs) directly:

```rust
use std::ops::Bound;
use rodedb::{Engine, EngineOptions, WriteBatch};

let engine = Engine::open("data/kv", EngineOptions::default())?;
let mut batch = WriteBatch::new();
batch.put(b"user:1".to_vec(), b"alice".to_vec());
batch.put(b"user:2".to_vec(), b"bob".to_vec());
let seq = engine.commit(batch)?;

let snap = engine.snapshot();
assert_eq!(snap.get(b"user:1")?, Some(b"alice".to_vec()));
for item in snap.scan(Bound::Included(b"user:".as_slice()), Bound::Unbounded)? {
    let (k, v) = item?;
    println!("{k:?} => {v:?}");
}
drop(snap);
engine.close()?;
```

---

## Current Limitations

- **Single owning process per directory:** Like SQLite-WAL in exclusive mode or RocksDB, one process owns a `FileDir` at a time (use Raft replication / Single-Cluster Mode for multi-node deployments).
- **Strict SQL subset:** No stored procedures, triggers, views, window functions, or arbitrary subqueries outside CTEs (`WITH ...`).
- **Pre-1.0 on-disk format:** Before `v1.0.0`, page/catalog/WAL wire formats may change between versions.
