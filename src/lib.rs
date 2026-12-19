//! `rodedb` — Relational On-Disk Embedded database.
//!
//! Pure-Rust (`#![forbid(unsafe_code)]`), deterministic-I/O, larger-than-RAM
//! CoW paged B+-tree engine with SIEVE buffer pool, epoch-tagged page recycling,
//! wait-free MVCC snapshots, and group-committed logical WAL.

#![forbid(unsafe_code)]

pub mod alloc;
pub mod btree;
pub mod cache;
pub mod disk;
pub mod engine;
pub mod error;
pub mod key;
pub mod page;
pub mod predicate;
pub mod repl;
pub mod schema;
pub mod search;
pub mod sql;
pub mod store;
pub mod wal;

pub use btree::BTreeRangeIter;
pub use cache::CacheStats;
pub use disk::{Dir, Disk, FileDir, FileDisk, SimDir, SimDisk, SimIoStats};
pub use engine::{Engine, EngineOptions, EngineStats, StoreSnapshot};
pub use error::{Error, Result};
pub use key::{ColumnType, JsonValue, SortDir, Value};
pub use page::{
    MAX_INLINE_VALUE_SIZE, MAX_KEY_SIZE, MAX_VALUE_SIZE, PAGE_SIZE, PageId, Superblock,
};
pub use predicate::{
    ChangeRecvError, ChangeSubscription, DEFAULT_CHANGE_CHANNEL_CAPACITY, IndexRangeDep, ReadSet,
    RowChange, RowChangeKind, StoreChangeEvent,
};
pub use repl::ReplicationFrame;
pub use schema::{
    Catalog, ColumnDef, IndexCol, IndexDef, IndexKind, Row, TableBuilder, TableSchema, VectorMetric,
};
pub use sql::{
    BoundColumn, DiffSeverity, PlanWarning, PreparedQuery, QueryCodegenSpec, QueryResult, ScanPlan,
    SchemaDiffEntry, catalog_from_sql, diff_catalogs, prepare_query,
};
pub use store::{Branch, BranchSnapshot, Store, Tx, TxCheckpoint};
pub use wal::{RowDelta, WalRecord, WriteBatch};
