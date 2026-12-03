//! Precision predicate read-sets (`IndexRangeDep`), committed change events,
//! and in-process change-feed subscriptions.
//!
//! Used both internally by `rodedb`'s Serializable Snapshot Isolation (SSI) OCC
//! validator and externally by `bebox`'s `ReadSetCache` and `[[stream]]` SSE.

use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};

use crate::schema::Row;

/// An exact key-range dependency recorded when a query or transaction scans
/// `"PRIMARY"` or a named secondary index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexRangeDep {
    pub table: String,
    pub table_id: u32,
    /// `"PRIMARY"` for primary-key scans, or the secondary index name.
    pub index: String,
    /// Lower bound in raw memcomparable B+-tree key space.
    pub start: Bound<Vec<u8>>,
    /// Upper bound in raw memcomparable B+-tree key space.
    pub end: Bound<Vec<u8>>,
}

impl IndexRangeDep {
    /// Returns `true` if raw B+-tree key `raw_key` falls inside `[start, end]`.
    #[inline]
    pub fn contains(&self, raw_key: &[u8]) -> bool {
        let ge_start = match &self.start {
            Bound::Unbounded => true,
            Bound::Included(s) => raw_key >= s.as_slice(),
            Bound::Excluded(s) => raw_key > s.as_slice(),
        };
        if !ge_start {
            return false;
        }
        match &self.end {
            Bound::Unbounded => true,
            Bound::Included(e) => raw_key <= e.as_slice(),
            Bound::Excluded(e) => raw_key < e.as_slice(),
        }
    }
}

/// Complete predicate read-set captured during a `Tx` or read-only query.
///
/// Tracks both exact point keys (primary keys and unique-index lookups) and
/// index key-range intervals so OCC conflict detection and HTTP cache
/// invalidation stay surgical down to individual tenant/index slices.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadSet {
    /// Exact raw B+-tree keys read (including keys that returned `None`).
    pub keys: BTreeSet<Vec<u8>>,
    /// Exact index/primary key ranges scanned.
    pub ranges: Vec<IndexRangeDep>,
}

impl ReadSet {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_key(&mut self, raw_key: Vec<u8>) {
        self.keys.insert(raw_key);
    }

    pub fn record_range(&mut self, dep: IndexRangeDep) {
        self.ranges.push(dep);
    }

    pub fn merge(&mut self, other: &ReadSet) {
        self.keys.extend(other.keys.iter().cloned());
        self.ranges.extend(other.ranges.iter().cloned());
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.ranges.is_empty()
    }

    /// Returns `true` if any mutated raw B+-tree key in `touched` intersects
    /// any exact key or scanned index range in this `ReadSet`.
    pub fn intersects_raw_keys(&self, touched: &[Vec<u8>]) -> bool {
        if self.is_empty() || touched.is_empty() {
            return false;
        }
        for key in touched {
            if self.keys.contains(key) {
                return true;
            }
            for range in &self.ranges {
                if range.contains(key) {
                    return true;
                }
            }
        }
        false
    }

    /// Returns `true` if a committed [`StoreChangeEvent`] invalidates this `ReadSet`.
    pub fn intersects_change(&self, event: &StoreChangeEvent) -> bool {
        self.intersects_raw_keys(&event.touched_raw_keys)
    }
}

/// Type of row mutation emitted on the change feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowChangeKind {
    Put,
    Delete,
}

/// One logical row delta inside a committed [`StoreChangeEvent`].
#[derive(Debug, Clone, PartialEq)]
pub struct RowChange {
    pub table: String,
    pub table_id: u32,
    pub raw_pk: Vec<u8>,
    pub kind: RowChangeKind,
    pub old_row: Option<Row>,
    pub new_row: Option<Row>,
}

/// Committed change event broadcast after WAL durability and MVCC publish.
#[derive(Debug, Clone, PartialEq)]
pub struct StoreChangeEvent {
    pub seq: u64,
    pub changes: Vec<RowChange>,
    /// All raw B+-tree keys mutated (primary keys + old and new secondary index keys).
    pub touched_raw_keys: Vec<Vec<u8>>,
}

/// Receiver handle for live committed [`StoreChangeEvent`]s.
pub struct ChangeSubscription {
    rx: Receiver<Arc<StoreChangeEvent>>,
}

impl ChangeSubscription {
    /// Blocks until the next committed change event arrives, or `None` if the store closed.
    pub fn recv(&self) -> Option<Arc<StoreChangeEvent>> {
        self.rx.recv().ok()
    }

    /// Non-blocking receive of the next queued change event.
    pub fn try_recv(&self) -> Option<Arc<StoreChangeEvent>> {
        self.rx.try_recv().ok()
    }
}

/// Lightweight fan-out hub for committed change events.
#[derive(Default)]
pub(crate) struct ChangeHub {
    subs: Mutex<Vec<Sender<Arc<StoreChangeEvent>>>>,
}

impl ChangeHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe(&self) -> ChangeSubscription {
        let (tx, rx) = mpsc::channel();
        self.subs.lock().unwrap().push(tx);
        ChangeSubscription { rx }
    }

    pub fn has_subscribers(&self) -> bool {
        !self.subs.lock().unwrap().is_empty()
    }

    pub fn publish(&self, event: Arc<StoreChangeEvent>) {
        let mut guard = self.subs.lock().unwrap();
        if guard.is_empty() {
            return;
        }
        guard.retain(|tx| tx.send(Arc::clone(&event)).is_ok());
    }
}
