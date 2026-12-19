//! Precision predicate read-sets (`IndexRangeDep`), committed change events,
//! and in-process change-feed subscriptions.
//!
//! Used both internally by `rodedb`'s Serializable Snapshot Isolation (SSI) OCC
//! validator and externally by `bebox`'s `ReadSetCache` and `[[stream]]` SSE.

use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::ops::Bound;
use std::sync::{Arc, Condvar, Mutex, Weak};

use crate::schema::Row;

/// Default maximum number of buffered change events per [`ChangeSubscription`]
/// before oldest unread events are evicted and counted as lagged.
pub const DEFAULT_CHANGE_CHANNEL_CAPACITY: usize = 1024;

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

/// Error returned by [`ChangeSubscription::recv_event`] and [`ChangeSubscription::try_recv_event`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeRecvError {
    /// The subscriber fell behind its bounded buffer capacity and this many older events were dropped.
    Lagged(u64),
    /// The store (and all active transaction handles) closed; no more events will arrive.
    Closed,
}

impl fmt::Display for ChangeRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ChangeRecvError::Lagged(n) => {
                write!(f, "change subscription lagged by {n} dropped event(s)")
            }
            ChangeRecvError::Closed => write!(f, "change subscription closed"),
        }
    }
}

impl std::error::Error for ChangeRecvError {}

struct SubState {
    queue: VecDeque<Arc<StoreChangeEvent>>,
    capacity: usize,
    lagged: u64,
    closed: bool,
}

struct SubInner {
    state: Mutex<SubState>,
    cv: Condvar,
}

/// Bounded receiver handle for live committed [`StoreChangeEvent`]s.
///
/// If a consumer falls behind its buffer capacity, the oldest unread events are
/// evicted to bound memory usage and counted as lagged. Callers can observe lag
/// via [`Self::recv_event`], [`Self::try_recv_event`], or [`Self::take_lagged`].
pub struct ChangeSubscription {
    inner: Arc<SubInner>,
}

impl ChangeSubscription {
    /// Returns the maximum number of unread events buffered for this subscription.
    pub fn capacity(&self) -> usize {
        self.inner.state.lock().unwrap().capacity
    }

    /// Returns and resets the number of older events dropped since the last lag check.
    pub fn take_lagged(&self) -> u64 {
        let mut st = self.inner.state.lock().unwrap();
        let n = st.lagged;
        st.lagged = 0;
        n
    }

    /// Blocks until the next committed change event arrives, or `None` if the store closed.
    ///
    /// Does not consume the lag counter; call [`Self::take_lagged`] or use
    /// [`Self::recv_event`] to detect dropped events.
    pub fn recv(&self) -> Option<Arc<StoreChangeEvent>> {
        let mut st = self.inner.state.lock().unwrap();
        loop {
            if let Some(ev) = st.queue.pop_front() {
                return Some(ev);
            }
            if st.closed {
                return None;
            }
            st = self.inner.cv.wait(st).unwrap();
        }
    }

    /// Non-blocking receive of the next queued change event.
    ///
    /// Does not consume the lag counter; call [`Self::take_lagged`] or use
    /// [`Self::try_recv_event`] to detect dropped events.
    pub fn try_recv(&self) -> Option<Arc<StoreChangeEvent>> {
        let mut st = self.inner.state.lock().unwrap();
        st.queue.pop_front()
    }

    /// Blocks until the next event, lag notification, or close signal is available.
    ///
    /// Reports [`ChangeRecvError::Lagged`] before returning the newest buffered
    /// events so slow consumers can invalidate caches or resync cleanly.
    pub fn recv_event(&self) -> Result<Arc<StoreChangeEvent>, ChangeRecvError> {
        let mut st = self.inner.state.lock().unwrap();
        loop {
            if st.lagged > 0 {
                let n = st.lagged;
                st.lagged = 0;
                return Err(ChangeRecvError::Lagged(n));
            }
            if let Some(ev) = st.queue.pop_front() {
                return Ok(ev);
            }
            if st.closed {
                return Err(ChangeRecvError::Closed);
            }
            st = self.inner.cv.wait(st).unwrap();
        }
    }

    /// Non-blocking receive returning `None` when empty and still open.
    ///
    /// Reports [`ChangeRecvError::Lagged`] before returning queued events if
    /// older events were evicted while the consumer was behind.
    pub fn try_recv_event(&self) -> Option<Result<Arc<StoreChangeEvent>, ChangeRecvError>> {
        let mut st = self.inner.state.lock().unwrap();
        if st.lagged > 0 {
            let n = st.lagged;
            st.lagged = 0;
            return Some(Err(ChangeRecvError::Lagged(n)));
        }
        if let Some(ev) = st.queue.pop_front() {
            return Some(Ok(ev));
        }
        if st.closed {
            return Some(Err(ChangeRecvError::Closed));
        }
        None
    }
}

/// Lightweight bounded fan-out hub for committed change events.
#[derive(Default)]
pub(crate) struct ChangeHub {
    subs: Mutex<Vec<Weak<SubInner>>>,
}

impl ChangeHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe(&self) -> ChangeSubscription {
        self.subscribe_with_capacity(DEFAULT_CHANGE_CHANNEL_CAPACITY)
    }

    pub fn subscribe_with_capacity(&self, capacity: usize) -> ChangeSubscription {
        let inner = Arc::new(SubInner {
            state: Mutex::new(SubState {
                queue: VecDeque::new(),
                capacity: capacity.max(1),
                lagged: 0,
                closed: false,
            }),
            cv: Condvar::new(),
        });
        self.subs.lock().unwrap().push(Arc::downgrade(&inner));
        ChangeSubscription { inner }
    }

    pub fn has_subscribers(&self) -> bool {
        let mut guard = self.subs.lock().unwrap();
        guard.retain(|w| w.strong_count() > 0);
        !guard.is_empty()
    }

    pub fn publish(&self, event: Arc<StoreChangeEvent>) {
        let mut guard = self.subs.lock().unwrap();
        if guard.is_empty() {
            return;
        }
        guard.retain(|weak| {
            let Some(sub) = weak.upgrade() else {
                return false;
            };
            let mut st = sub.state.lock().unwrap();
            if st.queue.len() >= st.capacity {
                st.queue.pop_front();
                st.lagged = st.lagged.saturating_add(1);
            }
            st.queue.push_back(Arc::clone(&event));
            sub.cv.notify_one();
            true
        });
    }
}

impl Drop for ChangeHub {
    fn drop(&mut self) {
        let guard = self.subs.lock().unwrap_or_else(|e| e.into_inner());
        for weak in guard.iter() {
            if let Some(sub) = weak.upgrade() {
                let mut st = sub.state.lock().unwrap_or_else(|e| e.into_inner());
                st.closed = true;
                sub.cv.notify_all();
            }
        }
    }
}
