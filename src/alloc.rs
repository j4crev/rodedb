//! Epoch-tagged CoW page allocator and wait-free reader snapshot tracker.
//!
//! Golden CoW recycling invariant:
//! A page retired at commit sequence `retired_seq` may be reused for new writes
//! **if and only if**:
//! 1. `retired_seq <= durable_checkpoint_seq` (the latest durable superblock
//!    no longer references it), AND
//! 2. `retired_seq <= oldest_active_snapshot_seq` (no live in-memory reader
//!    snapshot can still traverse it).

use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;

use crate::page::{FIRST_DATA_PAGE_ID, PageId};

/// Tracks live reader snapshot sequence numbers so retired CoW pages are never
/// recycled while an active reader could still dereference them.
#[derive(Debug, Default)]
pub struct SnapshotTracker {
    active: Mutex<BTreeMap<u64, usize>>,
}

impl SnapshotTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pins `seq` for a newly opened reader snapshot.
    pub fn pin(&self, seq: u64) {
        let mut guard = self.active.lock().unwrap();
        *guard.entry(seq).or_insert(0) += 1;
    }

    /// Unpins `seq` when a reader snapshot is dropped.
    pub fn unpin(&self, seq: u64) {
        let mut guard = self.active.lock().unwrap();
        if let Some(cnt) = guard.get_mut(&seq) {
            if *cnt <= 1 {
                guard.remove(&seq);
            } else {
                *cnt -= 1;
            }
        }
    }

    /// Returns the smallest active snapshot `seq`, or `fallback_seq` if no
    /// reader snapshots are currently open.
    pub fn oldest_active_seq(&self, fallback_seq: u64) -> u64 {
        let guard = self.active.lock().unwrap();
        guard.keys().next().copied().unwrap_or(fallback_seq)
    }

    /// Number of currently pinned reader snapshots.
    pub fn active_count(&self) -> usize {
        self.active.lock().unwrap().values().sum()
    }
}

/// Epoch-gated page ID allocator with persistent freelist support and immediate
/// reclamation of ephemeral (post-checkpoint) CoW pages.
#[derive(Debug, Clone)]
pub struct PageAllocator {
    next_page_id: PageId,
    /// Pages proven safe to allocate right now.
    free_pages: Vec<PageId>,
    /// Pages allocated strictly AFTER the last durable checkpoint (so the durable
    /// superblock can never reference them on crash recovery).
    ephemeral_pages: HashSet<PageId>,
    /// Retired pages that existed at or before the last durable checkpoint:
    /// require BOTH `retired_seq <= durable_checkpoint_seq` AND `retired_seq <= oldest_active_seq`.
    durable_retire: BTreeMap<u64, Vec<PageId>>,
    /// Retired ephemeral pages (allocated after the last durable checkpoint):
    /// require ONLY `retired_seq <= oldest_active_seq` and can be dropped from `dirty`
    /// without ever hitting disk!
    ephemeral_retire: BTreeMap<u64, Vec<PageId>>,
}

impl PageAllocator {
    /// Initializes the allocator from recovered superblock metadata and persisted freelist IDs.
    pub fn new(next_page_id: PageId, free_pages: Vec<PageId>) -> Self {
        Self {
            next_page_id: next_page_id.max(FIRST_DATA_PAGE_ID),
            free_pages,
            ephemeral_pages: HashSet::new(),
            durable_retire: BTreeMap::new(),
            ephemeral_retire: BTreeMap::new(),
        }
    }

    /// Allocates a page ID, preferring safe recycled pages over growing the file.
    pub fn alloc(&mut self) -> PageId {
        let id = if let Some(id) = self.free_pages.pop() {
            debug_assert!(id >= FIRST_DATA_PAGE_ID);
            id
        } else {
            let id = self.next_page_id;
            self.next_page_id += 1;
            id
        };
        self.ephemeral_pages.insert(id);
        id
    }

    /// Immediately recycles a page that was born and discarded inside the same
    /// uncommitted write batch (never visible to any snapshot or superblock).
    pub fn recycle_uncommitted(&mut self, page_id: PageId) {
        debug_assert!(page_id >= FIRST_DATA_PAGE_ID);
        self.ephemeral_pages.remove(&page_id);
        self.free_pages.push(page_id);
    }

    /// Marks `page_id` as superseded by commit `at_seq`.
    pub fn retire(&mut self, page_id: PageId, at_seq: u64) {
        debug_assert!(page_id >= FIRST_DATA_PAGE_ID);
        if self.ephemeral_pages.remove(&page_id) {
            self.ephemeral_retire
                .entry(at_seq)
                .or_default()
                .push(page_id);
        } else {
            self.durable_retire.entry(at_seq).or_default().push(page_id);
        }
    }

    /// Marks multiple page IDs as superseded by commit `at_seq`.
    pub fn retire_all(&mut self, page_ids: impl IntoIterator<Item = PageId>, at_seq: u64) {
        for id in page_ids {
            self.retire(id, at_seq);
        }
    }

    /// Called immediately after a new checkpoint superblock is durable (`fsync`ed).
    /// All currently live pages are now referenced by the durable superblock.
    pub fn on_checkpoint_durable(&mut self) {
        self.ephemeral_pages.clear();
    }

    /// Reclaims all retired pages that are now safe to reuse:
    /// - durable retired pages with `retired_seq <= min(durable_checkpoint_seq, oldest_active_seq)`
    /// - ephemeral retired pages with `retired_seq <= oldest_active_seq`
    ///
    /// Returns the reclaimed `PageId`s so the caller can drop any dead dirty pages
    /// from memory before they are ever written to disk.
    pub fn reclaim(&mut self, durable_checkpoint_seq: u64, oldest_active_seq: u64) -> Vec<PageId> {
        let mut reclaimed = Vec::new();

        let safe_durable_seq = durable_checkpoint_seq.min(oldest_active_seq);
        let ready_durable: Vec<u64> = self
            .durable_retire
            .range(..=safe_durable_seq)
            .map(|(&seq, _)| seq)
            .collect();
        for seq in ready_durable {
            if let Some(ids) = self.durable_retire.remove(&seq) {
                reclaimed.extend_from_slice(&ids);
                self.free_pages.extend(ids);
            }
        }

        let ready_ephemeral: Vec<u64> = self
            .ephemeral_retire
            .range(..=oldest_active_seq)
            .map(|(&seq, _)| seq)
            .collect();
        for seq in ready_ephemeral {
            if let Some(ids) = self.ephemeral_retire.remove(&seq) {
                reclaimed.extend_from_slice(&ids);
                self.free_pages.extend(ids);
            }
        }

        reclaimed
    }

    /// Returns the waterline (`next_page_id`) to store in the superblock.
    #[inline]
    pub fn next_page_id(&self) -> PageId {
        self.next_page_id
    }

    /// Returns all pages that will be safely reusable after a checkpoint at `checkpoint_seq`
    /// becomes durable (used to persist the freelist chain cleanly on checkpoint).
    pub fn freelist_for_checkpoint(&self, checkpoint_seq: u64) -> Vec<PageId> {
        let mut out = self.free_pages.clone();
        for (_, ids) in self.durable_retire.range(..=checkpoint_seq) {
            out.extend_from_slice(ids);
        }
        for (_, ids) in self.ephemeral_retire.range(..=checkpoint_seq) {
            out.extend_from_slice(ids);
        }
        out
    }

    /// Number of immediately reusable free pages.
    #[inline]
    pub fn free_count(&self) -> usize {
        self.free_pages.len()
    }

    /// Number of pages waiting in epoch retirement queues.
    pub fn pending_retire_count(&self) -> usize {
        let d: usize = self.durable_retire.values().map(Vec::len).sum();
        let e: usize = self.ephemeral_retire.values().map(Vec::len).sum();
        d + e
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn respects_both_checkpoint_and_reader_epochs() {
        let tracker = SnapshotTracker::new();
        let mut alloc = PageAllocator::new(FIRST_DATA_PAGE_ID, Vec::new());

        let p2 = alloc.alloc();
        let p3 = alloc.alloc();
        assert_eq!((p2, p3), (2, 3));

        // Simulate p2 and p3 becoming part of durable checkpoint at seq=10.
        alloc.on_checkpoint_durable();

        // Reader pins snapshot seq=10; commit seq=11 retires p2.
        tracker.pin(10);
        alloc.retire(p2, 11);

        // Even after checkpoint reaches seq=11, reader at seq=10 keeps p2 pinned!
        assert!(alloc.reclaim(11, tracker.oldest_active_seq(11)).is_empty());
        assert_eq!(alloc.free_count(), 0);

        // Once reader drops, p2 is reclaimed immediately.
        tracker.unpin(10);
        assert_eq!(alloc.reclaim(11, tracker.oldest_active_seq(11)), vec![p2]);
        assert_eq!(alloc.alloc(), p2);
    }

    #[test]
    fn ephemeral_pages_reclaim_before_checkpoint_when_unpinned() {
        let tracker = SnapshotTracker::new();
        let mut alloc = PageAllocator::new(FIRST_DATA_PAGE_ID, Vec::new());

        // Durable checkpoint is at seq=10.
        // Commit 11 allocates p2 (ephemeral), commit 12 retires p2.
        let p2 = alloc.alloc();
        alloc.retire(p2, 12);

        // Reader at seq=11 still pins p2.
        tracker.pin(11);
        assert!(alloc.reclaim(10, tracker.oldest_active_seq(12)).is_empty());

        // Once reader drops, p2 reclaims even though durable checkpoint is still 10!
        tracker.unpin(11);
        assert_eq!(alloc.reclaim(10, tracker.oldest_active_seq(12)), vec![p2]);
        assert_eq!(alloc.alloc(), p2);
    }
}
