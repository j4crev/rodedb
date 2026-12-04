//! Copy-on-Write paged B+-tree and SIEVE-backed [`Pager`].
//!
//! Every write produces brand-new `PageId`s along the root-to-leaf path and
//! retires replaced `PageId`s into the epoch allocator, leaving all previously
//! published snapshots untouched and readable wait-free.

use std::collections::HashMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex, RwLock};

use crate::alloc::PageAllocator;
use crate::cache::{CacheStats, SieveCache};
use crate::disk::Disk;
use crate::error::{Error, Result};
use crate::page::{
    DecodedPage, FREELIST_IDS_PER_PAGE, FreelistPage, InternalNode, LeafEntry, LeafNode, LeafValue,
    MAX_INLINE_VALUE_SIZE, MAX_KEY_SIZE, MAX_VALUE_SIZE, OVERFLOW_CHUNK_CAP, OverflowPage,
    PAGE_PAYLOAD_CAP, PAGE_SIZE, PageId, Superblock,
};
use crate::wal::RowDelta;

/// Paged storage layer combining a bounded SIEVE clean cache, an unflushed CoW
/// dirty page map, and direct positioned I/O on `data.rode`.
pub struct Pager<F: Disk> {
    file: Arc<F>,
    dirty: RwLock<HashMap<PageId, (u64, Arc<DecodedPage>)>>,
    cache: Mutex<SieveCache>,
    max_dirty_pages: usize,
}

impl<F: Disk> Pager<F> {
    /// Creates a new `Pager` with a SIEVE clean cache of `cache_pages` and
    /// dirty-spill threshold of `max_dirty_pages`.
    pub fn new(file: Arc<F>, cache_pages: usize, max_dirty_pages: usize) -> Self {
        Self {
            file,
            dirty: RwLock::new(HashMap::new()),
            cache: Mutex::new(SieveCache::new(cache_pages)),
            max_dirty_pages: max_dirty_pages.max(16),
        }
    }

    /// Reads a decoded page by `page_id` (checks dirty map → SIEVE cache → disk).
    pub fn read_page(&self, page_id: PageId) -> Result<Arc<DecodedPage>> {
        if let Some((_, page)) = self.dirty.read().unwrap().get(&page_id) {
            return Ok(Arc::clone(page));
        }
        if let Some(page) = self.cache.lock().unwrap().get(page_id) {
            return Ok(page);
        }

        // Cold read from disk outside locks so concurrent readers scale freely.
        let mut raw = [0u8; PAGE_SIZE];
        let offset = page_id
            .checked_mul(PAGE_SIZE as u64)
            .ok_or_else(|| Error::Corruption("page offset overflow".into()))?;
        self.file.read_at(offset, &mut raw)?;
        let decoded = Arc::new(DecodedPage::decode(&raw, page_id)?);

        self.cache
            .lock()
            .unwrap()
            .insert(page_id, Arc::clone(&decoded));
        Ok(decoded)
    }

    /// Buffers a newly allocated CoW page in the dirty layer.
    pub fn write_page(&self, page_id: PageId, lsn_seq: u64, page: Arc<DecodedPage>) {
        self.dirty.write().unwrap().insert(page_id, (lsn_seq, page));
        // Evict any stale clean copy from an earlier lifetime of this recycled page ID.
        self.cache.lock().unwrap().remove(page_id);
    }

    /// Returns the `lsn_seq` of `page_id` if it is currently buffered in `dirty`.
    #[inline]
    pub fn dirty_lsn(&self, page_id: PageId) -> Option<u64> {
        self.dirty
            .read()
            .unwrap()
            .get(&page_id)
            .map(|(seq, _)| *seq)
    }

    /// Drops dead reclaimed pages from `dirty` and `cache` so superseded ephemeral
    /// CoW pages are never written to disk and never served stale.
    pub fn discard_reclaimed(&self, page_ids: &[PageId]) {
        if page_ids.is_empty() {
            return;
        }
        {
            let mut dirty_guard = self.dirty.write().unwrap();
            for id in page_ids {
                dirty_guard.remove(id);
            }
        }
        {
            let mut cache_guard = self.cache.lock().unwrap();
            for id in page_ids {
                cache_guard.remove(*id);
            }
        }
    }

    /// Spills dirty pages to `data.rode` if the dirty buffer exceeds `max_dirty_pages`.
    ///
    /// Safe without `fsync` because CoW pages occupy fresh `PageId`s unreferenced
    /// by the last durable superblock.
    pub fn maybe_spill_dirty(&self) -> Result<usize> {
        let len = self.dirty.read().unwrap().len();
        if len >= self.max_dirty_pages {
            self.flush_dirty(false)
        } else {
            Ok(0)
        }
    }

    /// Writes all currently dirty CoW pages to `data.rode` and moves them to SIEVE.
    /// When `sync_file` is `true`, calls `file.flush()` (`fsync`) afterward.
    pub fn flush_dirty(&self, sync_file: bool) -> Result<usize> {
        let snapshot: Vec<(PageId, u64, Arc<DecodedPage>)> = {
            let guard = self.dirty.read().unwrap();
            guard
                .iter()
                .map(|(&id, (seq, page))| (id, *seq, Arc::clone(page)))
                .collect()
        };

        let count = snapshot.len();
        for (page_id, seq, page) in &snapshot {
            let raw = page.encode(*page_id, *seq)?;
            let offset = page_id * PAGE_SIZE as u64;
            self.file.write_at(offset, &raw)?;
        }

        if sync_file {
            self.file.flush()?;
        }

        if count > 0 {
            let mut dirty_guard = self.dirty.write().unwrap();
            let mut cache_guard = self.cache.lock().unwrap();
            for (page_id, seq, page) in snapshot {
                // Remove only if still the same version we just flushed.
                if let Some((cur_seq, _)) = dirty_guard.get(&page_id)
                    && *cur_seq == seq
                {
                    dirty_guard.remove(&page_id);
                    cache_guard.insert(page_id, page);
                }
            }
        }

        Ok(count)
    }

    /// Writes and `fsync`s a superblock to its alternating slot (Page 0 or Page 1).
    pub fn write_superblock(&self, sb: &Superblock) -> Result<()> {
        let raw = sb.encode();
        let offset = sb.slot_page_id() * PAGE_SIZE as u64;
        self.file.write_at(offset, &raw)?;
        self.file.flush()?;
        Ok(())
    }

    /// Reads both superblock slots (Page 0 and Page 1) and returns the newest valid one.
    pub fn load_latest_superblock(&self) -> Result<Option<Superblock>> {
        let len = self.file.len()?;
        if len == 0 {
            return Ok(None);
        }

        let mut best: Option<Superblock> = None;
        for slot in 0..2u64 {
            let offset = slot * PAGE_SIZE as u64;
            if offset + PAGE_SIZE as u64 > len {
                continue;
            }
            let mut raw = [0u8; PAGE_SIZE];
            if self.file.read_at(offset, &mut raw).is_err() {
                continue;
            }
            if let Ok(sb) = Superblock::decode(&raw, slot) {
                match best {
                    None => best = Some(sb),
                    Some(prev) if sb.checkpoint_gen > prev.checkpoint_gen => best = Some(sb),
                    _ => {}
                }
            }
        }

        if best.is_none() && len >= PAGE_SIZE as u64 {
            return Err(Error::Corruption(
                "both superblock slots are missing or corrupt".into(),
            ));
        }
        Ok(best)
    }

    /// Loads all persisted free `PageId`s AND returns the page IDs of the freelist
    /// chain itself (so the next checkpoint can retire those chain pages).
    pub fn load_freelist(&self, freelist_root: PageId) -> Result<(Vec<PageId>, Vec<PageId>)> {
        let mut free_ids = Vec::new();
        let mut chain_pages = Vec::new();
        let mut seen_pages = std::collections::HashSet::new();
        let mut cur = freelist_root;
        while cur != 0 {
            if cur < 2 || !seen_pages.insert(cur) {
                return Err(Error::Corruption(format!(
                    "invalid or cyclic freelist chain at page {cur}"
                )));
            }
            chain_pages.push(cur);
            let page = self.read_page(cur)?;
            match page.as_ref() {
                DecodedPage::Freelist(fl) => {
                    for &pid in &fl.page_ids {
                        if pid < 2 || !seen_pages.insert(pid) {
                            return Err(Error::Corruption(format!(
                                "invalid or duplicate free page ID {pid} in freelist"
                            )));
                        }
                        free_ids.push(pid);
                    }
                    cur = fl.next_page;
                }
                other => {
                    return Err(Error::Corruption(format!(
                        "expected Freelist page at {cur}, found {other:?}"
                    )));
                }
            }
        }
        Ok((free_ids, chain_pages))
    }

    /// Persists the freelist for checkpoint `checkpoint_seq` as a chain of
    /// `FreelistPage`s. Returns `(new_freelist_root, new_chain_pages)`.
    pub fn write_freelist_for_checkpoint(
        &self,
        alloc: &mut PageAllocator,
        checkpoint_seq: u64,
    ) -> Result<(PageId, Vec<PageId>)> {
        let initial_total = alloc.freelist_for_checkpoint(checkpoint_seq).len();
        if initial_total == 0 {
            return Ok((0, Vec::new()));
        }

        // Allocate pages to hold the freelist chain before snapshotting IDs so
        // no chain page ever lists itself as free.
        let needed_pages = initial_total.div_ceil(FREELIST_IDS_PER_PAGE);
        let mut chain_ids = Vec::with_capacity(needed_pages);
        if initial_total == 1 && alloc.free_count() == 1 {
            // Avoid popping the sole free page into a 0-entry freelist page.
            let fresh = alloc.next_page_id();
            // Advance waterline by allocating a fresh page when we only have 1 free page.
            // To keep alloc's API minimal, temporarily drain nothing: allocate via fresh path
            // by letting normal alloc pop & re-retire? Even simpler: alloc one page only if
            // remaining > 0.
            let _ = fresh;
            let popped = alloc.alloc();
            // Since popped was the ONLY free page, recording it isn't needed if we just
            // leave freelist_root = 0 and re-retire popped at checkpoint_seq + 1? No, on
            // crash popped would be lost. Instead, put it back in a fresh page:
            let holder = alloc.alloc(); // free_pages is now empty -> uses next_page_id!
            self.write_page(
                holder,
                checkpoint_seq,
                Arc::new(DecodedPage::Freelist(FreelistPage {
                    next_page: 0,
                    page_ids: vec![popped],
                })),
            );
            return Ok((holder, vec![holder]));
        }

        for _ in 0..needed_pages {
            chain_ids.push(alloc.alloc());
        }

        let ids_to_store = alloc.freelist_for_checkpoint(checkpoint_seq);
        if ids_to_store.is_empty() {
            // Edge case: every free page was consumed by chain_ids; retire them next epoch.
            for id in chain_ids {
                alloc.retire(id, checkpoint_seq + 1);
            }
            return Ok((0, Vec::new()));
        }

        let chunks: Vec<&[PageId]> = ids_to_store.chunks(FREELIST_IDS_PER_PAGE).collect();
        let used_count = chunks.len();
        debug_assert!(used_count <= chain_ids.len());

        // Any extra allocated chain page beyond `used_count` is retired for next checkpoint.
        for unused in chain_ids.drain(used_count..) {
            alloc.retire(unused, checkpoint_seq + 1);
        }

        for (i, chunk) in chunks.iter().enumerate() {
            let page_id = chain_ids[i];
            let next_page = if i + 1 < used_count {
                chain_ids[i + 1]
            } else {
                0
            };
            self.write_page(
                page_id,
                checkpoint_seq,
                Arc::new(DecodedPage::Freelist(FreelistPage {
                    next_page,
                    page_ids: chunk.to_vec(),
                })),
            );
        }

        Ok((chain_ids[0], chain_ids))
    }

    /// Returns current SIEVE clean cache statistics.
    pub fn cache_stats(&self) -> CacheStats {
        self.cache.lock().unwrap().stats()
    }

    /// Returns number of buffered dirty pages awaiting flush/checkpoint.
    pub fn dirty_count(&self) -> usize {
        self.dirty.read().unwrap().len()
    }
}

// ---------------------------------------------------------------------------
// Copy-on-Write B+-tree operations over `Pager`
// ---------------------------------------------------------------------------

/// Point lookup of `key` in the immutable snapshot rooted at `root`.
pub fn btree_get<F: Disk>(pager: &Pager<F>, root: PageId, key: &[u8]) -> Result<Option<Vec<u8>>> {
    if root == 0 {
        return Ok(None);
    }
    let mut cur = root;
    loop {
        let page = pager.read_page(cur)?;
        match page.as_ref() {
            DecodedPage::Internal(node) => {
                let idx = child_index_for_key(&node.keys, key);
                cur = node.children[idx];
            }
            DecodedPage::Leaf(leaf) => {
                return match leaf.entries.binary_search_by(|e| e.key.as_slice().cmp(key)) {
                    Ok(idx) => Ok(Some(materialize_value(pager, &leaf.entries[idx].value)?)),
                    Err(_) => Ok(None),
                };
            }
            other => {
                return Err(Error::Corruption(format!(
                    "unexpected page kind {other:?} while traversing B+-tree at page {cur}"
                )));
            }
        }
    }
}

/// Streaming ordered range iterator over an immutable B+-tree snapshot.
///
/// Holds `O(tree_height)` stack frames in memory so full table scans over
/// larger-than-RAM datasets stay within the SIEVE buffer pool budget.
pub struct BTreeRangeIter<'a, F: Disk> {
    pager: &'a Pager<F>,
    /// Stack of `(internal_node, next_child_index)` above the current leaf.
    ancestors: Vec<(Arc<DecodedPage>, usize)>,
    cur_leaf: Option<(Arc<DecodedPage>, usize)>,
    end: Bound<Vec<u8>>,
    finished: bool,
}

impl<'a, F: Disk> BTreeRangeIter<'a, F> {
    pub fn new(
        pager: &'a Pager<F>,
        root: PageId,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Self> {
        let end_owned = match end {
            Bound::Unbounded => Bound::Unbounded,
            Bound::Included(k) => Bound::Included(k.to_vec()),
            Bound::Excluded(k) => Bound::Excluded(k.to_vec()),
        };
        if root == 0 {
            return Ok(Self {
                pager,
                ancestors: Vec::new(),
                cur_leaf: None,
                end: end_owned,
                finished: true,
            });
        }

        let mut ancestors = Vec::new();
        let mut cur = root;
        let leaf_pos = loop {
            let page = pager.read_page(cur)?;
            match page.as_ref() {
                DecodedPage::Internal(node) => {
                    let child_idx = match start {
                        Bound::Unbounded => 0,
                        Bound::Included(k) | Bound::Excluded(k) => {
                            child_index_for_key(&node.keys, k)
                        }
                    };
                    let next_child = node.children[child_idx];
                    ancestors.push((page, child_idx + 1));
                    cur = next_child;
                }
                DecodedPage::Leaf(leaf) => {
                    let idx = match start {
                        Bound::Unbounded => 0,
                        Bound::Included(k) => leaf
                            .entries
                            .binary_search_by(|e| e.key.as_slice().cmp(k))
                            .unwrap_or_else(|i| i),
                        Bound::Excluded(k) => {
                            match leaf.entries.binary_search_by(|e| e.key.as_slice().cmp(k)) {
                                Ok(i) => i + 1,
                                Err(i) => i,
                            }
                        }
                    };
                    break (page, idx);
                }
                other => {
                    return Err(Error::Corruption(format!(
                        "unexpected page kind {other:?} during range scan"
                    )));
                }
            }
        };

        Ok(Self {
            pager,
            ancestors,
            cur_leaf: Some(leaf_pos),
            end: end_owned,
            finished: false,
        })
    }

    fn advance_leaf(&mut self) -> Result<bool> {
        while let Some((parent_arc, next_idx)) = self.ancestors.pop() {
            let DecodedPage::Internal(parent) = parent_arc.as_ref() else {
                return Err(Error::Corruption("non-internal page in scan stack".into()));
            };
            if next_idx < parent.children.len() {
                let mut cur = parent.children[next_idx];
                self.ancestors.push((parent_arc, next_idx + 1));
                loop {
                    let page = self.pager.read_page(cur)?;
                    match page.as_ref() {
                        DecodedPage::Internal(node) => {
                            let child = node.children[0];
                            self.ancestors.push((page, 1));
                            cur = child;
                        }
                        DecodedPage::Leaf(_) => {
                            self.cur_leaf = Some((page, 0));
                            return Ok(true);
                        }
                        other => {
                            return Err(Error::Corruption(format!(
                                "unexpected page kind {other:?} descending scan"
                            )));
                        }
                    }
                }
            }
        }
        self.cur_leaf = None;
        self.finished = true;
        Ok(false)
    }
}

impl<F: Disk> Iterator for BTreeRangeIter<'_, F> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        loop {
            let Some((leaf_arc, idx)) = self.cur_leaf.as_mut() else {
                self.finished = true;
                return None;
            };
            let DecodedPage::Leaf(leaf) = leaf_arc.as_ref() else {
                self.finished = true;
                return Some(Err(Error::Corruption("non-leaf in scan cursor".into())));
            };
            if *idx < leaf.entries.len() {
                let entry = &leaf.entries[*idx];
                let in_bound = match &self.end {
                    Bound::Unbounded => true,
                    Bound::Included(b) => entry.key.as_slice() <= b.as_slice(),
                    Bound::Excluded(b) => entry.key.as_slice() < b.as_slice(),
                };
                if !in_bound {
                    self.finished = true;
                    return None;
                }
                let key = entry.key.clone();
                let val_res = materialize_value(self.pager, &entry.value);
                *idx += 1;
                return Some(val_res.map(|v| (key, v)));
            }
            match self.advance_leaf() {
                Ok(true) => continue,
                Ok(false) => return None,
                Err(e) => {
                    self.finished = true;
                    return Some(Err(e));
                }
            }
        }
    }
}

/// Applies a slice of logical [`RowDelta`] ops to `root`, returning
/// `(new_root, entry_count_delta)`.
pub fn btree_apply_batch<F: Disk>(
    pager: &Pager<F>,
    alloc: &mut PageAllocator,
    mut root: PageId,
    lsn_seq: u64,
    ops: &[RowDelta],
) -> Result<(PageId, i64)> {
    let mut delta_count: i64 = 0;
    for op in ops {
        match op {
            RowDelta::Put { key, value } => {
                if key.len() > MAX_KEY_SIZE {
                    return Err(Error::KeyTooLarge {
                        len: key.len(),
                        max: MAX_KEY_SIZE,
                    });
                }
                if value.len() > MAX_VALUE_SIZE {
                    return Err(Error::ValueTooLarge {
                        len: value.len(),
                        max: MAX_VALUE_SIZE,
                    });
                }
                let (new_root, inserted) = btree_put(pager, alloc, root, lsn_seq, key, value)?;
                root = new_root;
                if inserted {
                    delta_count += 1;
                }
            }
            RowDelta::Delete { key } => {
                let (new_root, deleted) = btree_delete(pager, alloc, root, lsn_seq, key)?;
                root = new_root;
                if deleted {
                    delta_count -= 1;
                }
            }
        }
    }
    Ok((root, delta_count))
}

enum PutOutcome {
    Single {
        page_id: PageId,
        inserted: bool,
    },
    Split {
        left: PageId,
        sep_key: Vec<u8>,
        right: PageId,
        inserted: bool,
    },
}

fn btree_put<F: Disk>(
    pager: &Pager<F>,
    alloc: &mut PageAllocator,
    root: PageId,
    lsn_seq: u64,
    key: &[u8],
    value: &[u8],
) -> Result<(PageId, bool)> {
    let leaf_val = write_leaf_value(pager, alloc, lsn_seq, value);
    if root == 0 {
        let pid = alloc.alloc();
        let leaf = LeafNode {
            entries: vec![LeafEntry {
                key: key.to_vec(),
                value: leaf_val,
            }],
        };
        pager.write_page(pid, lsn_seq, Arc::new(DecodedPage::Leaf(leaf)));
        return Ok((pid, true));
    }

    match put_recursive(pager, alloc, root, lsn_seq, key, leaf_val)? {
        PutOutcome::Single { page_id, inserted } => Ok((page_id, inserted)),
        PutOutcome::Split {
            left,
            sep_key,
            right,
            inserted,
        } => {
            let new_root = alloc.alloc();
            let node = InternalNode {
                keys: vec![sep_key],
                children: vec![left, right],
            };
            pager.write_page(new_root, lsn_seq, Arc::new(DecodedPage::Internal(node)));
            Ok((new_root, inserted))
        }
    }
}

#[inline]
fn is_owned_by_batch<F: Disk>(pager: &Pager<F>, page_id: PageId, lsn_seq: u64) -> bool {
    pager.dirty_lsn(page_id) == Some(lsn_seq)
}

#[inline]
fn retire_or_recycle<F: Disk>(
    pager: &Pager<F>,
    alloc: &mut PageAllocator,
    page_id: PageId,
    lsn_seq: u64,
) {
    if is_owned_by_batch(pager, page_id, lsn_seq) {
        pager.discard_reclaimed(&[page_id]);
        alloc.recycle_uncommitted(page_id);
    } else {
        alloc.retire(page_id, lsn_seq);
    }
}

fn put_recursive<F: Disk>(
    pager: &Pager<F>,
    alloc: &mut PageAllocator,
    page_id: PageId,
    lsn_seq: u64,
    key: &[u8],
    leaf_val: LeafValue,
) -> Result<PutOutcome> {
    let owned = is_owned_by_batch(pager, page_id, lsn_seq);
    let page = pager.read_page(page_id)?;
    match page.as_ref() {
        DecodedPage::Leaf(leaf) => {
            let mut entries = leaf.entries.clone();
            let inserted = match entries.binary_search_by(|e| e.key.as_slice().cmp(key)) {
                Ok(idx) => {
                    // Overwriting existing key: retire/recycle any overflow chain belonging to old value.
                    retire_overflow_chain(pager, alloc, &entries[idx].value, lsn_seq)?;
                    entries[idx].value = leaf_val;
                    false
                }
                Err(idx) => {
                    entries.insert(
                        idx,
                        LeafEntry {
                            key: key.to_vec(),
                            value: leaf_val,
                        },
                    );
                    true
                }
            };

            let updated = LeafNode { entries };
            if updated.fits_in_page() {
                let target_id = if owned {
                    page_id
                } else {
                    alloc.retire(page_id, lsn_seq);
                    alloc.alloc()
                };
                pager.write_page(target_id, lsn_seq, Arc::new(DecodedPage::Leaf(updated)));
                Ok(PutOutcome::Single {
                    page_id: target_id,
                    inserted,
                })
            } else {
                let (left_node, sep_key, right_node) = split_leaf(updated);
                let left_id = if owned {
                    page_id
                } else {
                    alloc.retire(page_id, lsn_seq);
                    alloc.alloc()
                };
                let right_id = alloc.alloc();
                pager.write_page(left_id, lsn_seq, Arc::new(DecodedPage::Leaf(left_node)));
                pager.write_page(right_id, lsn_seq, Arc::new(DecodedPage::Leaf(right_node)));
                Ok(PutOutcome::Split {
                    left: left_id,
                    sep_key,
                    right: right_id,
                    inserted,
                })
            }
        }
        DecodedPage::Internal(node) => {
            let child_idx = child_index_for_key(&node.keys, key);
            let child_id = node.children[child_idx];
            let child_res = put_recursive(pager, alloc, child_id, lsn_seq, key, leaf_val)?;

            let mut keys = node.keys.clone();
            let mut children = node.children.clone();
            let inserted = match child_res {
                PutOutcome::Single {
                    page_id: new_child,
                    inserted,
                } => {
                    // Fast path: if this internal node was already created in this batch
                    // AND the child stayed at the same PageId, nothing changed at all!
                    if owned && new_child == child_id {
                        return Ok(PutOutcome::Single { page_id, inserted });
                    }
                    children[child_idx] = new_child;
                    inserted
                }
                PutOutcome::Split {
                    left,
                    sep_key,
                    right,
                    inserted,
                } => {
                    children[child_idx] = left;
                    children.insert(child_idx + 1, right);
                    keys.insert(child_idx, sep_key);
                    inserted
                }
            };

            let updated = InternalNode { keys, children };
            if updated.fits_in_page() {
                let target_id = if owned {
                    page_id
                } else {
                    alloc.retire(page_id, lsn_seq);
                    alloc.alloc()
                };
                pager.write_page(target_id, lsn_seq, Arc::new(DecodedPage::Internal(updated)));
                Ok(PutOutcome::Single {
                    page_id: target_id,
                    inserted,
                })
            } else {
                let (left_node, sep_key, right_node) = split_internal(updated);
                let left_id = if owned {
                    page_id
                } else {
                    alloc.retire(page_id, lsn_seq);
                    alloc.alloc()
                };
                let right_id = alloc.alloc();
                pager.write_page(left_id, lsn_seq, Arc::new(DecodedPage::Internal(left_node)));
                pager.write_page(
                    right_id,
                    lsn_seq,
                    Arc::new(DecodedPage::Internal(right_node)),
                );
                Ok(PutOutcome::Split {
                    left: left_id,
                    sep_key,
                    right: right_id,
                    inserted,
                })
            }
        }
        other => Err(Error::Corruption(format!(
            "unexpected page kind {other:?} during put at page {page_id}"
        ))),
    }
}

enum DeleteOutcome {
    NotFound,
    Empty,
    Updated(PageId),
}

fn btree_delete<F: Disk>(
    pager: &Pager<F>,
    alloc: &mut PageAllocator,
    root: PageId,
    lsn_seq: u64,
    key: &[u8],
) -> Result<(PageId, bool)> {
    if root == 0 {
        return Ok((0, false));
    }
    match delete_recursive(pager, alloc, root, lsn_seq, key)? {
        DeleteOutcome::NotFound => Ok((root, false)),
        DeleteOutcome::Empty => Ok((0, true)),
        DeleteOutcome::Updated(new_root) => {
            // Collapse single-child internal root to shrink tree height.
            let page = pager.read_page(new_root)?;
            if let DecodedPage::Internal(node) = page.as_ref()
                && node.keys.is_empty()
                && node.children.len() == 1
            {
                let only_child = node.children[0];
                retire_or_recycle(pager, alloc, new_root, lsn_seq);
                return Ok((only_child, true));
            }
            Ok((new_root, true))
        }
    }
}

fn delete_recursive<F: Disk>(
    pager: &Pager<F>,
    alloc: &mut PageAllocator,
    page_id: PageId,
    lsn_seq: u64,
    key: &[u8],
) -> Result<DeleteOutcome> {
    let owned = is_owned_by_batch(pager, page_id, lsn_seq);
    let page = pager.read_page(page_id)?;
    match page.as_ref() {
        DecodedPage::Leaf(leaf) => {
            let Ok(idx) = leaf.entries.binary_search_by(|e| e.key.as_slice().cmp(key)) else {
                return Ok(DeleteOutcome::NotFound);
            };
            retire_overflow_chain(pager, alloc, &leaf.entries[idx].value, lsn_seq)?;

            if leaf.entries.len() == 1 {
                retire_or_recycle(pager, alloc, page_id, lsn_seq);
                return Ok(DeleteOutcome::Empty);
            }

            let mut entries = leaf.entries.clone();
            entries.remove(idx);
            let target_id = if owned {
                page_id
            } else {
                alloc.retire(page_id, lsn_seq);
                alloc.alloc()
            };
            pager.write_page(
                target_id,
                lsn_seq,
                Arc::new(DecodedPage::Leaf(LeafNode { entries })),
            );
            Ok(DeleteOutcome::Updated(target_id))
        }
        DecodedPage::Internal(node) => {
            let child_idx = child_index_for_key(&node.keys, key);
            let child_id = node.children[child_idx];
            let child_res = delete_recursive(pager, alloc, child_id, lsn_seq, key)?;

            let mut keys = node.keys.clone();
            let mut children = node.children.clone();

            match child_res {
                DeleteOutcome::NotFound => return Ok(DeleteOutcome::NotFound),
                DeleteOutcome::Empty => {
                    children.remove(child_idx);
                    if children.is_empty() {
                        retire_or_recycle(pager, alloc, page_id, lsn_seq);
                        return Ok(DeleteOutcome::Empty);
                    }
                    if child_idx == 0 {
                        keys.remove(0);
                    } else {
                        keys.remove(child_idx - 1);
                    }
                }
                DeleteOutcome::Updated(new_child) => {
                    children[child_idx] = new_child;
                    // Opportunistically merge adjacent underfull siblings (<= 50% page cap)
                    // so heavy delete workloads reclaim space cleanly without oscillation.
                    try_merge_sibling(pager, alloc, lsn_seq, &mut keys, &mut children, child_idx)?;
                }
            }

            if children.is_empty() {
                retire_or_recycle(pager, alloc, page_id, lsn_seq);
                return Ok(DeleteOutcome::Empty);
            }
            let target_id = if owned {
                page_id
            } else {
                alloc.retire(page_id, lsn_seq);
                alloc.alloc()
            };
            pager.write_page(
                target_id,
                lsn_seq,
                Arc::new(DecodedPage::Internal(InternalNode { keys, children })),
            );
            Ok(DeleteOutcome::Updated(target_id))
        }
        other => Err(Error::Corruption(format!(
            "unexpected page kind {other:?} during delete at page {page_id}"
        ))),
    }
}

fn try_merge_sibling<F: Disk>(
    pager: &Pager<F>,
    alloc: &mut PageAllocator,
    lsn_seq: u64,
    keys: &mut Vec<Vec<u8>>,
    children: &mut Vec<PageId>,
    child_idx: usize,
) -> Result<()> {
    let half_cap = PAGE_PAYLOAD_CAP / 2;
    // Pick a neighbor pair `(left_idx, right_idx)` adjacent to `child_idx`.
    let (left_idx, right_idx) = if child_idx + 1 < children.len() {
        (child_idx, child_idx + 1)
    } else if child_idx > 0 {
        (child_idx - 1, child_idx)
    } else {
        return Ok(());
    };

    let left_id = children[left_idx];
    let right_id = children[right_idx];
    let left_page = pager.read_page(left_id)?;
    let right_page = pager.read_page(right_id)?;

    match (left_page.as_ref(), right_page.as_ref()) {
        (DecodedPage::Leaf(l), DecodedPage::Leaf(r)) => {
            if l.payload_len() + r.payload_len() <= half_cap
                && l.entries.len() + r.entries.len() <= u16::MAX as usize
            {
                let mut merged = Vec::with_capacity(l.entries.len() + r.entries.len());
                merged.extend_from_slice(&l.entries);
                merged.extend_from_slice(&r.entries);
                retire_or_recycle(pager, alloc, left_id, lsn_seq);
                retire_or_recycle(pager, alloc, right_id, lsn_seq);
                let merged_id = alloc.alloc();
                pager.write_page(
                    merged_id,
                    lsn_seq,
                    Arc::new(DecodedPage::Leaf(LeafNode { entries: merged })),
                );
                children[left_idx] = merged_id;
                children.remove(right_idx);
                keys.remove(left_idx);
            }
        }
        (DecodedPage::Internal(l), DecodedPage::Internal(r)) => {
            let sep = &keys[left_idx];
            let sep_bytes = 2 + sep.len();
            if l.payload_len() + r.payload_len() + sep_bytes <= half_cap
                && l.keys.len() + r.keys.len() < u16::MAX as usize
            {
                let mut merged_keys = Vec::with_capacity(l.keys.len() + r.keys.len() + 1);
                merged_keys.extend_from_slice(&l.keys);
                merged_keys.push(sep.clone());
                merged_keys.extend_from_slice(&r.keys);

                let mut merged_children = Vec::with_capacity(l.children.len() + r.children.len());
                merged_children.extend_from_slice(&l.children);
                merged_children.extend_from_slice(&r.children);

                retire_or_recycle(pager, alloc, left_id, lsn_seq);
                retire_or_recycle(pager, alloc, right_id, lsn_seq);
                let merged_id = alloc.alloc();
                pager.write_page(
                    merged_id,
                    lsn_seq,
                    Arc::new(DecodedPage::Internal(InternalNode {
                        keys: merged_keys,
                        children: merged_children,
                    })),
                );
                children[left_idx] = merged_id;
                children.remove(right_idx);
                keys.remove(left_idx);
            }
        }
        _ => {}
    }

    Ok(())
}

fn split_leaf(leaf: LeafNode) -> (LeafNode, Vec<u8>, LeafNode) {
    let total_bytes = leaf.payload_len();
    let half = total_bytes / 2;
    let mut acc = 0usize;
    let mut split_idx = 1usize;
    for (i, entry) in leaf.entries.iter().enumerate() {
        acc += entry.encoded_len();
        if acc >= half && i + 1 < leaf.entries.len() {
            split_idx = (i + 1).max(1);
            break;
        }
    }
    let mut left_entries = leaf.entries;
    let right_entries = left_entries.split_off(split_idx);
    let sep_key = right_entries[0].key.clone();
    (
        LeafNode {
            entries: left_entries,
        },
        sep_key,
        LeafNode {
            entries: right_entries,
        },
    )
}

fn split_internal(node: InternalNode) -> (InternalNode, Vec<u8>, InternalNode) {
    let total_bytes = node.payload_len();
    let half = total_bytes / 2;
    let mut acc = 8usize; // first child pointer
    let mut mid = 1usize;
    for (i, key) in node.keys.iter().enumerate() {
        acc += 2 + key.len() + 8;
        if acc >= half && i + 1 < node.keys.len() {
            mid = i.max(1);
            break;
        }
    }

    let mut left_keys = node.keys;
    let mut right_keys = left_keys.split_off(mid);
    let sep_key = right_keys.remove(0);

    let mut left_children = node.children;
    let right_children = left_children.split_off(mid + 1);

    (
        InternalNode {
            keys: left_keys,
            children: left_children,
        },
        sep_key,
        InternalNode {
            keys: right_keys,
            children: right_children,
        },
    )
}

#[inline]
fn child_index_for_key(keys: &[Vec<u8>], key: &[u8]) -> usize {
    // Upper bound: first separator > key, so keys[idx - 1] <= key < keys[idx].
    keys.partition_point(|sep| sep.as_slice() <= key)
}

fn write_leaf_value<F: Disk>(
    pager: &Pager<F>,
    alloc: &mut PageAllocator,
    lsn_seq: u64,
    value: &[u8],
) -> LeafValue {
    if value.len() <= MAX_INLINE_VALUE_SIZE {
        return LeafValue::Inline(value.to_vec());
    }
    let chunks: Vec<&[u8]> = value.chunks(OVERFLOW_CHUNK_CAP).collect();
    let page_ids: Vec<PageId> = (0..chunks.len()).map(|_| alloc.alloc()).collect();
    for (i, chunk) in chunks.iter().enumerate() {
        let next_page = if i + 1 < page_ids.len() {
            page_ids[i + 1]
        } else {
            0
        };
        pager.write_page(
            page_ids[i],
            lsn_seq,
            Arc::new(DecodedPage::Overflow(OverflowPage {
                next_page,
                data: chunk.to_vec(),
            })),
        );
    }
    LeafValue::Overflow {
        total_len: value.len() as u32,
        first_page: page_ids[0],
    }
}

fn materialize_value<F: Disk>(pager: &Pager<F>, val: &LeafValue) -> Result<Vec<u8>> {
    match val {
        LeafValue::Inline(v) => Ok(v.clone()),
        LeafValue::Overflow {
            total_len,
            first_page,
        } => {
            let expected = *total_len as usize;
            if expected > crate::page::MAX_VALUE_SIZE {
                return Err(Error::Corruption(format!(
                    "overflow value total_len {expected} exceeds MAX_VALUE_SIZE"
                )));
            }
            let mut out = Vec::with_capacity(expected);
            let mut seen = std::collections::HashSet::new();
            let mut cur = *first_page;
            while cur != 0 {
                if cur < 2 || !seen.insert(cur) {
                    return Err(Error::Corruption(format!(
                        "invalid or cyclic overflow chain at page {cur}"
                    )));
                }
                let page = pager.read_page(cur)?;
                match page.as_ref() {
                    DecodedPage::Overflow(ov) => {
                        if out.len().saturating_add(ov.data.len()) > expected {
                            return Err(Error::Corruption(
                                "overflow chain exceeds declared total_len".into(),
                            ));
                        }
                        out.extend_from_slice(&ov.data);
                        cur = ov.next_page;
                    }
                    other => {
                        return Err(Error::Corruption(format!(
                            "expected Overflow page at {cur}, found {other:?}"
                        )));
                    }
                }
            }
            if out.len() != expected {
                return Err(Error::Corruption(format!(
                    "overflow value length mismatch: got {}, expected {total_len}",
                    out.len()
                )));
            }
            Ok(out)
        }
    }
}

fn retire_overflow_chain<F: Disk>(
    pager: &Pager<F>,
    alloc: &mut PageAllocator,
    val: &LeafValue,
    lsn_seq: u64,
) -> Result<()> {
    let LeafValue::Overflow { first_page, .. } = val else {
        return Ok(());
    };
    let mut seen = std::collections::HashSet::new();
    let mut cur = *first_page;
    while cur != 0 {
        if cur < 2 || !seen.insert(cur) {
            return Err(Error::Corruption(format!(
                "invalid or cyclic overflow chain at page {cur} while retiring"
            )));
        }
        let page = pager.read_page(cur)?;
        match page.as_ref() {
            DecodedPage::Overflow(ov) => {
                let next = ov.next_page;
                retire_or_recycle(pager, alloc, cur, lsn_seq);
                cur = next;
            }
            other => {
                return Err(Error::Corruption(format!(
                    "expected Overflow page at {cur} while retiring chain, found {other:?}"
                )));
            }
        }
    }
    Ok(())
}
