//! Bounded SIEVE buffer pool (Zhang et al., NSDI '24) for decoded 16 KiB pages.
//!
//! Uses a safe index-based arena doubly-linked list (`#![forbid(unsafe_code)]`)
//! with `O(1)` lookup, `O(1)` insertion at head, and scan-resistant SIEVE hand
//! eviction.

use std::collections::HashMap;
use std::sync::Arc;

use crate::page::{DecodedPage, PageId};

/// Runtime statistics for the SIEVE buffer pool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub entries: usize,
    pub capacity: usize,
}

#[derive(Debug)]
struct Node {
    page_id: PageId,
    page: Arc<DecodedPage>,
    visited: bool,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Bounded in-memory cache of clean, decoded pages using SIEVE eviction.
pub struct SieveCache {
    capacity: usize,
    nodes: Vec<Option<Node>>,
    free_slots: Vec<usize>,
    index: HashMap<PageId, usize>,
    head: Option<usize>,
    tail: Option<usize>,
    hand: Option<usize>,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl SieveCache {
    /// Creates a new SIEVE cache holding at most `capacity` pages.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            nodes: Vec::with_capacity(capacity.min(4096)),
            free_slots: Vec::new(),
            index: HashMap::with_capacity(capacity.min(4096)),
            head: None,
            tail: None,
            hand: None,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    /// Looks up `page_id` in the cache, marking it visited on hit.
    pub fn get(&mut self, page_id: PageId) -> Option<Arc<DecodedPage>> {
        if let Some(&slot) = self.index.get(&page_id) {
            self.hits += 1;
            let node = self.nodes[slot].as_mut().expect("valid cache slot");
            node.visited = true;
            Some(Arc::clone(&node.page))
        } else {
            self.misses += 1;
            None
        }
    }

    /// Inserts or refreshes a decoded page in the cache, evicting one cold page
    /// via the SIEVE hand if at capacity.
    pub fn insert(&mut self, page_id: PageId, page: Arc<DecodedPage>) {
        if self.capacity == 0 {
            return;
        }
        if let Some(&slot) = self.index.get(&page_id) {
            let node = self.nodes[slot].as_mut().expect("valid cache slot");
            node.page = page;
            node.visited = true;
            return;
        }

        if self.index.len() >= self.capacity {
            self.evict_one();
        }

        let slot = self.alloc_slot(Node {
            page_id,
            page,
            visited: false,
            prev: None,
            next: self.head,
        });

        if let Some(old_head) = self.head {
            self.nodes[old_head].as_mut().unwrap().prev = Some(slot);
        } else {
            self.tail = Some(slot);
        }
        self.head = Some(slot);
        self.index.insert(page_id, slot);
    }

    /// Explicitly removes a page from the cache (e.g. if reclaimed or overwritten).
    pub fn remove(&mut self, page_id: PageId) {
        if let Some(slot) = self.index.remove(&page_id) {
            if self.hand == Some(slot) {
                self.hand = self.nodes[slot].as_ref().unwrap().prev;
            }
            self.unlink_and_free(slot);
        }
    }

    /// Clears all entries from the cache (preserving cumulative counters).
    pub fn clear(&mut self) {
        self.nodes.clear();
        self.free_slots.clear();
        self.index.clear();
        self.head = None;
        self.tail = None;
        self.hand = None;
    }

    /// Returns current cache statistics.
    pub fn stats(&self) -> CacheStats {
        CacheStats {
            hits: self.hits,
            misses: self.misses,
            evictions: self.evictions,
            entries: self.index.len(),
            capacity: self.capacity,
        }
    }

    fn alloc_slot(&mut self, node: Node) -> usize {
        if let Some(slot) = self.free_slots.pop() {
            self.nodes[slot] = Some(node);
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(Some(node));
            slot
        }
    }

    fn evict_one(&mut self) {
        let mut cursor = self.hand.or(self.tail);
        let Some(mut idx) = cursor else {
            return;
        };

        loop {
            let visited = self.nodes[idx].as_ref().unwrap().visited;
            if !visited {
                break;
            }
            self.nodes[idx].as_mut().unwrap().visited = false;
            cursor = self.nodes[idx].as_ref().unwrap().prev.or(self.tail);
            idx = cursor.expect("non-empty cache must have tail");
        }

        let prev = self.nodes[idx].as_ref().unwrap().prev;
        let victim_id = self.nodes[idx].as_ref().unwrap().page_id;
        self.hand = prev;
        self.index.remove(&victim_id);
        self.unlink_and_free(idx);
        self.evictions += 1;
    }

    fn unlink_and_free(&mut self, slot: usize) {
        let node = self.nodes[slot].take().expect("valid cache slot");
        match node.prev {
            Some(p) => self.nodes[p].as_mut().unwrap().next = node.next,
            None => self.head = node.next,
        }
        match node.next {
            Some(n) => self.nodes[n].as_mut().unwrap().prev = node.prev,
            None => self.tail = node.prev,
        }
        self.free_slots.push(slot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::LeafNode;

    fn dummy_page() -> Arc<DecodedPage> {
        Arc::new(DecodedPage::Leaf(LeafNode {
            entries: Vec::new(),
        }))
    }

    #[test]
    fn sieve_retains_hot_pages_during_scan() {
        let mut cache = SieveCache::new(3);
        cache.insert(10, dummy_page());
        cache.insert(11, dummy_page());
        cache.insert(12, dummy_page());

        // Touch page 10 so it becomes visited (hot).
        assert!(cache.get(10).is_some());

        // Stream a cold scan of pages 20, 21: hot page 10 must survive!
        cache.insert(20, dummy_page());
        cache.insert(21, dummy_page());

        assert!(cache.get(10).is_some());
        assert_eq!(cache.stats().entries, 3);
        assert_eq!(cache.stats().evictions, 2);
    }
}
