//! `rodedb` storage engine: wait-free MVCC snapshots, group-committed WAL,
//! automatic CoW superblock checkpointing, and crash recovery.

use std::ops::Bound;
use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use arc_swap::ArcSwap;

use crate::alloc::{PageAllocator, SnapshotTracker};
use crate::btree::{BTreeRangeIter, Pager, btree_apply_batch, btree_get};
use crate::cache::CacheStats;
use crate::disk::{Dir, Disk, FileDir};
use crate::error::{Error, Result};
use crate::page::{PAGE_SIZE, PageId, Superblock};
use crate::wal::{
    RowDelta, WAL_HEADER_SIZE, WriteBatch, encode_record, encode_wal_header, parse_wal_filename,
    recover_wal, wal_filename,
};

const DATA_FILENAME: &str = "data.rode";

/// Configuration options for opening an [`Engine`].
#[derive(Debug, Clone)]
pub struct EngineOptions {
    /// Total memory budget in bytes for the SIEVE page buffer pool (default: 64 MiB).
    pub memory_limit_bytes: usize,
    /// Trigger an automatic CoW superblock checkpoint + WAL rotation once the active
    /// WAL reaches this size in bytes (default: 16 MiB).
    pub checkpoint_wal_bytes: u64,
    /// Maximum number of buffered dirty pages before spilling to `data.rode`
    /// prior to a checkpoint (default: `memory_limit_bytes / (2 * PAGE_SIZE)`).
    pub max_dirty_pages: Option<usize>,
    /// Maximum number of concurrent write requests merged into one group-commit `fsync`.
    pub max_group_commit_batch: usize,
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            memory_limit_bytes: 64 * 1024 * 1024,
            checkpoint_wal_bytes: 16 * 1024 * 1024,
            max_dirty_pages: None,
            max_group_commit_batch: 256,
        }
    }
}

/// Snapshot of runtime engine metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineStats {
    pub committed_seq: u64,
    pub checkpoint_gen: u64,
    pub durable_checkpoint_seq: u64,
    pub entry_count: u64,
    pub next_page_id: PageId,
    pub free_pages: usize,
    pub pending_retire_pages: usize,
    pub active_snapshots: usize,
    pub dirty_pages: usize,
    pub cache: CacheStats,
}

#[derive(Debug, Clone, Copy)]
struct PublishedState {
    seq: u64,
    root_page: PageId,
    entry_count: u64,
}

/// Immutable, wait-free MVCC reader snapshot pinned in the epoch tracker.
///
/// Readers never block writers and writers never block readers. Dropping the
/// snapshot unpins its `seq` so superseded CoW pages can be reclaimed.
pub struct StoreSnapshot<D: Dir> {
    pager: Arc<Pager<D::File>>,
    tracker: Arc<SnapshotTracker>,
    seq: u64,
    root_page: PageId,
    entry_count: u64,
}

impl<D: Dir> StoreSnapshot<D> {
    /// Sequence number of this consistent snapshot.
    #[inline]
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Approximate/exact count of live keys in this snapshot.
    #[inline]
    pub fn entry_count(&self) -> u64 {
        self.entry_count
    }

    /// Point lookup by key against this snapshot.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        btree_get(&self.pager, self.root_page, key)
    }

    /// Ordered range scan over `[start, end]` against this snapshot.
    pub fn scan<'a>(
        &'a self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<BTreeRangeIter<'a, D::File>> {
        BTreeRangeIter::new(&self.pager, self.root_page, start, end)
    }
}

impl<D: Dir> Clone for StoreSnapshot<D> {
    fn clone(&self) -> Self {
        self.tracker.pin(self.seq);
        StoreSnapshot {
            pager: Arc::clone(&self.pager),
            tracker: Arc::clone(&self.tracker),
            seq: self.seq,
            root_page: self.root_page,
            entry_count: self.entry_count,
        }
    }
}

impl<D: Dir> Drop for StoreSnapshot<D> {
    fn drop(&mut self) {
        self.tracker.unpin(self.seq);
    }
}

enum WriterCmd {
    Commit {
        batch: WriteBatch,
        reply: Sender<Result<u64>>,
    },
    Checkpoint {
        reply: Sender<Result<u64>>,
    },
    Stats {
        reply: Sender<EngineStats>,
    },
    Shutdown {
        checkpoint: bool,
        reply: Sender<Result<()>>,
    },
}

/// Durable, larger-than-RAM CoW paged B+-tree storage engine.
pub struct Engine<D: Dir> {
    pager: Arc<Pager<D::File>>,
    published: Arc<ArcSwap<PublishedState>>,
    tracker: Arc<SnapshotTracker>,
    tx: Mutex<Option<Sender<WriterCmd>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl Engine<FileDir> {
    /// Opens or creates a `rodedb` database at `path` on the local filesystem.
    pub fn open(path: impl AsRef<Path>, opts: EngineOptions) -> Result<Self> {
        let dir = FileDir::open(path)?;
        Self::open_dir(dir, opts)
    }
}

impl<D: Dir> Engine<D> {
    /// Opens or creates a `rodedb` database over any sans-I/O [`Dir`] (`FileDir` or `SimDir`).
    pub fn open_dir(dir: D, opts: EngineOptions) -> Result<Self> {
        if opts.memory_limit_bytes < PAGE_SIZE {
            return Err(Error::InvalidConfig(format!(
                "memory_limit_bytes must be at least one page ({PAGE_SIZE} bytes)"
            )));
        }

        let cache_pages = (opts.memory_limit_bytes / PAGE_SIZE).max(4);
        let max_dirty_pages = opts
            .max_dirty_pages
            .unwrap_or_else(|| (cache_pages / 2).max(16));

        let data_file = Arc::new(dir.open_or_create(DATA_FILENAME)?);
        let pager = Arc::new(Pager::new(
            Arc::clone(&data_file),
            cache_pages,
            max_dirty_pages,
        ));

        let (superblock, mut alloc, old_freelist_pages, wal_file) =
            match pager.load_latest_superblock()? {
                None => {
                    // Brand-new database: initialize superblock + initial WAL + sync dir.
                    let db_id = dir.new_id()?;
                    let sb = Superblock::initial(db_id);

                    let wf = dir.create(&wal_filename(sb.wal_gen))?;
                    let wal_hdr = encode_wal_header(sb.db_id, sb.wal_gen);
                    wf.write_at(0, &wal_hdr)?;
                    wf.flush()?;
                    dir.sync()?;

                    pager.write_superblock(&sb)?;
                    dir.sync()?;

                    let alloc = PageAllocator::new(sb.next_page_id, Vec::new());
                    (sb, alloc, Vec::new(), wf)
                }
                Some(sb) => {
                    let (free_ids, freelist_chain_pages) = pager.load_freelist(sb.freelist_root)?;
                    let alloc = PageAllocator::new(sb.next_page_id, free_ids);

                    let wname = wal_filename(sb.wal_gen);
                    let wf = match dir.open(&wname) {
                        Ok(f) => f,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            // Crash happened right after superblock flush before WAL creation
                            // or empty WAL creation wasn't synced: initialize empty WAL for this gen.
                            let f = dir.create(&wname)?;
                            let hdr = encode_wal_header(sb.db_id, sb.wal_gen);
                            f.write_at(0, &hdr)?;
                            f.flush()?;
                            dir.sync()?;
                            f
                        }
                        Err(e) => return Err(e.into()),
                    };

                    (sb, alloc, freelist_chain_pages, wf)
                }
            };

        let mut head_seq = superblock.committed_seq;
        let mut working_root = superblock.root_page;
        let mut entry_count = superblock.entry_count;

        // Replay committed logical WAL records past `superblock.committed_seq`.
        let recovery = recover_wal(&wal_file, superblock.db_id, superblock.wal_gen)?;
        for rec in recovery.records {
            if rec.seq <= head_seq {
                continue;
            }
            if rec.seq != head_seq + 1 {
                return Err(Error::Corruption(format!(
                    "non-contiguous WAL seq: expected {}, found {}",
                    head_seq + 1,
                    rec.seq
                )));
            }
            let (new_root, delta) =
                btree_apply_batch(&pager, &mut alloc, working_root, rec.seq, &rec.ops)?;
            working_root = new_root;
            head_seq = rec.seq;
            entry_count = (entry_count as i64 + delta).max(0) as u64;
            let reclaimed = alloc.reclaim(superblock.committed_seq, head_seq);
            pager.discard_reclaimed(&reclaimed);
            pager.maybe_spill_dirty()?;
        }

        // Truncate any torn/unflushed tail bytes so subsequent appends align cleanly.
        if recovery.had_torn_tail || wal_file.len()? != recovery.valid_len {
            wal_file.set_len(recovery.valid_len)?;
            wal_file.flush()?;
        }
        let wal_offset = recovery.valid_len;

        // Clean up any stale WAL files from earlier generations left behind by a crash.
        if let Ok(names) = dir.list() {
            let mut removed_any = false;
            for name in names {
                if let Some(gen_num) = parse_wal_filename(&name)
                    && gen_num < superblock.wal_gen
                {
                    let _ = dir.remove(&name);
                    removed_any = true;
                }
            }
            if removed_any {
                let _ = dir.sync();
            }
        }

        let published = Arc::new(ArcSwap::from_pointee(PublishedState {
            seq: head_seq,
            root_page: working_root,
            entry_count,
        }));
        let tracker = Arc::new(SnapshotTracker::new());

        let (tx, rx) = mpsc::channel();
        let state = WriterState {
            dir,
            pager: Arc::clone(&pager),
            published: Arc::clone(&published),
            tracker: Arc::clone(&tracker),
            superblock,
            alloc,
            active_freelist_pages: old_freelist_pages,
            wal_file,
            wal_offset,
            head_seq,
            working_root,
            entry_count,
            opts,
            halted: false,
        };

        let worker = thread::Builder::new()
            .name("rodedb-writer".into())
            .spawn(move || writer_loop(state, rx))?;

        Ok(Self {
            pager,
            published,
            tracker,
            tx: Mutex::new(Some(tx)),
            worker: Mutex::new(Some(worker)),
        })
    }

    /// Acquires an immutable, wait-free MVCC reader snapshot at the latest committed `seq`.
    pub fn snapshot(&self) -> StoreSnapshot<D> {
        // Loop once to guarantee we pin the exact `seq` we load so a concurrent
        // checkpoint cannot reclaim pages between load and pin.
        loop {
            let snap = **self.published.load();
            self.tracker.pin(snap.seq);
            let check = **self.published.load();
            if check.seq == snap.seq {
                return StoreSnapshot {
                    pager: Arc::clone(&self.pager),
                    tracker: Arc::clone(&self.tracker),
                    seq: snap.seq,
                    root_page: snap.root_page,
                    entry_count: snap.entry_count,
                };
            }
            self.tracker.unpin(snap.seq);
        }
    }

    /// Convenience point read against the latest committed state.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.snapshot().get(key)
    }

    /// Atomically commits a [`WriteBatch`] (group-committed to the WAL and
    /// published wait-free to readers). Returns the assigned commit `seq`.
    pub fn commit(&self, batch: WriteBatch) -> Result<u64> {
        if batch.is_empty() {
            return Ok(self.published.load().seq);
        }
        let (reply_tx, reply_rx) = mpsc::channel();
        self.send_cmd(WriterCmd::Commit {
            batch,
            reply: reply_tx,
        })?;
        reply_rx.recv().map_err(|_| Error::Closed)?
    }

    /// Convenience single-key put.
    pub fn put(&self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Result<u64> {
        let mut batch = WriteBatch::new();
        batch.put(key, value);
        self.commit(batch)
    }

    /// Convenience single-key delete.
    pub fn delete(&self, key: impl Into<Vec<u8>>) -> Result<u64> {
        let mut batch = WriteBatch::new();
        batch.delete(key);
        self.commit(batch)
    }

    /// Forces a durable CoW superblock checkpoint and WAL rotation right now.
    /// Returns the new `checkpoint_gen`.
    pub fn checkpoint(&self) -> Result<u64> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.send_cmd(WriterCmd::Checkpoint { reply: reply_tx })?;
        reply_rx.recv().map_err(|_| Error::Closed)?
    }

    /// Returns current engine, allocator, and SIEVE buffer pool statistics.
    pub fn stats(&self) -> Result<EngineStats> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.send_cmd(WriterCmd::Stats { reply: reply_tx })?;
        reply_rx.recv().map_err(|_| Error::Closed)
    }

    /// Cleanly checkpoints state and shuts down the writer thread.
    pub fn close(self) -> Result<()> {
        let tx = self.tx.lock().unwrap().take();
        if let Some(tx) = tx {
            let (reply_tx, reply_rx) = mpsc::channel();
            let _ = tx.send(WriterCmd::Shutdown {
                checkpoint: true,
                reply: reply_tx,
            });
            let res = reply_rx.recv().map_err(|_| Error::Closed)?;
            if let Some(handle) = self.worker.lock().unwrap().take() {
                let _ = handle.join();
            }
            return res;
        }
        Ok(())
    }

    fn send_cmd(&self, cmd: WriterCmd) -> Result<()> {
        let guard = self.tx.lock().unwrap();
        let Some(tx) = guard.as_ref() else {
            return Err(Error::Closed);
        };
        tx.send(cmd).map_err(|_| Error::Closed)
    }
}

impl<D: Dir> Drop for Engine<D> {
    fn drop(&mut self) {
        let tx = self.tx.lock().unwrap().take();
        if let Some(tx) = tx {
            let (reply_tx, reply_rx) = mpsc::channel();
            let _ = tx.send(WriterCmd::Shutdown {
                checkpoint: false,
                reply: reply_tx,
            });
            let _ = reply_rx.recv();
        }
        if let Some(handle) = self.worker.lock().unwrap().take() {
            let _ = handle.join();
        }
    }
}

// ---------------------------------------------------------------------------
// Dedicated group-commit writer + checkpoint loop
// ---------------------------------------------------------------------------

struct WriterState<D: Dir> {
    dir: D,
    pager: Arc<Pager<D::File>>,
    published: Arc<ArcSwap<PublishedState>>,
    tracker: Arc<SnapshotTracker>,
    superblock: Superblock,
    alloc: PageAllocator,
    active_freelist_pages: Vec<PageId>,
    wal_file: D::File,
    wal_offset: u64,
    head_seq: u64,
    working_root: PageId,
    entry_count: u64,
    opts: EngineOptions,
    halted: bool,
}

impl<D: Dir> WriterState<D> {
    fn handle_commit_group(&mut self, commits: Vec<(WriteBatch, Sender<Result<u64>>)>) {
        if self.halted {
            for (_, reply) in commits {
                let _ = reply.send(Err(Error::Closed));
            }
            return;
        }

        // Reclaim any pages now safely past both durable checkpoint and active readers.
        let oldest = self.tracker.oldest_active_seq(self.head_seq);
        let reclaimed = self.alloc.reclaim(self.superblock.committed_seq, oldest);
        self.pager.discard_reclaimed(&reclaimed);

        // Pre-validate key/value limits before mutating state so invalid batches
        // fail cleanly without aborting valid peers in the same group commit.
        let mut wal_buf = Vec::new();
        let mut valid: Vec<(u64, WriteBatch, Sender<Result<u64>>)> =
            Vec::with_capacity(commits.len());
        let mut next_seq = self.head_seq;

        for (batch, reply) in commits {
            if let Err(e) = validate_batch(&batch) {
                let _ = reply.send(Err(e));
                continue;
            }
            next_seq += 1;
            encode_record(next_seq, &batch.ops, &mut wal_buf);
            valid.push((next_seq, batch, reply));
        }

        if valid.is_empty() {
            return;
        }

        // 1. Group-commit all valid batches to WAL in one write + one fsync!
        if let Err(e) = self.wal_file.write_at(self.wal_offset, &wal_buf) {
            self.halted = true;
            for (_, _, reply) in valid {
                let _ = reply.send(Err(Error::Io(std::io::Error::new(e.kind(), e.to_string()))));
            }
            return;
        }
        if let Err(e) = self.wal_file.flush() {
            self.halted = true;
            for (_, _, reply) in valid {
                let _ = reply.send(Err(Error::Io(std::io::Error::new(e.kind(), e.to_string()))));
            }
            return;
        }
        self.wal_offset += wal_buf.len() as u64;

        // 2. Apply committed batches to the CoW paged B+-tree and publish atomically.
        for (seq, batch, reply) in valid {
            match btree_apply_batch(
                &self.pager,
                &mut self.alloc,
                self.working_root,
                seq,
                &batch.ops,
            ) {
                Ok((new_root, delta)) => {
                    self.working_root = new_root;
                    self.head_seq = seq;
                    self.entry_count = (self.entry_count as i64 + delta).max(0) as u64;
                    self.published.store(Arc::new(PublishedState {
                        seq: self.head_seq,
                        root_page: self.working_root,
                        entry_count: self.entry_count,
                    }));
                    let _ = reply.send(Ok(seq));
                }
                Err(e) => {
                    self.halted = true;
                    let _ = reply.send(Err(e));
                    return;
                }
            }
        }

        // 3. Immediately drop any newly-superseded ephemeral dirty pages before
        // checking the dirty spill threshold, then checkpoint if WAL exceeded threshold.
        let oldest = self.tracker.oldest_active_seq(self.head_seq);
        let reclaimed = self.alloc.reclaim(self.superblock.committed_seq, oldest);
        self.pager.discard_reclaimed(&reclaimed);
        if self.pager.maybe_spill_dirty().is_err() {
            self.halted = true;
            return;
        }
        if self.wal_offset >= self.opts.checkpoint_wal_bytes && self.do_checkpoint().is_err() {
            self.halted = true;
        }
    }

    /// 5-step crash-safe CoW superblock checkpoint + WAL rotation protocol.
    fn do_checkpoint(&mut self) -> Result<u64> {
        if self.halted {
            return Err(Error::Closed);
        }

        let checkpoint_seq = self.head_seq;
        let new_gen = self.superblock.checkpoint_gen + 1;
        let new_wal_gen = self.superblock.wal_gen + 1;

        // Retire the previous checkpoint's freelist chain pages at `checkpoint_seq`
        // (they remain untouched until this new superblock is durable).
        let old_freelist = std::mem::take(&mut self.active_freelist_pages);
        self.alloc.retire_all(old_freelist, checkpoint_seq);

        // Persist the new freelist chain into brand-new pages.
        let (freelist_root, new_freelist_pages) = self
            .pager
            .write_freelist_for_checkpoint(&mut self.alloc, checkpoint_seq)?;

        // Step 1: Flush and fsync all dirty data + freelist pages to `data.rode`.
        self.pager.flush_dirty(true)?;

        // Step 2: Create and fsync the next WAL generation BEFORE flipping superblock,
        // so recovery after a crash right after Step 3 always finds `wal-<new_wal_gen>`.
        let new_wal_name = wal_filename(new_wal_gen);
        let new_wal = self.dir.create(&new_wal_name)?;
        let wal_hdr = encode_wal_header(self.superblock.db_id, new_wal_gen);
        new_wal.write_at(0, &wal_hdr)?;
        new_wal.flush()?;
        self.dir.sync()?;

        // Step 3: Write and fsync the alternating superblock slot (`new_gen % 2`).
        let new_sb = Superblock {
            db_id: self.superblock.db_id,
            checkpoint_gen: new_gen,
            committed_seq: checkpoint_seq,
            root_page: self.working_root,
            next_page_id: self.alloc.next_page_id(),
            freelist_root,
            wal_gen: new_wal_gen,
            entry_count: self.entry_count,
        };
        self.pager.write_superblock(&new_sb)?;

        // Step 4: Switch live state to the new superblock & WAL, and reclaim eligible pages.
        let old_wal_name = wal_filename(self.superblock.wal_gen);
        self.superblock = new_sb;
        self.active_freelist_pages = new_freelist_pages;
        self.wal_file = new_wal;
        self.wal_offset = WAL_HEADER_SIZE as u64;
        self.alloc.on_checkpoint_durable();

        let oldest = self.tracker.oldest_active_seq(self.head_seq);
        let reclaimed = self.alloc.reclaim(self.superblock.committed_seq, oldest);
        self.pager.discard_reclaimed(&reclaimed);

        // Step 5: Remove the superseded WAL file (best-effort cleanup).
        let _ = self.dir.remove(&old_wal_name);
        let _ = self.dir.sync();

        Ok(new_gen)
    }

    fn current_stats(&self) -> EngineStats {
        EngineStats {
            committed_seq: self.head_seq,
            checkpoint_gen: self.superblock.checkpoint_gen,
            durable_checkpoint_seq: self.superblock.committed_seq,
            entry_count: self.entry_count,
            next_page_id: self.alloc.next_page_id(),
            free_pages: self.alloc.free_count(),
            pending_retire_pages: self.alloc.pending_retire_count(),
            active_snapshots: self.tracker.active_count(),
            dirty_pages: self.pager.dirty_count(),
            cache: self.pager.cache_stats(),
        }
    }
}

fn validate_batch(batch: &WriteBatch) -> Result<()> {
    use crate::page::{MAX_KEY_SIZE, MAX_VALUE_SIZE};
    /// Maximum encoded WAL payload size per batch (1 GiB, well below u32::MAX).
    const MAX_BATCH_ENCODED_BYTES: usize = 1 << 30;
    let mut total_bytes = 16usize;
    for op in &batch.ops {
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
                total_bytes = total_bytes.saturating_add(9 + key.len() + value.len());
            }
            RowDelta::Delete { key } => {
                if key.len() > MAX_KEY_SIZE {
                    return Err(Error::KeyTooLarge {
                        len: key.len(),
                        max: MAX_KEY_SIZE,
                    });
                }
                total_bytes = total_bytes.saturating_add(5 + key.len());
            }
        }
        if total_bytes > MAX_BATCH_ENCODED_BYTES {
            return Err(Error::ValueTooLarge {
                len: total_bytes,
                max: MAX_BATCH_ENCODED_BYTES,
            });
        }
    }
    Ok(())
}

fn writer_loop<D: Dir>(mut state: WriterState<D>, rx: Receiver<WriterCmd>) {
    let mut pending_cmd: Option<WriterCmd> = None;

    loop {
        let first = match pending_cmd.take() {
            Some(cmd) => cmd,
            None => match rx.recv() {
                Ok(cmd) => cmd,
                Err(_) => break,
            },
        };

        match first {
            WriterCmd::Commit { batch, reply } => {
                let mut group = Vec::with_capacity(state.opts.max_group_commit_batch.min(64));
                group.push((batch, reply));
                while group.len() < state.opts.max_group_commit_batch {
                    match rx.try_recv() {
                        Ok(WriterCmd::Commit { batch, reply }) => group.push((batch, reply)),
                        Ok(other) => {
                            pending_cmd = Some(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                state.handle_commit_group(group);
            }
            WriterCmd::Checkpoint { reply } => {
                let res = state.do_checkpoint();
                if res.is_err() {
                    state.halted = true;
                }
                let _ = reply.send(res);
            }
            WriterCmd::Stats { reply } => {
                let _ = reply.send(state.current_stats());
            }
            WriterCmd::Shutdown { checkpoint, reply } => {
                let res = if checkpoint && !state.halted {
                    state.do_checkpoint().map(|_| ())
                } else {
                    Ok(())
                };
                let _ = reply.send(res);
                break;
            }
        }
    }
}
