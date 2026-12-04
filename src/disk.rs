//! Sans-I/O storage traits (`Disk`, `Dir`), local filesystem implementation
//! (`FileDir`), and deterministic crash-injecting in-memory simulator (`SimDir`).
//!
//! Every byte `rodedb` reads or writes flows through [`Dir`] and [`Disk`]. This
//! keeps the core engine 100% deterministic under `SimDir` while running with
//! direct positioned I/O (`pread`/`pwrite` via `FileExt`) in production.

use std::collections::BTreeMap;
use std::fs::{self, DirBuilder, File, OpenOptions, TryLockError};
use std::io;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// A single random-access file.
pub trait Disk: Send + Sync {
    /// Reads exactly `buf.len()` bytes starting at `offset`.
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()>;

    /// Writes all of `buf` starting at `offset`, extending the file if needed.
    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()>;

    /// Persists all prior writes on this file to stable storage (`fsync`).
    fn flush(&self) -> io::Result<()>;

    /// Truncates or extends the file to `len` bytes.
    fn set_len(&self, len: u64) -> io::Result<()>;

    /// Current logical file length in bytes.
    fn len(&self) -> io::Result<u64>;

    /// Returns `true` if the file length is zero.
    fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
}

/// A locked database directory owning data and WAL files.
///
/// Creating, renaming, and removing files are guaranteed durable only after
/// [`Dir::sync`] returns `Ok(())`.
pub trait Dir: Clone + Send + Sync + 'static {
    type File: Disk;

    /// Creates a new empty file, replacing any existing file of the same name.
    fn create(&self, name: &str) -> io::Result<Self::File>;

    /// Opens an existing file for reading and writing.
    fn open(&self, name: &str) -> io::Result<Self::File>;

    /// Opens an existing file or creates a new empty one if absent.
    fn open_or_create(&self, name: &str) -> io::Result<Self::File>;

    /// Atomically replaces `to` with `from`.
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;

    /// Removes `name` from the directory.
    fn remove(&self, name: &str) -> io::Result<()>;

    /// Lists file names currently present in the directory.
    fn list(&self) -> io::Result<Vec<String>>;

    /// Persists directory metadata entries (creates, renames, removes).
    fn sync(&self) -> io::Result<()>;

    /// Generates a unique identifier (random in production, seeded in `SimDir`).
    fn new_id(&self) -> io::Result<u64>;
}

// ---------------------------------------------------------------------------
// Production filesystem implementation (`FileDir` / `FileDisk`)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct DirLock(File);

impl Drop for DirLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// An exclusively locked filesystem directory implementing [`Dir`].
#[derive(Debug, Clone)]
pub struct FileDir {
    path: PathBuf,
    _lock: Arc<DirLock>,
}

/// Positioned-I/O file handle implementing [`Disk`].
#[derive(Debug)]
pub struct FileDisk(File);

impl FileDir {
    /// Creates `path` (if missing) with mode `0700` and acquires an exclusive `LOCK`.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let missing: Vec<PathBuf> = path
            .ancestors()
            .take_while(|p| !p.as_os_str().is_empty() && !p.exists())
            .map(Path::to_path_buf)
            .collect();

        let mut builder = DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        builder.mode(0o700);
        builder.create(path)?;

        for created in &missing {
            sync_parent(created)?;
        }
        sync_parent(path)?;

        let mut lock_opts = OpenOptions::new();
        lock_opts.create(true).truncate(false).write(true);
        #[cfg(unix)]
        lock_opts.mode(0o600);
        let lock = lock_opts.open(path.join("LOCK"))?;

        lock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                format!(
                    "{} is already open by another rodedb instance",
                    path.display()
                ),
            ),
            TryLockError::Error(e) => e,
        })?;

        Ok(Self {
            path: path.to_path_buf(),
            _lock: Arc::new(DirLock(lock)),
        })
    }

    /// Returns the filesystem path of this directory.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn sync_parent(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => File::open(p)?.sync_all(),
            Some(_) => File::open(".")?.sync_all(),
            None => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

impl Disk for FileDisk {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.0.read_exact_at(buf, offset)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        self.0.write_all_at(buf, offset)
    }

    fn flush(&self) -> io::Result<()> {
        self.0.sync_data()
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.0.metadata()?.len())
    }
}

impl Dir for FileDir {
    type File = FileDisk;

    fn create(&self, name: &str) -> io::Result<FileDisk> {
        match self.remove(name) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let file = opts.open(self.path.join(name))?;
        Ok(FileDisk(file))
    }

    fn open(&self, name: &str) -> io::Result<FileDisk> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.path.join(name))?;
        Ok(FileDisk(file))
    }

    fn open_or_create(&self, name: &str) -> io::Result<FileDisk> {
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let file = opts.open(self.path.join(name))?;
        Ok(FileDisk(file))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        fs::rename(self.path.join(from), self.path.join(to))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.path.join(name))
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut out = Vec::new();
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            if let Some(name) = entry.file_name().to_str()
                && name != "LOCK"
            {
                out.push(name.to_string());
            }
        }
        out.sort();
        Ok(out)
    }

    fn sync(&self) -> io::Result<()> {
        #[cfg(unix)]
        {
            File::open(&self.path)?.sync_all()
        }
        #[cfg(not(unix))]
        {
            Ok(())
        }
    }

    fn new_id(&self) -> io::Result<u64> {
        let mut buf = [0u8; 8];
        #[cfg(unix)]
        {
            use std::io::Read;
            File::open("/dev/urandom")?.read_exact(&mut buf)?;
        }
        #[cfg(not(unix))]
        {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(1);
            buf = splitmix64(nanos).to_le_bytes();
        }
        let id = u64::from_le_bytes(buf);
        Ok(if id == 0 { 1 } else { id })
    }
}

// ---------------------------------------------------------------------------
// Deterministic crash-injecting simulator (`SimDir` / `SimDisk`)
// ---------------------------------------------------------------------------

/// Cumulative I/O counters recorded by [`SimDir`] for benchmarking and write-amp checks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SimIoStats {
    pub reads: u64,
    pub writes: u64,
    pub flushes: u64,
    pub dir_syncs: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
}

#[derive(Debug, Clone, Default)]
struct SimFileState {
    /// Bytes guaranteed on stable storage (updated only on `flush()`).
    durable: Vec<u8>,
    /// Live working bytes including unflushed writes in the simulated page cache.
    pending: Vec<u8>,
    /// Individual unflushed `(offset, data)` writes for torn-write crash simulation.
    dirty_writes: Vec<(u64, Vec<u8>)>,
    /// Optional unflushed truncation length.
    dirty_len: Option<u64>,
}

#[derive(Debug, Default)]
struct SimDirState {
    /// Directory namespace visible on stable storage (updated on `sync()`).
    durable_files: BTreeMap<String, Arc<Mutex<SimFileState>>>,
    /// Live directory namespace (including unsynced creates/renames/removes).
    pending_files: BTreeMap<String, Arc<Mutex<SimFileState>>>,
    /// Optional fault countdown: when `Some(0)`, writes/flushes fail with `EIO`.
    fail_after_ops: Option<u64>,
    stats: SimIoStats,
}

/// Deterministic in-memory directory implementing [`Dir`] with separate durable
/// vs. unflushed page-cache state, torn-write crash snapshots, and I/O fault injection.
#[derive(Debug, Clone)]
pub struct SimDir {
    state: Arc<Mutex<SimDirState>>,
    id_state: Arc<AtomicU64>,
}

/// Handle to one file inside a [`SimDir`].
#[derive(Debug, Clone)]
pub struct SimDisk {
    file: Arc<Mutex<SimFileState>>,
    dir: Arc<Mutex<SimDirState>>,
}

impl SimDir {
    /// Creates an empty deterministic directory driven by `seed`.
    pub fn new(seed: u64) -> Self {
        Self {
            state: Arc::new(Mutex::new(SimDirState::default())),
            id_state: Arc::new(AtomicU64::new(seed.wrapping_add(0x9e37_79b9_7f4a_7c15))),
        }
    }

    /// Configures a deterministic I/O fault after `remaining_writes` write/flush calls.
    /// Pass `None` to clear fault injection.
    pub fn set_fail_after(&self, remaining_writes: Option<u64>) {
        self.state.lock().unwrap().fail_after_ops = remaining_writes;
    }

    /// Returns cumulative I/O statistics observed by this directory.
    pub fn stats(&self) -> SimIoStats {
        self.state.lock().unwrap().stats
    }

    /// Resets I/O statistics to zero.
    pub fn reset_stats(&self) {
        self.state.lock().unwrap().stats = SimIoStats::default();
    }

    /// Simulates a sudden power loss and returns a fresh post-crash [`SimDir`].
    ///
    /// - Any unsynced directory creates, renames, or removes are lost.
    /// - All `flush()`ed bytes survive intact.
    /// - If `allow_torn_writes` is `true`, a deterministic subset of unflushed
    ///   writes may be partially applied (prefix/sector torn writes) using `crash_seed`,
    ///   testing that CRC32C checksums and dual superblocks reject half-written data.
    pub fn crash_snapshot(&self, crash_seed: u64, allow_torn_writes: bool) -> SimDir {
        let guard = self.state.lock().unwrap();
        let mut rng = crash_seed.wrapping_add(0x517c_c1b7_2722_0a95);

        let mut recovered_files = BTreeMap::new();
        for (name, file_arc) in &guard.durable_files {
            let f = file_arc.lock().unwrap();
            let mut bytes = f.durable.clone();

            if allow_torn_writes && !f.dirty_writes.is_empty() {
                for (offset, payload) in &f.dirty_writes {
                    rng = splitmix64(rng);
                    let mode = rng % 4;
                    match mode {
                        0 => {} // lost completely
                        1 => {
                            // full write landed before power loss
                            apply_bytes(&mut bytes, *offset, payload);
                        }
                        2 => {
                            // torn prefix write (1..payload.len() bytes landed)
                            if !payload.is_empty() {
                                rng = splitmix64(rng);
                                let cut = ((rng as usize) % payload.len()).max(1);
                                apply_bytes(&mut bytes, *offset, &payload[..cut]);
                            }
                        }
                        _ => {
                            // torn single-byte corruption inside the dirty region
                            if !payload.is_empty() {
                                rng = splitmix64(rng);
                                let cut = ((rng as usize) % payload.len()).max(1);
                                let mut torn = payload[..cut].to_vec();
                                let idx = torn.len() - 1;
                                torn[idx] ^= 0x5A;
                                apply_bytes(&mut bytes, *offset, &torn);
                            }
                        }
                    }
                }
            }

            let new_state = Arc::new(Mutex::new(SimFileState {
                durable: bytes.clone(),
                pending: bytes,
                dirty_writes: Vec::new(),
                dirty_len: None,
            }));
            recovered_files.insert(name.clone(), new_state);
        }

        let new_dir = SimDirState {
            durable_files: recovered_files.clone(),
            pending_files: recovered_files,
            fail_after_ops: None,
            stats: SimIoStats::default(),
        };

        SimDir {
            state: Arc::new(Mutex::new(new_dir)),
            id_state: Arc::new(AtomicU64::new(
                self.id_state.load(Ordering::Relaxed).wrapping_add(1),
            )),
        }
    }
}

fn apply_bytes(target: &mut Vec<u8>, offset: u64, data: &[u8]) {
    let start = offset as usize;
    let end = start + data.len();
    if end > target.len() {
        target.resize(end, 0);
    }
    target[start..end].copy_from_slice(data);
}

fn check_fault(dir: &mut SimDirState) -> io::Result<()> {
    if let Some(ref mut rem) = dir.fail_after_ops {
        if *rem == 0 {
            return Err(io::Error::other("injected SimDir I/O fault"));
        }
        *rem -= 1;
    }
    Ok(())
}

impl Disk for SimDisk {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        {
            let mut d = self.dir.lock().unwrap();
            d.stats.reads += 1;
            d.stats.bytes_read += buf.len() as u64;
        }
        let f = self.file.lock().unwrap();
        let start = offset as usize;
        let end = start
            .checked_add(buf.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "offset overflow"))?;
        if end > f.pending.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "read past EOF: requested [{start}..{end}), file len {}",
                    f.pending.len()
                ),
            ));
        }
        buf.copy_from_slice(&f.pending[start..end]);
        Ok(())
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        {
            let mut d = self.dir.lock().unwrap();
            check_fault(&mut d)?;
            d.stats.writes += 1;
            d.stats.bytes_written += buf.len() as u64;
        }
        let mut f = self.file.lock().unwrap();
        apply_bytes(&mut f.pending, offset, buf);
        f.dirty_writes.push((offset, buf.to_vec()));
        Ok(())
    }

    fn flush(&self) -> io::Result<()> {
        {
            let mut d = self.dir.lock().unwrap();
            check_fault(&mut d)?;
            d.stats.flushes += 1;
        }
        let mut f = self.file.lock().unwrap();
        f.durable = f.pending.clone();
        f.dirty_writes.clear();
        f.dirty_len = None;
        Ok(())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        {
            let mut d = self.dir.lock().unwrap();
            check_fault(&mut d)?;
        }
        let mut f = self.file.lock().unwrap();
        f.pending.resize(len as usize, 0);
        f.dirty_len = Some(len);
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.file.lock().unwrap().pending.len() as u64)
    }
}

impl Dir for SimDir {
    type File = SimDisk;

    fn create(&self, name: &str) -> io::Result<SimDisk> {
        let mut d = self.state.lock().unwrap();
        check_fault(&mut d)?;
        let file = Arc::new(Mutex::new(SimFileState::default()));
        d.pending_files.insert(name.to_string(), Arc::clone(&file));
        Ok(SimDisk {
            file,
            dir: Arc::clone(&self.state),
        })
    }

    fn open(&self, name: &str) -> io::Result<SimDisk> {
        let d = self.state.lock().unwrap();
        let file =
            d.pending_files.get(name).cloned().ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, format!("missing {name}"))
            })?;
        Ok(SimDisk {
            file,
            dir: Arc::clone(&self.state),
        })
    }

    fn open_or_create(&self, name: &str) -> io::Result<SimDisk> {
        let mut d = self.state.lock().unwrap();
        if let Some(file) = d.pending_files.get(name).cloned() {
            return Ok(SimDisk {
                file,
                dir: Arc::clone(&self.state),
            });
        }
        check_fault(&mut d)?;
        let file = Arc::new(Mutex::new(SimFileState::default()));
        d.pending_files.insert(name.to_string(), Arc::clone(&file));
        Ok(SimDisk {
            file,
            dir: Arc::clone(&self.state),
        })
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let mut d = self.state.lock().unwrap();
        check_fault(&mut d)?;
        let file = d
            .pending_files
            .remove(from)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("missing {from}")))?;
        d.pending_files.insert(to.to_string(), file);
        Ok(())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut d = self.state.lock().unwrap();
        check_fault(&mut d)?;
        d.pending_files
            .remove(name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("missing {name}")))?;
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let d = self.state.lock().unwrap();
        Ok(d.pending_files.keys().cloned().collect())
    }

    fn sync(&self) -> io::Result<()> {
        let mut d = self.state.lock().unwrap();
        check_fault(&mut d)?;
        d.stats.dir_syncs += 1;
        d.durable_files = d.pending_files.clone();
        Ok(())
    }

    fn new_id(&self) -> io::Result<u64> {
        let prev = self
            .id_state
            .fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
        let id = splitmix64(prev.wrapping_add(0x9e37_79b9_7f4a_7c15));
        Ok(if id == 0 { 1 } else { id })
    }
}

#[inline]
pub(crate) fn splitmix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}
