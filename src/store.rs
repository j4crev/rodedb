//! Relational + JSONB [`Store`] with composite indexes, online schema epochs,
//! read-your-own-writes `Tx` overlays, Serializable Snapshot Isolation (SSI)
//! precision predicate OCC, write-capable shadow overlays, and live change feeds.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Bound;
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};

use arc_swap::ArcSwap;

use crate::disk::{Dir, FileDir};
use crate::engine::{Engine, EngineOptions, EngineStats, StoreSnapshot};
use crate::error::{Error, Result};
use crate::key::{
    SortDir, Value, encode_key_tuple, index_key_prefix, prefix_end_bound, table_key_prefix,
};
use crate::predicate::{
    ChangeHub, ChangeSubscription, IndexRangeDep, ReadSet, RowChange, RowChangeKind,
    StoreChangeEvent,
};
use crate::repl::{ReplicationFrame, decode_snapshot, encode_snapshot};
use crate::schema::{
    Catalog, ColumnDef, IndexDef, IndexKind, Row, TableBuilder, TableSchema, catalog_key,
    raft_applied_key, watermark_key,
};
use crate::search::{
    FtsMeta, QuantizedVector, bm25_term_score, fts_doclen_key, fts_meta_key, fts_posting_key,
    fts_term_prefix, tokenize_query, tokenize_with_tf, value_to_f32_vec, vector_entry_key,
    vector_index_prefix,
};
use crate::sql::{
    PreparedQuery, QueryResult, Statement, execute_prepared, parse_sql_script,
    planner::{sql_col_to_col_def, table_builder_from_ast},
    prepare_query,
};
use crate::wal::{RowDelta, WriteBatch};

const DEFAULT_COMMIT_HISTORY: usize = 4096;
const DEFAULT_MAX_RETRIES: usize = 16;

type PlanCache = Arc<RwLock<HashMap<(u64, String), Arc<PreparedQuery>>>>;

#[derive(Debug, Clone)]
struct VersionedCatalog {
    /// Monotonic catalog schema version (incremented on every DDL op).
    version: u64,
    /// `Engine` commit sequence at which this catalog became visible.
    seq: u64,
    catalog: Catalog,
}

#[derive(Debug, Clone)]
struct CommittedWriteSet {
    seq: u64,
    touched_keys: Vec<Vec<u8>>,
}

struct CommitValidatorState {
    catalog_version: u64,
    /// Bounded ring buffer of recent commits for SSI predicate OCC validation.
    history: VecDeque<CommittedWriteSet>,
    /// Oldest `read_seq` for which `history` has complete coverage.
    min_valid_read_seq: u64,
    max_history: usize,
}

/// High-level relational + JSONB embedded database built over `rodedb`'s
/// CoW paged B+-tree [`Engine`].
pub struct Store<D: Dir> {
    engine: Arc<Engine<D>>,
    catalog: Arc<ArcSwap<VersionedCatalog>>,
    validator: Arc<Mutex<CommitValidatorState>>,
    changes: Arc<ChangeHub>,
    plan_cache: PlanCache,
}

impl Store<FileDir> {
    /// Opens or creates a `rodedb` [`Store`] on the local filesystem.
    pub fn open(path: impl AsRef<Path>, opts: EngineOptions) -> Result<Self> {
        let dir = FileDir::open(path)?;
        Self::open_dir(dir, opts)
    }
}

impl<D: Dir> Store<D> {
    /// Opens or creates a `rodedb` [`Store`] over any sans-I/O [`Dir`] (`FileDir` or `SimDir`).
    pub fn open_dir(dir: D, opts: EngineOptions) -> Result<Self> {
        let engine = Arc::new(Engine::open_dir(dir, opts)?);
        let snap = engine.snapshot();
        let seq = snap.seq();
        let cat = match snap.get(&catalog_key())? {
            Some(bytes) => Catalog::decode(&bytes)?,
            None => Catalog::new(),
        };
        drop(snap);

        Ok(Self {
            engine,
            catalog: Arc::new(ArcSwap::from_pointee(VersionedCatalog {
                version: 1,
                seq,
                catalog: cat,
            })),
            validator: Arc::new(Mutex::new(CommitValidatorState {
                catalog_version: 1,
                history: VecDeque::with_capacity(256),
                min_valid_read_seq: seq,
                max_history: DEFAULT_COMMIT_HISTORY,
            })),
            changes: Arc::new(ChangeHub::new()),
            plan_cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    /// Returns a snapshot of the current schema [`Catalog`].
    pub fn catalog(&self) -> Catalog {
        self.catalog.load().catalog.clone()
    }

    /// Creates a new table durably in the catalog.
    pub fn create_table(&self, builder: TableBuilder) -> Result<TableSchema> {
        let mut val_guard = self.validator.lock().unwrap();
        let cur = self.catalog.load();
        let mut next_cat = cur.catalog.clone();
        let schema = next_cat.create_table(builder)?.clone();

        let mut wb = WriteBatch::new();
        wb.put(catalog_key(), next_cat.encode());
        let seq = self.engine.commit(wb)?;

        let next_ver = val_guard.catalog_version + 1;
        val_guard.catalog_version = next_ver;
        val_guard.record_commit(seq, vec![catalog_key()]);
        self.catalog.store(Arc::new(VersionedCatalog {
            version: next_ver,
            seq,
            catalog: next_cat,
        }));
        Ok(schema)
    }

    /// Online `O(1)` additive schema evolution: appends a nullable or defaulted column
    /// and bumps `schema_epoch` without rewriting existing rows.
    pub fn add_column(&self, table_name: &str, col: ColumnDef) -> Result<u16> {
        let mut val_guard = self.validator.lock().unwrap();
        let cur = self.catalog.load();
        let mut next_cat = cur.catalog.clone();
        let new_epoch = next_cat.add_column(table_name, col)?;

        let mut wb = WriteBatch::new();
        wb.put(catalog_key(), next_cat.encode());
        let seq = self.engine.commit(wb)?;

        let next_ver = val_guard.catalog_version + 1;
        val_guard.catalog_version = next_ver;
        val_guard.record_commit(seq, vec![catalog_key()]);
        self.catalog.store(Arc::new(VersionedCatalog {
            version: next_ver,
            seq,
            catalog: next_cat,
        }));
        Ok(new_epoch)
    }

    /// Creates a new secondary B+-tree index on `table_name` and atomically backfills all existing rows.
    pub fn create_index(
        &self,
        table_name: &str,
        index_name: impl Into<String>,
        cols: &[(&str, SortDir)],
        unique: bool,
    ) -> Result<IndexDef> {
        self.create_typed_index(table_name, index_name, cols, IndexKind::BTree { unique })
    }

    /// Creates a B+-tree, BM25 Full-Text, or Quantized Vector index and atomically backfills existing rows.
    pub fn create_typed_index(
        &self,
        table_name: &str,
        index_name: impl Into<String>,
        cols: &[(&str, SortDir)],
        kind: IndexKind,
    ) -> Result<IndexDef> {
        let mut val_guard = self.validator.lock().unwrap();
        let cur = self.catalog.load();
        let mut next_cat = cur.catalog.clone();
        let idx_def = next_cat.add_typed_index(table_name, index_name, cols, kind)?;
        let table = next_cat.table(table_name)?.clone();

        // Backfill existing rows from a consistent snapshot under `validator` lock.
        let snap = self.engine.snapshot();
        let prefix = table_key_prefix(table.id);
        let end = prefix_end_bound(&prefix);
        let mut wb = WriteBatch::new();
        let mut touched = vec![catalog_key()];
        let mut seen_unique = std::collections::HashSet::new();
        let mut fts_meta = FtsMeta::default();

        for item in snap.scan(Bound::Included(prefix.as_slice()), bound_as_ref(&end))? {
            let (raw_pk, raw_row) = item?;
            let pk_tuple = &raw_pk[5..];
            let row = table.decode_row(&raw_row)?;

            match idx_def.kind {
                IndexKind::BTree { unique } => {
                    let idx_key =
                        table.encode_index_key_for_row(&idx_def, &row.values, pk_tuple)?;
                    if unique && !seen_unique.insert(idx_key.clone()) {
                        return Err(Error::UniqueViolation {
                            table: table.name.clone(),
                            index: idx_def.name.clone(),
                        });
                    }
                    touched.push(idx_key.clone());
                    wb.put(idx_key, pk_tuple.to_vec());
                }
                IndexKind::FullText => {
                    let cidx = idx_def.columns[0].col_idx;
                    if let Value::Text(ref txt) = row.values[cidx] {
                        let (tf_map, doc_len) = tokenize_with_tf(txt);
                        if doc_len > 0 {
                            fts_meta.doc_count += 1;
                            fts_meta.total_tokens += doc_len as u64;
                            let dl_k = fts_doclen_key(table.id, idx_def.id, pk_tuple);
                            touched.push(dl_k.clone());
                            wb.put(dl_k, doc_len.to_le_bytes().to_vec());
                            for (tok, tf) in tf_map {
                                let pk_k = fts_posting_key(table.id, idx_def.id, &tok, pk_tuple);
                                touched.push(pk_k.clone());
                                wb.put(pk_k, tf.to_le_bytes().to_vec());
                            }
                        }
                    }
                }
                IndexKind::Vector { dim, .. } => {
                    let cidx = idx_def.columns[0].col_idx;
                    if let Some(vec_f32) = value_to_f32_vec(&row.values[cidx])? {
                        if dim > 0 && vec_f32.len() != dim as usize {
                            return Err(Error::Schema(format!(
                                "vector length {} != index `{}` dimension {dim}",
                                vec_f32.len(),
                                idx_def.name
                            )));
                        }
                        let qv = QuantizedVector::quantize(&vec_f32)?;
                        let vk = vector_entry_key(table.id, idx_def.id, pk_tuple);
                        touched.push(vk.clone());
                        wb.put(vk, qv.encode());
                    }
                }
            }
        }
        drop(snap);

        if matches!(idx_def.kind, IndexKind::FullText) {
            let mk = fts_meta_key(table.id, idx_def.id);
            touched.push(mk.clone());
            wb.put(mk, fts_meta.encode());
        }

        wb.put(catalog_key(), next_cat.encode());
        let seq = self.engine.commit(wb)?;

        let next_ver = val_guard.catalog_version + 1;
        val_guard.catalog_version = next_ver;
        val_guard.record_commit(seq, touched);
        self.catalog.store(Arc::new(VersionedCatalog {
            version: next_ver,
            seq,
            catalog: next_cat,
        }));
        Ok(idx_def)
    }

    /// Executes a SQL DDL script (`CREATE TABLE`, `ALTER TABLE ADD COLUMN`, `CREATE [UNIQUE|FULLTEXT|VECTOR] INDEX`).
    pub fn exec_ddl(&self, sql: &str) -> Result<()> {
        let stmts = parse_sql_script(sql)?;
        for stmt in stmts {
            match stmt {
                Statement::CreateTable(ct) => {
                    if ct.if_not_exists && self.catalog().tables.contains_key(&ct.name) {
                        continue;
                    }
                    let builder = table_builder_from_ast(&ct)?;
                    self.create_table(builder)?;
                }
                Statement::AlterTableAddColumn(al) => {
                    let col = sql_col_to_col_def(&al.column)?;
                    self.add_column(&al.table, col)?;
                }
                Statement::CreateIndex(ci) => {
                    if ci.if_not_exists
                        && self
                            .catalog()
                            .table(&ci.table)
                            .ok()
                            .and_then(|t| t.index_by_name(&ci.name))
                            .is_some()
                    {
                        continue;
                    }
                    let cols: Vec<(&str, SortDir)> =
                        ci.columns.iter().map(|(c, d)| (c.as_str(), *d)).collect();
                    self.create_typed_index(&ci.table, &ci.name, &cols, ci.kind)?;
                }
                other => {
                    return Err(Error::Schema(format!(
                        "exec_ddl() only accepts DDL statements, found {other:?}"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Reads a named durable projection watermark (e.g. `"dimedb_applied_seq"`), defaulting to `0`.
    pub fn get_watermark(&self, name: &str) -> Result<u64> {
        let snap = self.engine.snapshot();
        match snap.get(&watermark_key(name))? {
            Some(bytes) if bytes.len() == 8 => Ok(u64::from_le_bytes(bytes.try_into().unwrap())),
            Some(_) => Err(Error::Corruption(format!("corrupt watermark `{name}`"))),
            None => Ok(0),
        }
    }

    /// Returns the highest Raft log index durably applied via [`Store::apply_replication_frame`].
    pub fn last_applied_raft_index(&self) -> Result<u64> {
        let snap = self.engine.snapshot();
        match snap.get(&raft_applied_key())? {
            Some(bytes) if bytes.len() == 8 => Ok(u64::from_le_bytes(bytes.try_into().unwrap())),
            Some(_) => Err(Error::Corruption("corrupt raft_idx metadata".into())),
            None => Ok(0),
        }
    }

    /// Prepares a deterministic [`ReplicationFrame`] for a DDL script without committing locally
    /// (for Single-Cluster Mode Raft leaders proposing DDL across the cluster).
    pub fn prepare_ddl_frame(&self, sql: &str) -> Result<Vec<u8>> {
        let stmts = parse_sql_script(sql)?;
        let cur = self.catalog.load();
        let mut next_cat = cur.catalog.clone();
        let mut ops = Vec::new();
        let snap = self.engine.snapshot();

        for stmt in stmts {
            match stmt {
                Statement::CreateTable(ct) => {
                    if ct.if_not_exists && next_cat.tables.contains_key(&ct.name) {
                        continue;
                    }
                    next_cat.create_table(table_builder_from_ast(&ct)?)?;
                }
                Statement::AlterTableAddColumn(al) => {
                    next_cat.add_column(&al.table, sql_col_to_col_def(&al.column)?)?;
                }
                Statement::CreateIndex(ci) => {
                    if ci.if_not_exists
                        && next_cat
                            .table(&ci.table)
                            .ok()
                            .and_then(|t| t.index_by_name(&ci.name))
                            .is_some()
                    {
                        continue;
                    }
                    let cols: Vec<(&str, SortDir)> =
                        ci.columns.iter().map(|(c, d)| (c.as_str(), *d)).collect();
                    let idx_def = next_cat.add_typed_index(&ci.table, &ci.name, &cols, ci.kind)?;
                    let table = next_cat.table(&ci.table)?.clone();
                    let prefix = table_key_prefix(table.id);
                    let end = prefix_end_bound(&prefix);
                    let mut fts_meta = FtsMeta::default();
                    for item in snap.scan(Bound::Included(prefix.as_slice()), bound_as_ref(&end))? {
                        let (raw_pk, raw_row) = item?;
                        let pk_tuple = &raw_pk[5..];
                        let row = table.decode_row(&raw_row)?;
                        match idx_def.kind {
                            IndexKind::BTree { .. } => {
                                let k = table.encode_index_key_for_row(
                                    &idx_def,
                                    &row.values,
                                    pk_tuple,
                                )?;
                                ops.push(RowDelta::Put {
                                    key: k,
                                    value: pk_tuple.to_vec(),
                                });
                            }
                            IndexKind::FullText => {
                                if let Value::Text(ref txt) = row.values[idx_def.columns[0].col_idx]
                                {
                                    let (tf_map, dl) = tokenize_with_tf(txt);
                                    if dl > 0 {
                                        fts_meta.doc_count += 1;
                                        fts_meta.total_tokens += dl as u64;
                                        ops.push(RowDelta::Put {
                                            key: fts_doclen_key(table.id, idx_def.id, pk_tuple),
                                            value: dl.to_le_bytes().to_vec(),
                                        });
                                        for (tok, tf) in tf_map {
                                            ops.push(RowDelta::Put {
                                                key: fts_posting_key(
                                                    table.id, idx_def.id, &tok, pk_tuple,
                                                ),
                                                value: tf.to_le_bytes().to_vec(),
                                            });
                                        }
                                    }
                                }
                            }
                            IndexKind::Vector { .. } => {
                                if let Some(v) =
                                    value_to_f32_vec(&row.values[idx_def.columns[0].col_idx])?
                                {
                                    let qv = QuantizedVector::quantize(&v)?;
                                    ops.push(RowDelta::Put {
                                        key: vector_entry_key(table.id, idx_def.id, pk_tuple),
                                        value: qv.encode(),
                                    });
                                }
                            }
                        }
                    }
                    if matches!(idx_def.kind, IndexKind::FullText) {
                        ops.push(RowDelta::Put {
                            key: fts_meta_key(table.id, idx_def.id),
                            value: fts_meta.encode(),
                        });
                    }
                }
                other => {
                    return Err(Error::Schema(format!(
                        "prepare_ddl_frame() only accepts DDL statements, found {other:?}"
                    )));
                }
            }
        }
        ops.push(RowDelta::Put {
            key: catalog_key(),
            value: next_cat.encode(),
        });
        Ok(ReplicationFrame { is_ddl: true, ops }.encode())
    }

    /// Deterministically and idempotently applies a Raft-committed [`ReplicationFrame`]
    /// at `raft_index` (used by all nodes in Single-Cluster Mode).
    pub fn apply_replication_frame(&self, raft_index: u64, frame_bytes: &[u8]) -> Result<u64> {
        let frame = ReplicationFrame::decode(frame_bytes)?;
        let mut val_guard = self.validator.lock().unwrap();

        // Idempotency guard against Raft log replay after restart.
        let prev_applied = {
            let snap = self.engine.snapshot();
            match snap.get(&raft_applied_key())? {
                Some(b) if b.len() == 8 => u64::from_le_bytes(b.try_into().unwrap()),
                _ => 0,
            }
        };
        if raft_index > 0 && raft_index <= prev_applied {
            return Ok(self.engine.snapshot().seq());
        }

        let mut wb = WriteBatch::new();
        let mut touched_keys = Vec::with_capacity(frame.ops.len());
        let mut new_catalog_bytes: Option<Vec<u8>> = None;
        let cat_key = catalog_key();

        for op in frame.ops {
            match &op {
                RowDelta::Put { key, value } => {
                    touched_keys.push(key.clone());
                    if key == &cat_key {
                        new_catalog_bytes = Some(value.clone());
                    }
                }
                RowDelta::Delete { key } => {
                    if key == &cat_key {
                        return Err(Error::Corruption(
                            "replication frame cannot delete system catalog key".into(),
                        ));
                    }
                    touched_keys.push(key.clone());
                }
            }
            wb.ops.push(op);
        }

        // Validate any catalog mutation BEFORE committing `wb` to WAL/storage!
        let decoded_catalog = match new_catalog_bytes {
            Some(ref cat_bytes) => Some(Catalog::decode(cat_bytes)?),
            None => None,
        };

        let need_row_changes = self.changes.has_subscribers();
        let active_cat = if let Some(ref dc) = decoded_catalog {
            dc.clone()
        } else {
            self.catalog.load().catalog.clone()
        };
        let mut rep_row_changes = Vec::new();
        if need_row_changes {
            let by_id: HashMap<u32, &TableSchema> =
                active_cat.tables.values().map(|t| (t.id, t)).collect();
            for op in &wb.ops {
                match op {
                    RowDelta::Put { key, value }
                        if key.len() >= 5 && key[0] == crate::key::NS_TABLE_ROW =>
                    {
                        let tid = u32::from_be_bytes(key[1..5].try_into().unwrap());
                        if let Some(tschema) = by_id.get(&tid)
                            && let Ok(new_row) = tschema.decode_row(value)
                        {
                            rep_row_changes.push(RowChange {
                                table: tschema.name.clone(),
                                table_id: tid,
                                raw_pk: key.clone(),
                                kind: RowChangeKind::Put,
                                old_row: None,
                                new_row: Some(new_row),
                            });
                        }
                    }
                    RowDelta::Delete { key }
                        if key.len() >= 5 && key[0] == crate::key::NS_TABLE_ROW =>
                    {
                        let tid = u32::from_be_bytes(key[1..5].try_into().unwrap());
                        if let Some(tschema) = by_id.get(&tid) {
                            rep_row_changes.push(RowChange {
                                table: tschema.name.clone(),
                                table_id: tid,
                                raw_pk: key.clone(),
                                kind: RowChangeKind::Delete,
                                old_row: None,
                                new_row: None,
                            });
                        }
                    }
                    _ => {}
                }
            }
        }

        if raft_index > 0 {
            wb.put(raft_applied_key(), raft_index.to_le_bytes().to_vec());
        }

        let new_seq = self.engine.commit(wb)?;
        val_guard.record_commit(new_seq, touched_keys.clone());

        if let Some(decoded) = decoded_catalog {
            let next_ver = val_guard.catalog_version + 1;
            val_guard.catalog_version = next_ver;
            self.catalog.store(Arc::new(VersionedCatalog {
                version: next_ver,
                seq: new_seq,
                catalog: decoded,
            }));
        }
        drop(val_guard);

        if need_row_changes {
            let event = Arc::new(StoreChangeEvent {
                seq: new_seq,
                changes: rep_row_changes,
                touched_raw_keys: touched_keys,
            });
            self.changes.publish(event);
        }

        Ok(new_seq)
    }

    /// Exports a consistent CoW snapshot of the entire `Store` (for Raft `InstallSnapshot`).
    pub fn export_snapshot_bytes(&self) -> Result<Vec<u8>> {
        let snap = self.engine.snapshot();
        let raft_idx = match snap.get(&raft_applied_key())? {
            Some(b) if b.len() == 8 => u64::from_le_bytes(b.try_into().unwrap()),
            _ => 0,
        };
        let mut entries = Vec::new();
        for item in snap.scan(Bound::Unbounded, Bound::Unbounded)? {
            entries.push(item?);
        }
        Ok(encode_snapshot(raft_idx, &entries))
    }

    /// Installs a full CoW snapshot received from a Raft leader, replacing local state atomically.
    pub fn install_snapshot_bytes(&self, bytes: &[u8]) -> Result<u64> {
        let (raft_idx, entries) = decode_snapshot(bytes)?;
        let mut val_guard = self.validator.lock().unwrap();
        let snap = self.engine.snapshot();
        let mut wb = WriteBatch::new();
        let mut touched = Vec::new();

        // Delete any keys currently present that are not in the snapshot.
        let new_keys: std::collections::HashSet<&[u8]> =
            entries.iter().map(|(k, _)| k.as_slice()).collect();
        for item in snap.scan(Bound::Unbounded, Bound::Unbounded)? {
            let (k, _) = item?;
            if !new_keys.contains(k.as_slice()) {
                touched.push(k.clone());
                wb.delete(k);
            }
        }
        drop(snap);

        let cat_key = catalog_key();
        let mut new_cat = Catalog::new();
        for (k, v) in entries {
            if k == cat_key {
                new_cat = Catalog::decode(&v)?;
            }
            touched.push(k.clone());
            wb.put(k, v);
        }
        if raft_idx > 0 {
            wb.put(raft_applied_key(), raft_idx.to_le_bytes().to_vec());
        }

        let seq = self.engine.commit(wb)?;
        let next_ver = val_guard.catalog_version + 1;
        val_guard.catalog_version = next_ver;
        val_guard.record_commit(seq, touched.clone());
        self.catalog.store(Arc::new(VersionedCatalog {
            version: next_ver,
            seq,
            catalog: new_cat,
        }));
        drop(val_guard);

        if self.changes.has_subscribers() {
            self.changes.publish(Arc::new(StoreChangeEvent {
                seq,
                changes: Vec::new(),
                touched_raw_keys: touched,
            }));
        }
        Ok(raft_idx)
    }

    /// Prepares (and caches) a SQL statement against the current catalog version.
    pub fn prepare_sql(&self, sql: &str) -> Result<Arc<PreparedQuery>> {
        let cat = self.catalog.load();
        let key = (cat.version, sql.to_string());
        if let Some(hit) = self.plan_cache.read().unwrap().get(&key) {
            return Ok(Arc::clone(hit));
        }
        let prepared = Arc::new(prepare_query(&cat.catalog, sql)?);
        let mut cache = self.plan_cache.write().unwrap();
        if cache.len() > 1024 {
            cache.clear();
        }
        cache.insert(key, Arc::clone(&prepared));
        Ok(prepared)
    }

    /// Runs a SQL query or DML statement inside an auto-retrying SSI transaction,
    /// returning `(QueryResult, committed_or_read_seq, ReadSet)`.
    pub fn query_sql(&self, sql: &str, params: &[Value]) -> Result<(QueryResult, u64, ReadSet)> {
        self.transact(|tx| tx.query_sql(sql, params))
    }

    /// Alias for [`Store::query_sql`] for DML statements (`INSERT`, `UPDATE`, `DELETE`).
    pub fn exec_sql(&self, sql: &str, params: &[Value]) -> Result<(QueryResult, u64, ReadSet)> {
        self.query_sql(sql, params)
    }

    /// Starts an interactive Serializable Snapshot Isolation (SSI) transaction.
    pub fn begin(&self) -> Tx<D> {
        self.begin_inner(false)
    }

    /// Starts an isolated write-capable shadow transaction whose mutations live only
    /// in an in-memory CoW overlay and are discarded when dropped (never persisted).
    pub fn begin_shadow(&self) -> Tx<D> {
        self.begin_inner(true)
    }

    /// Captures a wait-free consistent `(Catalog, StoreSnapshot)` handle so many
    /// [`Branch`] instances can be bulk-forked against a single pinned snapshot.
    pub fn snapshot_for_branch(&self) -> BranchSnapshot<D> {
        loop {
            let cat = self.catalog.load_full();
            let snap = self.engine.snapshot();
            let check = self.catalog.load();
            if check.version == cat.version && snap.seq() >= cat.seq {
                return BranchSnapshot {
                    catalog_version: cat.version,
                    catalog: Arc::new(cat.catalog.clone()),
                    snap,
                };
            }
        }
    }

    /// Forks a persistent multi-request ephemeral Copy-on-Write [`Branch`] over
    /// the current committed snapshot without touching the production WAL or disk.
    pub fn fork_branch(&self) -> Branch<D> {
        let snap = self.snapshot_for_branch();
        self.fork_branch_from_snapshot(&snap)
    }

    /// Forks an ephemeral Copy-on-Write [`Branch`] from a previously captured
    /// [`BranchSnapshot`].
    pub fn fork_branch_from_snapshot(&self, bsnap: &BranchSnapshot<D>) -> Branch<D> {
        let base_seq = bsnap.snap.seq();
        Branch {
            engine: Arc::clone(&self.engine),
            validator: Arc::clone(&self.validator),
            changes: Arc::clone(&self.changes),
            plan_cache: Arc::new(RwLock::new(HashMap::new())),
            base_seq,
            branch_seq: base_seq,
            catalog_version: bsnap.catalog_version,
            catalog: Arc::clone(&bsnap.catalog),
            snap: bsnap.snap.clone(),
            overlay: Arc::new(BTreeMap::new()),
            row_changes: BTreeMap::new(),
            overlay_bytes: 0,
        }
    }

    fn begin_inner(&self, shadow: bool) -> Tx<D> {
        // Wait-free consistent `(VersionedCatalog, StoreSnapshot)` acquisition.
        loop {
            let cat = self.catalog.load_full();
            let snap = self.engine.snapshot();
            let check = self.catalog.load();
            if check.version == cat.version && snap.seq() >= cat.seq {
                return Tx {
                    engine: Arc::clone(&self.engine),
                    validator: Arc::clone(&self.validator),
                    changes: Arc::clone(&self.changes),
                    plan_cache: Arc::clone(&self.plan_cache),
                    read_seq: snap.seq(),
                    catalog_version: cat.version,
                    catalog: Arc::new(cat.catalog.clone()),
                    snap,
                    base_overlay: None,
                    overlay: BTreeMap::new(),
                    read_set: ReadSet::new(),
                    row_changes: BTreeMap::new(),
                    shadow,
                };
            }
        }
    }

    /// Executes `f` inside an SSI transaction with automatic retry on `Error::Conflict`.
    pub fn transact<T, F>(&self, mut f: F) -> Result<(T, u64, ReadSet)>
    where
        F: FnMut(&mut Tx<D>) -> Result<T>,
    {
        self.transact_with_retries(DEFAULT_MAX_RETRIES, &mut f)
    }

    /// Executes `f` inside an SSI transaction, retrying `Error::Conflict` up to `max_retries` times.
    pub fn transact_with_retries<T, F>(
        &self,
        max_retries: usize,
        mut f: F,
    ) -> Result<(T, u64, ReadSet)>
    where
        F: FnMut(&mut Tx<D>) -> Result<T>,
    {
        for attempt in 0..=max_retries {
            let mut tx = self.begin();
            let out = f(&mut tx)?;
            match tx.commit() {
                Ok((seq, read_set)) => return Ok((out, seq, read_set)),
                Err(Error::Conflict(_)) if attempt < max_retries => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict(
            "transaction exceeded max OCC retries".into(),
        ))
    }

    /// Subscribes to live committed [`StoreChangeEvent`]s using
    /// [`crate::DEFAULT_CHANGE_CHANNEL_CAPACITY`].
    pub fn subscribe_changes(&self) -> ChangeSubscription {
        self.changes.subscribe()
    }

    /// Subscribes to live committed [`StoreChangeEvent`]s with a bounded per-subscriber
    /// queue capacity (clamped to at least `1`). Older unread events are dropped when full
    /// and reported via the subscription's lag signal.
    pub fn subscribe_changes_with_capacity(&self, capacity: usize) -> ChangeSubscription {
        self.changes.subscribe_with_capacity(capacity)
    }

    /// Forces an underlying CoW superblock checkpoint.
    pub fn checkpoint(&self) -> Result<u64> {
        self.engine.checkpoint()
    }

    /// Returns underlying storage engine statistics.
    pub fn stats(&self) -> Result<EngineStats> {
        self.engine.stats()
    }

    /// Exposes the underlying [`Engine`] handle.
    pub fn engine(&self) -> &Engine<D> {
        &self.engine
    }

    /// Cleanly checkpoints and closes the store (when no other `Tx` handles are alive).
    pub fn close(self) -> Result<()> {
        match Arc::try_unwrap(self.engine) {
            Ok(engine) => engine.close(),
            Err(_) => Err(Error::InvalidConfig(
                "cannot close Store while active transactions are still open".into(),
            )),
        }
    }
}

impl CommitValidatorState {
    fn record_commit(&mut self, seq: u64, touched_keys: Vec<Vec<u8>>) {
        self.history
            .push_back(CommittedWriteSet { seq, touched_keys });
        while self.history.len() > self.max_history {
            if let Some(dropped) = self.history.pop_front() {
                self.min_valid_read_seq = self.min_valid_read_seq.max(dropped.seq);
            }
        }
    }
}

type OverlayMap = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

/// Interactive Serializable Snapshot Isolation (SSI) transaction with
/// read-your-own-writes overlay and precision predicate read-set tracking.
pub struct Tx<D: Dir> {
    engine: Arc<Engine<D>>,
    validator: Arc<Mutex<CommitValidatorState>>,
    changes: Arc<ChangeHub>,
    plan_cache: PlanCache,
    read_seq: u64,
    catalog_version: u64,
    catalog: Arc<Catalog>,
    snap: StoreSnapshot<D>,
    /// Optional persistent parent branch overlay (`Some` for transactions opened
    /// via [`Branch::begin_tx`]; `None` on normal production transactions).
    base_overlay: Option<Arc<OverlayMap>>,
    /// Uncommitted B+-tree mutations (`Some(bytes)` = Put, `None` = Delete).
    overlay: OverlayMap,
    read_set: ReadSet,
    /// Pending logical row changes keyed by raw primary key for `StoreChangeEvent`.
    row_changes: BTreeMap<Vec<u8>, RowChange>,
    shadow: bool,
}

/// Opaque savepoint capturing a [`Tx`]'s pending write overlay so nested
/// operations (e.g. shadow transactions) can roll back without discarding
/// earlier uncommitted writes.
#[derive(Debug, Clone)]
pub struct TxCheckpoint {
    overlay: OverlayMap,
    row_changes: BTreeMap<Vec<u8>, RowChange>,
}

impl<D: Dir> Tx<D> {
    /// Sequence number of the snapshot this transaction reads from.
    #[inline]
    pub fn read_seq(&self) -> u64 {
        self.read_seq
    }

    /// Returns the schema [`Catalog`] pinned by this transaction.
    #[inline]
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Returns the accumulated [`ReadSet`] recorded so far by this transaction.
    #[inline]
    pub fn read_set(&self) -> &ReadSet {
        &self.read_set
    }

    /// Returns the raw B+-tree keys currently staged in this transaction's write overlay.
    #[inline]
    pub fn pending_write_keys(&self) -> Vec<Vec<u8>> {
        self.overlay.keys().cloned().collect()
    }

    /// Point lookup of one row by primary key values (records exact key in `ReadSet`).
    pub fn get(&mut self, table_name: &str, pk_values: &[Value]) -> Result<Option<Row>> {
        let table = self.catalog.table(table_name)?;
        let full_pk = table.encode_pk_from_pk_values(pk_values)?;
        self.read_set.record_key(full_pk.clone());
        match self.read_raw(&full_pk)? {
            Some(bytes) => Ok(Some(table.decode_row(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Ordered primary-key range scan over `table_name` (supports read-your-own-writes
    /// and records an exact `IndexRangeDep` on `"PRIMARY"`).
    pub fn scan_table(
        &mut self,
        table_name: &str,
        start_pk: Bound<&[Value]>,
        end_pk: Bound<&[Value]>,
        limit: Option<usize>,
    ) -> Result<Vec<Row>> {
        let table = self.catalog.table(table_name)?.clone();
        let prefix = table_key_prefix(table.id);

        let start_raw = match start_pk {
            Bound::Unbounded => Bound::Included(prefix.clone()),
            Bound::Included(vals) => Bound::Included(encode_pk_prefix(&table, vals)?),
            Bound::Excluded(vals) => {
                if vals.len() == table.primary_key.len() {
                    Bound::Excluded(encode_pk_prefix(&table, vals)?)
                } else {
                    prefix_end_bound(&encode_pk_prefix(&table, vals)?)
                }
            }
        };
        let end_raw = match end_pk {
            Bound::Unbounded => prefix_end_bound(&prefix),
            Bound::Included(vals) => {
                if vals.len() == table.primary_key.len() {
                    Bound::Included(encode_pk_prefix(&table, vals)?)
                } else {
                    prefix_end_bound(&encode_pk_prefix(&table, vals)?)
                }
            }
            Bound::Excluded(vals) => Bound::Excluded(encode_pk_prefix(&table, vals)?),
        };

        let items = self.scan_raw_merged(&start_raw, &end_raw, limit)?;

        // Tighten upper bound to last returned key when truncated by `limit`.
        let recorded_end = if let Some(lim) = limit
            && items.len() == lim
            && let Some((last_key, _)) = items.last()
        {
            Bound::Included(last_key.clone())
        } else {
            end_raw
        };
        self.read_set.record_range(IndexRangeDep {
            table: table.name.clone(),
            table_id: table.id,
            index: "PRIMARY".to_string(),
            start: start_raw,
            end: recorded_end,
        });

        let mut rows = Vec::with_capacity(items.len());
        for (_, raw_row) in items {
            rows.push(table.decode_row(&raw_row)?);
        }
        Ok(rows)
    }

    /// Exact prefix lookup on a composite secondary index (e.g. `org_id = 42, status = "open"`).
    ///
    /// Records the exact index prefix range in `ReadSet`, so mutations to other tenants/prefixes
    /// never cause OCC conflicts or HTTP cache evictions.
    pub fn find_by_index_prefix(
        &mut self,
        table_name: &str,
        index_name: &str,
        prefix_values: &[Value],
        limit: Option<usize>,
    ) -> Result<Vec<Row>> {
        let table = self.catalog.table(table_name)?.clone();
        let idx = table
            .index_by_name(index_name)
            .ok_or_else(|| {
                Error::Schema(format!(
                    "index `{index_name}` does not exist on table `{table_name}`"
                ))
            })?
            .clone();

        if prefix_values.len() > idx.columns.len() {
            return Err(Error::Schema(format!(
                "prefix has {} values, but index `{table_name}.{index_name}` has only {} columns",
                prefix_values.len(),
                idx.columns.len()
            )));
        }

        let prefix_bytes = encode_index_prefix(&table, &idx, prefix_values)?;
        let start_raw = Bound::Included(prefix_bytes.clone());
        let end_raw = prefix_end_bound(&prefix_bytes);
        self.scan_index_raw(&table, &idx, start_raw, end_raw, limit)
    }

    /// General ordered range scan on a composite secondary index (`[start_vals, end_vals]`).
    pub fn scan_index_range(
        &mut self,
        table_name: &str,
        index_name: &str,
        start_vals: Bound<&[Value]>,
        end_vals: Bound<&[Value]>,
        limit: Option<usize>,
    ) -> Result<Vec<Row>> {
        let table = self.catalog.table(table_name)?.clone();
        let idx = table
            .index_by_name(index_name)
            .ok_or_else(|| {
                Error::Schema(format!(
                    "index `{index_name}` does not exist on table `{table_name}`"
                ))
            })?
            .clone();

        let base_prefix = index_key_prefix(table.id, idx.id);
        let start_raw = match start_vals {
            Bound::Unbounded => Bound::Included(base_prefix.clone()),
            Bound::Included(vals) => Bound::Included(encode_index_prefix(&table, &idx, vals)?),
            Bound::Excluded(vals) => prefix_end_bound(&encode_index_prefix(&table, &idx, vals)?),
        };
        let end_raw = match end_vals {
            Bound::Unbounded => prefix_end_bound(&base_prefix),
            Bound::Included(vals) => prefix_end_bound(&encode_index_prefix(&table, &idx, vals)?),
            Bound::Excluded(vals) => Bound::Excluded(encode_index_prefix(&table, &idx, vals)?),
        };

        self.scan_index_raw(&table, &idx, start_raw, end_raw, limit)
    }

    /// Inserts or replaces a full row in `table_name`, atomically updating all
    /// composite secondary indexes and enforcing `UNIQUE` constraints.
    pub fn put(&mut self, table_name: &str, values: Vec<Value>) -> Result<()> {
        let table = self.catalog.table(table_name)?.clone();
        let values = table.normalize_and_validate(values)?;
        let (full_pk, pk_tuple) = table.encode_pk_from_row(&values)?;

        // Read existing row (if any) so we can cleanly maintain secondary indexes.
        self.read_set.record_key(full_pk.clone());
        let old_row = match self.read_raw(&full_pk)? {
            Some(bytes) => Some(table.decode_row(&bytes)?),
            None => None,
        };

        // Pre-validate all UNIQUE B+-tree index constraints before mutating overlay!
        let mut btree_updates: Vec<(Option<Vec<u8>>, Vec<u8>)> = Vec::new();
        for idx in &table.indexes {
            if let IndexKind::BTree { unique } = idx.kind {
                let new_idx_key = table.encode_index_key_for_row(idx, &values, &pk_tuple)?;
                let old_idx_key = match &old_row {
                    Some(old) => {
                        Some(table.encode_index_key_for_row(idx, &old.values, &pk_tuple)?)
                    }
                    None => None,
                };
                if old_idx_key.as_ref() != Some(&new_idx_key) && unique {
                    self.read_set.record_key(new_idx_key.clone());
                    if let Some(existing_pk) = self.read_raw(&new_idx_key)?
                        && existing_pk != pk_tuple
                    {
                        return Err(Error::UniqueViolation {
                            table: table.name.clone(),
                            index: idx.name.clone(),
                        });
                    }
                }
                btree_updates.push((old_idx_key, new_idx_key));
            }
        }

        // Apply B+-tree secondary index updates to overlay.
        for (old_k, new_k) in btree_updates {
            if old_k.as_ref() != Some(&new_k) {
                if let Some(ok) = old_k {
                    self.overlay.insert(ok, None);
                }
                self.overlay.insert(new_k, Some(pk_tuple.clone()));
            }
        }

        // Apply BM25 Full-Text and Quantized Vector index updates to overlay.
        for idx in &table.indexes {
            match idx.kind {
                IndexKind::BTree { .. } => {}
                IndexKind::FullText => {
                    let cidx = idx.columns[0].col_idx;
                    let old_txt = old_row.as_ref().and_then(|r| match &r.values[cidx] {
                        Value::Text(s) => Some(s.as_str()),
                        _ => None,
                    });
                    let new_txt = match &values[cidx] {
                        Value::Text(s) => Some(s.as_str()),
                        _ => None,
                    };
                    if old_txt != new_txt {
                        self.update_fts_entry(table.id, idx.id, &pk_tuple, old_txt, new_txt)?;
                    }
                }
                IndexKind::Vector { dim, .. } => {
                    let cidx = idx.columns[0].col_idx;
                    let vk = vector_entry_key(table.id, idx.id, &pk_tuple);
                    match value_to_f32_vec(&values[cidx])? {
                        Some(vec_f32) => {
                            if dim > 0 && vec_f32.len() != dim as usize {
                                return Err(Error::Schema(format!(
                                    "vector length {} != index `{}` dimension {dim}",
                                    vec_f32.len(),
                                    idx.name
                                )));
                            }
                            let qv = QuantizedVector::quantize(&vec_f32)?;
                            self.overlay.insert(vk, Some(qv.encode()));
                        }
                        None => {
                            if old_row.is_some() {
                                self.overlay.insert(vk, None);
                            }
                        }
                    }
                }
            }
        }

        let encoded_row = table.encode_row(&values)?;
        self.overlay.insert(full_pk.clone(), Some(encoded_row));

        let new_row = Row {
            epoch: table.schema_epoch,
            values,
        };
        self.record_row_change(&table, full_pk, RowChangeKind::Put, old_row, Some(new_row));
        Ok(())
    }

    /// Updates specific named columns on an existing row by primary key.
    /// Returns `Ok(None)` if the row does not exist.
    pub fn patch(
        &mut self,
        table_name: &str,
        pk_values: &[Value],
        updates: &[(&str, Value)],
    ) -> Result<Option<Row>> {
        let table = self.catalog.table(table_name)?.clone();
        let Some(mut row) = self.get(table_name, pk_values)? else {
            return Ok(None);
        };
        for (col_name, val) in updates {
            let col_idx = table.column_index(col_name).ok_or_else(|| {
                Error::Schema(format!("column `{table_name}.{col_name}` does not exist"))
            })?;
            if table.primary_key.iter().any(|pk| pk.col_idx == col_idx) {
                return Err(Error::Schema(format!(
                    "cannot patch primary key column `{table_name}.{col_name}`; use delete + put"
                )));
            }
            row.values[col_idx] = val.clone();
        }
        let updated_vals = row.values.clone();
        self.put(table_name, updated_vals)?;
        Ok(Some(Row {
            epoch: table.schema_epoch,
            values: row.values,
        }))
    }

    /// Deletes a row by primary key and cleans up all secondary index entries.
    /// Returns `Ok(true)` if the row existed and was deleted.
    pub fn delete(&mut self, table_name: &str, pk_values: &[Value]) -> Result<bool> {
        let table = self.catalog.table(table_name)?.clone();
        let (full_pk, pk_tuple) = {
            let pk_tuple = table.encode_pk_tuple(pk_values)?;
            let mut full = Vec::with_capacity(5 + pk_tuple.len());
            full.push(crate::key::NS_TABLE_ROW);
            full.extend_from_slice(&table.id.to_be_bytes());
            full.extend_from_slice(&pk_tuple);
            (full, pk_tuple)
        };

        self.read_set.record_key(full_pk.clone());
        let Some(old_bytes) = self.read_raw(&full_pk)? else {
            return Ok(false);
        };
        let old_row = table.decode_row(&old_bytes)?;

        for idx in &table.indexes {
            match idx.kind {
                IndexKind::BTree { .. } => {
                    let old_idx_key =
                        table.encode_index_key_for_row(idx, &old_row.values, &pk_tuple)?;
                    self.overlay.insert(old_idx_key, None);
                }
                IndexKind::FullText => {
                    let cidx = idx.columns[0].col_idx;
                    let old_txt = match &old_row.values[cidx] {
                        Value::Text(s) => Some(s.as_str()),
                        _ => None,
                    };
                    self.update_fts_entry(table.id, idx.id, &pk_tuple, old_txt, None)?;
                }
                IndexKind::Vector { .. } => {
                    let vk = vector_entry_key(table.id, idx.id, &pk_tuple);
                    self.overlay.insert(vk, None);
                }
            }
        }
        self.overlay.insert(full_pk.clone(), None);

        self.record_row_change(&table, full_pk, RowChangeKind::Delete, Some(old_row), None);
        Ok(true)
    }

    /// Executes a SQL query or DML statement (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `EXPLAIN`)
    /// inside this transaction (using the cached prepared plan, read-your-own-writes overlay,
    /// and recording surgical `ReadSet` predicates).
    pub fn query_sql(&mut self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        let key = (self.catalog_version, sql.to_string());
        let prepared = if let Some(hit) = self.plan_cache.read().unwrap().get(&key) {
            Arc::clone(hit)
        } else {
            let p = Arc::new(prepare_query(&self.catalog, sql)?);
            let mut cache = self.plan_cache.write().unwrap();
            if cache.len() > 1024 {
                cache.clear();
            }
            cache.insert(key, Arc::clone(&p));
            p
        };
        execute_prepared(self, &prepared, params)
    }

    /// Executes an already-prepared [`PreparedQuery`] directly (zero SQL parse/plan overhead).
    pub fn query_prepared(
        &mut self,
        prepared: &PreparedQuery,
        params: &[Value],
    ) -> Result<QueryResult> {
        execute_prepared(self, prepared, params)
    }

    /// Reads a named durable projection watermark inside this transaction.
    pub fn get_watermark(&mut self, name: &str) -> Result<u64> {
        let k = watermark_key(name);
        self.read_set.record_key(k.clone());
        match self.read_raw(&k)? {
            Some(bytes) if bytes.len() == 8 => Ok(u64::from_le_bytes(bytes.try_into().unwrap())),
            Some(_) => Err(Error::Corruption(format!("corrupt watermark `{name}`"))),
            None => Ok(0),
        }
    }

    /// Sets a named projection watermark atomically inside this transaction's commit batch.
    pub fn set_watermark(&mut self, name: &str, seq: u64) {
        self.overlay
            .insert(watermark_key(name), Some(seq.to_le_bytes().to_vec()));
    }

    /// Searches a BM25 Full-Text index for `query`, returning `(Row, bm25_score)` sorted
    /// by relevance descending (and recording exact term-prefix `IndexRangeDep`s!).
    pub fn search_fulltext(
        &mut self,
        table_name: &str,
        index_name: &str,
        query: &str,
        limit: Option<usize>,
    ) -> Result<Vec<(Row, f64)>> {
        let table = self.catalog.table(table_name)?.clone();
        let idx = table
            .index_by_name(index_name)
            .ok_or_else(|| {
                Error::Schema(format!("index `{table_name}.{index_name}` does not exist"))
            })?
            .clone();
        if !matches!(idx.kind, IndexKind::FullText) {
            return Err(Error::Schema(format!(
                "index `{table_name}.{index_name}` is not a FULLTEXT index"
            )));
        }

        let q_terms = tokenize_query(query);
        if q_terms.is_empty() {
            return Ok(Vec::new());
        }

        let meta_key = fts_meta_key(table.id, idx.id);
        let meta = match self.read_raw(&meta_key)? {
            Some(b) => FtsMeta::decode(&b)?,
            None => FtsMeta::default(),
        };

        // Always record each query term prefix range in `ReadSet` (even when the
        // corpus is currently empty!) so SSI OCC and `bebox`'s `ReadSetCache`
        // invalidate cached empty searches as soon as matching documents arrive.
        let mut doc_scores: HashMap<Vec<u8>, f64> = HashMap::new();
        let mut doc_lens: HashMap<Vec<u8>, u32> = HashMap::new();

        for term in &q_terms {
            let prefix = fts_term_prefix(table.id, idx.id, term);
            let start = Bound::Included(prefix.clone());
            let end = prefix_end_bound(&prefix);
            let postings = self.scan_raw_merged(&start, &end, None)?;
            self.read_set.record_range(IndexRangeDep {
                table: table.name.clone(),
                table_id: table.id,
                index: idx.name.clone(),
                start,
                end,
            });
            let df = postings.len() as u64;
            if df == 0 {
                continue;
            }
            let effective_docs = meta.doc_count.max(df).max(1);
            let avg_dl = if meta.doc_count > 0 && meta.total_tokens > 0 {
                (meta.total_tokens as f64) / (meta.doc_count as f64)
            } else {
                1.0
            };
            for (k, tf_bytes) in postings {
                let pk_tuple = k[prefix.len()..].to_vec();
                let tf = if tf_bytes.len() == 4 {
                    u32::from_le_bytes(tf_bytes.try_into().unwrap())
                } else {
                    1
                };
                let dl = if let Some(&cached) = doc_lens.get(&pk_tuple) {
                    cached
                } else {
                    let dl_k = fts_doclen_key(table.id, idx.id, &pk_tuple);
                    let dl_val = match self.read_raw(&dl_k)? {
                        Some(b) if b.len() == 4 => u32::from_le_bytes(b.try_into().unwrap()),
                        _ => avg_dl.max(1.0) as u32,
                    };
                    doc_lens.insert(pk_tuple.clone(), dl_val);
                    dl_val
                };
                let s = bm25_term_score(tf, dl, df, effective_docs, avg_dl);
                *doc_scores.entry(pk_tuple).or_insert(0.0) += s;
            }
        }

        let mut ranked: Vec<(Vec<u8>, f64)> = doc_scores.into_iter().collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        if let Some(lim) = limit {
            ranked.truncate(lim);
        }

        let mut out = Vec::with_capacity(ranked.len());
        for (pk_tuple, score) in ranked {
            let mut full_pk = Vec::with_capacity(5 + pk_tuple.len());
            full_pk.push(crate::key::NS_TABLE_ROW);
            full_pk.extend_from_slice(&table.id.to_be_bytes());
            full_pk.extend_from_slice(&pk_tuple);
            self.read_set.record_key(full_pk.clone());
            if let Some(raw_row) = self.read_raw(&full_pk)? {
                out.push((table.decode_row(&raw_row)?, score));
            }
        }
        Ok(out)
    }

    /// Searches a Quantized Vector index for nearest neighbors to `query_vec`,
    /// returning `(Row, distance)` sorted by distance ascending.
    pub fn search_vector(
        &mut self,
        table_name: &str,
        index_name: &str,
        query_vec: &[f32],
        limit: Option<usize>,
    ) -> Result<Vec<(Row, f64)>> {
        let table = self.catalog.table(table_name)?.clone();
        let idx = table
            .index_by_name(index_name)
            .ok_or_else(|| {
                Error::Schema(format!("index `{table_name}.{index_name}` does not exist"))
            })?
            .clone();
        let IndexKind::Vector { metric, .. } = idx.kind else {
            return Err(Error::Schema(format!(
                "index `{table_name}.{index_name}` is not a VECTOR index"
            )));
        };

        let prefix = vector_index_prefix(table.id, idx.id);
        let start = Bound::Included(prefix.clone());
        let end = prefix_end_bound(&prefix);
        let entries = self.scan_raw_merged(&start, &end, None)?;
        self.read_set.record_range(IndexRangeDep {
            table: table.name.clone(),
            table_id: table.id,
            index: idx.name.clone(),
            start,
            end,
        });

        let mut scored = Vec::with_capacity(entries.len());
        for (k, qv_bytes) in entries {
            let pk_tuple = k[prefix.len()..].to_vec();
            let qv = QuantizedVector::decode(&qv_bytes)?;
            let dist = qv.distance(query_vec, metric)?;
            scored.push((pk_tuple, dist));
        }
        scored.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        if let Some(lim) = limit {
            scored.truncate(lim);
        }

        let mut out = Vec::with_capacity(scored.len());
        for (pk_tuple, dist) in scored {
            let mut full_pk = Vec::with_capacity(5 + pk_tuple.len());
            full_pk.push(crate::key::NS_TABLE_ROW);
            full_pk.extend_from_slice(&table.id.to_be_bytes());
            full_pk.extend_from_slice(&pk_tuple);
            self.read_set.record_key(full_pk.clone());
            if let Some(raw_row) = self.read_raw(&full_pk)? {
                out.push((table.decode_row(&raw_row)?, dist));
            }
        }
        Ok(out)
    }

    /// Validates SSI predicate OCC constraints and encodes this transaction's
    /// mutations as a deterministic [`ReplicationFrame`] byte payload for Raft
    /// Single-Cluster Mode (without committing locally yet).
    pub fn prepare_replication_frame(self) -> Result<(Vec<u8>, ReadSet)> {
        if self.shadow {
            return Err(Error::InvalidConfig(
                "shadow transaction cannot produce a replication frame".into(),
            ));
        }
        if self.overlay.is_empty() {
            return Ok((Vec::new(), self.read_set));
        }

        let val_guard = self.validator.lock().unwrap();
        if self.catalog_version != val_guard.catalog_version {
            return Err(Error::Conflict(
                "schema catalog changed concurrently; retry transaction".into(),
            ));
        }
        if self.read_seq < val_guard.min_valid_read_seq {
            return Err(Error::Conflict(
                "transaction snapshot too old for OCC validation; retry transaction".into(),
            ));
        }
        for committed in &val_guard.history {
            if committed.seq <= self.read_seq {
                continue;
            }
            if self.read_set.intersects_raw_keys(&committed.touched_keys) {
                return Err(Error::Conflict(format!(
                    "read-set conflict with committed seq {}",
                    committed.seq
                )));
            }
        }
        drop(val_guard);

        let mut ops = Vec::with_capacity(self.overlay.len());
        for (key, val_opt) in self.overlay {
            match val_opt {
                Some(value) => ops.push(RowDelta::Put { key, value }),
                None => ops.push(RowDelta::Delete { key }),
            }
        }
        Ok((
            ReplicationFrame { is_ddl: false, ops }.encode(),
            self.read_set,
        ))
    }

    /// Clears uncommitted writes from this transaction's overlay while keeping
    /// its pinned MVCC `StoreSnapshot` intact (used by shadow transaction rollback).
    pub fn clear_shadow_writes(&mut self) {
        self.overlay.clear();
        self.row_changes.clear();
    }

    /// Captures a savepoint of this transaction's current uncommitted write overlay
    /// and pending row changes without altering its pinned MVCC snapshot or read set.
    pub fn checkpoint(&self) -> TxCheckpoint {
        TxCheckpoint {
            overlay: self.overlay.clone(),
            row_changes: self.row_changes.clone(),
        }
    }

    /// Restores this transaction's uncommitted write overlay and pending row changes
    /// back to `checkpoint`, conservatively preserving accumulated read-set entries.
    pub fn rollback_to(&mut self, checkpoint: TxCheckpoint) {
        self.overlay = checkpoint.overlay;
        self.row_changes = checkpoint.row_changes;
    }

    /// Completes a shadow transaction by discarding all overlay mutations and returning its `ReadSet`.
    pub fn finish_shadow(self) -> ReadSet {
        self.read_set
    }

    /// Validates SSI predicate OCC constraints and commits all mutations atomically.
    /// Returns `(committed_seq, ReadSet)`.
    pub fn commit(self) -> Result<(u64, ReadSet)> {
        if self.shadow {
            return Err(Error::InvalidConfig(
                "shadow transaction cannot be committed; call finish_shadow() instead".into(),
            ));
        }

        // Fast path for read-only transactions: zero lock, zero WAL write!
        if self.overlay.is_empty() {
            return Ok((self.read_seq, self.read_set));
        }

        let mut val_guard = self.validator.lock().unwrap();

        // 1. Reject if concurrent DDL altered the catalog since this Tx began.
        if self.catalog_version != val_guard.catalog_version {
            return Err(Error::Conflict(
                "schema catalog changed concurrently; retry transaction".into(),
            ));
        }

        // 2. Reject if `read_seq` fell behind our retained OCC history window.
        if self.read_seq < val_guard.min_valid_read_seq {
            return Err(Error::Conflict(
                "transaction snapshot too old for OCC validation; retry transaction".into(),
            ));
        }

        // 3. Precision Predicate OCC check against every commit `c.seq > self.read_seq`.
        for committed in &val_guard.history {
            if committed.seq <= self.read_seq {
                continue;
            }
            if self.read_set.intersects_raw_keys(&committed.touched_keys) {
                return Err(Error::Conflict(format!(
                    "read-set conflict with committed seq {}",
                    committed.seq
                )));
            }
        }

        // 4. Commit logical WriteBatch to WAL + CoW B+-tree.
        let mut wb = WriteBatch::new();
        let mut touched_keys = Vec::with_capacity(self.overlay.len());
        for (key, val_opt) in self.overlay {
            touched_keys.push(key.clone());
            match val_opt {
                Some(val) => {
                    wb.put(key, val);
                }
                None => {
                    wb.delete(key);
                }
            }
        }

        let new_seq = self.engine.commit(wb)?;

        // 5. Record committed write-set for subsequent OCC checks and publish change event.
        val_guard.record_commit(new_seq, touched_keys.clone());
        drop(val_guard);

        if self.changes.has_subscribers() {
            let event = Arc::new(StoreChangeEvent {
                seq: new_seq,
                changes: self.row_changes.into_values().collect(),
                touched_raw_keys: touched_keys,
            });
            self.changes.publish(event);
        }

        Ok((new_seq, self.read_set))
    }

    // --- Internal helpers ---

    fn update_fts_entry(
        &mut self,
        table_id: u32,
        index_id: u32,
        pk_tuple: &[u8],
        old_text: Option<&str>,
        new_text: Option<&str>,
    ) -> Result<()> {
        let meta_key = fts_meta_key(table_id, index_id);
        self.read_set.record_key(meta_key.clone());
        let mut meta = match self.read_raw(&meta_key)? {
            Some(b) => FtsMeta::decode(&b)?,
            None => FtsMeta::default(),
        };

        if let Some(ot) = old_text {
            let (old_tf, old_len) = tokenize_with_tf(ot);
            if old_len > 0 {
                meta.doc_count = meta.doc_count.saturating_sub(1);
                meta.total_tokens = meta.total_tokens.saturating_sub(old_len as u64);
                self.overlay
                    .insert(fts_doclen_key(table_id, index_id, pk_tuple), None);
                for tok in old_tf.keys() {
                    self.overlay
                        .insert(fts_posting_key(table_id, index_id, tok, pk_tuple), None);
                }
            }
        }

        if let Some(nt) = new_text {
            let (new_tf, new_len) = tokenize_with_tf(nt);
            if new_len > 0 {
                meta.doc_count += 1;
                meta.total_tokens += new_len as u64;
                self.overlay.insert(
                    fts_doclen_key(table_id, index_id, pk_tuple),
                    Some(new_len.to_le_bytes().to_vec()),
                );
                for (tok, tf) in new_tf {
                    self.overlay.insert(
                        fts_posting_key(table_id, index_id, &tok, pk_tuple),
                        Some(tf.to_le_bytes().to_vec()),
                    );
                }
            }
        }

        self.overlay.insert(meta_key, Some(meta.encode()));
        Ok(())
    }

    pub(crate) fn scan_table_raw_bounds(
        &mut self,
        table: &TableSchema,
        start_raw: Bound<Vec<u8>>,
        end_raw: Bound<Vec<u8>>,
        limit: Option<usize>,
    ) -> Result<Vec<Row>> {
        let items = self.scan_raw_merged(&start_raw, &end_raw, limit)?;

        let recorded_end = if let Some(lim) = limit
            && items.len() == lim
            && let Some((last_key, _)) = items.last()
        {
            Bound::Included(last_key.clone())
        } else {
            end_raw
        };
        self.read_set.record_range(IndexRangeDep {
            table: table.name.clone(),
            table_id: table.id,
            index: "PRIMARY".to_string(),
            start: start_raw,
            end: recorded_end,
        });

        let mut rows = Vec::with_capacity(items.len());
        for (_, raw_row) in items {
            rows.push(table.decode_row(&raw_row)?);
        }
        Ok(rows)
    }

    pub(crate) fn scan_index_raw_bounds(
        &mut self,
        table: &TableSchema,
        idx: &IndexDef,
        start_raw: Bound<Vec<u8>>,
        end_raw: Bound<Vec<u8>>,
        limit: Option<usize>,
    ) -> Result<Vec<Row>> {
        self.scan_index_raw(table, idx, start_raw, end_raw, limit)
    }

    fn scan_index_raw(
        &mut self,
        table: &TableSchema,
        idx: &IndexDef,
        start_raw: Bound<Vec<u8>>,
        end_raw: Bound<Vec<u8>>,
        limit: Option<usize>,
    ) -> Result<Vec<Row>> {
        let entries = self.scan_raw_merged(&start_raw, &end_raw, limit)?;

        let recorded_end = if let Some(lim) = limit
            && entries.len() == lim
            && let Some((last_key, _)) = entries.last()
        {
            Bound::Included(last_key.clone())
        } else {
            end_raw
        };
        self.read_set.record_range(IndexRangeDep {
            table: table.name.clone(),
            table_id: table.id,
            index: idx.name.clone(),
            start: start_raw,
            end: recorded_end,
        });

        let mut rows = Vec::with_capacity(entries.len());
        for (_, pk_tuple) in entries {
            let mut full_pk = Vec::with_capacity(5 + pk_tuple.len());
            full_pk.push(crate::key::NS_TABLE_ROW);
            full_pk.extend_from_slice(&table.id.to_be_bytes());
            full_pk.extend_from_slice(&pk_tuple);
            self.read_set.record_key(full_pk.clone());
            if let Some(raw_row) = self.read_raw(&full_pk)? {
                rows.push(table.decode_row(&raw_row)?);
            }
        }
        Ok(rows)
    }

    fn read_raw(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(entry) = self.overlay.get(key) {
            return Ok(entry.clone());
        }
        if let Some(ref base_ov) = self.base_overlay
            && let Some(entry) = base_ov.get(key)
        {
            return Ok(entry.clone());
        }
        self.snap.get(key)
    }

    /// Merges ordered snapshot entries with `self.base_overlay` (when inside a
    /// [`Branch`]) and `self.overlay` over `[start, end]`.
    fn scan_raw_merged(
        &self,
        start: &Bound<Vec<u8>>,
        end: &Bound<Vec<u8>>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if limit == Some(0) {
            return Ok(Vec::new());
        }
        if let Some(ref base_ov) = self.base_overlay {
            return self.scan_raw_merged_three_way(base_ov, start, end, limit);
        }

        let mut snap_iter = self.snap.scan(bound_as_ref(start), bound_as_ref(end))?;
        let mut ov_iter = self.overlay.range((start.clone(), end.clone()));

        let mut next_snap = snap_iter.next().transpose()?;
        let mut next_ov = ov_iter.next();
        let mut out = Vec::new();

        loop {
            if let Some(lim) = limit
                && out.len() >= lim
            {
                break;
            }
            match (next_snap.as_ref(), next_ov) {
                (None, None) => break,
                (Some(_), None) => {
                    let (k, v) = next_snap.take().unwrap();
                    out.push((k, v));
                    next_snap = snap_iter.next().transpose()?;
                }
                (None, Some((ok, ov_opt))) => {
                    if let Some(v) = ov_opt {
                        out.push((ok.clone(), v.clone()));
                    }
                    next_ov = ov_iter.next();
                }
                (Some((sk, _)), Some((ok, ov_opt))) => match sk.cmp(ok) {
                    std::cmp::Ordering::Less => {
                        let (k, v) = next_snap.take().unwrap();
                        out.push((k, v));
                        next_snap = snap_iter.next().transpose()?;
                    }
                    std::cmp::Ordering::Greater => {
                        if let Some(v) = ov_opt {
                            out.push((ok.clone(), v.clone()));
                        }
                        next_ov = ov_iter.next();
                    }
                    std::cmp::Ordering::Equal => {
                        // Overlay shadows snapshot (either update or tombstone).
                        if let Some(v) = ov_opt {
                            out.push((ok.clone(), v.clone()));
                        }
                        next_snap = snap_iter.next().transpose()?;
                        next_ov = ov_iter.next();
                    }
                },
            }
        }
        Ok(out)
    }

    /// 3-way ordered merge for branch transactions: `self.overlay` > `base_ov` > `self.snap`.
    fn scan_raw_merged_three_way(
        &self,
        base_ov: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
        start: &Bound<Vec<u8>>,
        end: &Bound<Vec<u8>>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut snap_iter = self.snap.scan(bound_as_ref(start), bound_as_ref(end))?;
        let mut base_iter = base_ov.range((start.clone(), end.clone()));
        let mut tx_iter = self.overlay.range((start.clone(), end.clone()));

        let mut next_snap = snap_iter.next().transpose()?;
        let mut next_base = base_iter.next();
        let mut next_tx = tx_iter.next();
        let mut out = Vec::new();

        loop {
            if let Some(lim) = limit
                && out.len() >= lim
            {
                break;
            }
            // Pick the smallest next key among the three active streams.
            let min_key: Option<Vec<u8>> = {
                let mut best: Option<&[u8]> = None;
                if let Some((sk, _)) = next_snap.as_ref() {
                    best = Some(sk.as_slice());
                }
                if let Some((bk, _)) = next_base
                    && best.is_none_or(|b| bk.as_slice() < b)
                {
                    best = Some(bk.as_slice());
                }
                if let Some((tk, _)) = next_tx
                    && best.is_none_or(|b| tk.as_slice() < b)
                {
                    best = Some(tk.as_slice());
                }
                best.map(|b| b.to_vec())
            };
            let Some(k) = min_key else {
                break;
            };

            let snap_val = if next_snap
                .as_ref()
                .is_some_and(|(sk, _)| sk.as_slice() == k.as_slice())
            {
                let (_, v) = next_snap.take().unwrap();
                next_snap = snap_iter.next().transpose()?;
                Some(v)
            } else {
                None
            };
            let base_slot = if next_base.is_some_and(|(bk, _)| bk.as_slice() == k.as_slice()) {
                let (_, v_opt) = next_base.unwrap();
                next_base = base_iter.next();
                Some(v_opt)
            } else {
                None
            };
            let tx_slot = if next_tx.is_some_and(|(tk, _)| tk.as_slice() == k.as_slice()) {
                let (_, v_opt) = next_tx.unwrap();
                next_tx = tx_iter.next();
                Some(v_opt)
            } else {
                None
            };

            // Precedence: tx overlay > branch base overlay > snapshot.
            let resolved: Option<Vec<u8>> = if let Some(opt) = tx_slot {
                opt.clone()
            } else if let Some(opt) = base_slot {
                opt.clone()
            } else {
                snap_val
            };
            if let Some(v) = resolved {
                out.push((k, v));
            }
        }
        Ok(out)
    }

    fn record_row_change(
        &mut self,
        table: &TableSchema,
        raw_pk: Vec<u8>,
        kind: RowChangeKind,
        old_row: Option<Row>,
        new_row: Option<Row>,
    ) {
        if let Some(existing) = self.row_changes.get_mut(&raw_pk) {
            existing.kind = kind;
            existing.new_row = new_row;
        } else {
            self.row_changes.insert(
                raw_pk.clone(),
                RowChange {
                    table: table.name.clone(),
                    table_id: table.id,
                    raw_pk,
                    kind,
                    old_row,
                    new_row,
                },
            );
        }
    }
}

fn encode_pk_prefix(table: &TableSchema, vals: &[Value]) -> Result<Vec<u8>> {
    if vals.len() > table.primary_key.len() {
        return Err(Error::Schema(format!(
            "primary key prefix has {} values, table `{}` PK has only {}",
            vals.len(),
            table.name,
            table.primary_key.len()
        )));
    }
    let mut parts = Vec::with_capacity(vals.len());
    for (pk_col, val) in table.primary_key.iter().zip(vals.iter()) {
        let col = &table.columns[pk_col.col_idx];
        if !val.matches_type(col.col_type, false) {
            return Err(Error::Schema(format!(
                "primary key column `{}.{}` expects {:?}, got {:?}",
                table.name, col.name, col.col_type, val
            )));
        }
        parts.push((val, pk_col.dir));
    }
    let mut out = table_key_prefix(table.id);
    encode_key_tuple(&parts, &mut out)?;
    Ok(out)
}

fn encode_index_prefix(table: &TableSchema, idx: &IndexDef, vals: &[Value]) -> Result<Vec<u8>> {
    let mut parts = Vec::with_capacity(vals.len());
    for (ic, val) in idx.columns.iter().zip(vals.iter()) {
        let col = &table.columns[ic.col_idx];
        if !val.matches_type(col.col_type, col.nullable) {
            return Err(Error::Schema(format!(
                "index `{}.{}` column `{}` expects {:?}, got {:?}",
                table.name, idx.name, col.name, col.col_type, val
            )));
        }
        parts.push((val, ic.dir));
    }
    let mut out = index_key_prefix(table.id, idx.id);
    encode_key_tuple(&parts, &mut out)?;
    Ok(out)
}

#[inline]
fn bound_as_ref(b: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    match b {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(v) => Bound::Included(v.as_slice()),
        Bound::Excluded(v) => Bound::Excluded(v.as_slice()),
    }
}

/// A consistent point-in-time `(Catalog, StoreSnapshot)` handle captured via
/// [`Store::snapshot_for_branch`] for bulk-forking many [`Branch`] instances
/// against a single pinned snapshot.
pub struct BranchSnapshot<D: Dir> {
    catalog_version: u64,
    catalog: Arc<Catalog>,
    snap: StoreSnapshot<D>,
}

impl<D: Dir> BranchSnapshot<D> {
    #[inline]
    pub fn seq(&self) -> u64 {
        self.snap.seq()
    }

    #[inline]
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }
}

impl<D: Dir> Clone for BranchSnapshot<D> {
    fn clone(&self) -> Self {
        BranchSnapshot {
            catalog_version: self.catalog_version,
            catalog: Arc::clone(&self.catalog),
            snap: self.snap.clone(),
        }
    }
}

/// An isolated, multi-request ephemeral Copy-on-Write branch over a [`Store`].
///
/// Mutations committed through [`Branch::query_sql`], [`Branch::exec_sql`], or
/// [`Branch::begin_tx`] + [`Branch::commit_tx`] accumulate in the branch's
/// in-memory CoW overlay without touching the production WAL, disk pages,
/// catalog, or change feed. Uncommitted transactions that error or drop roll
/// back cleanly without affecting prior commits inside the branch.
pub struct Branch<D: Dir> {
    engine: Arc<Engine<D>>,
    validator: Arc<Mutex<CommitValidatorState>>,
    changes: Arc<ChangeHub>,
    plan_cache: PlanCache,
    base_seq: u64,
    branch_seq: u64,
    catalog_version: u64,
    catalog: Arc<Catalog>,
    snap: StoreSnapshot<D>,
    overlay: Arc<BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
    row_changes: BTreeMap<Vec<u8>, RowChange>,
    overlay_bytes: usize,
}

fn overlay_entry_bytes(key: &[u8], val: &Option<Vec<u8>>) -> usize {
    key.len()
        .saturating_add(val.as_ref().map_or(0, Vec::len))
        .saturating_add(48)
}

impl<D: Dir> Branch<D> {
    /// Base committed sequence number this branch was forked from.
    #[inline]
    pub fn base_seq(&self) -> u64 {
        self.base_seq
    }

    /// Logical sequence number inside this branch (`base_seq` + committed branch transactions).
    #[inline]
    pub fn seq(&self) -> u64 {
        self.branch_seq
    }

    /// Schema catalog active inside this branch (may include branch-local DDL).
    #[inline]
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Approximate memory footprint (in bytes) of the branch's raw CoW overlay.
    #[inline]
    pub fn overlay_bytes(&self) -> usize {
        self.overlay_bytes
    }

    /// Number of raw B+-tree keys (rows + secondary/FTS/vector index entries)
    /// currently staged in this branch's overlay.
    #[inline]
    pub fn overlay_keys(&self) -> usize {
        self.overlay.len()
    }

    /// Number of distinct logical rows modified in this branch.
    #[inline]
    pub fn row_change_count(&self) -> usize {
        self.row_changes.len()
    }

    /// Forks a nested child branch from this branch's current state, sharing
    /// the pinned base snapshot and cloning only the branch overlay.
    pub fn fork(&self) -> Branch<D> {
        Branch {
            engine: Arc::clone(&self.engine),
            validator: Arc::clone(&self.validator),
            changes: Arc::clone(&self.changes),
            plan_cache: Arc::new(RwLock::new(HashMap::new())),
            base_seq: self.base_seq,
            branch_seq: self.branch_seq,
            catalog_version: self.catalog_version,
            catalog: Arc::clone(&self.catalog),
            snap: self.snap.clone(),
            overlay: Arc::clone(&self.overlay),
            row_changes: self.row_changes.clone(),
            overlay_bytes: self.overlay_bytes,
        }
    }

    /// Starts an isolated interactive transaction layered over this branch's
    /// persistent CoW overlay. Commit it with [`Branch::commit_tx`], or drop it
    /// to roll back only this transaction's changes.
    pub fn begin_tx(&self) -> Tx<D> {
        Tx {
            engine: Arc::clone(&self.engine),
            validator: Arc::clone(&self.validator),
            changes: Arc::clone(&self.changes),
            plan_cache: Arc::clone(&self.plan_cache),
            read_seq: self.base_seq,
            catalog_version: self.catalog_version,
            catalog: Arc::clone(&self.catalog),
            snap: self.snap.clone(),
            base_overlay: Some(Arc::clone(&self.overlay)),
            overlay: BTreeMap::new(),
            read_set: ReadSet::new(),
            row_changes: BTreeMap::new(),
            shadow: true,
        }
    }

    /// Commits a transaction started via [`Branch::begin_tx`] into this branch's
    /// in-memory CoW overlay.
    pub fn commit_tx(&mut self, tx: Tx<D>) -> Result<(u64, ReadSet)> {
        if !tx.shadow || tx.read_seq != self.base_seq {
            return Err(Error::Schema(
                "transaction does not belong to this branch".into(),
            ));
        }
        let Tx {
            base_overlay,
            overlay: tx_overlay,
            row_changes: tx_row_changes,
            read_set,
            ..
        } = tx;
        // Release the tx's Arc handle before `Arc::make_mut` so single-owner
        // branches merge in-place with zero cloning!
        drop(base_overlay);

        if !tx_overlay.is_empty() {
            let branch_ov = Arc::make_mut(&mut self.overlay);
            for (k, v_opt) in tx_overlay {
                let new_sz = overlay_entry_bytes(&k, &v_opt);
                if let Some(prev) = branch_ov.insert(k.clone(), v_opt) {
                    let prev_sz = overlay_entry_bytes(&k, &prev);
                    self.overlay_bytes = self.overlay_bytes.saturating_sub(prev_sz);
                }
                self.overlay_bytes = self.overlay_bytes.saturating_add(new_sz);
            }
            for (raw_pk, rc) in tx_row_changes {
                if let Some(existing) = self.row_changes.get_mut(&raw_pk) {
                    existing.kind = rc.kind;
                    existing.new_row = rc.new_row;
                } else {
                    self.row_changes.insert(raw_pk, rc);
                }
            }
            self.branch_seq = self.branch_seq.saturating_add(1);
        }
        Ok((self.branch_seq, read_set))
    }

    /// Runs a SQL query or DML statement against this branch, committing any
    /// writes into the branch overlay on success and discarding them on error.
    pub fn query_sql(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<(QueryResult, u64, ReadSet)> {
        let mut tx = self.begin_tx();
        let res = tx.query_sql(sql, params)?;
        let (seq, rs) = self.commit_tx(tx)?;
        Ok((res, seq, rs))
    }

    /// Alias for [`Branch::query_sql`] for DML statements.
    pub fn exec_sql(&mut self, sql: &str, params: &[Value]) -> Result<(QueryResult, u64, ReadSet)> {
        self.query_sql(sql, params)
    }

    /// Executes branch-local additive DDL (`CREATE TABLE`, `ALTER TABLE ... ADD COLUMN`,
    /// `CREATE [UNIQUE|FULLTEXT|VECTOR] INDEX`) strictly inside this branch's
    /// catalog without mutating the production store.
    pub fn exec_ddl(&mut self, sql: &str) -> Result<()> {
        let _ = self.apply_ddl_internal(sql, false)?;
        Ok(())
    }

    /// Applies a declarative schema script (`CREATE TABLE`, declaratively added columns,
    /// `ALTER TABLE ADD COLUMN`, `CREATE INDEX`) idempotently to this branch's catalog
    /// and overlay, returning `true` if any schema change was applied.
    pub fn apply_schema_sql(&mut self, sql: &str) -> Result<bool> {
        self.apply_ddl_internal(sql, true)
    }

    fn apply_ddl_internal(&mut self, sql: &str, idempotent: bool) -> Result<bool> {
        let stmts = parse_sql_script(sql)?;
        let mut next_cat = (*self.catalog).clone();
        let mut changed = false;
        for stmt in stmts {
            match stmt {
                Statement::CreateTable(ct) => {
                    if let Ok(existing) = next_cat.table(&ct.name).cloned() {
                        if idempotent {
                            for col_ast in &ct.columns {
                                if existing.column_index(&col_ast.name).is_none() {
                                    let col = sql_col_to_col_def(col_ast)?;
                                    next_cat.add_column(&ct.name, col)?;
                                    changed = true;
                                }
                            }
                            continue;
                        }
                        if ct.if_not_exists {
                            continue;
                        }
                    }
                    let builder = table_builder_from_ast(&ct)?;
                    next_cat.create_table(builder)?;
                    changed = true;
                }
                Statement::AlterTableAddColumn(al) => {
                    if idempotent
                        && next_cat
                            .table(&al.table)
                            .ok()
                            .and_then(|t| t.column_index(&al.column.name))
                            .is_some()
                    {
                        continue;
                    }
                    let col = sql_col_to_col_def(&al.column)?;
                    next_cat.add_column(&al.table, col)?;
                    changed = true;
                }
                Statement::CreateIndex(ci) => {
                    if (ci.if_not_exists || idempotent)
                        && next_cat
                            .table(&ci.table)
                            .ok()
                            .and_then(|t| t.index_by_name(&ci.name))
                            .is_some()
                    {
                        continue;
                    }
                    let cols: Vec<(&str, SortDir)> =
                        ci.columns.iter().map(|(c, d)| (c.as_str(), *d)).collect();
                    let new_idx = next_cat.add_typed_index(&ci.table, &ci.name, &cols, ci.kind)?;
                    changed = true;
                    // Backfill existing visible rows into the branch overlay for the new index.
                    let table_schema = next_cat.table(&ci.table)?.clone();
                    let scan_tx = self.begin_tx();
                    let prefix = table_key_prefix(table_schema.id);
                    let end = prefix_end_bound(&prefix);
                    let raw_rows = scan_tx.scan_raw_merged(&Bound::Included(prefix), &end, None)?;
                    drop(scan_tx);
                    let branch_ov = Arc::make_mut(&mut self.overlay);
                    let mut fts_meta = FtsMeta::default();
                    let mut stage_put = |k: Vec<u8>, v: Vec<u8>| {
                        let new_sz = overlay_entry_bytes(&k, &Some(v.clone()));
                        if let Some(prev) = branch_ov.insert(k.clone(), Some(v)) {
                            let prev_sz = overlay_entry_bytes(&k, &prev);
                            self.overlay_bytes = self.overlay_bytes.saturating_sub(prev_sz);
                        }
                        self.overlay_bytes = self.overlay_bytes.saturating_add(new_sz);
                    };
                    for (raw_pk, raw_val) in raw_rows {
                        let row = table_schema.decode_row(&raw_val)?;
                        let pk_tuple = &raw_pk[5..];
                        match new_idx.kind {
                            IndexKind::BTree { .. } => {
                                let ik = table_schema.encode_index_key_for_row(
                                    &new_idx,
                                    &row.values,
                                    pk_tuple,
                                )?;
                                stage_put(ik, pk_tuple.to_vec());
                            }
                            IndexKind::FullText => {
                                if let Value::Text(ref txt) = row.values[new_idx.columns[0].col_idx]
                                {
                                    let (tf_map, dl) = tokenize_with_tf(txt);
                                    if dl > 0 {
                                        fts_meta.doc_count += 1;
                                        fts_meta.total_tokens += dl as u64;
                                        stage_put(
                                            fts_doclen_key(table_schema.id, new_idx.id, pk_tuple),
                                            dl.to_le_bytes().to_vec(),
                                        );
                                        for (tok, tf) in tf_map {
                                            stage_put(
                                                fts_posting_key(
                                                    table_schema.id,
                                                    new_idx.id,
                                                    &tok,
                                                    pk_tuple,
                                                ),
                                                tf.to_le_bytes().to_vec(),
                                            );
                                        }
                                    }
                                }
                            }
                            IndexKind::Vector { .. } => {
                                if let Some(v) =
                                    value_to_f32_vec(&row.values[new_idx.columns[0].col_idx])?
                                {
                                    let qv = QuantizedVector::quantize(&v)?;
                                    stage_put(
                                        vector_entry_key(table_schema.id, new_idx.id, pk_tuple),
                                        qv.encode(),
                                    );
                                }
                            }
                        }
                    }
                    if matches!(new_idx.kind, IndexKind::FullText) {
                        stage_put(fts_meta_key(table_schema.id, new_idx.id), fts_meta.encode());
                    }
                }
                other => {
                    return Err(Error::Schema(format!(
                        "exec_ddl() only accepts DDL statements, found {other:?}"
                    )));
                }
            }
        }
        self.catalog = Arc::new(next_cat);
        self.catalog_version = self.catalog_version.saturating_add(1);
        if let Ok(mut guard) = self.plan_cache.write() {
            guard.clear();
        }
        Ok(changed)
    }

    /// Returns all net logical row changes accumulated in this branch in O(Δ) time.
    pub fn diff(&self) -> Vec<RowChange> {
        self.row_changes.values().cloned().collect()
    }
}
