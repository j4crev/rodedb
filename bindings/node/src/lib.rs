use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use napi::bindgen_prelude::*;
use napi_derive::napi;
use rodedb::{
    ColumnType, EngineOptions, Error as RodeError, FileDir, JsonValue, PreparedQuery, QueryResult,
    Store, Tx, Value, prepare_query,
};
use serde_json::{Map as JsonMap, Number as JsonNumber, Value as SerdeJson, json};

#[napi(object)]
#[derive(Default)]
pub struct OpenOptions {
    /// SIEVE page cache memory budget in bytes (default: 64 MiB).
    pub memory_limit_bytes: Option<i64>,
    /// WAL size threshold for automatic CoW superblock checkpointing in bytes (default: 16 MiB).
    pub checkpoint_wal_bytes: Option<i64>,
    /// Maximum dirty pages buffered before spilling to `data.rode`.
    pub max_dirty_pages: Option<u32>,
    /// Maximum concurrent commits coalesced into one WAL fsync (default: 256).
    pub max_group_commit_batch: Option<u32>,
}

fn to_usize(val: i64, field: &str) -> Result<usize> {
    usize::try_from(val).map_err(|_| Error::from_reason(format!("{field} must be non-negative")))
}

fn to_u64(val: i64, field: &str) -> Result<u64> {
    u64::try_from(val).map_err(|_| Error::from_reason(format!("{field} must be non-negative")))
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("0x");
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

fn decode_hex(s: &str) -> Result<Vec<u8>> {
    let hex = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .unwrap_or(s);
    if !hex.len().is_multiple_of(2) {
        return Err(Error::from_reason(format!("odd-length hex string `{s}`")));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for chunk in hex.as_bytes().as_chunks::<2>().0 {
        let pair = std::str::from_utf8(chunk)
            .map_err(|_| Error::from_reason(format!("invalid hex `{s}`")))?;
        let byte = u8::from_str_radix(pair, 16)
            .map_err(|_| Error::from_reason(format!("invalid hex byte `{pair}` in `{s}`")))?;
        out.push(byte);
    }
    Ok(out)
}

fn serde_to_json_value(v: &SerdeJson) -> JsonValue {
    match v {
        SerdeJson::Null => JsonValue::Null,
        SerdeJson::Bool(b) => JsonValue::Bool(*b),
        SerdeJson::Number(n) => {
            if let Some(i) = n.as_i64() {
                JsonValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                if let Ok(i) = i64::try_from(u) {
                    JsonValue::Int(i)
                } else {
                    JsonValue::Float(u as f64)
                }
            } else {
                JsonValue::Float(n.as_f64().unwrap_or(0.0))
            }
        }
        SerdeJson::String(s) => JsonValue::String(s.clone()),
        SerdeJson::Array(items) => {
            JsonValue::Array(items.iter().map(serde_to_json_value).collect())
        }
        SerdeJson::Object(map) => {
            let mut out = BTreeMap::new();
            for (k, val) in map {
                out.insert(k.clone(), serde_to_json_value(val));
            }
            JsonValue::Object(out)
        }
    }
}

fn json_value_to_serde(v: &JsonValue) -> SerdeJson {
    match v {
        JsonValue::Null => SerdeJson::Null,
        JsonValue::Bool(b) => SerdeJson::Bool(*b),
        JsonValue::Int(i) => SerdeJson::from(*i),
        JsonValue::Float(f) => JsonNumber::from_f64(*f)
            .map(SerdeJson::Number)
            .unwrap_or(SerdeJson::Null),
        JsonValue::String(s) => SerdeJson::String(s.clone()),
        JsonValue::Array(items) => {
            SerdeJson::Array(items.iter().map(json_value_to_serde).collect())
        }
        JsonValue::Object(map) => {
            let mut out = JsonMap::with_capacity(map.len());
            for (k, val) in map {
                out.insert(k.clone(), json_value_to_serde(val));
            }
            SerdeJson::Object(out)
        }
    }
}

fn value_to_serde(v: &Value) -> SerdeJson {
    match v {
        Value::Null => SerdeJson::Null,
        Value::Bool(b) => SerdeJson::Bool(*b),
        Value::Int(i) => SerdeJson::from(*i),
        Value::UInt(u) => SerdeJson::from(*u),
        Value::Float(f) => JsonNumber::from_f64(*f)
            .map(SerdeJson::Number)
            .unwrap_or(SerdeJson::Null),
        Value::Timestamp(ts) => SerdeJson::from(*ts),
        Value::Text(s) => SerdeJson::String(s.clone()),
        Value::Bytes(bytes) => SerdeJson::String(encode_hex(bytes)),
        Value::Json(j) => json_value_to_serde(j),
    }
}

fn json_to_value(raw: &SerdeJson, expected: Option<ColumnType>) -> Result<Value> {
    if raw.is_null() {
        return Ok(Value::Null);
    }
    match expected {
        Some(ColumnType::Bool) => raw
            .as_bool()
            .map(Value::Bool)
            .ok_or_else(|| Error::from_reason(format!("expected BOOL parameter, got {raw}"))),
        Some(ColumnType::Int) => raw
            .as_i64()
            .map(Value::Int)
            .ok_or_else(|| Error::from_reason(format!("expected INT parameter, got {raw}"))),
        Some(ColumnType::UInt) => raw
            .as_u64()
            .map(Value::UInt)
            .ok_or_else(|| Error::from_reason(format!("expected UINT parameter, got {raw}"))),
        Some(ColumnType::Float) => raw
            .as_f64()
            .map(Value::Float)
            .ok_or_else(|| Error::from_reason(format!("expected FLOAT parameter, got {raw}"))),
        Some(ColumnType::Timestamp) => raw
            .as_i64()
            .map(Value::Timestamp)
            .ok_or_else(|| Error::from_reason(format!("expected TIMESTAMP parameter, got {raw}"))),
        Some(ColumnType::Text) => match raw {
            SerdeJson::String(s) => Ok(Value::Text(s.clone())),
            other => Ok(Value::Text(other.to_string())),
        },
        Some(ColumnType::Bytes) => match raw {
            SerdeJson::String(s) => decode_hex(s).map(Value::Bytes),
            SerdeJson::Array(arr) => {
                let mut out = Vec::with_capacity(arr.len());
                for item in arr {
                    let b = item
                        .as_u64()
                        .and_then(|n| u8::try_from(n).ok())
                        .ok_or_else(|| {
                            Error::from_reason(format!("invalid byte in BYTES array: {item}"))
                        })?;
                    out.push(b);
                }
                Ok(Value::Bytes(out))
            }
            other => Err(Error::from_reason(format!(
                "expected BYTES parameter, got {other}"
            ))),
        },
        Some(ColumnType::Json) => Ok(Value::Json(serde_to_json_value(raw))),
        None => match raw {
            SerdeJson::Null => Ok(Value::Null),
            SerdeJson::Bool(b) => Ok(Value::Bool(*b)),
            SerdeJson::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Value::Int(i))
                } else if let Some(u) = n.as_u64() {
                    Ok(Value::UInt(u))
                } else {
                    Ok(Value::Float(n.as_f64().unwrap_or(0.0)))
                }
            }
            SerdeJson::String(s) => Ok(Value::Text(s.clone())),
            SerdeJson::Array(_) | SerdeJson::Object(_) => Ok(Value::Json(serde_to_json_value(raw))),
        },
    }
}

fn bind_params(params: Option<Vec<SerdeJson>>, prepared: &PreparedQuery) -> Result<Vec<Value>> {
    let Some(items) = params else {
        return Ok(Vec::new());
    };
    items
        .iter()
        .enumerate()
        .map(|(idx, raw)| {
            let expected = prepared.param_types.get(idx).copied().flatten();
            json_to_value(raw, expected)
        })
        .collect()
}

fn query_result_to_json(res: &QueryResult, seq: Option<u64>) -> SerdeJson {
    let rows: Vec<SerdeJson> = res
        .rows
        .iter()
        .map(|row| {
            let mut map = JsonMap::with_capacity(res.columns.len());
            for (idx, col) in res.columns.iter().enumerate() {
                let val = row.get(idx).map(value_to_serde).unwrap_or(SerdeJson::Null);
                map.insert(col.clone(), val);
            }
            SerdeJson::Object(map)
        })
        .collect();

    let mut obj = JsonMap::new();
    obj.insert("columns".into(), json!(res.columns));
    obj.insert("rows".into(), SerdeJson::Array(rows));
    obj.insert("rowsAffected".into(), json!(res.rows_affected));
    obj.insert("plan".into(), json!(res.plan_summary));
    if let Some(s) = seq {
        obj.insert("seq".into(), json!(s));
    }
    SerdeJson::Object(obj)
}

fn map_rodedb_err(err: RodeError) -> Error {
    match err {
        RodeError::Conflict(msg) => Error::from_reason(format!("RODEDB_CONFLICT: {msg}")),
        other => Error::from_reason(other.to_string()),
    }
}

#[napi]
pub struct NativeRodeDB {
    store: Arc<RwLock<Option<Arc<Store<FileDir>>>>>,
    txs: Arc<Mutex<HashMap<u64, Tx<FileDir>>>>,
    next_tx_id: Arc<AtomicU64>,
}

impl NativeRodeDB {
    fn get_store(&self) -> Result<Arc<Store<FileDir>>> {
        let guard = self
            .store
            .read()
            .map_err(|_| Error::from_reason("database lock poisoned"))?;
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| Error::from_reason("database is closed"))
    }
}

#[napi]
impl NativeRodeDB {
    #[napi(factory)]
    pub fn open(dir: String, options: Option<OpenOptions>) -> Result<Self> {
        let opts_in = options.unwrap_or_default();
        let mut opts = EngineOptions::default();
        if let Some(mem) = opts_in.memory_limit_bytes {
            opts.memory_limit_bytes = to_usize(mem, "memoryLimitBytes")?;
        }
        if let Some(wal) = opts_in.checkpoint_wal_bytes {
            opts.checkpoint_wal_bytes = to_u64(wal, "checkpointWalBytes")?;
        }
        if let Some(dirty) = opts_in.max_dirty_pages {
            opts.max_dirty_pages = Some(dirty as usize);
        }
        if let Some(batch) = opts_in.max_group_commit_batch {
            opts.max_group_commit_batch = batch as usize;
        }
        let store = Store::open(&dir, opts).map_err(map_rodedb_err)?;
        Ok(Self {
            store: Arc::new(RwLock::new(Some(Arc::new(store)))),
            txs: Arc::new(Mutex::new(HashMap::new())),
            next_tx_id: Arc::new(AtomicU64::new(1)),
        })
    }

    #[napi]
    pub fn exec_ddl(&self, sql: String) -> Result<()> {
        let store = self.get_store()?;
        store.exec_ddl(&sql).map_err(map_rodedb_err)
    }

    #[napi]
    pub fn query(&self, sql: String, params: Option<Vec<SerdeJson>>) -> Result<SerdeJson> {
        let store = self.get_store()?;
        let prepared = store.prepare_sql(&sql).map_err(map_rodedb_err)?;
        let typed = bind_params(params, &prepared)?;
        let (qr, seq, _rs) = store
            .transact(|tx| tx.query_prepared(&prepared, &typed))
            .map_err(map_rodedb_err)?;
        Ok(query_result_to_json(&qr, Some(seq)))
    }

    #[napi]
    pub async fn query_async(
        &self,
        sql: String,
        params: Option<Vec<SerdeJson>>,
    ) -> Result<SerdeJson> {
        let store = self.get_store()?;
        napi::tokio::task::spawn_blocking(move || {
            let prepared = store.prepare_sql(&sql).map_err(map_rodedb_err)?;
            let typed = bind_params(params, &prepared)?;
            let (qr, seq, _rs) = store
                .transact(|tx| tx.query_prepared(&prepared, &typed))
                .map_err(map_rodedb_err)?;
            Ok(query_result_to_json(&qr, Some(seq)))
        })
        .await
        .map_err(|e| Error::from_reason(format!("worker task failed: {e}")))?
    }

    #[napi]
    pub fn tx_begin(&self, shadow: bool) -> Result<i64> {
        let store = self.get_store()?;
        let tx = if shadow {
            store.begin_shadow()
        } else {
            store.begin()
        };
        let tx_id = self.next_tx_id.fetch_add(1, Ordering::Relaxed);
        let mut txs = self
            .txs
            .lock()
            .map_err(|_| Error::from_reason("transaction map lock poisoned"))?;
        txs.insert(tx_id, tx);
        Ok(tx_id as i64)
    }

    #[napi]
    pub fn tx_query(
        &self,
        tx_id: i64,
        sql: String,
        params: Option<Vec<SerdeJson>>,
    ) -> Result<SerdeJson> {
        let id = to_u64(tx_id, "txId")?;
        let mut txs = self
            .txs
            .lock()
            .map_err(|_| Error::from_reason("transaction map lock poisoned"))?;
        let tx = txs
            .get_mut(&id)
            .ok_or_else(|| Error::from_reason(format!("unknown or closed transaction {id}")))?;
        let prepared = prepare_query(tx.catalog(), &sql).map_err(map_rodedb_err)?;
        let typed = bind_params(params, &prepared)?;
        let qr = tx
            .query_prepared(&prepared, &typed)
            .map_err(map_rodedb_err)?;
        Ok(query_result_to_json(&qr, None))
    }

    #[napi]
    pub fn tx_commit(&self, tx_id: i64) -> Result<i64> {
        let id = to_u64(tx_id, "txId")?;
        let tx = {
            let mut txs = self
                .txs
                .lock()
                .map_err(|_| Error::from_reason("transaction map lock poisoned"))?;
            txs.remove(&id)
                .ok_or_else(|| Error::from_reason(format!("unknown or closed transaction {id}")))?
        };
        let (seq, _rs) = tx.commit().map_err(map_rodedb_err)?;
        Ok(seq as i64)
    }

    #[napi]
    pub fn tx_rollback(&self, tx_id: i64) -> Result<()> {
        let id = to_u64(tx_id, "txId")?;
        if let Ok(mut txs) = self.txs.lock() {
            txs.remove(&id);
        }
        Ok(())
    }

    #[napi]
    pub fn checkpoint(&self) -> Result<i64> {
        let store = self.get_store()?;
        let seq = store.checkpoint().map_err(map_rodedb_err)?;
        Ok(seq as i64)
    }

    #[napi]
    pub fn stats(&self) -> Result<SerdeJson> {
        let store = self.get_store()?;
        let s = store.stats().map_err(map_rodedb_err)?;
        Ok(json!({
            "committedSeq": s.committed_seq,
            "checkpointGen": s.checkpoint_gen,
            "durableCheckpointSeq": s.durable_checkpoint_seq,
            "entryCount": s.entry_count,
            "nextPageId": s.next_page_id,
            "freePages": s.free_pages,
            "pendingRetirePages": s.pending_retire_pages,
            "activeSnapshots": s.active_snapshots,
            "dirtyPages": s.dirty_pages,
            "cache": {
                "hits": s.cache.hits,
                "misses": s.cache.misses,
                "evictions": s.cache.evictions,
                "entries": s.cache.entries,
                "capacity": s.cache.capacity,
            }
        }))
    }

    #[napi]
    pub fn close(&self) -> Result<()> {
        if let Ok(mut txs) = self.txs.lock() {
            txs.clear();
        }
        let store_opt = self
            .store
            .write()
            .map_err(|_| Error::from_reason("database lock poisoned"))?
            .take();
        if let Some(store_arc) = store_opt {
            match Arc::try_unwrap(store_arc) {
                Ok(store) => store.close().map_err(map_rodedb_err)?,
                Err(_) => {
                    return Err(Error::from_reason(
                        "cannot close rodeDB while operations are still in flight",
                    ));
                }
            }
        }
        Ok(())
    }
}
