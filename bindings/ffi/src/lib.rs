//! C ABI shared/static library for embedding `rodedb` in Go (`purego` / `cgo`),
//! C/C++, Zig, C#, Ruby, and other languages.
//!
//! All exported functions accept only scalar integers and pointers (no structs
//! by value and no C callbacks) so `ebitengine/purego` (`CGO_ENABLED=0`) can
//! bind them directly on Linux and macOS (amd64 & arm64).

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use rodedb::{
    ColumnType, EngineOptions, Error, FileDir, JsonValue, PreparedQuery, QueryResult, Store, Tx,
    Value, prepare_query,
};
use serde::Deserialize;
use serde_json::{Map as JsonMap, Number as JsonNumber, Value as SerdeJson, json};

const RC_OK: i32 = 0;
const RC_ERR: i32 = -1;
const RC_INVALID_ARG: i32 = -2;
const RC_CONFLICT: i32 = -3;

#[derive(Debug, Deserialize)]
struct OpenConfig {
    dir: String,
    memory_limit_bytes: Option<usize>,
    checkpoint_wal_bytes: Option<u64>,
    max_dirty_pages: Option<usize>,
    max_group_commit_batch: Option<usize>,
}

/// Opaque handle returned by [`rodedb_open`].
pub struct RodeDbHandle {
    store: RwLock<Option<Arc<Store<FileDir>>>>,
    txs: Mutex<HashMap<u64, Tx<FileDir>>>,
    next_tx_id: AtomicU64,
}

impl RodeDbHandle {
    fn get_store(&self) -> Result<Arc<Store<FileDir>>, String> {
        let guard = self
            .store
            .read()
            .map_err(|_| "database lock poisoned".to_string())?;
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| "database is closed".to_string())
    }
}

unsafe fn read_bytes<'a>(ptr: *const u8, len: usize) -> Result<&'a [u8], String> {
    if len == 0 {
        return Ok(&[]);
    }
    if ptr.is_null() {
        return Err("null pointer with non-zero length".to_string());
    }
    Ok(unsafe { slice::from_raw_parts(ptr, len) })
}

unsafe fn read_str<'a>(ptr: *const u8, len: usize) -> Result<&'a str, String> {
    let bytes = unsafe { read_bytes(ptr, len)? };
    std::str::from_utf8(bytes).map_err(|e| format!("invalid UTF-8: {e}"))
}

unsafe fn write_out(buf: Vec<u8>, out_ptr: *mut *mut u8, out_len: *mut usize) {
    if out_ptr.is_null() || out_len.is_null() {
        return;
    }
    let boxed: Box<[u8]> = buf.into_boxed_slice();
    let len = boxed.len();
    let ptr = Box::into_raw(boxed) as *mut u8;
    unsafe {
        *out_ptr = ptr;
        *out_len = len;
    }
}

unsafe fn write_err(msg: impl Into<String>, err_ptr: *mut *mut u8, err_len: *mut usize) {
    unsafe { write_out(msg.into().into_bytes(), err_ptr, err_len) };
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("0x");
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

fn decode_hex(s: &str) -> Result<Vec<u8>, String> {
    let hex = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .unwrap_or(s);
    if !hex.len().is_multiple_of(2) {
        return Err(format!("odd-length hex string `{s}`"));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for chunk in hex.as_bytes().as_chunks::<2>().0 {
        let pair = std::str::from_utf8(chunk).map_err(|_| format!("invalid hex `{s}`"))?;
        let byte = u8::from_str_radix(pair, 16)
            .map_err(|_| format!("invalid hex byte `{pair}` in `{s}`"))?;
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

fn json_to_value(raw: &SerdeJson, expected: Option<ColumnType>) -> Result<Value, String> {
    if raw.is_null() {
        return Ok(Value::Null);
    }
    match expected {
        Some(ColumnType::Bool) => raw
            .as_bool()
            .map(Value::Bool)
            .ok_or_else(|| format!("expected BOOL parameter, got {raw}")),
        Some(ColumnType::Int) => raw
            .as_i64()
            .map(Value::Int)
            .ok_or_else(|| format!("expected INT parameter, got {raw}")),
        Some(ColumnType::UInt) => raw
            .as_u64()
            .map(Value::UInt)
            .ok_or_else(|| format!("expected UINT parameter, got {raw}")),
        Some(ColumnType::Float) => raw
            .as_f64()
            .map(Value::Float)
            .ok_or_else(|| format!("expected FLOAT parameter, got {raw}")),
        Some(ColumnType::Timestamp) => raw
            .as_i64()
            .map(Value::Timestamp)
            .ok_or_else(|| format!("expected TIMESTAMP parameter, got {raw}")),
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
                        .ok_or_else(|| format!("invalid byte in BYTES array: {item}"))?;
                    out.push(b);
                }
                Ok(Value::Bytes(out))
            }
            other => Err(format!("expected BYTES parameter, got {other}")),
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

fn parse_params(params_bytes: &[u8], prepared: &PreparedQuery) -> Result<Vec<Value>, String> {
    if params_bytes.is_empty() {
        return Ok(Vec::new());
    }
    let parsed: SerdeJson =
        serde_json::from_slice(params_bytes).map_err(|e| format!("invalid params JSON: {e}"))?;
    let items = match parsed {
        SerdeJson::Null => return Ok(Vec::new()),
        SerdeJson::Array(arr) => arr,
        _ => return Err("params JSON must be an array".to_string()),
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
    obj.insert("rows_affected".into(), json!(res.rows_affected));
    obj.insert("plan".into(), json!(res.plan_summary));
    if let Some(s) = seq {
        obj.insert("seq".into(), json!(s));
    }
    SerdeJson::Object(obj)
}

fn error_code(err: &Error) -> i32 {
    match err {
        Error::Conflict(_) => RC_CONFLICT,
        _ => RC_ERR,
    }
}

/// Opens or creates a rodeDB store.
///
/// # Safety
/// Pointer/length pairs must reference valid memory for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_open(
    config_json_ptr: *const u8,
    config_json_len: usize,
    err_ptr: *mut *mut u8,
    err_len: *mut usize,
) -> *mut RodeDbHandle {
    let res = catch_unwind(AssertUnwindSafe(|| {
        let cfg_bytes = unsafe { read_bytes(config_json_ptr, config_json_len)? };
        let cfg: OpenConfig = serde_json::from_slice(cfg_bytes)
            .map_err(|e| format!("invalid open config JSON: {e}"))?;

        let mut opts = EngineOptions::default();
        if let Some(mem) = cfg.memory_limit_bytes {
            opts.memory_limit_bytes = mem;
        }
        if let Some(wal) = cfg.checkpoint_wal_bytes {
            opts.checkpoint_wal_bytes = wal;
        }
        if let Some(dirty) = cfg.max_dirty_pages {
            opts.max_dirty_pages = Some(dirty);
        }
        if let Some(batch) = cfg.max_group_commit_batch {
            opts.max_group_commit_batch = batch;
        }

        let store = Store::open(&cfg.dir, opts).map_err(|e| e.to_string())?;
        Ok::<RodeDbHandle, String>(RodeDbHandle {
            store: RwLock::new(Some(Arc::new(store))),
            txs: Mutex::new(HashMap::new()),
            next_tx_id: AtomicU64::new(1),
        })
    }));

    match res {
        Ok(Ok(handle)) => Box::into_raw(Box::new(handle)),
        Ok(Err(msg)) => {
            unsafe { write_err(msg, err_ptr, err_len) };
            std::ptr::null_mut()
        }
        Err(_) => {
            unsafe { write_err("panic inside rodedb_open", err_ptr, err_len) };
            std::ptr::null_mut()
        }
    }
}

/// Closes and frees a [`RodeDbHandle`].
///
/// # Safety
/// `handle` must be a valid pointer returned by `rodedb_open` and must not be
/// used again after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_close(
    handle: *mut RodeDbHandle,
    err_ptr: *mut *mut u8,
    err_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        return RC_INVALID_ARG;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let boxed = unsafe { Box::from_raw(handle) };
        // Drop any open transactions so the underlying Engine has refcount 1.
        if let Ok(mut txs) = boxed.txs.lock() {
            txs.clear();
        }
        let store_opt = boxed
            .store
            .write()
            .map_err(|_| "database lock poisoned".to_string())?
            .take();
        if let Some(store_arc) = store_opt {
            match Arc::try_unwrap(store_arc) {
                Ok(store) => store.close().map_err(|e| e.to_string())?,
                Err(_) => {
                    return Err("cannot close rodeDB while operations are still in flight".into());
                }
            }
        }
        Ok::<(), String>(())
    }));

    match res {
        Ok(Ok(())) => RC_OK,
        Ok(Err(msg)) => {
            unsafe { write_err(msg, err_ptr, err_len) };
            RC_ERR
        }
        Err(_) => {
            unsafe { write_err("panic inside rodedb_close", err_ptr, err_len) };
            RC_ERR
        }
    }
}

/// Executes a SQL DDL script.
///
/// # Safety
/// `handle` must be valid; `sql_ptr`/`sql_len` must point to UTF-8 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_exec_ddl(
    handle: *mut RodeDbHandle,
    sql_ptr: *const u8,
    sql_len: usize,
    err_ptr: *mut *mut u8,
    err_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        return RC_INVALID_ARG;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        let store = h.get_store()?;
        let sql = unsafe { read_str(sql_ptr, sql_len)? };
        store.exec_ddl(sql).map_err(|e| e.to_string())
    }));

    match res {
        Ok(Ok(())) => RC_OK,
        Ok(Err(msg)) => {
            unsafe { write_err(msg, err_ptr, err_len) };
            RC_ERR
        }
        Err(_) => {
            unsafe { write_err("panic inside rodedb_exec_ddl", err_ptr, err_len) };
            RC_ERR
        }
    }
}

/// Executes a SQL query or DML statement in an auto-retrying SSI transaction.
///
/// # Safety
/// `handle` must be valid; buffers must be valid for the call duration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_query(
    handle: *mut RodeDbHandle,
    sql_ptr: *const u8,
    sql_len: usize,
    params_json_ptr: *const u8,
    params_json_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        return RC_INVALID_ARG;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        let store = h.get_store().map_err(|m| (RC_ERR, m))?;
        let sql = unsafe { read_str(sql_ptr, sql_len) }.map_err(|m| (RC_ERR, m))?;
        let params_bytes =
            unsafe { read_bytes(params_json_ptr, params_json_len) }.map_err(|m| (RC_ERR, m))?;
        let prepared = store
            .prepare_sql(sql)
            .map_err(|e| (error_code(&e), e.to_string()))?;
        let params = parse_params(params_bytes, &prepared).map_err(|m| (RC_ERR, m))?;

        let (qr, seq, _rs) = store
            .transact(|tx| tx.query_prepared(&prepared, &params))
            .map_err(|e| (error_code(&e), e.to_string()))?;
        let json_bytes = serde_json::to_vec(&query_result_to_json(&qr, Some(seq)))
            .map_err(|e| (RC_ERR, e.to_string()))?;
        Ok::<Vec<u8>, (i32, String)>(json_bytes)
    }));

    match res {
        Ok(Ok(bytes)) => {
            unsafe { write_out(bytes, out_ptr, out_len) };
            RC_OK
        }
        Ok(Err((code, msg))) => {
            unsafe { write_err(msg, out_ptr, out_len) };
            code
        }
        Err(_) => {
            unsafe { write_err("panic inside rodedb_query", out_ptr, out_len) };
            RC_ERR
        }
    }
}

/// Begins an interactive SSI transaction (or shadow overlay when `shadow != 0`).
///
/// # Safety
/// `handle` and `tx_id_out` must be valid pointers.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_tx_begin(
    handle: *mut RodeDbHandle,
    shadow: u32,
    tx_id_out: *mut u64,
    err_ptr: *mut *mut u8,
    err_len: *mut usize,
) -> i32 {
    if handle.is_null() || tx_id_out.is_null() {
        return RC_INVALID_ARG;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        let store = h.get_store()?;
        let tx = if shadow != 0 {
            store.begin_shadow()
        } else {
            store.begin()
        };
        let tx_id = h.next_tx_id.fetch_add(1, Ordering::Relaxed);
        let mut txs = h
            .txs
            .lock()
            .map_err(|_| "transaction map lock poisoned".to_string())?;
        txs.insert(tx_id, tx);
        Ok::<u64, String>(tx_id)
    }));

    match res {
        Ok(Ok(tx_id)) => {
            unsafe { *tx_id_out = tx_id };
            RC_OK
        }
        Ok(Err(msg)) => {
            unsafe { write_err(msg, err_ptr, err_len) };
            RC_ERR
        }
        Err(_) => {
            unsafe { write_err("panic inside rodedb_tx_begin", err_ptr, err_len) };
            RC_ERR
        }
    }
}

/// Executes a SQL query or DML statement inside an open transaction.
///
/// # Safety
/// `handle` must be valid; buffers must be valid for the call duration.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_tx_query(
    handle: *mut RodeDbHandle,
    tx_id: u64,
    sql_ptr: *const u8,
    sql_len: usize,
    params_json_ptr: *const u8,
    params_json_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        return RC_INVALID_ARG;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        let sql = unsafe { read_str(sql_ptr, sql_len) }.map_err(|m| (RC_ERR, m))?;
        let params_bytes =
            unsafe { read_bytes(params_json_ptr, params_json_len) }.map_err(|m| (RC_ERR, m))?;
        let mut txs = h
            .txs
            .lock()
            .map_err(|_| (RC_ERR, "transaction map lock poisoned".to_string()))?;
        let tx = txs
            .get_mut(&tx_id)
            .ok_or_else(|| (RC_ERR, format!("unknown or closed transaction {tx_id}")))?;
        let prepared =
            prepare_query(tx.catalog(), sql).map_err(|e| (error_code(&e), e.to_string()))?;
        let params = parse_params(params_bytes, &prepared).map_err(|m| (RC_ERR, m))?;
        let qr = tx
            .query_prepared(&prepared, &params)
            .map_err(|e| (error_code(&e), e.to_string()))?;
        let json_bytes = serde_json::to_vec(&query_result_to_json(&qr, None))
            .map_err(|e| (RC_ERR, e.to_string()))?;
        Ok::<Vec<u8>, (i32, String)>(json_bytes)
    }));

    match res {
        Ok(Ok(bytes)) => {
            unsafe { write_out(bytes, out_ptr, out_len) };
            RC_OK
        }
        Ok(Err((code, msg))) => {
            unsafe { write_err(msg, out_ptr, out_len) };
            code
        }
        Err(_) => {
            unsafe { write_err("panic inside rodedb_tx_query", out_ptr, out_len) };
            RC_ERR
        }
    }
}

/// Commits an open transaction, consuming `tx_id`.
///
/// # Safety
/// `handle` must be valid. `seq_out` may be null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_tx_commit(
    handle: *mut RodeDbHandle,
    tx_id: u64,
    seq_out: *mut u64,
    err_ptr: *mut *mut u8,
    err_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        return RC_INVALID_ARG;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        let tx = {
            let mut txs = h
                .txs
                .lock()
                .map_err(|_| (RC_ERR, "transaction map lock poisoned".to_string()))?;
            txs.remove(&tx_id)
                .ok_or_else(|| (RC_ERR, format!("unknown or closed transaction {tx_id}")))?
        };
        let (seq, _rs) = tx.commit().map_err(|e| (error_code(&e), e.to_string()))?;
        Ok::<u64, (i32, String)>(seq)
    }));

    match res {
        Ok(Ok(seq)) => {
            if !seq_out.is_null() {
                unsafe { *seq_out = seq };
            }
            RC_OK
        }
        Ok(Err((code, msg))) => {
            unsafe { write_err(msg, err_ptr, err_len) };
            code
        }
        Err(_) => {
            unsafe { write_err("panic inside rodedb_tx_commit", err_ptr, err_len) };
            RC_ERR
        }
    }
}

/// Rolls back and drops an open transaction.
///
/// # Safety
/// `handle` must be valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_tx_rollback(handle: *mut RodeDbHandle, tx_id: u64) -> i32 {
    if handle.is_null() {
        return RC_INVALID_ARG;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        if let Ok(mut txs) = h.txs.lock() {
            txs.remove(&tx_id);
        }
    }));
    if res.is_ok() { RC_OK } else { RC_ERR }
}

/// Forces a CoW superblock checkpoint and WAL rotation.
///
/// # Safety
/// `handle` must be valid. `seq_out` may be null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_checkpoint(
    handle: *mut RodeDbHandle,
    seq_out: *mut u64,
    err_ptr: *mut *mut u8,
    err_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        return RC_INVALID_ARG;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        let store = h.get_store()?;
        store.checkpoint().map_err(|e| e.to_string())
    }));

    match res {
        Ok(Ok(seq)) => {
            if !seq_out.is_null() {
                unsafe { *seq_out = seq };
            }
            RC_OK
        }
        Ok(Err(msg)) => {
            unsafe { write_err(msg, err_ptr, err_len) };
            RC_ERR
        }
        Err(_) => {
            unsafe { write_err("panic inside rodedb_checkpoint", err_ptr, err_len) };
            RC_ERR
        }
    }
}

/// Returns storage engine and SIEVE buffer pool statistics as UTF-8 JSON.
///
/// # Safety
/// `handle` must be valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_stats(
    handle: *mut RodeDbHandle,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null() {
        return RC_INVALID_ARG;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let h = unsafe { &*handle };
        let store = h.get_store()?;
        let s = store.stats().map_err(|e| e.to_string())?;
        let payload = json!({
            "committed_seq": s.committed_seq,
            "checkpoint_gen": s.checkpoint_gen,
            "durable_checkpoint_seq": s.durable_checkpoint_seq,
            "entry_count": s.entry_count,
            "next_page_id": s.next_page_id,
            "free_pages": s.free_pages,
            "pending_retire_pages": s.pending_retire_pages,
            "active_snapshots": s.active_snapshots,
            "dirty_pages": s.dirty_pages,
            "cache": {
                "hits": s.cache.hits,
                "misses": s.cache.misses,
                "evictions": s.cache.evictions,
                "entries": s.cache.entries,
                "capacity": s.cache.capacity,
            }
        });
        serde_json::to_vec(&payload).map_err(|e| e.to_string())
    }));

    match res {
        Ok(Ok(bytes)) => {
            unsafe { write_out(bytes, out_ptr, out_len) };
            RC_OK
        }
        Ok(Err(msg)) => {
            unsafe { write_err(msg, out_ptr, out_len) };
            RC_ERR
        }
        Err(_) => {
            unsafe { write_err("panic inside rodedb_stats", out_ptr, out_len) };
            RC_ERR
        }
    }
}

/// Frees a buffer returned by any `rodedb_*` function.
///
/// # Safety
/// `ptr` and `len` must match a buffer allocated by this library and not yet freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rodedb_free_buf(ptr: *mut u8, len: usize) {
    if ptr.is_null() {
        return;
    }
    let slice_ptr = std::ptr::slice_from_raw_parts_mut(ptr, len);
    unsafe {
        drop(Box::from_raw(slice_ptr));
    }
}
