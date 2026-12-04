use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use pyo3::create_exception;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PyNone, PyString, PyTuple};
use rodedb::{
    ColumnType, EngineOptions, Error as RodeError, FileDir, JsonValue, PreparedQuery, QueryResult,
    Store, Tx, Value, prepare_query,
};
use serde_json::{Map as JsonMap, Number as JsonNumber, Value as SerdeJson, json};

create_exception!(_native, ConflictError, PyRuntimeError);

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

fn py_to_json(obj: &Bound<'_, PyAny>) -> PyResult<SerdeJson> {
    if obj.is_none() {
        return Ok(SerdeJson::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        return Ok(SerdeJson::Bool(obj.extract::<bool>()?));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(i) = obj.extract::<i64>() {
            return Ok(SerdeJson::Number(JsonNumber::from(i)));
        }
        if let Ok(u) = obj.extract::<u64>() {
            return Ok(SerdeJson::Number(JsonNumber::from(u)));
        }
        return Err(PyValueError::new_err("integer out of 64-bit range"));
    }
    if obj.is_instance_of::<PyFloat>() {
        let f: f64 = obj.extract()?;
        let n = JsonNumber::from_f64(f)
            .ok_or_else(|| PyValueError::new_err("NaN and Infinity are not valid JSON numbers"))?;
        return Ok(SerdeJson::Number(n));
    }
    if obj.is_instance_of::<PyString>() {
        return Ok(SerdeJson::String(obj.extract::<String>()?));
    }
    if let Ok(b) = obj.downcast::<PyBytes>() {
        return Ok(SerdeJson::String(encode_hex(b.as_bytes())));
    }
    if let Ok(list) = obj.downcast::<PyList>() {
        let mut out = Vec::with_capacity(list.len());
        for item in list.iter() {
            out.push(py_to_json(&item)?);
        }
        return Ok(SerdeJson::Array(out));
    }
    if let Ok(tuple) = obj.downcast::<PyTuple>() {
        let mut out = Vec::with_capacity(tuple.len());
        for item in tuple.iter() {
            out.push(py_to_json(&item)?);
        }
        return Ok(SerdeJson::Array(out));
    }
    if let Ok(dict) = obj.downcast::<PyDict>() {
        let mut map = JsonMap::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let key: String = k
                .extract()
                .map_err(|_| PyTypeError::new_err("JSON object keys must be strings"))?;
            map.insert(key, py_to_json(&v)?);
        }
        return Ok(SerdeJson::Object(map));
    }
    Err(PyTypeError::new_err(format!(
        "unsupported value type for rodeDB: {}",
        obj.get_type().name()?
    )))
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

fn json_value_to_py(py: Python<'_>, v: &JsonValue) -> PyResult<PyObject> {
    match v {
        JsonValue::Null => Ok(PyNone::get(py).to_owned().into_any().unbind()),
        JsonValue::Bool(b) => Ok(PyBool::new(py, *b).to_owned().into_any().unbind()),
        JsonValue::Int(i) => Ok(i.into_pyobject(py)?.into_any().unbind()),
        JsonValue::Float(f) => Ok(f.into_pyobject(py)?.into_any().unbind()),
        JsonValue::String(s) => Ok(s.into_pyobject(py)?.into_any().unbind()),
        JsonValue::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(json_value_to_py(py, item)?)?;
            }
            Ok(list.into_any().unbind())
        }
        JsonValue::Object(map) => {
            let dict = PyDict::new(py);
            for (k, val) in map {
                dict.set_item(k, json_value_to_py(py, val)?)?;
            }
            Ok(dict.into_any().unbind())
        }
    }
}

fn value_to_py(py: Python<'_>, v: &Value) -> PyResult<PyObject> {
    match v {
        Value::Null => Ok(PyNone::get(py).to_owned().into_any().unbind()),
        Value::Bool(b) => Ok(PyBool::new(py, *b).to_owned().into_any().unbind()),
        Value::Int(i) => Ok(i.into_pyobject(py)?.into_any().unbind()),
        Value::UInt(u) => Ok(u.into_pyobject(py)?.into_any().unbind()),
        Value::Float(f) => Ok(f.into_pyobject(py)?.into_any().unbind()),
        Value::Timestamp(ts) => Ok(ts.into_pyobject(py)?.into_any().unbind()),
        Value::Text(s) => Ok(s.into_pyobject(py)?.into_any().unbind()),
        Value::Bytes(bytes) => Ok(PyBytes::new(py, bytes).into_any().unbind()),
        Value::Json(j) => json_value_to_py(py, j),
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

fn bind_params(raw_params: &[SerdeJson], prepared: &PreparedQuery) -> Result<Vec<Value>, String> {
    raw_params
        .iter()
        .enumerate()
        .map(|(idx, raw)| {
            let expected = prepared.param_types.get(idx).copied().flatten();
            json_to_value(raw, expected)
        })
        .collect()
}

fn extract_params(params: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<SerdeJson>> {
    let Some(obj) = params else {
        return Ok(Vec::new());
    };
    if obj.is_none() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for item in obj.try_iter()? {
        out.push(py_to_json(&item?)?);
    }
    Ok(out)
}

fn query_result_to_py(py: Python<'_>, res: &QueryResult, seq: Option<u64>) -> PyResult<PyObject> {
    let dict = PyDict::new(py);
    dict.set_item("columns", &res.columns)?;

    let rows = PyList::empty(py);
    for row in &res.rows {
        let row_dict = PyDict::new(py);
        for (idx, col) in res.columns.iter().enumerate() {
            let py_val = match row.get(idx) {
                Some(v) => value_to_py(py, v)?,
                None => PyNone::get(py).to_owned().into_any().unbind(),
            };
            row_dict.set_item(col, py_val)?;
        }
        rows.append(row_dict)?;
    }
    dict.set_item("rows", rows)?;
    dict.set_item("rows_affected", res.rows_affected)?;
    dict.set_item("plan", &res.plan_summary)?;
    if let Some(s) = seq {
        dict.set_item("seq", s)?;
    }
    Ok(dict.into_any().unbind())
}

fn map_rodedb_err(err: RodeError) -> PyErr {
    match err {
        RodeError::Conflict(msg) => ConflictError::new_err(msg),
        other => PyRuntimeError::new_err(other.to_string()),
    }
}

#[pyclass(name = "_NativeRodeDB")]
struct NativeRodeDB {
    store: Arc<RwLock<Option<Arc<Store<FileDir>>>>>,
    txs: Arc<Mutex<HashMap<u64, Tx<FileDir>>>>,
    next_tx_id: Arc<AtomicU64>,
}

impl NativeRodeDB {
    fn get_store(&self) -> PyResult<Arc<Store<FileDir>>> {
        let guard = self
            .store
            .read()
            .map_err(|_| PyRuntimeError::new_err("database lock poisoned"))?;
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| PyRuntimeError::new_err("database is closed"))
    }
}

#[pymethods]
impl NativeRodeDB {
    #[staticmethod]
    #[pyo3(signature = (
        dir,
        *,
        memory_limit_bytes=None,
        checkpoint_wal_bytes=None,
        max_dirty_pages=None,
        max_group_commit_batch=None,
    ))]
    fn open(
        py: Python<'_>,
        dir: String,
        memory_limit_bytes: Option<usize>,
        checkpoint_wal_bytes: Option<u64>,
        max_dirty_pages: Option<usize>,
        max_group_commit_batch: Option<usize>,
    ) -> PyResult<Self> {
        let mut opts = EngineOptions::default();
        if let Some(mem) = memory_limit_bytes {
            opts.memory_limit_bytes = mem;
        }
        if let Some(wal) = checkpoint_wal_bytes {
            opts.checkpoint_wal_bytes = wal;
        }
        if let Some(dirty) = max_dirty_pages {
            opts.max_dirty_pages = Some(dirty);
        }
        if let Some(batch) = max_group_commit_batch {
            opts.max_group_commit_batch = batch;
        }
        let store = py
            .allow_threads(|| Store::open(&dir, opts))
            .map_err(map_rodedb_err)?;
        Ok(Self {
            store: Arc::new(RwLock::new(Some(Arc::new(store)))),
            txs: Arc::new(Mutex::new(HashMap::new())),
            next_tx_id: Arc::new(AtomicU64::new(1)),
        })
    }

    fn exec_ddl(&self, py: Python<'_>, sql: String) -> PyResult<()> {
        let store = self.get_store()?;
        py.allow_threads(|| store.exec_ddl(&sql))
            .map_err(map_rodedb_err)
    }

    #[pyo3(signature = (sql, params=None))]
    fn query(
        &self,
        py: Python<'_>,
        sql: String,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyObject> {
        let store = self.get_store()?;
        let raw_params = extract_params(params)?;
        let (qr, seq) = py
            .allow_threads(|| -> Result<(QueryResult, u64), RodeError> {
                let prepared = store.prepare_sql(&sql)?;
                let typed = bind_params(&raw_params, &prepared).map_err(RodeError::Schema)?;
                let (qr, seq, _rs) = store.transact(|tx| tx.query_prepared(&prepared, &typed))?;
                Ok((qr, seq))
            })
            .map_err(map_rodedb_err)?;
        query_result_to_py(py, &qr, Some(seq))
    }

    fn tx_begin(&self, shadow: bool) -> PyResult<u64> {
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
            .map_err(|_| PyRuntimeError::new_err("transaction map lock poisoned"))?;
        txs.insert(tx_id, tx);
        Ok(tx_id)
    }

    #[pyo3(signature = (tx_id, sql, params=None))]
    fn tx_query(
        &self,
        py: Python<'_>,
        tx_id: u64,
        sql: String,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyObject> {
        let raw_params = extract_params(params)?;
        let txs_arc = Arc::clone(&self.txs);
        let qr = py
            .allow_threads(|| -> Result<QueryResult, RodeError> {
                let mut txs = txs_arc.lock().map_err(|_| {
                    RodeError::InvalidConfig("transaction map lock poisoned".into())
                })?;
                let tx = txs.get_mut(&tx_id).ok_or_else(|| {
                    RodeError::InvalidConfig(format!("unknown or closed transaction {tx_id}"))
                })?;
                let prepared = prepare_query(tx.catalog(), &sql)?;
                let typed = bind_params(&raw_params, &prepared).map_err(RodeError::Schema)?;
                tx.query_prepared(&prepared, &typed)
            })
            .map_err(map_rodedb_err)?;
        query_result_to_py(py, &qr, None)
    }

    fn tx_commit(&self, py: Python<'_>, tx_id: u64) -> PyResult<u64> {
        let txs_arc = Arc::clone(&self.txs);
        py.allow_threads(|| -> Result<u64, RodeError> {
            let tx = {
                let mut txs = txs_arc.lock().map_err(|_| {
                    RodeError::InvalidConfig("transaction map lock poisoned".into())
                })?;
                txs.remove(&tx_id).ok_or_else(|| {
                    RodeError::InvalidConfig(format!("unknown or closed transaction {tx_id}"))
                })?
            };
            let (seq, _rs) = tx.commit()?;
            Ok(seq)
        })
        .map_err(map_rodedb_err)
    }

    fn tx_rollback(&self, tx_id: u64) -> PyResult<()> {
        if let Ok(mut txs) = self.txs.lock() {
            txs.remove(&tx_id);
        }
        Ok(())
    }

    fn checkpoint(&self, py: Python<'_>) -> PyResult<u64> {
        let store = self.get_store()?;
        py.allow_threads(|| store.checkpoint())
            .map_err(map_rodedb_err)
    }

    fn stats(&self, py: Python<'_>) -> PyResult<PyObject> {
        let store = self.get_store()?;
        let s = py.allow_threads(|| store.stats()).map_err(map_rodedb_err)?;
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
        serde_to_py(py, &payload)
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        if let Ok(mut txs) = self.txs.lock() {
            txs.clear();
        }
        let store_opt = self
            .store
            .write()
            .map_err(|_| PyRuntimeError::new_err("database lock poisoned"))?
            .take();
        if let Some(store_arc) = store_opt {
            py.allow_threads(|| match Arc::try_unwrap(store_arc) {
                Ok(store) => store.close(),
                Err(_) => Err(RodeError::InvalidConfig(
                    "cannot close rodeDB while operations are still in flight".into(),
                )),
            })
            .map_err(map_rodedb_err)?;
        }
        Ok(())
    }
}

fn serde_to_py(py: Python<'_>, val: &SerdeJson) -> PyResult<PyObject> {
    match val {
        SerdeJson::Null => Ok(PyNone::get(py).to_owned().into_any().unbind()),
        SerdeJson::Bool(b) => Ok(PyBool::new(py, *b).to_owned().into_any().unbind()),
        SerdeJson::Number(n) => {
            if let Some(u) = n.as_u64() {
                Ok(u.into_pyobject(py)?.into_any().unbind())
            } else if let Some(i) = n.as_i64() {
                Ok(i.into_pyobject(py)?.into_any().unbind())
            } else if let Some(f) = n.as_f64() {
                Ok(f.into_pyobject(py)?.into_any().unbind())
            } else {
                Ok(n.to_string().into_pyobject(py)?.into_any().unbind())
            }
        }
        SerdeJson::String(s) => Ok(s.into_pyobject(py)?.into_any().unbind()),
        SerdeJson::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(serde_to_py(py, item)?)?;
            }
            Ok(list.into_any().unbind())
        }
        SerdeJson::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, serde_to_py(py, v)?)?;
            }
            Ok(dict.into_any().unbind())
        }
    }
}

#[pymodule]
fn _native(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeRodeDB>()?;
    m.add("ConflictError", py.get_type::<ConflictError>())?;
    Ok(())
}
