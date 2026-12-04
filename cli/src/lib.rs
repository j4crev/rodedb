//! Reusable core for the `rodedb` CLI: SQL script splitting, JSON/value
//! conversion, table/JSON/JSONL/CSV formatting, DDL rendering, offline schema
//! checking & diff/plan rendering, and database export.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as IoWrite;
use std::ops::Bound;

use rodedb::disk::Dir;
use rodedb::sql::{Statement, parse_sql};
use rodedb::{
    BoundColumn, Catalog, ColumnType, DiffSeverity, EngineStats, IndexKind, JsonValue, PlanWarning,
    PreparedQuery, QueryResult, SchemaDiffEntry, SortDir, Store, TableSchema, Value, VectorMetric,
    prepare_query,
};
use serde::Serialize;

/// Supported tabular / structured output formats for query results and exports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputFormat {
    Table,
    Json,
    Jsonl,
    Csv,
}

impl OutputFormat {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "table" => Ok(Self::Table),
            "json" => Ok(Self::Json),
            "jsonl" | "ndjson" => Ok(Self::Jsonl),
            "csv" => Ok(Self::Csv),
            other => Err(format!(
                "unknown format `{other}` (expected: table, json, jsonl, csv)"
            )),
        }
    }
}

/// Splits a SQL script into individual non-empty statements terminated by `;`,
/// respecting `'...'` strings (with `''` escapes), `"..."` quoted identifiers,
/// `--` line comments, and `/* ... */` block comments.
pub fn split_sql_statements(input: &str) -> Vec<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut has_code = false;

    while i < bytes.len() {
        let b = bytes[i];
        match b {
            b'\'' => {
                if !has_code {
                    start = i;
                    has_code = true;
                }
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                if !has_code {
                    start = i;
                    has_code = true;
                }
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if bytes.get(i + 1) == Some(&b'"') {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                if i + 1 < bytes.len() {
                    i += 2;
                } else {
                    i = bytes.len();
                }
            }
            b';' => {
                if has_code {
                    let stmt = input[start..i].trim();
                    if !stmt.is_empty() {
                        out.push(stmt.to_string());
                    }
                }
                i += 1;
                start = i;
                has_code = false;
            }
            c if c.is_ascii_whitespace() => {
                i += 1;
            }
            _ => {
                if !has_code {
                    start = i;
                    has_code = true;
                }
                i += 1;
            }
        }
    }

    if has_code {
        let stmt = input[start..].trim();
        if !stmt.is_empty() {
            out.push(stmt.to_string());
        }
    }

    out
}

/// Returns true if a buffer in an interactive REPL has at least one unclosed
/// quote/comment or does not yet end with a top-level `;`.
pub fn sql_needs_more_input(buffer: &str) -> bool {
    let bytes = buffer.as_bytes();
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_block_comment = false;
    let mut has_trailing_code = false;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'"' {
                if bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }
        if in_block_comment {
            if b == b'*' && bytes.get(i + 1) == Some(&b'/') {
                in_block_comment = false;
                i += 2;
                continue;
            }
            i += 1;
            continue;
        }

        match b {
            b'\'' => {
                in_single = true;
                has_trailing_code = true;
                i += 1;
            }
            b'"' => {
                in_double = true;
                has_trailing_code = true;
                i += 1;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                in_block_comment = true;
                i += 2;
            }
            b';' => {
                has_trailing_code = false;
                i += 1;
            }
            c if c.is_ascii_whitespace() => {
                i += 1;
            }
            _ => {
                has_trailing_code = true;
                i += 1;
            }
        }
    }

    in_single || in_double || in_block_comment || has_trailing_code
}

/// Returns true if the parsed SQL statement is DDL (`CREATE TABLE`, `ALTER TABLE`, `CREATE INDEX`).
pub fn is_ddl_statement(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::CreateTable(_) | Statement::AlterTableAddColumn(_) | Statement::CreateIndex(_)
    )
}

/// Converts a `serde_json::Value` into `rodedb::JsonValue`.
pub fn serde_to_json_value(v: &serde_json::Value) -> JsonValue {
    match v {
        serde_json::Value::Null => JsonValue::Null,
        serde_json::Value::Bool(b) => JsonValue::Bool(*b),
        serde_json::Value::Number(n) => {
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
        serde_json::Value::String(s) => JsonValue::String(s.clone()),
        serde_json::Value::Array(items) => {
            JsonValue::Array(items.iter().map(serde_to_json_value).collect())
        }
        serde_json::Value::Object(map) => {
            let mut out = BTreeMap::new();
            for (k, val) in map {
                out.insert(k.clone(), serde_to_json_value(val));
            }
            JsonValue::Object(out)
        }
    }
}

/// Converts a `rodedb::JsonValue` into `serde_json::Value`.
pub fn json_value_to_serde(v: &JsonValue) -> serde_json::Value {
    match v {
        JsonValue::Null => serde_json::Value::Null,
        JsonValue::Bool(b) => serde_json::Value::Bool(*b),
        JsonValue::Int(i) => serde_json::Value::from(*i),
        JsonValue::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        JsonValue::String(s) => serde_json::Value::String(s.clone()),
        JsonValue::Array(items) => {
            serde_json::Value::Array(items.iter().map(json_value_to_serde).collect())
        }
        JsonValue::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, val) in map {
                out.insert(k.clone(), json_value_to_serde(val));
            }
            serde_json::Value::Object(out)
        }
    }
}

/// Converts a `rodedb::Value` into `serde_json::Value`.
pub fn value_to_serde(v: &Value) -> serde_json::Value {
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(*b),
        Value::Int(i) => serde_json::Value::from(*i),
        Value::UInt(u) => serde_json::Value::from(*u),
        Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Timestamp(ts) => serde_json::Value::from(*ts),
        Value::Text(s) => serde_json::Value::String(s.clone()),
        Value::Bytes(bytes) => serde_json::Value::String(encode_hex(bytes)),
        Value::Json(j) => json_value_to_serde(j),
    }
}

/// Formats a `rodedb::Value` for human-readable table or CSV output.
pub fn format_value_display(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Int(i) => i.to_string(),
        Value::UInt(u) => u.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Timestamp(ts) => ts.to_string(),
        Value::Text(s) => s.clone(),
        Value::Bytes(bytes) => encode_hex(bytes),
        Value::Json(j) => serde_json::to_string(&json_value_to_serde(j)).unwrap_or_default(),
    }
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

/// Parses a CLI `--param` argument (JSON literal, falling back to raw text if not
/// valid JSON) into a `serde_json::Value`.
pub fn parse_cli_param_raw(raw: &str) -> serde_json::Value {
    serde_json::from_str(raw).unwrap_or_else(|_| serde_json::Value::String(raw.to_string()))
}

/// Converts a JSON value into a `rodedb::Value`, guided by an optional inferred
/// SQL parameter [`ColumnType`] from [`PreparedQuery::param_types`].
pub fn json_to_rodedb_value(
    raw: &serde_json::Value,
    expected: Option<ColumnType>,
) -> Result<Value, String> {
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
            .ok_or_else(|| format!("expected TIMESTAMP (epoch int) parameter, got {raw}")),
        Some(ColumnType::Text) => match raw {
            serde_json::Value::String(s) => Ok(Value::Text(s.clone())),
            other => Ok(Value::Text(other.to_string())),
        },
        Some(ColumnType::Bytes) => match raw {
            serde_json::Value::String(s) => decode_hex(s).map(Value::Bytes),
            serde_json::Value::Array(arr) => {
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
            other => Err(format!(
                "expected BYTES (hex string or byte array), got {other}"
            )),
        },
        Some(ColumnType::Json) => Ok(Value::Json(serde_to_json_value(raw))),
        None => match raw {
            serde_json::Value::Null => Ok(Value::Null),
            serde_json::Value::Bool(b) => Ok(Value::Bool(*b)),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Value::Int(i))
                } else if let Some(u) = n.as_u64() {
                    Ok(Value::UInt(u))
                } else {
                    Ok(Value::Float(n.as_f64().unwrap_or(0.0)))
                }
            }
            serde_json::Value::String(s) => Ok(Value::Text(s.clone())),
            serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
                Ok(Value::Json(serde_to_json_value(raw)))
            }
        },
    }
}

/// Converts raw JSON parameters into typed `rodedb::Value`s using a prepared query's
/// inferred parameter types.
pub fn bind_json_params(
    raw_params: &[serde_json::Value],
    prepared: &PreparedQuery,
) -> Result<Vec<Value>, String> {
    raw_params
        .iter()
        .enumerate()
        .map(|(idx, raw)| {
            let expected = prepared.param_types.get(idx).copied().flatten();
            json_to_rodedb_value(raw, expected)
        })
        .collect()
}

/// Renders a [`QueryResult`] in the requested [`OutputFormat`].
pub fn format_query_result(result: &QueryResult, format: OutputFormat) -> Result<String, String> {
    match format {
        OutputFormat::Table => Ok(format_table(&result.columns, &result.rows)),
        OutputFormat::Json => {
            let objects: Vec<serde_json::Value> = result
                .rows
                .iter()
                .map(|row| row_to_json_object(&result.columns, row))
                .collect();
            serde_json::to_string_pretty(&objects).map_err(|e| e.to_string())
        }
        OutputFormat::Jsonl => {
            let mut out = String::new();
            for row in &result.rows {
                let obj = row_to_json_object(&result.columns, row);
                let line = serde_json::to_string(&obj).map_err(|e| e.to_string())?;
                out.push_str(&line);
                out.push('\n');
            }
            Ok(out)
        }
        OutputFormat::Csv => Ok(format_csv(&result.columns, &result.rows)),
    }
}

fn row_to_json_object(columns: &[String], row: &[Value]) -> serde_json::Value {
    let mut map = serde_json::Map::with_capacity(columns.len());
    for (idx, col) in columns.iter().enumerate() {
        let val = row
            .get(idx)
            .map(value_to_serde)
            .unwrap_or(serde_json::Value::Null);
        map.insert(col.clone(), val);
    }
    serde_json::Value::Object(map)
}

/// Formats rows as an aligned ASCII table.
pub fn format_table(columns: &[String], rows: &[Vec<Value>]) -> String {
    if columns.is_empty() {
        return String::new();
    }

    let mut widths: Vec<usize> = columns.iter().map(|c| c.chars().count()).collect();
    let rendered: Vec<Vec<String>> = rows
        .iter()
        .map(|row| {
            columns
                .iter()
                .enumerate()
                .map(|(i, _)| {
                    let cell = row
                        .get(i)
                        .map(format_value_display)
                        .unwrap_or_else(|| "NULL".to_string());
                    let w = cell.chars().count();
                    if w > widths[i] {
                        widths[i] = w;
                    }
                    cell
                })
                .collect()
        })
        .collect();

    let mut out = String::new();
    write_table_border(&mut out, &widths);
    write_table_row(&mut out, columns, &widths);
    write_table_border(&mut out, &widths);
    for row in &rendered {
        write_table_row(&mut out, row, &widths);
    }
    write_table_border(&mut out, &widths);
    out
}

fn write_table_border(out: &mut String, widths: &[usize]) {
    out.push('+');
    for w in widths {
        for _ in 0..(*w + 2) {
            out.push('-');
        }
        out.push('+');
    }
    out.push('\n');
}

fn write_table_row(out: &mut String, cells: &[String], widths: &[usize]) {
    out.push('|');
    for (cell, w) in cells.iter().zip(widths.iter()) {
        out.push(' ');
        out.push_str(cell);
        let pad = w.saturating_sub(cell.chars().count());
        for _ in 0..pad {
            out.push(' ');
        }
        out.push_str(" |");
    }
    out.push('\n');
}

/// Formats rows as RFC 4180 CSV.
pub fn format_csv(columns: &[String], rows: &[Vec<Value>]) -> String {
    let mut out = String::new();
    if !columns.is_empty() {
        for (i, col) in columns.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            write_csv_field(&mut out, col);
        }
        out.push('\n');
    }
    for row in rows {
        for (i, val) in row.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let s = match val {
                Value::Null => String::new(),
                other => format_value_display(other),
            };
            write_csv_field(&mut out, &s);
        }
        out.push('\n');
    }
    out
}

fn write_csv_field(out: &mut String, field: &str) {
    if field.contains([',', '"', '\n', '\r']) {
        out.push('"');
        for ch in field.chars() {
            if ch == '"' {
                out.push('"');
            }
            out.push(ch);
        }
        out.push('"');
    } else {
        out.push_str(field);
    }
}

/// Formats a [`ColumnType`] as its SQL type keyword.
pub fn column_type_sql(ty: ColumnType) -> &'static str {
    match ty {
        ColumnType::Bool => "BOOL",
        ColumnType::Int => "INT",
        ColumnType::UInt => "UINT",
        ColumnType::Float => "FLOAT",
        ColumnType::Timestamp => "TIMESTAMP",
        ColumnType::Text => "TEXT",
        ColumnType::Bytes => "BYTES",
        ColumnType::Json => "JSONB",
    }
}

/// Formats a [`SortDir`] as `ASC` or `DESC`.
pub fn sort_dir_sql(dir: SortDir) -> &'static str {
    match dir {
        SortDir::Asc => "ASC",
        SortDir::Desc => "DESC",
    }
}

fn format_sql_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Int(i) => i.to_string(),
        Value::UInt(u) => u.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Timestamp(ts) => ts.to_string(),
        Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
        Value::Bytes(bytes) => format!("'{}'", encode_hex(bytes)),
        Value::Json(j) => {
            let s = serde_json::to_string(&json_value_to_serde(j)).unwrap_or_default();
            format!("'{}'", s.replace('\'', "''"))
        }
    }
}

/// Reconstructs valid SQL DDL (`CREATE TABLE` + `CREATE INDEX`) for one table.
pub fn render_table_ddl(table: &TableSchema) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "CREATE TABLE {} (", table.name);
    for col in &table.columns {
        let _ = write!(out, "    {} {}", col.name, column_type_sql(col.col_type));
        if !col.nullable {
            out.push_str(" NOT NULL");
        }
        if let Some(ref def) = col.default {
            let _ = write!(out, " DEFAULT {}", format_sql_literal(def));
        }
        out.push_str(",\n");
    }

    let pk_cols: Vec<String> = table
        .primary_key
        .iter()
        .map(|pk| {
            format!(
                "{} {}",
                table.columns[pk.col_idx].name,
                sort_dir_sql(pk.dir)
            )
        })
        .collect();
    let _ = writeln!(out, "    PRIMARY KEY ({})", pk_cols.join(", "));
    out.push_str(");\n");

    for idx in &table.indexes {
        match idx.kind {
            IndexKind::BTree { unique } => {
                let cols: Vec<String> = idx
                    .columns
                    .iter()
                    .map(|ic| {
                        format!(
                            "{} {}",
                            table.columns[ic.col_idx].name,
                            sort_dir_sql(ic.dir)
                        )
                    })
                    .collect();
                let kw = if unique { "UNIQUE INDEX" } else { "INDEX" };
                let _ = writeln!(
                    out,
                    "CREATE {kw} {} ON {} ({});",
                    idx.name,
                    table.name,
                    cols.join(", ")
                );
            }
            IndexKind::FullText => {
                let col_name = &table.columns[idx.columns[0].col_idx].name;
                let _ = writeln!(
                    out,
                    "CREATE FULLTEXT INDEX {} ON {} ({});",
                    idx.name, table.name, col_name
                );
            }
            IndexKind::Vector { dim, metric } => {
                let col_name = &table.columns[idx.columns[0].col_idx].name;
                let metric_str = match metric {
                    VectorMetric::Cosine => "COSINE",
                    VectorMetric::L2 => "L2",
                    VectorMetric::Dot => "DOT",
                };
                let _ = writeln!(
                    out,
                    "CREATE VECTOR INDEX {} ON {} ({}) DIMENSIONS {} METRIC {};",
                    idx.name, table.name, col_name, dim, metric_str
                );
            }
        }
    }

    out
}

/// Reconstructs valid SQL DDL for every table in a [`Catalog`].
pub fn render_catalog_ddl(catalog: &Catalog) -> String {
    let mut out = String::new();
    for (idx, table) in catalog.tables.values().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        out.push_str(&render_table_ddl(table));
    }
    out
}

/// Executes a single SQL statement (DDL, DML, SELECT, or EXPLAIN) against `store`.
pub enum ExecOutcome {
    Ddl {
        statement: String,
    },
    Query {
        result: QueryResult,
        seq: u64,
        warnings: Vec<PlanWarning>,
    },
}

/// Executes one SQL statement (DDL or DML/SELECT/EXPLAIN) with optional raw JSON parameters.
pub fn execute_statement<D: Dir>(
    store: &Store<D>,
    sql: &str,
    raw_params: &[serde_json::Value],
) -> Result<ExecOutcome, String> {
    let parsed = parse_sql(sql).map_err(|e| e.to_string())?;
    if is_ddl_statement(&parsed) {
        if !raw_params.is_empty() {
            return Err("DDL statements do not accept bind parameters".to_string());
        }
        store.exec_ddl(sql).map_err(|e| e.to_string())?;
        return Ok(ExecOutcome::Ddl {
            statement: sql.to_string(),
        });
    }

    let prepared = store.prepare_sql(sql).map_err(|e| e.to_string())?;
    let typed_params = bind_json_params(raw_params, &prepared)?;
    let warnings = prepared.warnings.clone();
    let (result, seq, _read_set) = store
        .transact(|tx| tx.query_prepared(&prepared, &typed_params))
        .map_err(|e| e.to_string())?;

    Ok(ExecOutcome::Query {
        result,
        seq,
        warnings,
    })
}

/// Serializable representation of a [`SchemaDiffEntry`].
#[derive(Debug, Clone, Serialize)]
pub struct DiffEntryJson {
    pub severity: &'static str,
    pub table: String,
    pub description: String,
}

impl From<&SchemaDiffEntry> for DiffEntryJson {
    fn from(e: &SchemaDiffEntry) -> Self {
        Self {
            severity: severity_str(e.severity),
            table: e.table.clone(),
            description: e.description.clone(),
        }
    }
}

pub fn severity_str(s: DiffSeverity) -> &'static str {
    match s {
        DiffSeverity::Additive => "additive",
        DiffSeverity::IndexBuild => "index_build",
        DiffSeverity::Breaking => "breaking",
    }
}

/// Serializable representation of a [`PlanWarning`].
#[derive(Debug, Clone, Serialize)]
pub struct PlanWarningJson {
    pub kind: &'static str,
    pub message: String,
}

impl From<&PlanWarning> for PlanWarningJson {
    fn from(w: &PlanWarning) -> Self {
        match w {
            PlanWarning::UnindexedFullScan { table, reason } => Self {
                kind: "unindexed_full_scan",
                message: format!("full table scan on `{table}`: {reason}"),
            },
            PlanWarning::UnindexedJoin { left, right } => Self {
                kind: "unindexed_join",
                message: format!("unindexed join between `{left}` and `{right}`"),
            },
        }
    }
}

/// Serializable report for a single statically checked SQL query.
#[derive(Debug, Clone, Serialize)]
pub struct CheckedQueryReport {
    pub source: String,
    pub sql: String,
    pub ok: bool,
    pub plan: Option<String>,
    pub params: Vec<String>,
    pub columns: Vec<String>,
    pub warnings: Vec<PlanWarningJson>,
    pub error: Option<String>,
}

/// Statically validates a list of `(source_label, sql)` queries against `catalog`.
pub fn check_queries(catalog: &Catalog, queries: &[(String, String)]) -> Vec<CheckedQueryReport> {
    queries
        .iter()
        .map(|(source, sql)| match prepare_query(catalog, sql) {
            Ok(prepared) => CheckedQueryReport {
                source: source.clone(),
                sql: sql.clone(),
                ok: true,
                plan: Some(prepared.plan_summary.clone()),
                params: prepared
                    .param_types
                    .iter()
                    .map(|p| p.map(column_type_sql).unwrap_or("ANY").to_string())
                    .collect(),
                columns: prepared
                    .output_columns
                    .iter()
                    .map(format_bound_column)
                    .collect(),
                warnings: prepared.warnings.iter().map(Into::into).collect(),
                error: None,
            },
            Err(err) => CheckedQueryReport {
                source: source.clone(),
                sql: sql.clone(),
                ok: false,
                plan: None,
                params: Vec::new(),
                columns: Vec::new(),
                warnings: Vec::new(),
                error: Some(err.to_string()),
            },
        })
        .collect()
}

fn format_bound_column(col: &BoundColumn) -> String {
    let ty = col.col_type.map(column_type_sql).unwrap_or("ANY");
    if col.nullable {
        format!("{}: {ty}?", col.name)
    } else {
        format!("{}: {ty}", col.name)
    }
}

/// Renders a Markdown migration & query review plan for `rodedb plan`.
pub fn render_plan_markdown(
    old_label: &str,
    new_label: &str,
    diffs: &[SchemaDiffEntry],
    query_reports: &[CheckedQueryReport],
) -> String {
    let mut out = String::new();
    out.push_str("# rodeDB Migration Plan\n\n");
    let _ = writeln!(out, "- **From:** `{old_label}`");
    let _ = writeln!(out, "- **To:** `{new_label}`\n");

    let breaking: Vec<&SchemaDiffEntry> = diffs
        .iter()
        .filter(|d| d.severity == DiffSeverity::Breaking)
        .collect();
    let index_builds: Vec<&SchemaDiffEntry> = diffs
        .iter()
        .filter(|d| d.severity == DiffSeverity::IndexBuild)
        .collect();
    let additive: Vec<&SchemaDiffEntry> = diffs
        .iter()
        .filter(|d| d.severity == DiffSeverity::Additive)
        .collect();

    out.push_str("## Schema Changes\n\n");
    if diffs.is_empty() {
        out.push_str("No schema changes detected.\n\n");
    } else {
        let _ = writeln!(
            out,
            "- **Breaking:** {}\n- **Index builds:** {}\n- **Additive (online `schema_epoch`):** {}\n",
            breaking.len(),
            index_builds.len(),
            additive.len()
        );
        out.push_str("| Severity | Table | Change |\n");
        out.push_str("|---|---|---|\n");
        for entry in diffs {
            let sev = match entry.severity {
                DiffSeverity::Breaking => "BREAKING",
                DiffSeverity::IndexBuild => "INDEX_BUILD",
                DiffSeverity::Additive => "ADDITIVE",
            };
            let _ = writeln!(
                out,
                "| `{sev}` | `{}` | {} |",
                entry.table, entry.description
            );
        }
        out.push('\n');
    }

    if !query_reports.is_empty() {
        out.push_str("## Query Verification\n\n");
        out.push_str("| Source | Status | Plan / Error | Warnings |\n");
        out.push_str("|---|---|---|---|\n");
        for q in query_reports {
            let status = if !q.ok {
                "ERROR"
            } else if !q.warnings.is_empty() {
                "WARN"
            } else {
                "OK"
            };
            let detail = q
                .error
                .as_deref()
                .or(q.plan.as_deref())
                .unwrap_or("")
                .replace('|', "\\|")
                .replace('\n', " ");
            let warns = if q.warnings.is_empty() {
                "-".to_string()
            } else {
                q.warnings
                    .iter()
                    .map(|w| w.message.replace('|', "\\|"))
                    .collect::<Vec<_>>()
                    .join("; ")
            };
            let _ = writeln!(out, "| `{}` | `{status}` | {detail} | {warns} |", q.source);
        }
        out.push('\n');
    }

    out
}

/// Serializable database stats & catalog summary for `rodedb stats --format json`.
#[derive(Debug, Clone, Serialize)]
pub struct StatsReport {
    pub committed_seq: u64,
    pub checkpoint_gen: u64,
    pub durable_checkpoint_seq: u64,
    pub entry_count: u64,
    pub next_page_id: u64,
    pub free_pages: usize,
    pub pending_retire_pages: usize,
    pub active_snapshots: usize,
    pub dirty_pages: usize,
    pub cache: CacheStatsJson,
    pub tables: Vec<TableSummaryJson>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CacheStatsJson {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub entries: usize,
    pub capacity: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct TableSummaryJson {
    pub id: u32,
    pub name: String,
    pub schema_epoch: u16,
    pub columns: usize,
    pub indexes: usize,
}

pub fn build_stats_report(stats: &EngineStats, catalog: &Catalog) -> StatsReport {
    let tables = catalog
        .tables
        .values()
        .map(|t| TableSummaryJson {
            id: t.id,
            name: t.name.clone(),
            schema_epoch: t.schema_epoch,
            columns: t.columns.len(),
            indexes: t.indexes.len(),
        })
        .collect();

    StatsReport {
        committed_seq: stats.committed_seq,
        checkpoint_gen: stats.checkpoint_gen,
        durable_checkpoint_seq: stats.durable_checkpoint_seq,
        entry_count: stats.entry_count,
        next_page_id: stats.next_page_id,
        free_pages: stats.free_pages,
        pending_retire_pages: stats.pending_retire_pages,
        active_snapshots: stats.active_snapshots,
        dirty_pages: stats.dirty_pages,
        cache: CacheStatsJson {
            hits: stats.cache.hits,
            misses: stats.cache.misses,
            evictions: stats.cache.evictions,
            entries: stats.cache.entries,
            capacity: stats.cache.capacity,
        },
        tables,
    }
}

/// Exports one table or all tables in `store` to `writer` in JSONL, JSON, or CSV.
pub fn export_store<D: Dir, W: IoWrite>(
    store: &Store<D>,
    table_filter: Option<&str>,
    format: OutputFormat,
    writer: &mut W,
) -> Result<u64, String> {
    let catalog = store.catalog();
    let table_names: Vec<String> = match table_filter {
        Some(name) => {
            if !catalog.tables.contains_key(name) {
                return Err(format!("table `{name}` not found"));
            }
            vec![name.to_string()]
        }
        None => catalog.tables.keys().cloned().collect(),
    };

    if format == OutputFormat::Csv && table_names.len() > 1 {
        return Err(
            "CSV export requires `--table <NAME>` when the database has multiple tables"
                .to_string(),
        );
    }

    let mut tx = store.begin();
    let mut exported_rows = 0u64;

    match format {
        OutputFormat::Jsonl => {
            let include_table_field = table_filter.is_none();
            for name in &table_names {
                let schema = catalog.table(name).map_err(|e| e.to_string())?;
                let cols: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                let rows = tx
                    .scan_table(name, Bound::Unbounded, Bound::Unbounded, None)
                    .map_err(|e| e.to_string())?;
                for row in rows {
                    let mut map = serde_json::Map::with_capacity(cols.len() + 1);
                    if include_table_field {
                        map.insert(
                            "_table".to_string(),
                            serde_json::Value::String(name.clone()),
                        );
                    }
                    for (col, val) in cols.iter().zip(row.values.iter()) {
                        map.insert(col.clone(), value_to_serde(val));
                    }
                    let line = serde_json::to_string(&serde_json::Value::Object(map))
                        .map_err(|e| e.to_string())?;
                    writeln!(writer, "{line}").map_err(|e| e.to_string())?;
                    exported_rows += 1;
                }
            }
        }
        OutputFormat::Json => {
            if let Some(name) = table_filter {
                let schema = catalog.table(name).map_err(|e| e.to_string())?;
                let cols: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                let rows = tx
                    .scan_table(name, Bound::Unbounded, Bound::Unbounded, None)
                    .map_err(|e| e.to_string())?;
                let objs: Vec<serde_json::Value> = rows
                    .iter()
                    .map(|r| row_to_json_object(&cols, &r.values))
                    .collect();
                exported_rows = objs.len() as u64;
                let pretty = serde_json::to_string_pretty(&objs).map_err(|e| e.to_string())?;
                writeln!(writer, "{pretty}").map_err(|e| e.to_string())?;
            } else {
                let mut root = serde_json::Map::new();
                for name in &table_names {
                    let schema = catalog.table(name).map_err(|e| e.to_string())?;
                    let cols: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                    let rows = tx
                        .scan_table(name, Bound::Unbounded, Bound::Unbounded, None)
                        .map_err(|e| e.to_string())?;
                    let objs: Vec<serde_json::Value> = rows
                        .iter()
                        .map(|r| row_to_json_object(&cols, &r.values))
                        .collect();
                    exported_rows += objs.len() as u64;
                    root.insert(name.clone(), serde_json::Value::Array(objs));
                }
                let pretty = serde_json::to_string_pretty(&serde_json::Value::Object(root))
                    .map_err(|e| e.to_string())?;
                writeln!(writer, "{pretty}").map_err(|e| e.to_string())?;
            }
        }
        OutputFormat::Csv => {
            if let Some(name) = table_names.first() {
                let schema = catalog.table(name).map_err(|e| e.to_string())?;
                let cols: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                let rows = tx
                    .scan_table(name, Bound::Unbounded, Bound::Unbounded, None)
                    .map_err(|e| e.to_string())?;
                let raw_rows: Vec<Vec<Value>> = rows.into_iter().map(|r| r.values).collect();
                exported_rows = raw_rows.len() as u64;
                let csv = format_csv(&cols, &raw_rows);
                writer
                    .write_all(csv.as_bytes())
                    .map_err(|e| e.to_string())?;
            }
        }
        OutputFormat::Table => {
            return Err(
                "table format is not supported for `export` (use jsonl, json, or csv)".into(),
            );
        }
    }

    Ok(exported_rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rodedb::{EngineOptions, SimDir, catalog_from_sql, diff_catalogs};

    #[test]
    fn split_sql_handles_strings_comments_and_semicolons() {
        let script = r#"
            -- leading comment with ; semicolon
            CREATE TABLE t (id UINT PRIMARY KEY, body TEXT NOT NULL);
            /* block comment ; still comment */
            INSERT INTO t (id, body) VALUES (1, 'hello; ''world''');
            SELECT * FROM t;
        "#;
        let stmts = split_sql_statements(script);
        assert_eq!(stmts.len(), 3);
        assert!(stmts[0].starts_with("CREATE TABLE"));
        assert!(stmts[1].contains("'hello; ''world'''"));
        assert_eq!(stmts[2], "SELECT * FROM t");
    }

    #[test]
    fn repl_multiline_detection_works() {
        assert!(sql_needs_more_input("SELECT id\nFROM users"));
        assert!(!sql_needs_more_input("SELECT id\nFROM users;"));
        assert!(sql_needs_more_input("SELECT 'unterminated;"));
        assert!(!sql_needs_more_input("SELECT 'ok;';"));
        assert!(sql_needs_more_input("/* open comment ;"));
        assert!(!sql_needs_more_input("/* closed */ SELECT 1;"));
    }

    #[test]
    fn render_catalog_ddl_roundtrips_through_parser() {
        let ddl = "
            CREATE TABLE docs (
                id UINT PRIMARY KEY,
                org_id UINT NOT NULL,
                title TEXT NOT NULL DEFAULT '',
                body TEXT NOT NULL,
                embedding JSONB NOT NULL
            );
            CREATE INDEX idx_docs_org ON docs (org_id ASC, id DESC);
            CREATE FULLTEXT INDEX idx_docs_body ON docs (body);
            CREATE VECTOR INDEX idx_docs_emb ON docs (embedding) DIMENSIONS 4 METRIC COSINE;
        ";
        let cat1 = catalog_from_sql(ddl).unwrap();
        let rendered = render_catalog_ddl(&cat1);
        let cat2 = catalog_from_sql(&rendered).unwrap();
        assert!(
            diff_catalogs(&cat1, &cat2).is_empty(),
            "rendered DDL:\n{rendered}"
        );
    }

    #[test]
    fn export_and_typed_param_binding_work() {
        let dir = SimDir::new(7);
        let store = Store::open_dir(dir, EngineOptions::default()).unwrap();
        store
            .exec_ddl("CREATE TABLE items (id UINT PRIMARY KEY, name TEXT NOT NULL, meta JSONB)")
            .unwrap();

        let params = vec![
            parse_cli_param_raw("42"),
            parse_cli_param_raw("\"widget\""),
            parse_cli_param_raw("{\"tags\":[\"a\",\"b\"]}"),
        ];
        execute_statement(
            &store,
            "INSERT INTO items (id, name, meta) VALUES ($1, $2, $3)",
            &params,
        )
        .unwrap();

        let mut buf = Vec::new();
        let count = export_store(&store, Some("items"), OutputFormat::Jsonl, &mut buf).unwrap();
        assert_eq!(count, 1);
        let line: serde_json::Value = serde_json::from_slice(&buf).unwrap();
        assert_eq!(line["id"], 42);
        assert_eq!(line["name"], "widget");
        assert_eq!(line["meta"]["tags"][0], "a");
    }
}
