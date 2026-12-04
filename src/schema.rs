//! Declarative table schemas, online schema epochs, catalog persistence, and
//! versioned row encoding/decoding.

use std::collections::BTreeMap;

use crate::error::{Error, Result};
use crate::key::{
    ColumnType, NS_CATALOG, SortDir, Value, encode_index_key, encode_key_tuple, encode_primary_key,
};

const CATALOG_MAGIC: &[u8; 8] = b"RDCAT002";

/// Fixed catalog key in the B+-tree metadata namespace (`0x00`).
pub fn catalog_key() -> Vec<u8> {
    let mut k = Vec::with_capacity(9);
    k.push(NS_CATALOG);
    k.extend_from_slice(b"catalog\0");
    k
}

/// Fixed key storing the highest applied Raft index for Single-Cluster Mode idempotency.
pub fn raft_applied_key() -> Vec<u8> {
    let mut k = Vec::with_capacity(10);
    k.push(NS_CATALOG);
    k.extend_from_slice(b"raft_idx\0");
    k
}

/// Key storing a named projection watermark (e.g. `dimedb_applied_seq`) transactionally.
pub fn watermark_key(name: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(4 + name.len());
    k.push(NS_CATALOG);
    k.extend_from_slice(b"wm:");
    k.extend_from_slice(name.as_bytes());
    k
}

/// Distance metric for quantized vector search indexes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum VectorMetric {
    Cosine = 0,
    L2 = 1,
    Dot = 2,
}

impl VectorMetric {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Cosine),
            1 => Ok(Self::L2),
            2 => Ok(Self::Dot),
            other => Err(Error::Corruption(format!(
                "unknown VectorMetric tag {other}"
            ))),
        }
    }
}

/// Secondary index kind maintained transactionally inside `rodedb`'s CoW B+-tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IndexKind {
    BTree { unique: bool },
    FullText,
    Vector { dim: u16, metric: VectorMetric },
}

/// Column definition inside a [`TableSchema`].
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
    pub name: String,
    pub col_type: ColumnType,
    pub nullable: bool,
    pub default: Option<Value>,
    pub added_at_epoch: u16,
}

impl ColumnDef {
    pub fn new(name: impl Into<String>, col_type: ColumnType) -> Self {
        Self {
            name: name.into(),
            col_type,
            nullable: false,
            default: None,
            added_at_epoch: 1,
        }
    }

    pub fn nullable(mut self) -> Self {
        self.nullable = true;
        self
    }

    pub fn with_default(mut self, default: Value) -> Self {
        self.default = Some(default);
        self
    }
}

/// One column + sort direction in a primary key or secondary index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IndexCol {
    pub col_idx: usize,
    pub dir: SortDir,
}

/// Secondary composite, full-text (BM25), or quantized vector index definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDef {
    pub id: u32,
    pub name: String,
    pub columns: Vec<IndexCol>,
    pub unique: bool,
    pub kind: IndexKind,
}

/// Full relational + JSONB table schema with online `schema_epoch` tracking.
#[derive(Debug, Clone, PartialEq)]
pub struct TableSchema {
    pub id: u32,
    pub name: String,
    pub schema_epoch: u16,
    pub columns: Vec<ColumnDef>,
    pub primary_key: Vec<IndexCol>,
    pub indexes: Vec<IndexDef>,
    pub next_index_id: u32,
}

impl TableSchema {
    /// Looks up a column index by name.
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// Looks up a secondary index definition by name.
    pub fn index_by_name(&self, name: &str) -> Option<&IndexDef> {
        self.indexes.iter().find(|idx| idx.name == name)
    }

    /// Validates row arity and column types/nullability against this schema.
    pub fn validate_row(&self, values: &[Value]) -> Result<()> {
        if values.len() != self.columns.len() {
            return Err(Error::Schema(format!(
                "table `{}` expects {} columns, got {}",
                self.name,
                self.columns.len(),
                values.len()
            )));
        }
        for (col, val) in self.columns.iter().zip(values.iter()) {
            if !val.matches_type(col.col_type, col.nullable) {
                return Err(Error::Schema(format!(
                    "column `{}.{}` expects {:?} (nullable={}), got {:?}",
                    self.name, col.name, col.col_type, col.nullable, val
                )));
            }
        }
        Ok(())
    }

    /// Normalizes a partial or full row (filling trailing missing columns with defaults/nulls
    /// when a caller supplies an older epoch's column count) and validates it.
    pub fn normalize_and_validate(&self, mut values: Vec<Value>) -> Result<Vec<Value>> {
        if values.len() < self.columns.len() {
            for col in &self.columns[values.len()..] {
                if let Some(ref def) = col.default {
                    values.push(def.clone());
                } else if col.nullable {
                    values.push(Value::Null);
                } else {
                    return Err(Error::Schema(format!(
                        "missing non-null column `{}.{}` with no default",
                        self.name, col.name
                    )));
                }
            }
        }
        self.validate_row(&values)?;
        Ok(values)
    }

    /// Encodes just the memcomparable primary-key tuple bytes (without namespace/table_id).
    pub fn encode_pk_tuple(&self, pk_values: &[Value]) -> Result<Vec<u8>> {
        if pk_values.len() != self.primary_key.len() {
            return Err(Error::Schema(format!(
                "table `{}` primary key expects {} values, got {}",
                self.name,
                self.primary_key.len(),
                pk_values.len()
            )));
        }
        let mut parts = Vec::with_capacity(self.primary_key.len());
        for (pk_col, val) in self.primary_key.iter().zip(pk_values.iter()) {
            let col = &self.columns[pk_col.col_idx];
            if !val.matches_type(col.col_type, false) {
                return Err(Error::Schema(format!(
                    "primary key column `{}.{}` expects non-null {:?}, got {:?}",
                    self.name, col.name, col.col_type, val
                )));
            }
            parts.push((val, pk_col.dir));
        }
        let mut out = Vec::new();
        encode_key_tuple(&parts, &mut out)?;
        Ok(out)
    }

    /// Encodes the full primary-table B+-tree key (`[0x01][table_id][pk_tuple]`) from PK values.
    pub fn encode_pk_from_pk_values(&self, pk_values: &[Value]) -> Result<Vec<u8>> {
        if pk_values.len() != self.primary_key.len() {
            return Err(Error::Schema(format!(
                "table `{}` primary key expects {} values, got {}",
                self.name,
                self.primary_key.len(),
                pk_values.len()
            )));
        }
        let mut parts = Vec::with_capacity(self.primary_key.len());
        for (pk_col, val) in self.primary_key.iter().zip(pk_values.iter()) {
            let col = &self.columns[pk_col.col_idx];
            if !val.matches_type(col.col_type, false) {
                return Err(Error::Schema(format!(
                    "primary key column `{}.{}` expects non-null {:?}, got {:?}",
                    self.name, col.name, col.col_type, val
                )));
            }
            parts.push((val, pk_col.dir));
        }
        encode_primary_key(self.id, &parts)
    }

    /// Extracts primary-key values from a full row and encodes both `(full_primary_key, pk_tuple_bytes)`.
    pub fn encode_pk_from_row(&self, row: &[Value]) -> Result<(Vec<u8>, Vec<u8>)> {
        let mut parts = Vec::with_capacity(self.primary_key.len());
        for pk_col in &self.primary_key {
            parts.push((&row[pk_col.col_idx], pk_col.dir));
        }
        let mut pk_tuple = Vec::new();
        encode_key_tuple(&parts, &mut pk_tuple)?;
        let mut full_key = Vec::with_capacity(5 + pk_tuple.len());
        full_key.push(crate::key::NS_TABLE_ROW);
        full_key.extend_from_slice(&self.id.to_be_bytes());
        full_key.extend_from_slice(&pk_tuple);
        Ok((full_key, pk_tuple))
    }

    /// Encodes the secondary index key for `idx` on a full `row`.
    pub fn encode_index_key_for_row(
        &self,
        idx: &IndexDef,
        row: &[Value],
        pk_tuple_bytes: &[u8],
    ) -> Result<Vec<u8>> {
        let mut parts = Vec::with_capacity(idx.columns.len());
        for ic in &idx.columns {
            parts.push((&row[ic.col_idx], ic.dir));
        }
        encode_index_key(self.id, idx.id, &parts, pk_tuple_bytes, idx.unique)
    }

    /// Encodes a versioned row (`schema_epoch` + null bitmap + compact column values).
    pub fn encode_row(&self, values: &[Value]) -> Result<Vec<u8>> {
        self.validate_row(values)?;
        let col_count = values.len();
        let bitmap_len = col_count.div_ceil(8);
        let mut out = Vec::with_capacity(4 + bitmap_len + col_count * 9);
        out.extend_from_slice(&self.schema_epoch.to_le_bytes());
        out.extend_from_slice(&(col_count as u16).to_le_bytes());

        let bitmap_start = out.len();
        out.resize(bitmap_start + bitmap_len, 0);
        for (i, val) in values.iter().enumerate() {
            if val.is_null() {
                out[bitmap_start + (i / 8)] |= 1 << (i % 8);
            } else {
                val.encode_row_val(&mut out);
            }
        }
        Ok(out)
    }

    /// Decodes a versioned row, lazily filling any trailing columns added in newer
    /// `schema_epoch`s with their declared defaults or `Value::Null`.
    pub fn decode_row(&self, raw: &[u8]) -> Result<Row> {
        if raw.len() < 4 {
            return Err(Error::Corruption("truncated row header".into()));
        }
        let row_epoch = u16::from_le_bytes([raw[0], raw[1]]);
        let stored_cols = u16::from_le_bytes([raw[2], raw[3]]) as usize;
        if stored_cols > self.columns.len() {
            return Err(Error::Corruption(format!(
                "row in `{}` has {stored_cols} columns, exceeding schema's {} columns",
                self.name,
                self.columns.len()
            )));
        }

        let bitmap_len = stored_cols.div_ceil(8);
        let bitmap_end = 4 + bitmap_len;
        if raw.len() < bitmap_end {
            return Err(Error::Corruption("truncated row null bitmap".into()));
        }
        let bitmap = &raw[4..bitmap_end];
        let mut pos = bitmap_end;
        let mut values = Vec::with_capacity(self.columns.len());

        for i in 0..stored_cols {
            let is_null = (bitmap[i / 8] & (1 << (i % 8))) != 0;
            if is_null {
                values.push(Value::Null);
            } else {
                values.push(Value::decode_row_val(raw, &mut pos)?);
            }
        }
        if pos != raw.len() {
            return Err(Error::Corruption(format!(
                "trailing bytes in encoded row (parsed {pos} of {})",
                raw.len()
            )));
        }

        // Online schema-epoch upgrade on read: coerce missing trailing columns lazily!
        for col in &self.columns[stored_cols..] {
            if let Some(ref def) = col.default {
                values.push(def.clone());
            } else {
                values.push(Value::Null);
            }
        }

        Ok(Row {
            epoch: row_epoch,
            values,
        })
    }
}

/// Decoded relational/document row returned from `Store` / `Tx` reads.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// The `schema_epoch` this row was encoded with on disk.
    pub epoch: u16,
    pub values: Vec<Value>,
}

impl Row {
    pub fn get(&self, schema: &TableSchema, col_name: &str) -> Option<&Value> {
        let idx = schema.column_index(col_name)?;
        self.values.get(idx)
    }
}

/// Declarative index specification used in [`TableBuilder`].
#[derive(Debug, Clone)]
pub struct IndexSpec {
    pub name: String,
    pub columns: Vec<(String, SortDir)>,
    pub unique: bool,
}

/// Builder for declaring a new table cleanly.
#[derive(Debug, Clone)]
pub struct TableBuilder {
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub primary_key: Vec<(String, SortDir)>,
    pub indexes: Vec<IndexSpec>,
}

impl TableBuilder {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            columns: Vec::new(),
            primary_key: Vec::new(),
            indexes: Vec::new(),
        }
    }

    pub fn column(mut self, col: ColumnDef) -> Self {
        self.columns.push(col);
        self
    }

    pub fn primary_key(mut self, cols: &[(&str, SortDir)]) -> Self {
        self.primary_key = cols.iter().map(|(n, d)| ((*n).to_string(), *d)).collect();
        self
    }

    pub fn index(
        mut self,
        name: impl Into<String>,
        cols: &[(&str, SortDir)],
        unique: bool,
    ) -> Self {
        self.indexes.push(IndexSpec {
            name: name.into(),
            columns: cols.iter().map(|(n, d)| ((*n).to_string(), *d)).collect(),
            unique,
        });
        self
    }
}

/// Persistent schema catalog tracking all tables, columns, epochs, and indexes.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Catalog {
    pub next_table_id: u32,
    pub tables: BTreeMap<String, TableSchema>,
}

impl Catalog {
    pub fn new() -> Self {
        Self {
            next_table_id: 1,
            tables: BTreeMap::new(),
        }
    }

    pub fn table(&self, name: &str) -> Result<&TableSchema> {
        self.tables
            .get(name)
            .ok_or_else(|| Error::Schema(format!("table `{name}` does not exist")))
    }

    pub fn table_by_id(&self, id: u32) -> Option<&TableSchema> {
        self.tables.values().find(|t| t.id == id)
    }

    /// Registers a new table in the catalog after validating columns, PK, and indexes.
    pub fn create_table(&mut self, builder: TableBuilder) -> Result<&TableSchema> {
        if builder.name.is_empty() {
            return Err(Error::Schema("table name cannot be empty".into()));
        }
        if self.tables.contains_key(&builder.name) {
            return Err(Error::Schema(format!(
                "table `{}` already exists",
                builder.name
            )));
        }
        if builder.columns.is_empty() {
            return Err(Error::Schema(format!(
                "table `{}` must have at least one column",
                builder.name
            )));
        }
        if builder.primary_key.is_empty() {
            return Err(Error::Schema(format!(
                "table `{}` must define a primary key",
                builder.name
            )));
        }

        // Check duplicate column names & validate defaults.
        for (i, col) in builder.columns.iter().enumerate() {
            if col.name.is_empty() {
                return Err(Error::Schema("column name cannot be empty".into()));
            }
            if builder.columns[..i].iter().any(|c| c.name == col.name) {
                return Err(Error::Schema(format!(
                    "duplicate column `{}` in table `{}`",
                    col.name, builder.name
                )));
            }
            if let Some(ref def) = col.default
                && !def.matches_type(col.col_type, col.nullable)
            {
                return Err(Error::Schema(format!(
                    "default value for `{}.{}` does not match {:?}",
                    builder.name, col.name, col.col_type
                )));
            }
        }

        let resolve_col = |cname: &str| -> Result<usize> {
            builder
                .columns
                .iter()
                .position(|c| c.name == cname)
                .ok_or_else(|| {
                    Error::Schema(format!(
                        "column `{cname}` not found in table `{}`",
                        builder.name
                    ))
                })
        };

        let mut primary_key = Vec::with_capacity(builder.primary_key.len());
        for (cname, dir) in &builder.primary_key {
            let idx = resolve_col(cname)?;
            let col = &builder.columns[idx];
            if col.nullable {
                return Err(Error::Schema(format!(
                    "primary key column `{}.{}` cannot be nullable",
                    builder.name, col.name
                )));
            }
            if col.col_type == ColumnType::Json {
                return Err(Error::Schema(format!(
                    "primary key column `{}.{}` cannot be JSONB",
                    builder.name, col.name
                )));
            }
            primary_key.push(IndexCol {
                col_idx: idx,
                dir: *dir,
            });
        }

        let mut indexes = Vec::with_capacity(builder.indexes.len());
        let mut next_index_id = 1u32;
        for spec in &builder.indexes {
            let iname = &spec.name;
            let icols = &spec.columns;
            let unique = spec.unique;
            if iname.is_empty() || iname.eq_ignore_ascii_case("PRIMARY") {
                return Err(Error::Schema(format!("invalid index name `{iname}`")));
            }
            if indexes.iter().any(|ix: &IndexDef| ix.name == *iname) {
                return Err(Error::Schema(format!(
                    "duplicate index `{iname}` on table `{}`",
                    builder.name
                )));
            }
            if icols.is_empty() {
                return Err(Error::Schema(format!(
                    "index `{iname}` must have at least one column"
                )));
            }
            let mut cols = Vec::with_capacity(icols.len());
            for (cname, dir) in icols {
                let cidx = resolve_col(cname)?;
                if builder.columns[cidx].col_type == ColumnType::Json {
                    return Err(Error::Schema(format!(
                        "index `{iname}` cannot directly index JSONB column `{cname}`"
                    )));
                }
                cols.push(IndexCol {
                    col_idx: cidx,
                    dir: *dir,
                });
            }
            indexes.push(IndexDef {
                id: next_index_id,
                name: iname.clone(),
                columns: cols,
                unique,
                kind: IndexKind::BTree { unique },
            });
            next_index_id += 1;
        }

        let table_id = self.next_table_id;
        self.next_table_id += 1;
        let name = builder.name;
        self.tables.insert(
            name.clone(),
            TableSchema {
                id: table_id,
                name: name.clone(),
                schema_epoch: 1,
                columns: builder.columns,
                primary_key,
                indexes,
                next_index_id,
            },
        );
        Ok(self.tables.get(&name).unwrap())
    }

    /// Online `O(1)` additive schema evolution: appends a nullable or defaulted column
    /// and bumps `schema_epoch` without rewriting existing rows on disk.
    pub fn add_column(&mut self, table_name: &str, mut col: ColumnDef) -> Result<u16> {
        let table = self
            .tables
            .get_mut(table_name)
            .ok_or_else(|| Error::Schema(format!("table `{table_name}` does not exist")))?;

        if !col.nullable && col.default.is_none() {
            return Err(Error::Schema(format!(
                "online ADD COLUMN `{table_name}.{}` must be nullable or specify a default",
                col.name
            )));
        }
        if table.columns.iter().any(|c| c.name == col.name) {
            return Err(Error::Schema(format!(
                "column `{table_name}.{}` already exists",
                col.name
            )));
        }
        if let Some(ref def) = col.default
            && !def.matches_type(col.col_type, col.nullable)
        {
            return Err(Error::Schema(format!(
                "default value for `{table_name}.{}` does not match {:?}",
                col.name, col.col_type
            )));
        }

        let new_epoch = table
            .schema_epoch
            .checked_add(1)
            .ok_or_else(|| Error::Schema("schema_epoch overflow".into()))?;
        table.schema_epoch = new_epoch;
        col.added_at_epoch = new_epoch;
        table.columns.push(col);
        Ok(new_epoch)
    }

    /// Adds a new secondary B+-tree index definition to `table_name` and returns it.
    pub fn add_index(
        &mut self,
        table_name: &str,
        index_name: impl Into<String>,
        cols: &[(&str, SortDir)],
        unique: bool,
    ) -> Result<IndexDef> {
        self.add_typed_index(table_name, index_name, cols, IndexKind::BTree { unique })
    }

    /// Adds a B+-tree, BM25 Full-Text, or Quantized Vector index definition to `table_name`.
    pub fn add_typed_index(
        &mut self,
        table_name: &str,
        index_name: impl Into<String>,
        cols: &[(&str, SortDir)],
        kind: IndexKind,
    ) -> Result<IndexDef> {
        let table = self
            .tables
            .get_mut(table_name)
            .ok_or_else(|| Error::Schema(format!("table `{table_name}` does not exist")))?;
        let index_name = index_name.into();
        if index_name.is_empty() || index_name.eq_ignore_ascii_case("PRIMARY") {
            return Err(Error::Schema(format!("invalid index name `{index_name}`")));
        }
        if table.indexes.iter().any(|ix| ix.name == index_name) {
            return Err(Error::Schema(format!(
                "index `{table_name}.{index_name}` already exists"
            )));
        }
        if cols.is_empty() {
            return Err(Error::Schema(
                "index must specify at least one column".into(),
            ));
        }

        let mut resolved = Vec::with_capacity(cols.len());
        for (cname, dir) in cols {
            let cidx = table.column_index(cname).ok_or_else(|| {
                Error::Schema(format!("column `{table_name}.{cname}` does not exist"))
            })?;
            let col_ty = table.columns[cidx].col_type;
            match kind {
                IndexKind::BTree { .. } => {
                    if col_ty == ColumnType::Json {
                        return Err(Error::Schema(format!(
                            "cannot B+-tree index JSONB column `{table_name}.{cname}` directly"
                        )));
                    }
                }
                IndexKind::FullText => {
                    if cols.len() != 1 || col_ty != ColumnType::Text {
                        return Err(Error::Schema(format!(
                            "FULLTEXT index `{index_name}` requires a single TEXT column"
                        )));
                    }
                }
                IndexKind::Vector { .. } => {
                    if cols.len() != 1 || !matches!(col_ty, ColumnType::Json | ColumnType::Bytes) {
                        return Err(Error::Schema(format!(
                            "VECTOR index `{index_name}` requires a single JSONB or BYTES column"
                        )));
                    }
                }
            }
            resolved.push(IndexCol {
                col_idx: cidx,
                dir: *dir,
            });
        }

        let unique = matches!(kind, IndexKind::BTree { unique: true });
        let def = IndexDef {
            id: table.next_index_id,
            name: index_name,
            columns: resolved,
            unique,
            kind,
        };
        table.next_index_id += 1;
        table.indexes.push(def.clone());
        Ok(def)
    }

    /// Serializes the entire catalog into binary bytes for B+-tree persistence.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(CATALOG_MAGIC);
        out.extend_from_slice(&self.next_table_id.to_le_bytes());
        out.extend_from_slice(&(self.tables.len() as u32).to_le_bytes());

        for table in self.tables.values() {
            out.extend_from_slice(&table.id.to_le_bytes());
            encode_str(&table.name, &mut out);
            out.extend_from_slice(&table.schema_epoch.to_le_bytes());
            out.extend_from_slice(&table.next_index_id.to_le_bytes());

            out.extend_from_slice(&(table.columns.len() as u16).to_le_bytes());
            for col in &table.columns {
                encode_str(&col.name, &mut out);
                out.push(col.col_type as u8);
                out.push(u8::from(col.nullable));
                out.extend_from_slice(&col.added_at_epoch.to_le_bytes());
                match &col.default {
                    None => out.push(0),
                    Some(v) => {
                        out.push(1);
                        v.encode_row_val(&mut out);
                    }
                }
            }

            out.extend_from_slice(&(table.primary_key.len() as u16).to_le_bytes());
            for pk in &table.primary_key {
                out.extend_from_slice(&(pk.col_idx as u16).to_le_bytes());
                out.push(pk.dir as u8);
            }

            out.extend_from_slice(&(table.indexes.len() as u16).to_le_bytes());
            for idx in &table.indexes {
                out.extend_from_slice(&idx.id.to_le_bytes());
                encode_str(&idx.name, &mut out);
                match idx.kind {
                    IndexKind::BTree { unique } => {
                        out.push(0);
                        out.push(u8::from(unique));
                    }
                    IndexKind::FullText => {
                        out.push(1);
                    }
                    IndexKind::Vector { dim, metric } => {
                        out.push(2);
                        out.extend_from_slice(&dim.to_le_bytes());
                        out.push(metric as u8);
                    }
                }
                out.extend_from_slice(&(idx.columns.len() as u16).to_le_bytes());
                for ic in &idx.columns {
                    out.extend_from_slice(&(ic.col_idx as u16).to_le_bytes());
                    out.push(ic.dir as u8);
                }
            }
        }
        out
    }

    /// Decodes a persisted catalog from binary bytes.
    pub fn decode(buf: &[u8]) -> Result<Self> {
        if buf.len() < 16 || &buf[0..8] != CATALOG_MAGIC {
            return Err(Error::Corruption("catalog magic mismatch".into()));
        }
        let mut pos = 8usize;
        let next_table_id = read_u32(buf, &mut pos)?;
        let table_count = read_u32(buf, &mut pos)? as usize;
        let mut tables = BTreeMap::new();

        for _ in 0..table_count {
            let id = read_u32(buf, &mut pos)?;
            let name = decode_str(buf, &mut pos)?;
            let schema_epoch = read_u16(buf, &mut pos)?;
            let next_index_id = read_u32(buf, &mut pos)?;

            let col_count = read_u16(buf, &mut pos)? as usize;
            let mut columns = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                let cname = decode_str(buf, &mut pos)?;
                let col_type = ColumnType::from_u8(read_u8(buf, &mut pos)?)?;
                let nullable = read_u8(buf, &mut pos)? != 0;
                let added_at_epoch = read_u16(buf, &mut pos)?;
                let has_default = read_u8(buf, &mut pos)? != 0;
                let default = if has_default {
                    Some(Value::decode_row_val(buf, &mut pos)?)
                } else {
                    None
                };
                columns.push(ColumnDef {
                    name: cname,
                    col_type,
                    nullable,
                    default,
                    added_at_epoch,
                });
            }

            let pk_count = read_u16(buf, &mut pos)? as usize;
            if pk_count == 0 {
                return Err(Error::Corruption(format!(
                    "table `{name}` in catalog has empty primary key"
                )));
            }
            let mut primary_key = Vec::with_capacity(pk_count);
            for _ in 0..pk_count {
                let col_idx = read_u16(buf, &mut pos)? as usize;
                if col_idx >= columns.len() {
                    return Err(Error::Corruption(format!(
                        "primary key col_idx {col_idx} out of bounds for `{name}` ({} cols)",
                        columns.len()
                    )));
                }
                let dir = SortDir::from_u8(read_u8(buf, &mut pos)?)?;
                primary_key.push(IndexCol { col_idx, dir });
            }

            let idx_count = read_u16(buf, &mut pos)? as usize;
            let mut indexes = Vec::with_capacity(idx_count);
            for _ in 0..idx_count {
                let iid = read_u32(buf, &mut pos)?;
                let iname = decode_str(buf, &mut pos)?;
                let kind_tag = read_u8(buf, &mut pos)?;
                let (kind, unique) = match kind_tag {
                    0 => {
                        let u = read_u8(buf, &mut pos)? != 0;
                        (IndexKind::BTree { unique: u }, u)
                    }
                    1 => (IndexKind::FullText, false),
                    2 => {
                        let dim = read_u16(buf, &mut pos)?;
                        let metric = VectorMetric::from_u8(read_u8(buf, &mut pos)?)?;
                        (IndexKind::Vector { dim, metric }, false)
                    }
                    other => {
                        return Err(Error::Corruption(format!("unknown IndexKind tag {other}")));
                    }
                };
                let ic_count = read_u16(buf, &mut pos)? as usize;
                if ic_count == 0 {
                    return Err(Error::Corruption(format!(
                        "index `{name}.{iname}` in catalog has zero columns"
                    )));
                }
                let mut icols = Vec::with_capacity(ic_count);
                for _ in 0..ic_count {
                    let col_idx = read_u16(buf, &mut pos)? as usize;
                    if col_idx >= columns.len() {
                        return Err(Error::Corruption(format!(
                            "index `{name}.{iname}` col_idx {col_idx} out of bounds ({} cols)",
                            columns.len()
                        )));
                    }
                    let dir = SortDir::from_u8(read_u8(buf, &mut pos)?)?;
                    icols.push(IndexCol { col_idx, dir });
                }
                indexes.push(IndexDef {
                    id: iid,
                    name: iname,
                    columns: icols,
                    unique,
                    kind,
                });
            }

            tables.insert(
                name.clone(),
                TableSchema {
                    id,
                    name,
                    schema_epoch,
                    columns,
                    primary_key,
                    indexes,
                    next_index_id,
                },
            );
        }

        if pos != buf.len() {
            return Err(Error::Corruption("trailing bytes in catalog".into()));
        }

        Ok(Self {
            next_table_id,
            tables,
        })
    }
}

fn encode_str(s: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn decode_str(buf: &[u8], pos: &mut usize) -> Result<String> {
    let len = read_u32(buf, pos)? as usize;
    let end = pos
        .checked_add(len)
        .ok_or_else(|| Error::Corruption("catalog string offset overflow".into()))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::Corruption("truncated catalog string".into()))?;
    *pos = end;
    String::from_utf8(s.to_vec())
        .map_err(|e| Error::Corruption(format!("invalid UTF-8 in catalog: {e}")))
}

fn read_u8(buf: &[u8], pos: &mut usize) -> Result<u8> {
    let b = *buf
        .get(*pos)
        .ok_or_else(|| Error::Corruption("truncated catalog u8".into()))?;
    *pos += 1;
    Ok(b)
}

fn read_u16(buf: &[u8], pos: &mut usize) -> Result<u16> {
    let end = pos
        .checked_add(2)
        .ok_or_else(|| Error::Corruption("catalog u16 overflow".into()))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::Corruption("truncated catalog u16".into()))?;
    *pos = end;
    Ok(u16::from_le_bytes([s[0], s[1]]))
}

fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let end = pos
        .checked_add(4)
        .ok_or_else(|| Error::Corruption("catalog u32 overflow".into()))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::Corruption("truncated catalog u32".into()))?;
    *pos = end;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn online_schema_epoch_lazily_upgrades_old_rows() {
        let mut cat = Catalog::new();
        cat.create_table(
            TableBuilder::new("users")
                .column(ColumnDef::new("id", ColumnType::UInt))
                .column(ColumnDef::new("name", ColumnType::Text))
                .primary_key(&[("id", SortDir::Asc)]),
        )
        .unwrap();

        // Encode a row at schema_epoch = 1.
        let v1_bytes = cat
            .table("users")
            .unwrap()
            .encode_row(&[Value::UInt(42), Value::Text("Ada".into())])
            .unwrap();

        // Add two columns online (epoch 2 & 3) without touching v1_bytes.
        assert_eq!(
            cat.add_column(
                "users",
                ColumnDef::new("role", ColumnType::Text).with_default(Value::Text("member".into())),
            )
            .unwrap(),
            2
        );
        assert_eq!(
            cat.add_column("users", ColumnDef::new("bio", ColumnType::Text).nullable())
                .unwrap(),
            3
        );

        // Decode old v1 row against epoch 3 schema -> lazily fills default & null!
        let row = cat.table("users").unwrap().decode_row(&v1_bytes).unwrap();
        assert_eq!(row.epoch, 1);
        assert_eq!(
            row.values,
            vec![
                Value::UInt(42),
                Value::Text("Ada".into()),
                Value::Text("member".into()),
                Value::Null,
            ]
        );

        // Catalog binary round-trip preserves epochs & defaults.
        let encoded_cat = cat.encode();
        let decoded_cat = Catalog::decode(&encoded_cat).unwrap();
        assert_eq!(decoded_cat, cat);
    }
}
