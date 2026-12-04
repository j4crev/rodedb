//! Typed values, native binary JSONB, and sort-preserving memcomparable key codec.
//!
//! Memcomparable keys ensure that raw lexicographical byte ordering in `rodedb`'s
//! CoW paged B+-tree matches the exact relational ordering for composite keys
//! with per-column `ASC` / `DESC` sort directions.

use std::collections::BTreeMap;
use std::ops::Bound;

use crate::error::{Error, Result};

/// Sort direction for a primary key or secondary index column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SortDir {
    Asc = 0,
    Desc = 1,
}

impl SortDir {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Asc),
            1 => Ok(Self::Desc),
            other => Err(Error::Corruption(format!("invalid SortDir tag {other}"))),
        }
    }
}

/// Native binary JSONB document value (zero external dependencies).
#[derive(Debug, Clone, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

impl JsonValue {
    /// Looks up a nested field or array element along a JSON path (e.g. `["user", "roles", "0"]`).
    pub fn get_path(&self, path: &[&str]) -> Option<&JsonValue> {
        let mut cur = self;
        for seg in path {
            match cur {
                JsonValue::Object(map) => cur = map.get(*seg)?,
                JsonValue::Array(arr) => {
                    let idx: usize = seg.parse().ok()?;
                    cur = arr.get(idx)?;
                }
                _ => return None,
            }
        }
        Some(cur)
    }

    /// Compact binary JSONB encoding.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            JsonValue::Null => out.push(0),
            JsonValue::Bool(false) => out.push(1),
            JsonValue::Bool(true) => out.push(2),
            JsonValue::Int(v) => {
                out.push(3);
                out.extend_from_slice(&v.to_le_bytes());
            }
            JsonValue::Float(v) => {
                out.push(4);
                out.extend_from_slice(&canonical_f64_bits(*v).to_le_bytes());
            }
            JsonValue::String(s) => {
                out.push(5);
                out.extend_from_slice(&(s.len() as u32).to_le_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            JsonValue::Array(items) => {
                out.push(6);
                out.extend_from_slice(&(items.len() as u32).to_le_bytes());
                for item in items {
                    item.encode(out);
                }
            }
            JsonValue::Object(map) => {
                out.push(7);
                out.extend_from_slice(&(map.len() as u32).to_le_bytes());
                for (k, v) in map {
                    out.extend_from_slice(&(k.len() as u32).to_le_bytes());
                    out.extend_from_slice(k.as_bytes());
                    v.encode(out);
                }
            }
        }
    }

    /// Deterministic structural ordering across all JSONB values (comparing
    /// integers and floats numerically when both are numeric).
    pub fn cmp_total(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        fn rank(v: &JsonValue) -> u8 {
            match v {
                JsonValue::Null => 0,
                JsonValue::Bool(_) => 1,
                JsonValue::Int(_) | JsonValue::Float(_) => 2,
                JsonValue::String(_) => 3,
                JsonValue::Array(_) => 4,
                JsonValue::Object(_) => 5,
            }
        }
        match (self, other) {
            (JsonValue::Null, JsonValue::Null) => Ordering::Equal,
            (JsonValue::Bool(a), JsonValue::Bool(b)) => a.cmp(b),
            (JsonValue::Int(a), JsonValue::Int(b)) => a.cmp(b),
            (JsonValue::Float(a), JsonValue::Float(b)) => a.total_cmp(b),
            (JsonValue::Int(a), JsonValue::Float(b)) => (*a as f64).total_cmp(b),
            (JsonValue::Float(a), JsonValue::Int(b)) => a.total_cmp(&(*b as f64)),
            (JsonValue::String(a), JsonValue::String(b)) => a.cmp(b),
            (JsonValue::Array(a), JsonValue::Array(b)) => {
                for (x, y) in a.iter().zip(b.iter()) {
                    let ord = x.cmp_total(y);
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                a.len().cmp(&b.len())
            }
            (JsonValue::Object(a), JsonValue::Object(b)) => {
                for ((ka, va), (kb, vb)) in a.iter().zip(b.iter()) {
                    let kord = ka.cmp(kb);
                    if kord != Ordering::Equal {
                        return kord;
                    }
                    let vord = va.cmp_total(vb);
                    if vord != Ordering::Equal {
                        return vord;
                    }
                }
                a.len().cmp(&b.len())
            }
            _ => rank(self).cmp(&rank(other)),
        }
    }

    /// Decodes a binary JSONB value starting at `*pos`, advancing `*pos`.
    pub fn decode(buf: &[u8], pos: &mut usize) -> Result<Self> {
        Self::decode_depth(buf, pos, 0)
    }

    fn decode_depth(buf: &[u8], pos: &mut usize, depth: usize) -> Result<Self> {
        const MAX_JSON_DEPTH: usize = 128;
        if depth > MAX_JSON_DEPTH {
            return Err(Error::Corruption(
                "JSONB nesting depth exceeds maximum (128)".into(),
            ));
        }
        let tag = read_u8(buf, pos)?;
        match tag {
            0 => Ok(JsonValue::Null),
            1 => Ok(JsonValue::Bool(false)),
            2 => Ok(JsonValue::Bool(true)),
            3 => Ok(JsonValue::Int(i64::from_le_bytes(read_arr8(buf, pos)?))),
            4 => Ok(JsonValue::Float(f64::from_bits(u64::from_le_bytes(
                read_arr8(buf, pos)?,
            )))),
            5 => {
                let len = read_u32(buf, pos)? as usize;
                let s = read_str(buf, pos, len)?;
                Ok(JsonValue::String(s))
            }
            6 => {
                let len = read_u32(buf, pos)? as usize;
                let mut items = Vec::with_capacity(len.min(1024));
                for _ in 0..len {
                    items.push(Self::decode_depth(buf, pos, depth + 1)?);
                }
                Ok(JsonValue::Array(items))
            }
            7 => {
                let len = read_u32(buf, pos)? as usize;
                let mut map = BTreeMap::new();
                for _ in 0..len {
                    let klen = read_u32(buf, pos)? as usize;
                    let k = read_str(buf, pos, klen)?;
                    let v = Self::decode_depth(buf, pos, depth + 1)?;
                    map.insert(k, v);
                }
                Ok(JsonValue::Object(map))
            }
            other => Err(Error::Corruption(format!("unknown JSONB tag {other}"))),
        }
    }
}

/// Column type supported by `rodedb` schemas.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ColumnType {
    Bool = 1,
    Int = 2,
    UInt = 3,
    Float = 4,
    Timestamp = 5,
    Text = 6,
    Bytes = 7,
    Json = 8,
}

impl ColumnType {
    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Bool),
            2 => Ok(Self::Int),
            3 => Ok(Self::UInt),
            4 => Ok(Self::Float),
            5 => Ok(Self::Timestamp),
            6 => Ok(Self::Text),
            7 => Ok(Self::Bytes),
            8 => Ok(Self::Json),
            other => Err(Error::Corruption(format!("unknown ColumnType tag {other}"))),
        }
    }
}

/// Runtime typed column value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    /// Unix timestamp in milliseconds (signed to support pre-1970 dates).
    Timestamp(i64),
    Text(String),
    Bytes(Vec<u8>),
    Json(JsonValue),
}

impl Value {
    pub fn matches_type(&self, col_type: ColumnType, nullable: bool) -> bool {
        match (self, col_type) {
            (Value::Null, _) => nullable,
            (Value::Bool(_), ColumnType::Bool) => true,
            (Value::Int(_), ColumnType::Int) => true,
            (Value::UInt(_), ColumnType::UInt) => true,
            (Value::Float(_), ColumnType::Float) => true,
            (Value::Timestamp(_), ColumnType::Timestamp) => true,
            (Value::Text(_), ColumnType::Text) => true,
            (Value::Bytes(_), ColumnType::Bytes) => true,
            (Value::Json(_), ColumnType::Json) => true,
            _ => false,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Encodes a single typed value for row storage (non-memcomparable, compact).
    pub fn encode_row_val(&self, out: &mut Vec<u8>) {
        match self {
            Value::Null => out.push(0),
            Value::Bool(b) => {
                out.push(1);
                out.push(u8::from(*b));
            }
            Value::Int(v) => {
                out.push(2);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Value::UInt(v) => {
                out.push(3);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Value::Float(v) => {
                out.push(4);
                out.extend_from_slice(&canonical_f64_bits(*v).to_le_bytes());
            }
            Value::Timestamp(v) => {
                out.push(5);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Value::Text(s) => {
                out.push(6);
                out.extend_from_slice(&(s.len() as u32).to_le_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            Value::Bytes(b) => {
                out.push(7);
                out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                out.extend_from_slice(b);
            }
            Value::Json(j) => {
                out.push(8);
                j.encode(out);
            }
        }
    }

    /// Decodes a single typed value from row storage.
    pub fn decode_row_val(buf: &[u8], pos: &mut usize) -> Result<Self> {
        let tag = read_u8(buf, pos)?;
        match tag {
            0 => Ok(Value::Null),
            1 => Ok(Value::Bool(read_u8(buf, pos)? != 0)),
            2 => Ok(Value::Int(i64::from_le_bytes(read_arr8(buf, pos)?))),
            3 => Ok(Value::UInt(u64::from_le_bytes(read_arr8(buf, pos)?))),
            4 => Ok(Value::Float(f64::from_bits(u64::from_le_bytes(read_arr8(
                buf, pos,
            )?)))),
            5 => Ok(Value::Timestamp(i64::from_le_bytes(read_arr8(buf, pos)?))),
            6 => {
                let len = read_u32(buf, pos)? as usize;
                Ok(Value::Text(read_str(buf, pos, len)?))
            }
            7 => {
                let len = read_u32(buf, pos)? as usize;
                let end = pos
                    .checked_add(len)
                    .ok_or_else(|| Error::Corruption("bytes offset overflow".into()))?;
                let slice = buf
                    .get(*pos..end)
                    .ok_or_else(|| Error::Corruption("unexpected EOF decoding bytes".into()))?;
                *pos = end;
                Ok(Value::Bytes(slice.to_vec()))
            }
            8 => Ok(Value::Json(JsonValue::decode(buf, pos)?)),
            other => Err(Error::Corruption(format!("unknown Value tag {other}"))),
        }
    }
}

// ---------------------------------------------------------------------------
// Sort-preserving memcomparable key encoding (prefix-free, ASC & DESC)
// ---------------------------------------------------------------------------

/// Keyspace namespace prefix bytes inside `rodedb`'s single CoW B+-tree.
pub const NS_CATALOG: u8 = 0x00;
pub const NS_TABLE_ROW: u8 = 0x01;
pub const NS_INDEX_ENTRY: u8 = 0x02;
pub const NS_FTS_INDEX: u8 = 0x03;
pub const NS_VECTOR_INDEX: u8 = 0x04;

/// Encodes a primary-table B+-tree key: `[0x01][table_id BE][encoded_pk...]`.
pub fn encode_primary_key(table_id: u32, parts: &[(&Value, SortDir)]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(32);
    out.push(NS_TABLE_ROW);
    out.extend_from_slice(&table_id.to_be_bytes());
    encode_key_tuple(parts, &mut out)?;
    Ok(out)
}

/// Encodes the keyspace prefix for all rows of `table_id`: `[0x01][table_id BE]`.
pub fn table_key_prefix(table_id: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(5);
    out.push(NS_TABLE_ROW);
    out.extend_from_slice(&table_id.to_be_bytes());
    out
}

/// Encodes a secondary-index B+-tree key prefix: `[0x02][table_id BE][index_id BE]`.
pub fn index_key_prefix(table_id: u32, index_id: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(NS_INDEX_ENTRY);
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(&index_id.to_be_bytes());
    out
}

/// Encodes a complete secondary index B+-tree key.
///
/// - For `unique == true`: `[0x02][table_id][index_id][indexed_cols]`
/// - For `unique == false`: `[0x02][table_id][index_id][indexed_cols][pk_tuple_bytes]`
pub fn encode_index_key(
    table_id: u32,
    index_id: u32,
    indexed_parts: &[(&Value, SortDir)],
    pk_tuple_bytes: &[u8],
    unique: bool,
) -> Result<Vec<u8>> {
    let mut out = index_key_prefix(table_id, index_id);
    encode_key_tuple(indexed_parts, &mut out)?;
    if !unique {
        out.extend_from_slice(pk_tuple_bytes);
    }
    Ok(out)
}

/// Encodes a composite tuple of `(Value, SortDir)` in sort-preserving memcomparable order.
pub fn encode_key_tuple(parts: &[(&Value, SortDir)], out: &mut Vec<u8>) -> Result<()> {
    for (val, dir) in parts {
        encode_key_part(val, *dir, out)?;
    }
    Ok(())
}

/// Encodes one typed value into prefix-free memcomparable bytes with `ASC` or `DESC` order.
pub fn encode_key_part(val: &Value, dir: SortDir, out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    match val {
        Value::Null => out.push(0x00),
        Value::Bool(b) => {
            out.push(0x01);
            out.push(u8::from(*b));
        }
        Value::Int(v) => {
            out.push(0x02);
            let ordered = (*v as u64) ^ (1u64 << 63);
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::UInt(v) => {
            out.push(0x03);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Float(v) => {
            out.push(0x04);
            let bits = canonical_f64_bits(*v);
            let ordered = if (bits >> 63) != 0 {
                !bits
            } else {
                bits ^ (1u64 << 63)
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Timestamp(v) => {
            out.push(0x05);
            let ordered = (*v as u64) ^ (1u64 << 63);
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Text(s) => {
            out.push(0x06);
            encode_memcmp_bytes(s.as_bytes(), out);
        }
        Value::Bytes(b) => {
            out.push(0x07);
            encode_memcmp_bytes(b, out);
        }
        Value::Json(_) => {
            return Err(Error::Schema(
                "JSONB columns cannot be indexed directly; extract a typed column instead".into(),
            ));
        }
    }

    if dir == SortDir::Desc {
        for byte in &mut out[start..] {
            *byte = !*byte;
        }
    }
    Ok(())
}

/// Decodes a single memcomparable key part encoded with `dir` starting at `*pos`.
pub fn decode_key_part(buf: &[u8], pos: &mut usize, dir: SortDir) -> Result<Value> {
    let raw_tag = read_u8(buf, pos)?;
    let tag = if dir == SortDir::Desc {
        !raw_tag
    } else {
        raw_tag
    };

    let read_ordered_u64 = |buf: &[u8], pos: &mut usize| -> Result<u64> {
        let mut arr = read_arr8(buf, pos)?;
        if dir == SortDir::Desc {
            for b in &mut arr {
                *b = !*b;
            }
        }
        Ok(u64::from_be_bytes(arr))
    };

    match tag {
        0x00 => Ok(Value::Null),
        0x01 => {
            let b = read_u8(buf, pos)?;
            let b = if dir == SortDir::Desc { !b } else { b };
            Ok(Value::Bool(b != 0))
        }
        0x02 => {
            let ordered = read_ordered_u64(buf, pos)?;
            Ok(Value::Int((ordered ^ (1u64 << 63)) as i64))
        }
        0x03 => Ok(Value::UInt(read_ordered_u64(buf, pos)?)),
        0x04 => {
            let ordered = read_ordered_u64(buf, pos)?;
            let bits = if (ordered >> 63) != 0 {
                ordered ^ (1u64 << 63)
            } else {
                !ordered
            };
            Ok(Value::Float(f64::from_bits(bits)))
        }
        0x05 => {
            let ordered = read_ordered_u64(buf, pos)?;
            Ok(Value::Timestamp((ordered ^ (1u64 << 63)) as i64))
        }
        0x06 => {
            let bytes = decode_memcmp_bytes(buf, pos, dir == SortDir::Desc)?;
            let s = String::from_utf8(bytes)
                .map_err(|e| Error::Corruption(format!("invalid UTF-8 in text key: {e}")))?;
            Ok(Value::Text(s))
        }
        0x07 => {
            let bytes = decode_memcmp_bytes(buf, pos, dir == SortDir::Desc)?;
            Ok(Value::Bytes(bytes))
        }
        other => Err(Error::Corruption(format!(
            "unknown memcomparable key tag {other:#x}"
        ))),
    }
}

/// Computes the tight exclusive upper bound covering all keys starting with `prefix`.
pub fn prefix_end_bound(prefix: &[u8]) -> Bound<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.last_mut() {
        if *last < 0xFF {
            *last += 1;
            return Bound::Excluded(upper);
        }
        upper.pop();
    }
    Bound::Unbounded
}

/// 8-byte grouped prefix-free order-preserving byte-slice encoding (TiKV / CockroachDB style).
///
/// Splits input into 8-byte chunks:
/// - Every chunk before the last is written verbatim followed by marker `0xFF`.
/// - The final chunk (`0..=7` bytes) is padded with `0x00` to 8 bytes followed by marker `0xF7 + len` (`0xF7..=0xFE`).
///   Wait: using marker `0x00 + len` (`0x00..=0x07`) vs `0xFF`:
///   - `0x00..=0x07 < 0xFF`, so a shorter prefix ALWAYS sorts strictly before a longer string sharing the same 8-byte chunk!
///   - Every encoded value is an exact multiple of 9 bytes and strictly prefix-free!
fn encode_memcmp_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    let mut idx = 0usize;
    while idx + 8 <= bytes.len() {
        out.extend_from_slice(&bytes[idx..idx + 8]);
        out.push(0xFF);
        idx += 8;
    }
    let rem = &bytes[idx..];
    out.extend_from_slice(rem);
    for _ in rem.len()..8 {
        out.push(0x00);
    }
    out.push(rem.len() as u8);
}

fn decode_memcmp_bytes(buf: &[u8], pos: &mut usize, invert: bool) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let end = pos
            .checked_add(9)
            .ok_or_else(|| Error::Corruption("memcmp bytes offset overflow".into()))?;
        let group = buf
            .get(*pos..end)
            .ok_or_else(|| Error::Corruption("truncated memcmp bytes group".into()))?;
        *pos = end;

        let marker = if invert { !group[8] } else { group[8] };
        if marker == 0xFF {
            for &b in &group[..8] {
                out.push(if invert { !b } else { b });
            }
        } else if marker <= 7 {
            let len = marker as usize;
            for &b in &group[..len] {
                out.push(if invert { !b } else { b });
            }
            return Ok(out);
        } else {
            return Err(Error::Corruption(format!(
                "invalid memcmp bytes group marker {marker:#x}"
            )));
        }
    }
}

#[inline]
fn canonical_f64_bits(v: f64) -> u64 {
    if v.is_nan() {
        f64::NAN.to_bits() | (1u64 << 62) // quiet positive NaN (sorts last)
    } else if v == 0.0 {
        0.0f64.to_bits() // canonicalize -0.0 -> +0.0
    } else {
        v.to_bits()
    }
}

#[inline]
fn read_u8(buf: &[u8], pos: &mut usize) -> Result<u8> {
    let v = *buf
        .get(*pos)
        .ok_or_else(|| Error::Corruption("unexpected EOF decoding u8".into()))?;
    *pos += 1;
    Ok(v)
}

#[inline]
fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let end = pos
        .checked_add(4)
        .ok_or_else(|| Error::Corruption("offset overflow decoding u32".into()))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::Corruption("unexpected EOF decoding u32".into()))?;
    *pos = end;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline]
fn read_arr8(buf: &[u8], pos: &mut usize) -> Result<[u8; 8]> {
    let end = pos
        .checked_add(8)
        .ok_or_else(|| Error::Corruption("offset overflow decoding 8 bytes".into()))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::Corruption("unexpected EOF decoding 8 bytes".into()))?;
    *pos = end;
    Ok(s.try_into().unwrap())
}

#[inline]
fn read_str(buf: &[u8], pos: &mut usize, len: usize) -> Result<String> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| Error::Corruption("offset overflow decoding string".into()))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::Corruption("unexpected EOF decoding string".into()))?;
    *pos = end;
    String::from_utf8(s.to_vec())
        .map_err(|e| Error::Corruption(format!("invalid UTF-8 string: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memcomparable_ordering_for_all_types_asc_and_desc() {
        // Signed integers
        let ints = [i64::MIN, -1000, -1, 0, 1, 42, i64::MAX];
        let enc_asc: Vec<Vec<u8>> = ints
            .iter()
            .map(|&n| {
                let mut b = Vec::new();
                encode_key_part(&Value::Int(n), SortDir::Asc, &mut b).unwrap();
                b
            })
            .collect();
        for w in enc_asc.windows(2) {
            assert!(w[0] < w[1]);
        }
        let enc_desc: Vec<Vec<u8>> = ints
            .iter()
            .map(|&n| {
                let mut b = Vec::new();
                encode_key_part(&Value::Int(n), SortDir::Desc, &mut b).unwrap();
                b
            })
            .collect();
        for w in enc_desc.windows(2) {
            assert!(w[0] > w[1]);
        }
        // Round-trip decode DESC
        for (i, bytes) in enc_desc.iter().enumerate() {
            let mut pos = 0;
            assert_eq!(
                decode_key_part(bytes, &mut pos, SortDir::Desc).unwrap(),
                Value::Int(ints[i])
            );
            assert_eq!(pos, bytes.len());
        }

        // Floats including -inf, -1.5, -0.0 == +0.0, 1.5, +inf
        let floats = [
            f64::NEG_INFINITY,
            -100.5,
            -0.001,
            0.0,
            0.001,
            100.5,
            f64::INFINITY,
        ];
        let f_enc: Vec<Vec<u8>> = floats
            .iter()
            .map(|&f| {
                let mut b = Vec::new();
                encode_key_part(&Value::Float(f), SortDir::Asc, &mut b).unwrap();
                b
            })
            .collect();
        for w in f_enc.windows(2) {
            assert!(w[0] < w[1]);
        }

        // Strings with embedded NULs and shared 8-byte prefixes
        let strs = [
            "",
            "\0",
            "\0\0",
            "a",
            "aaaaaaaa",
            "aaaaaaaa\0",
            "aaaaaaaaa",
            "b",
        ];
        let s_enc: Vec<Vec<u8>> = strs
            .iter()
            .map(|&s| {
                let mut b = Vec::new();
                encode_key_part(&Value::Text(s.into()), SortDir::Asc, &mut b).unwrap();
                b
            })
            .collect();
        for w in s_enc.windows(2) {
            assert!(
                w[0] < w[1],
                "order failed between {:?} and {:?}",
                w[0],
                w[1]
            );
        }
        for (i, bytes) in s_enc.iter().enumerate() {
            let mut pos = 0;
            assert_eq!(
                decode_key_part(bytes, &mut pos, SortDir::Asc).unwrap(),
                Value::Text(strs[i].into())
            );
            assert_eq!(pos, bytes.len());
        }
    }

    #[test]
    fn jsonb_roundtrip_and_path_lookup() {
        let mut user = BTreeMap::new();
        user.insert("name".into(), JsonValue::String("Ada".into()));
        user.insert(
            "roles".into(),
            JsonValue::Array(vec![
                JsonValue::String("admin".into()),
                JsonValue::String("dev".into()),
            ]),
        );
        let mut root = BTreeMap::new();
        root.insert("user".into(), JsonValue::Object(user));
        root.insert("score".into(), JsonValue::Float(98.5));
        let doc = JsonValue::Object(root);

        let mut buf = Vec::new();
        doc.encode(&mut buf);
        let mut pos = 0;
        let decoded = JsonValue::decode(&buf, &mut pos).unwrap();
        assert_eq!(pos, buf.len());
        assert_eq!(decoded, doc);
        assert_eq!(
            decoded.get_path(&["user", "roles", "1"]),
            Some(&JsonValue::String("dev".into()))
        );
    }
}
