//! CoW-paged BM25 Full-Text Search and Int8-Quantized Vector Search indexes.
//!
//! Both index families live directly inside `rodedb`'s single CoW B+-tree
//! (`NS_FTS_INDEX = 0x03` and `NS_VECTOR_INDEX = 0x04`), so they inherit
//! wait-free MVCC snapshots, SIEVE caching, SSI OCC, `SimDir` crash recovery,
//! and Raft `RowDeltaBatch` replication automatically.

use std::collections::BTreeMap;

use crate::error::{Error, Result};
use crate::key::{JsonValue, NS_FTS_INDEX, NS_VECTOR_INDEX, Value};
use crate::schema::VectorMetric;

// ---------------------------------------------------------------------------
// BM25 Full-Text Index helpers
// ---------------------------------------------------------------------------

const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;

/// Tokenizes `text` into lowercase alphanumeric terms with per-document term frequencies.
pub fn tokenize_with_tf(text: &str) -> (BTreeMap<String, u32>, u32) {
    let mut tf = BTreeMap::new();
    let mut total = 0u32;
    let mut cur = String::new();

    for ch in text.chars() {
        if ch.is_alphanumeric() {
            for lc in ch.to_lowercase() {
                cur.push(lc);
            }
        } else if !cur.is_empty() {
            *tf.entry(std::mem::take(&mut cur)).or_insert(0) += 1;
            total += 1;
        }
    }
    if !cur.is_empty() {
        *tf.entry(cur).or_insert(0) += 1;
        total += 1;
    }
    (tf, total)
}

/// Tokenizes a query string into deduplicated lowercase terms.
pub fn tokenize_query(query: &str) -> Vec<String> {
    let (tf, _) = tokenize_with_tf(query);
    tf.into_keys().collect()
}

/// B+-tree key for corpus-level BM25 stats: `[0x03][table_id][index_id][0x00]`.
pub fn fts_meta_key(table_id: u32, index_id: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(10);
    out.push(NS_FTS_INDEX);
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(&index_id.to_be_bytes());
    out.push(0x00);
    out
}

/// B+-tree key for per-document token length: `[0x03][table_id][index_id][0x01][pk_tuple]`.
pub fn fts_doclen_key(table_id: u32, index_id: u32, pk_tuple: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(10 + pk_tuple.len());
    out.push(NS_FTS_INDEX);
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(&index_id.to_be_bytes());
    out.push(0x01);
    out.extend_from_slice(pk_tuple);
    out
}

/// Prefix for all postings matching `token`: `[0x03][table_id][index_id][0x02][token][0x00]`.
pub fn fts_term_prefix(table_id: u32, index_id: u32, token: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(11 + token.len());
    out.push(NS_FTS_INDEX);
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(&index_id.to_be_bytes());
    out.push(0x02);
    out.extend_from_slice(token.as_bytes());
    out.push(0x00);
    out
}

/// Full posting key: `[0x03][table_id][index_id][0x02][token][0x00][pk_tuple]`.
pub fn fts_posting_key(table_id: u32, index_id: u32, token: &str, pk_tuple: &[u8]) -> Vec<u8> {
    let mut out = fts_term_prefix(table_id, index_id, token);
    out.extend_from_slice(pk_tuple);
    out
}

/// Corpus-level BM25 metadata stored at [`fts_meta_key`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FtsMeta {
    pub doc_count: u64,
    pub total_tokens: u64,
}

impl FtsMeta {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(16);
        out.extend_from_slice(&self.doc_count.to_le_bytes());
        out.extend_from_slice(&self.total_tokens.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != 16 {
            return Err(Error::Corruption("invalid FtsMeta length".into()));
        }
        Ok(Self {
            doc_count: u64::from_le_bytes(bytes[0..8].try_into().unwrap()),
            total_tokens: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
        })
    }
}

/// Computes Okapi BM25 term contribution for one matching posting.
#[inline]
pub fn bm25_term_score(tf: u32, doc_len: u32, df: u64, doc_count: u64, avg_dl: f64) -> f64 {
    let n = doc_count.max(1) as f64;
    let df_f = df as f64;
    let idf = (((n - df_f + 0.5) / (df_f + 0.5)) + 1.0).ln().max(0.0);
    let tf_f = tf as f64;
    let dl_norm = (doc_len as f64) / avg_dl.max(1.0);
    idf * ((tf_f * (BM25_K1 + 1.0)) / (tf_f + BM25_K1 * (1.0 - BM25_B + BM25_B * dl_norm)))
}

/// Standalone single-document BM25-like relevance score for ad-hoc `BM25(col, query)` calls.
pub fn inline_bm25_score(doc_text: &str, query: &str) -> f64 {
    let q_terms = tokenize_query(query);
    if q_terms.is_empty() {
        return 0.0;
    }
    let (tf_map, doc_len) = tokenize_with_tf(doc_text);
    if doc_len == 0 {
        return 0.0;
    }
    let mut score = 0.0;
    for t in &q_terms {
        if let Some(&tf) = tf_map.get(t) {
            score += bm25_term_score(tf, doc_len, 1, 10, 20.0);
        }
    }
    score
}

// ---------------------------------------------------------------------------
// Int8 Scalar-Quantized Vector Index helpers
// ---------------------------------------------------------------------------

/// Prefix for all entries of one vector index: `[0x04][table_id][index_id]`.
pub fn vector_index_prefix(table_id: u32, index_id: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(NS_VECTOR_INDEX);
    out.extend_from_slice(&table_id.to_be_bytes());
    out.extend_from_slice(&index_id.to_be_bytes());
    out
}

/// Full vector index entry key: `[0x04][table_id][index_id][pk_tuple]`.
pub fn vector_entry_key(table_id: u32, index_id: u32, pk_tuple: &[u8]) -> Vec<u8> {
    let mut out = vector_index_prefix(table_id, index_id);
    out.extend_from_slice(pk_tuple);
    out
}

/// Extracts an `f32` embedding vector from a `Value::Json` array or packed `Value::Bytes`.
pub fn value_to_f32_vec(val: &Value) -> Result<Option<Vec<f32>>> {
    match val {
        Value::Null => Ok(None),
        Value::Json(JsonValue::Array(arr)) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let v = match item {
                    JsonValue::Float(f) => *f as f32,
                    JsonValue::Int(i) => *i as f32,
                    other => {
                        return Err(Error::Schema(format!(
                            "vector JSON array element must be numeric, got {other:?}"
                        )));
                    }
                };
                if !v.is_finite() {
                    return Err(Error::Schema(
                        "vector JSON array element must be a finite f32 number".into(),
                    ));
                }
                out.push(v);
            }
            Ok(Some(out))
        }
        Value::Bytes(b) => {
            if !b.len().is_multiple_of(4) {
                return Err(Error::Schema(format!(
                    "packed f32 vector bytes length {} is not a multiple of 4",
                    b.len()
                )));
            }
            let mut out = Vec::with_capacity(b.len() / 4);
            for chunk in b.as_chunks::<4>().0 {
                let v = f32::from_le_bytes(*chunk);
                if !v.is_finite() {
                    return Err(Error::Schema(
                        "packed f32 vector element must be finite".into(),
                    ));
                }
                out.push(v);
            }
            Ok(Some(out))
        }
        other => Err(Error::Schema(format!(
            "vector value must be JSON array of numbers or packed f32 BYTES, got {other:?}"
        ))),
    }
}

/// Compact int8 scalar-quantized embedding stored inside CoW B+-tree pages (~4x smaller than f32).
#[derive(Debug, Clone, PartialEq)]
pub struct QuantizedVector {
    pub dim: u16,
    pub min: f32,
    pub scale: f32,
    pub norm: f32,
    pub codes: Vec<i8>,
}

impl QuantizedVector {
    /// Quantizes an `f32` vector into int8 codes (`[-127..=127]`) with exact norm metadata.
    pub fn quantize(vec: &[f32]) -> Result<Self> {
        if vec.is_empty() || vec.len() > u16::MAX as usize {
            return Err(Error::Schema(format!(
                "invalid vector dimension {}",
                vec.len()
            )));
        }
        let mut min = f32::INFINITY;
        let mut max = f32::NEG_INFINITY;
        let mut norm_sq = 0.0f32;
        for &v in vec {
            if !v.is_finite() {
                return Err(Error::Schema("vector element must be finite".into()));
            }
            if v < min {
                min = v;
            }
            if v > max {
                max = v;
            }
            norm_sq += v * v;
        }
        let range = max - min;
        let scale = if range <= 1e-12 { 1.0 } else { range / 254.0 };
        let inv_scale = 1.0 / scale;

        let mut codes = Vec::with_capacity(vec.len());
        for &v in vec {
            let q = ((v - min) * inv_scale - 127.0).round().clamp(-127.0, 127.0) as i8;
            codes.push(q);
        }

        Ok(Self {
            dim: vec.len() as u16,
            min,
            scale,
            norm: norm_sq.sqrt(),
            codes,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(14 + self.codes.len());
        out.extend_from_slice(&self.dim.to_le_bytes());
        out.extend_from_slice(&self.min.to_le_bytes());
        out.extend_from_slice(&self.scale.to_le_bytes());
        out.extend_from_slice(&self.norm.to_le_bytes());
        for &c in &self.codes {
            out.push(c as u8);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 14 {
            return Err(Error::Corruption("truncated QuantizedVector".into()));
        }
        let dim = u16::from_le_bytes([bytes[0], bytes[1]]);
        if bytes.len() != 14 + dim as usize {
            return Err(Error::Corruption(format!(
                "QuantizedVector length {} != expected {}",
                bytes.len(),
                14 + dim as usize
            )));
        }
        let min = f32::from_le_bytes(bytes[2..6].try_into().unwrap());
        let scale = f32::from_le_bytes(bytes[6..10].try_into().unwrap());
        let norm = f32::from_le_bytes(bytes[10..14].try_into().unwrap());
        let codes = bytes[14..].iter().map(|&b| b as i8).collect();
        Ok(Self {
            dim,
            min,
            scale,
            norm,
            codes,
        })
    }

    /// Computes asymmetric distance between an exact `f32` query vector and this quantized vector
    /// (lower is closer for all three metrics: Cosine = `1 - cos_sim`, L2 = Euclidean, Dot = `-dot`).
    pub fn distance(&self, query: &[f32], metric: VectorMetric) -> Result<f64> {
        if query.len() != self.dim as usize {
            return Err(Error::Schema(format!(
                "vector dimension mismatch: query has {}, index has {}",
                query.len(),
                self.dim
            )));
        }
        match metric {
            VectorMetric::Cosine => {
                let mut dot = 0.0f64;
                let mut q_norm_sq = 0.0f64;
                let min = self.min as f64;
                let scale = self.scale as f64;
                for (&q, &c) in query.iter().zip(self.codes.iter()) {
                    let qf = q as f64;
                    let df = min + ((c as f64) + 127.0) * scale;
                    dot += qf * df;
                    q_norm_sq += qf * qf;
                }
                let denom = q_norm_sq.sqrt() * (self.norm as f64);
                if denom <= 1e-12 {
                    Ok(1.0)
                } else {
                    Ok((1.0 - (dot / denom)).max(0.0))
                }
            }
            VectorMetric::L2 => {
                let mut sum_sq = 0.0f64;
                let min = self.min as f64;
                let scale = self.scale as f64;
                for (&q, &c) in query.iter().zip(self.codes.iter()) {
                    let df = min + ((c as f64) + 127.0) * scale;
                    let diff = (q as f64) - df;
                    sum_sq += diff * diff;
                }
                Ok(sum_sq.sqrt())
            }
            VectorMetric::Dot => {
                let mut dot = 0.0f64;
                let min = self.min as f64;
                let scale = self.scale as f64;
                for (&q, &c) in query.iter().zip(self.codes.iter()) {
                    let df = min + ((c as f64) + 127.0) * scale;
                    dot += (q as f64) * df;
                }
                Ok(-dot)
            }
        }
    }
}

/// Computes exact distance between two `f32` slices (used when evaluating `DISTANCE(a, b)` inline).
pub fn exact_vector_distance(a: &[f32], b: &[f32], metric: VectorMetric) -> Result<f64> {
    if a.len() != b.len() {
        return Err(Error::Schema(format!(
            "vector dimension mismatch: {} vs {}",
            a.len(),
            b.len()
        )));
    }
    match metric {
        VectorMetric::Cosine => {
            let mut dot = 0.0f64;
            let mut na = 0.0f64;
            let mut nb = 0.0f64;
            for (&x, &y) in a.iter().zip(b.iter()) {
                let xf = x as f64;
                let yf = y as f64;
                dot += xf * yf;
                na += xf * xf;
                nb += yf * yf;
            }
            let denom = na.sqrt() * nb.sqrt();
            Ok(if denom <= 1e-12 {
                1.0
            } else {
                (1.0 - dot / denom).max(0.0)
            })
        }
        VectorMetric::L2 => {
            let sum: f64 = a
                .iter()
                .zip(b.iter())
                .map(|(&x, &y)| {
                    let d = (x as f64) - (y as f64);
                    d * d
                })
                .sum();
            Ok(sum.sqrt())
        }
        VectorMetric::Dot => {
            let dot: f64 = a
                .iter()
                .zip(b.iter())
                .map(|(&x, &y)| (x as f64) * (y as f64))
                .sum();
            Ok(-dot)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantized_vector_preserves_cosine_ranking() {
        let target = [1.0f32, 0.0, 0.0, 0.0];
        let close = QuantizedVector::quantize(&[0.98, 0.15, 0.0, 0.0]).unwrap();
        let mid = QuantizedVector::quantize(&[0.5, 0.5, 0.5, 0.5]).unwrap();
        let far = QuantizedVector::quantize(&[-1.0, 0.0, 0.0, 0.0]).unwrap();

        let d_close = close.distance(&target, VectorMetric::Cosine).unwrap();
        let d_mid = mid.distance(&target, VectorMetric::Cosine).unwrap();
        let d_far = far.distance(&target, VectorMetric::Cosine).unwrap();

        assert!(d_close < 0.05);
        assert!(d_close < d_mid);
        assert!(d_mid < d_far);

        // Round-trip encode/decode
        let enc = close.encode();
        let dec = QuantizedVector::decode(&enc).unwrap();
        assert_eq!(dec, close);
    }
}
