//! Sans-I/O replication wire format for Single-Cluster Raft (`RaftPayload::MultiCommit`)
//! and full CoW snapshot streaming (`InstallSnapshot`).
//!
//! `rodedb` remains 100% network-free: the Raft leader prepares deterministic
//! [`ReplicationFrame`] bytes (after SSI OCC validation), proposes them through
//! `dimedb-consensus`, and every node applies them idempotently via
//! `Store::apply_replication_frame(raft_index, bytes)`.

use crate::error::{Error, Result};
use crate::wal::RowDelta;

const REPL_FRAME_MAGIC: &[u8; 8] = b"RODERP01";
const SNAPSHOT_MAGIC: &[u8; 8] = b"RODESN01";

/// Deterministic logical mutation frame replicated across Raft nodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationFrame {
    /// True if this frame mutated `catalog_key()` (followers reload `Catalog`).
    pub is_ddl: bool,
    /// Deterministic KV mutations (primary rows, secondary/FTS/vector indexes, catalog).
    pub ops: Vec<RowDelta>,
}

impl ReplicationFrame {
    /// Encodes this frame with magic header + CRC32C integrity check.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 + self.ops.len() * 32);
        out.extend_from_slice(REPL_FRAME_MAGIC);
        out.extend_from_slice(&0u32.to_le_bytes()); // CRC placeholder
        let body_start = out.len();
        out.push(u8::from(self.is_ddl));
        out.extend_from_slice(&(self.ops.len() as u32).to_le_bytes());
        for op in &self.ops {
            match op {
                RowDelta::Put { key, value } => {
                    out.push(1);
                    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                    out.extend_from_slice(key);
                    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
                    out.extend_from_slice(value);
                }
                RowDelta::Delete { key } => {
                    out.push(2);
                    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
                    out.extend_from_slice(key);
                }
            }
        }
        let crc = crc32c::crc32c(&out[body_start..]);
        out[8..12].copy_from_slice(&crc.to_le_bytes());
        out
    }

    /// Decodes and CRC32C-verifies a replicated frame.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 17 || &bytes[0..8] != REPL_FRAME_MAGIC {
            return Err(Error::Corruption("invalid ReplicationFrame magic".into()));
        }
        let stored_crc = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        let computed = crc32c::crc32c(&bytes[12..]);
        if stored_crc != computed {
            return Err(Error::Corruption(
                "ReplicationFrame CRC32C mismatch".into(),
            ));
        }
        let mut pos = 12usize;
        let is_ddl = read_u8(bytes, &mut pos)? != 0;
        let count = read_u32(bytes, &mut pos)? as usize;
        let mut ops = Vec::with_capacity(count.min(4096));
        for _ in 0..count {
            let tag = read_u8(bytes, &mut pos)?;
            match tag {
                1 => {
                    let klen = read_u32(bytes, &mut pos)? as usize;
                    let key = read_slice(bytes, &mut pos, klen)?.to_vec();
                    let vlen = read_u32(bytes, &mut pos)? as usize;
                    let value = read_slice(bytes, &mut pos, vlen)?.to_vec();
                    ops.push(RowDelta::Put { key, value });
                }
                2 => {
                    let klen = read_u32(bytes, &mut pos)? as usize;
                    let key = read_slice(bytes, &mut pos, klen)?.to_vec();
                    ops.push(RowDelta::Delete { key });
                }
                other => {
                    return Err(Error::Corruption(format!(
                        "unknown ReplicationFrame op tag {other}"
                    )));
                }
            }
        }
        if pos != bytes.len() {
            return Err(Error::Corruption(
                "trailing bytes in ReplicationFrame".into(),
            ));
        }
        Ok(Self { is_ddl, ops })
    }
}

/// Encodes a consistent full KV snapshot for Raft `InstallSnapshot` catch-up.
pub fn encode_snapshot(raft_index: u64, entries: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + entries.len() * 64);
    out.extend_from_slice(SNAPSHOT_MAGIC);
    out.extend_from_slice(&0u32.to_le_bytes()); // CRC placeholder
    let body_start = out.len();
    out.extend_from_slice(&raft_index.to_le_bytes());
    out.extend_from_slice(&(entries.len() as u64).to_le_bytes());
    for (k, v) in entries {
        out.extend_from_slice(&(k.len() as u32).to_le_bytes());
        out.extend_from_slice(k);
        out.extend_from_slice(&(v.len() as u32).to_le_bytes());
        out.extend_from_slice(v);
    }
    let crc = crc32c::crc32c(&out[body_start..]);
    out[8..12].copy_from_slice(&crc.to_le_bytes());
    out
}

/// Decoded full KV snapshot `(raft_index, kv_entries)`.
pub type DecodedSnapshot = (u64, Vec<(Vec<u8>, Vec<u8>)>);

/// Decodes and CRC32C-verifies a full KV snapshot payload.
pub fn decode_snapshot(bytes: &[u8]) -> Result<DecodedSnapshot> {
    if bytes.len() < 28 || &bytes[0..8] != SNAPSHOT_MAGIC {
        return Err(Error::Corruption("invalid SnapshotPayload magic".into()));
    }
    let stored_crc = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
    let computed = crc32c::crc32c(&bytes[12..]);
    if stored_crc != computed {
        return Err(Error::Corruption("SnapshotPayload CRC32C mismatch".into()));
    }
    let mut pos = 12usize;
    let raft_index = read_u64(bytes, &mut pos)?;
    let count = read_u64(bytes, &mut pos)? as usize;
    let mut entries = Vec::with_capacity(count.min(65536));
    for _ in 0..count {
        let klen = read_u32(bytes, &mut pos)? as usize;
        let k = read_slice(bytes, &mut pos, klen)?.to_vec();
        let vlen = read_u32(bytes, &mut pos)? as usize;
        let v = read_slice(bytes, &mut pos, vlen)?.to_vec();
        entries.push((k, v));
    }
    if pos != bytes.len() {
        return Err(Error::Corruption("trailing bytes in SnapshotPayload".into()));
    }
    Ok((raft_index, entries))
}

#[inline]
fn read_u8(buf: &[u8], pos: &mut usize) -> Result<u8> {
    let b = *buf
        .get(*pos)
        .ok_or_else(|| Error::Corruption("truncated repl u8".into()))?;
    *pos += 1;
    Ok(b)
}

#[inline]
fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let s = read_slice(buf, pos, 4)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline]
fn read_u64(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let s = read_slice(buf, pos, 8)?;
    Ok(u64::from_le_bytes(s.try_into().unwrap()))
}

#[inline]
fn read_slice<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| Error::Corruption("repl offset overflow".into()))?;
    let s = buf
        .get(*pos..end)
        .ok_or_else(|| Error::Corruption("truncated repl slice".into()))?;
    *pos = end;
    Ok(s)
}
