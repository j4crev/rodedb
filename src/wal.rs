//! Group-committed logical Row-Delta WAL.
//!
//! Following `dimedb`'s core rule, `rodedb` logs **committed logical row mutations**
//! (`Put` / `Delete`), never queries or physical 16 KiB page images.
//!
//! File format (`wal-<gen>.rode`):
//! - 32-byte file header:
//!   - `[0..8]`   magic `b"RODEWL01"`
//!   - `[8..12]`  header CRC32C over `[12..32]`
//!   - `[12..16]` format version (`1`)
//!   - `[16..24]` `db_id: u64`
//!   - `[24..32]` `wal_gen: u64`
//! - Repeated framed records:
//!   - `[0..4]`   record magic `b"RDRC"`
//!   - `[4..8]`   CRC32C over `[8..total_len]`
//!   - `[8..12]`  payload length `u32` (bytes after the 12-byte record header)
//!   - `[12..20]` `seq: u64`
//!   - `[20..24]` `op_count: u32`
//!   - `[24..]`   encoded ops:
//!     - `tag = 1` (`Put`): `klen: u32`, `key`, `vlen: u32`, `val`
//!     - `tag = 2` (`Delete`): `klen: u32`, `key`

use crate::disk::Disk;
use crate::error::{Error, Result};

const WAL_FILE_MAGIC: &[u8; 8] = b"RODEWL01";
const WAL_RECORD_MAGIC: &[u8; 4] = b"RDRC";
const WAL_FORMAT_VERSION: u32 = 1;
pub const WAL_HEADER_SIZE: usize = 32;
const WAL_RECORD_HEADER_SIZE: usize = 12;

/// One logical row mutation stored in the WAL and applied to the CoW B+-tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowDelta {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

/// An atomic batch of logical row mutations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteBatch {
    pub ops: Vec<RowDelta>,
}

impl WriteBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> &mut Self {
        self.ops.push(RowDelta::Put {
            key: key.into(),
            value: value.into(),
        });
        self
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> &mut Self {
        self.ops.push(RowDelta::Delete { key: key.into() });
        self
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }
}

/// One committed WAL record with its assigned monotonic sequence number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalRecord {
    pub seq: u64,
    pub ops: Vec<RowDelta>,
}

/// Returns the canonical WAL filename for generation `wal_gen`.
pub fn wal_filename(wal_gen: u64) -> String {
    format!("wal-{wal_gen:016}.rode")
}

/// Parses a WAL generation number from a filename, if it matches `wal-<gen>.rode`.
pub fn parse_wal_filename(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("wal-")?.strip_suffix(".rode")?;
    rest.parse::<u64>().ok()
}

/// Encodes the 32-byte WAL file header.
pub fn encode_wal_header(db_id: u64, wal_gen: u64) -> [u8; WAL_HEADER_SIZE] {
    let mut buf = [0u8; WAL_HEADER_SIZE];
    buf[0..8].copy_from_slice(WAL_FILE_MAGIC);
    buf[12..16].copy_from_slice(&WAL_FORMAT_VERSION.to_le_bytes());
    buf[16..24].copy_from_slice(&db_id.to_le_bytes());
    buf[24..32].copy_from_slice(&wal_gen.to_le_bytes());
    let crc = crc32c::crc32c(&buf[12..]);
    buf[8..12].copy_from_slice(&crc.to_le_bytes());
    buf
}

/// Decodes and validates a 32-byte WAL file header.
pub fn decode_wal_header(buf: &[u8; WAL_HEADER_SIZE]) -> Result<(u64, u64)> {
    if &buf[0..8] != WAL_FILE_MAGIC {
        return Err(Error::Corruption("WAL file magic mismatch".into()));
    }
    let stored_crc = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
    let computed_crc = crc32c::crc32c(&buf[12..]);
    if stored_crc != computed_crc {
        return Err(Error::Corruption("WAL file header CRC32C mismatch".into()));
    }
    let version = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]);
    if version != WAL_FORMAT_VERSION {
        return Err(Error::Corruption(format!(
            "unsupported WAL format version {version}"
        )));
    }
    let db_id = u64::from_le_bytes(buf[16..24].try_into().unwrap());
    let wal_gen = u64::from_le_bytes(buf[24..32].try_into().unwrap());
    Ok((db_id, wal_gen))
}

/// Encodes a single `WalRecord` into framed bytes ready to append to the WAL.
pub fn encode_record(seq: u64, ops: &[RowDelta], out: &mut Vec<u8>) {
    let start = out.len();
    out.extend_from_slice(WAL_RECORD_MAGIC);
    out.extend_from_slice(&0u32.to_le_bytes()); // crc placeholder
    out.extend_from_slice(&0u32.to_le_bytes()); // payload_len placeholder

    let payload_start = out.len();
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&(ops.len() as u32).to_le_bytes());
    for op in ops {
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

    let payload_len = (out.len() - payload_start) as u32;
    out[start + 8..start + 12].copy_from_slice(&payload_len.to_le_bytes());
    let crc = crc32c::crc32c(&out[start + 8..]);
    out[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
}

/// Result of scanning a WAL file during recovery.
#[derive(Debug)]
pub struct WalRecovery {
    pub records: Vec<WalRecord>,
    /// Byte offset where the last valid record ended (tail past this is truncated).
    pub valid_len: u64,
    /// True if a torn/corrupt tail was encountered and stopped replay.
    pub had_torn_tail: bool,
}

/// Reads and verifies all valid sequential records in a WAL file.
///
/// Stops cleanly at the first torn or corrupt tail frame (which happens if power
/// failed mid-append before `flush()` returned).
pub fn recover_wal<F: Disk>(
    file: &F,
    expected_db_id: u64,
    expected_wal_gen: u64,
) -> Result<WalRecovery> {
    let file_len = file.len()?;
    if file_len < WAL_HEADER_SIZE as u64 {
        return Err(Error::Corruption(format!(
            "WAL file truncated before header ({file_len} bytes)"
        )));
    }

    let mut data = vec![0u8; file_len as usize];
    file.read_at(0, &mut data)?;

    let hdr: &[u8; WAL_HEADER_SIZE] = data[0..WAL_HEADER_SIZE].try_into().unwrap();
    let (db_id, wal_gen) = decode_wal_header(hdr)?;
    if db_id != expected_db_id || wal_gen != expected_wal_gen {
        return Err(Error::Corruption(format!(
            "WAL header mismatch: expected (db_id={expected_db_id}, gen={expected_wal_gen}), found (db_id={db_id}, gen={wal_gen})"
        )));
    }

    let mut records = Vec::new();
    let mut pos = WAL_HEADER_SIZE;
    let mut had_torn_tail = false;

    while pos < data.len() {
        // Need at least record header.
        if pos + WAL_RECORD_HEADER_SIZE > data.len() {
            had_torn_tail = true;
            break;
        }
        if &data[pos..pos + 4] != WAL_RECORD_MAGIC {
            // Uninitialized zero tail or torn magic -> stop replay.
            had_torn_tail = true;
            break;
        }
        let stored_crc = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap());
        let payload_len = u32::from_le_bytes(data[pos + 8..pos + 12].try_into().unwrap()) as usize;
        let Some(rec_end) = pos
            .checked_add(WAL_RECORD_HEADER_SIZE)
            .and_then(|v| v.checked_add(payload_len))
        else {
            had_torn_tail = true;
            break;
        };
        if rec_end > data.len() {
            had_torn_tail = true;
            break;
        }
        let computed_crc = crc32c::crc32c(&data[pos + 8..rec_end]);
        if stored_crc != computed_crc {
            had_torn_tail = true;
            break;
        }

        match decode_record_payload(&data[pos + WAL_RECORD_HEADER_SIZE..rec_end]) {
            Ok(rec) => {
                records.push(rec);
                pos = rec_end;
            }
            Err(_) => {
                had_torn_tail = true;
                break;
            }
        }
    }

    Ok(WalRecovery {
        records,
        valid_len: pos as u64,
        had_torn_tail,
    })
}

fn decode_record_payload(payload: &[u8]) -> Result<WalRecord> {
    if payload.len() < 12 {
        return Err(Error::Corruption("truncated WAL record payload".into()));
    }
    let seq = u64::from_le_bytes(payload[0..8].try_into().unwrap());
    let op_count = u32::from_le_bytes(payload[8..12].try_into().unwrap()) as usize;
    let mut pos = 12usize;
    let mut ops = Vec::with_capacity(op_count.min(1024));
    for _ in 0..op_count {
        let tag = *payload
            .get(pos)
            .ok_or_else(|| Error::Corruption("truncated WAL op tag".into()))?;
        pos += 1;
        match tag {
            1 => {
                let klen = read_u32(payload, pos)? as usize;
                pos += 4;
                let key = read_slice(payload, pos, klen)?.to_vec();
                pos += klen;
                let vlen = read_u32(payload, pos)? as usize;
                pos += 4;
                let value = read_slice(payload, pos, vlen)?.to_vec();
                pos += vlen;
                ops.push(RowDelta::Put { key, value });
            }
            2 => {
                let klen = read_u32(payload, pos)? as usize;
                pos += 4;
                let key = read_slice(payload, pos, klen)?.to_vec();
                pos += klen;
                ops.push(RowDelta::Delete { key });
            }
            other => {
                return Err(Error::Corruption(format!("unknown WAL op tag {other}")));
            }
        }
    }
    if pos != payload.len() {
        return Err(Error::Corruption("trailing bytes in WAL record".into()));
    }
    Ok(WalRecord { seq, ops })
}

#[inline]
fn read_u32(buf: &[u8], off: usize) -> Result<u32> {
    let s = read_slice(buf, off, 4)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline]
fn read_slice(buf: &[u8], off: usize, len: usize) -> Result<&[u8]> {
    let end = off
        .checked_add(len)
        .ok_or_else(|| Error::Corruption("WAL offset overflow".into()))?;
    buf.get(off..end)
        .ok_or_else(|| Error::Corruption("WAL unexpected EOF".into()))
}
