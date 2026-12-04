//! 16 KiB CRC32C-checksummed Copy-on-Write page format and dual-superblock encoding.
//!
//! Page layout (16,384 bytes):
//! - `[0..4]`   magic (`b"RDPG"`)
//! - `[4..8]`   `crc32c` over `[8..PAGE_SIZE]`
//! - `[8]`      `PageKind` (`1`=Superblock, `2`=Leaf, `3`=Internal, `4`=Freelist, `5`=Overflow)
//! - `[9]`      flags (reserved, 0)
//! - `[10..12]` `item_count` (`u16`)
//! - `[12..16]` `payload_len` (`u32`)
//! - `[16..24]` `page_id` (`u64`, self-verified on decode)
//! - `[24..32]` `lsn_seq` (`u64`, sequence number that created this CoW page)
//! - `[32..]`   kind-specific payload

use crate::error::{Error, Result};

/// Fixed page size (16 KiB).
pub const PAGE_SIZE: usize = 16_384;
/// Common header size at the start of every page.
pub const PAGE_HEADER_SIZE: usize = 32;
/// Usable payload bytes inside a single page.
pub const PAGE_PAYLOAD_CAP: usize = PAGE_SIZE - PAGE_HEADER_SIZE;

/// Maximum key size in bytes (2 KiB). Ensures internal nodes always fit >= 6 separators.
pub const MAX_KEY_SIZE: usize = 2_048;
/// Maximum value size stored inline inside a leaf page (3 KiB); larger values use overflow chains.
pub const MAX_INLINE_VALUE_SIZE: usize = 3_072;
/// Maximum total value size supported (64 MiB).
pub const MAX_VALUE_SIZE: usize = 64 * 1024 * 1024;

/// Maximum payload bytes stored in a single overflow page (after 8-byte `next_page` pointer).
pub const OVERFLOW_CHUNK_CAP: usize = PAGE_PAYLOAD_CAP - 8;
/// Maximum `PageId` entries stored in a single freelist page (after 8-byte `next_page` pointer).
pub const FREELIST_IDS_PER_PAGE: usize = (PAGE_PAYLOAD_CAP - 8) / 8;

/// Page identifier (`0` and `1` are alternating superblock slots; `>= 2` are data pages).
pub type PageId = u64;

/// First page ID available for non-superblock allocations.
pub const FIRST_DATA_PAGE_ID: PageId = 2;

const PAGE_MAGIC: &[u8; 4] = b"RDPG";
const SUPERBLOCK_MAGIC: &[u8; 8] = b"RODESB01";
const FORMAT_VERSION: u32 = 1;

/// Tag identifying the role of a 16 KiB page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PageKind {
    Superblock = 1,
    Leaf = 2,
    Internal = 3,
    Freelist = 4,
    Overflow = 5,
}

impl PageKind {
    fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Superblock),
            2 => Ok(Self::Leaf),
            3 => Ok(Self::Internal),
            4 => Ok(Self::Freelist),
            5 => Ok(Self::Overflow),
            other => Err(Error::Corruption(format!("unknown page kind tag {other}"))),
        }
    }
}

/// Dual-slot durable database root metadata stored at Page 0 and Page 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Superblock {
    pub db_id: u64,
    pub checkpoint_gen: u64,
    pub committed_seq: u64,
    pub root_page: PageId,
    pub next_page_id: PageId,
    pub freelist_root: PageId,
    pub wal_gen: u64,
    pub entry_count: u64,
}

impl Superblock {
    /// Creates an initial empty superblock for a brand-new database.
    pub fn initial(db_id: u64) -> Self {
        Self {
            db_id,
            checkpoint_gen: 1,
            committed_seq: 0,
            root_page: 0,
            next_page_id: FIRST_DATA_PAGE_ID,
            freelist_root: 0,
            wal_gen: 1,
            entry_count: 0,
        }
    }

    /// Returns the superblock slot (`0` or `1`) for `self.checkpoint_gen`.
    #[inline]
    pub fn slot_page_id(&self) -> PageId {
        self.checkpoint_gen & 1
    }

    /// Encodes this superblock into a full CRC32C-protected 16 KiB page.
    pub fn encode(&self) -> [u8; PAGE_SIZE] {
        let mut payload = Vec::with_capacity(80);
        payload.extend_from_slice(SUPERBLOCK_MAGIC);
        payload.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        payload.extend_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
        payload.extend_from_slice(&self.db_id.to_le_bytes());
        payload.extend_from_slice(&self.checkpoint_gen.to_le_bytes());
        payload.extend_from_slice(&self.committed_seq.to_le_bytes());
        payload.extend_from_slice(&self.root_page.to_le_bytes());
        payload.extend_from_slice(&self.next_page_id.to_le_bytes());
        payload.extend_from_slice(&self.freelist_root.to_le_bytes());
        payload.extend_from_slice(&self.wal_gen.to_le_bytes());
        payload.extend_from_slice(&self.entry_count.to_le_bytes());
        encode_raw_page(
            PageKind::Superblock,
            self.slot_page_id(),
            self.committed_seq,
            0,
            &payload,
        )
    }

    /// Decodes and validates a superblock from a raw 16 KiB page at `expected_slot`.
    pub fn decode(raw: &[u8; PAGE_SIZE], expected_slot: PageId) -> Result<Self> {
        let (kind, _items, payload) = decode_raw_page(raw, expected_slot)?;
        if kind != PageKind::Superblock {
            return Err(Error::Corruption(format!(
                "expected Superblock page at slot {expected_slot}, found {kind:?}"
            )));
        }
        if payload.len() < 80 {
            return Err(Error::Corruption(format!(
                "truncated superblock payload: {} bytes",
                payload.len()
            )));
        }
        if &payload[0..8] != SUPERBLOCK_MAGIC {
            return Err(Error::Corruption("superblock magic mismatch".into()));
        }
        let version = read_u32(payload, 8)?;
        if version != FORMAT_VERSION {
            return Err(Error::Corruption(format!(
                "unsupported format version {version} (expected {FORMAT_VERSION})"
            )));
        }
        let page_size = read_u32(payload, 12)?;
        if page_size as usize != PAGE_SIZE {
            return Err(Error::Corruption(format!(
                "page size mismatch: file has {page_size}, engine expects {PAGE_SIZE}"
            )));
        }
        let sb = Self {
            db_id: read_u64(payload, 16)?,
            checkpoint_gen: read_u64(payload, 24)?,
            committed_seq: read_u64(payload, 32)?,
            root_page: read_u64(payload, 40)?,
            next_page_id: read_u64(payload, 48)?,
            freelist_root: read_u64(payload, 56)?,
            wal_gen: read_u64(payload, 64)?,
            entry_count: read_u64(payload, 72)?,
        };
        if sb.slot_page_id() != expected_slot {
            return Err(Error::Corruption(format!(
                "superblock checkpoint_gen {} does not match slot {expected_slot}",
                sb.checkpoint_gen
            )));
        }
        if sb.next_page_id < FIRST_DATA_PAGE_ID {
            return Err(Error::Corruption(format!(
                "invalid next_page_id {}",
                sb.next_page_id
            )));
        }
        Ok(sb)
    }
}

/// Value stored in a B+-tree leaf entry: either inline or a pointer to an overflow chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeafValue {
    Inline(Vec<u8>),
    Overflow { total_len: u32, first_page: PageId },
}

impl LeafValue {
    /// Serialized byte footprint inside a leaf page (excluding the key).
    #[inline]
    pub fn encoded_len(&self) -> usize {
        match self {
            LeafValue::Inline(v) => 1 + 4 + v.len(),
            LeafValue::Overflow { .. } => 1 + 4 + 8,
        }
    }
}

/// One sorted key-value entry in a B+-tree leaf node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafEntry {
    pub key: Vec<u8>,
    pub value: LeafValue,
}

impl LeafEntry {
    #[inline]
    pub fn encoded_len(&self) -> usize {
        2 + self.key.len() + self.value.encoded_len()
    }
}

/// Decoded B+-tree leaf node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafNode {
    pub entries: Vec<LeafEntry>,
}

impl LeafNode {
    /// Serialized payload size in bytes.
    pub fn payload_len(&self) -> usize {
        self.entries.iter().map(LeafEntry::encoded_len).sum()
    }

    /// Returns `true` if all entries fit inside one 16 KiB page.
    pub fn fits_in_page(&self) -> bool {
        self.entries.len() <= u16::MAX as usize && self.payload_len() <= PAGE_PAYLOAD_CAP
    }
}

/// Decoded B+-tree internal routing node (`children.len() == keys.len() + 1`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalNode {
    pub keys: Vec<Vec<u8>>,
    pub children: Vec<PageId>,
}

impl InternalNode {
    /// Serialized payload size in bytes (`children` pointers + length-prefixed separator keys).
    pub fn payload_len(&self) -> usize {
        let keys_bytes: usize = self.keys.iter().map(|k| 2 + k.len()).sum();
        let children_bytes = self.children.len() * 8;
        keys_bytes + children_bytes
    }

    /// Returns `true` if this internal node fits inside one 16 KiB page.
    pub fn fits_in_page(&self) -> bool {
        self.keys.len() <= u16::MAX as usize && self.payload_len() <= PAGE_PAYLOAD_CAP
    }
}

/// Decoded overflow chunk page forming a singly-linked chain for large values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverflowPage {
    pub next_page: PageId,
    pub data: Vec<u8>,
}

/// Decoded freelist page storing recycled `PageId`s in a singly-linked chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreelistPage {
    pub next_page: PageId,
    pub page_ids: Vec<PageId>,
}

/// Decoded in-memory representation stored inside the SIEVE buffer pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodedPage {
    Leaf(LeafNode),
    Internal(InternalNode),
    Overflow(OverflowPage),
    Freelist(FreelistPage),
}

impl DecodedPage {
    /// Serializes this page into a CRC32C-protected 16 KiB buffer for `page_id`.
    pub fn encode(&self, page_id: PageId, lsn_seq: u64) -> Result<[u8; PAGE_SIZE]> {
        match self {
            DecodedPage::Leaf(leaf) => {
                if !leaf.fits_in_page() {
                    return Err(Error::Corruption(format!(
                        "leaf node payload {} exceeds page capacity {PAGE_PAYLOAD_CAP}",
                        leaf.payload_len()
                    )));
                }
                let mut payload = Vec::with_capacity(leaf.payload_len());
                for entry in &leaf.entries {
                    payload.extend_from_slice(&(entry.key.len() as u16).to_le_bytes());
                    payload.extend_from_slice(&entry.key);
                    match &entry.value {
                        LeafValue::Inline(v) => {
                            payload.push(0);
                            payload.extend_from_slice(&(v.len() as u32).to_le_bytes());
                            payload.extend_from_slice(v);
                        }
                        LeafValue::Overflow {
                            total_len,
                            first_page,
                        } => {
                            payload.push(1);
                            payload.extend_from_slice(&total_len.to_le_bytes());
                            payload.extend_from_slice(&first_page.to_le_bytes());
                        }
                    }
                }
                Ok(encode_raw_page(
                    PageKind::Leaf,
                    page_id,
                    lsn_seq,
                    leaf.entries.len() as u16,
                    &payload,
                ))
            }
            DecodedPage::Internal(node) => {
                if node.children.len() != node.keys.len() + 1 {
                    return Err(Error::Corruption(format!(
                        "internal node invariant broken: {} keys, {} children",
                        node.keys.len(),
                        node.children.len()
                    )));
                }
                if !node.fits_in_page() {
                    return Err(Error::Corruption(format!(
                        "internal node payload {} exceeds page capacity {PAGE_PAYLOAD_CAP}",
                        node.payload_len()
                    )));
                }
                let mut payload = Vec::with_capacity(node.payload_len());
                for child in &node.children {
                    payload.extend_from_slice(&child.to_le_bytes());
                }
                for key in &node.keys {
                    payload.extend_from_slice(&(key.len() as u16).to_le_bytes());
                    payload.extend_from_slice(key);
                }
                Ok(encode_raw_page(
                    PageKind::Internal,
                    page_id,
                    lsn_seq,
                    node.keys.len() as u16,
                    &payload,
                ))
            }
            DecodedPage::Overflow(ov) => {
                if ov.data.len() > OVERFLOW_CHUNK_CAP {
                    return Err(Error::Corruption(format!(
                        "overflow chunk {} exceeds {OVERFLOW_CHUNK_CAP}",
                        ov.data.len()
                    )));
                }
                let mut payload = Vec::with_capacity(8 + ov.data.len());
                payload.extend_from_slice(&ov.next_page.to_le_bytes());
                payload.extend_from_slice(&ov.data);
                Ok(encode_raw_page(
                    PageKind::Overflow,
                    page_id,
                    lsn_seq,
                    0,
                    &payload,
                ))
            }
            DecodedPage::Freelist(fl) => {
                if fl.page_ids.len() > FREELIST_IDS_PER_PAGE {
                    return Err(Error::Corruption(format!(
                        "freelist page count {} exceeds {FREELIST_IDS_PER_PAGE}",
                        fl.page_ids.len()
                    )));
                }
                let mut payload = Vec::with_capacity(8 + fl.page_ids.len() * 8);
                payload.extend_from_slice(&fl.next_page.to_le_bytes());
                for id in &fl.page_ids {
                    payload.extend_from_slice(&id.to_le_bytes());
                }
                Ok(encode_raw_page(
                    PageKind::Freelist,
                    page_id,
                    lsn_seq,
                    fl.page_ids.len() as u16,
                    &payload,
                ))
            }
        }
    }

    /// Decodes and CRC32C-verifies a raw 16 KiB page expected at `expected_page_id`.
    pub fn decode(raw: &[u8; PAGE_SIZE], expected_page_id: PageId) -> Result<Self> {
        let (kind, item_count, payload) = decode_raw_page(raw, expected_page_id)?;
        match kind {
            PageKind::Leaf => {
                let mut entries = Vec::with_capacity(item_count as usize);
                let mut pos = 0usize;
                for _ in 0..item_count {
                    let klen = read_u16(payload, pos)? as usize;
                    pos += 2;
                    let key = read_slice(payload, pos, klen)?.to_vec();
                    pos += klen;
                    let tag = *payload
                        .get(pos)
                        .ok_or_else(|| Error::Corruption("truncated leaf value tag".into()))?;
                    pos += 1;
                    let value = match tag {
                        0 => {
                            let vlen = read_u32(payload, pos)? as usize;
                            pos += 4;
                            let bytes = read_slice(payload, pos, vlen)?.to_vec();
                            pos += vlen;
                            LeafValue::Inline(bytes)
                        }
                        1 => {
                            let total_len = read_u32(payload, pos)?;
                            pos += 4;
                            let first_page = read_u64(payload, pos)?;
                            pos += 8;
                            if (total_len as usize) > MAX_VALUE_SIZE || first_page < 2 {
                                return Err(Error::Corruption(format!(
                                    "invalid overflow value metadata (len={total_len}, first_page={first_page})"
                                )));
                            }
                            LeafValue::Overflow {
                                total_len,
                                first_page,
                            }
                        }
                        other => {
                            return Err(Error::Corruption(format!(
                                "invalid leaf value tag {other}"
                            )));
                        }
                    };
                    entries.push(LeafEntry { key, value });
                }
                if pos != payload.len() {
                    return Err(Error::Corruption(format!(
                        "leaf payload trailing bytes: parsed {pos} of {}",
                        payload.len()
                    )));
                }
                Ok(DecodedPage::Leaf(LeafNode { entries }))
            }
            PageKind::Internal => {
                let num_keys = item_count as usize;
                let num_children = num_keys + 1;
                let mut children = Vec::with_capacity(num_children);
                let mut pos = 0usize;
                for _ in 0..num_children {
                    children.push(read_u64(payload, pos)?);
                    pos += 8;
                }
                let mut keys = Vec::with_capacity(num_keys);
                for _ in 0..num_keys {
                    let klen = read_u16(payload, pos)? as usize;
                    pos += 2;
                    keys.push(read_slice(payload, pos, klen)?.to_vec());
                    pos += klen;
                }
                if pos != payload.len() {
                    return Err(Error::Corruption(format!(
                        "internal payload trailing bytes: parsed {pos} of {}",
                        payload.len()
                    )));
                }
                Ok(DecodedPage::Internal(InternalNode { keys, children }))
            }
            PageKind::Overflow => {
                if payload.len() < 8 {
                    return Err(Error::Corruption("truncated overflow page".into()));
                }
                let next_page = read_u64(payload, 0)?;
                let data = payload[8..].to_vec();
                Ok(DecodedPage::Overflow(OverflowPage { next_page, data }))
            }
            PageKind::Freelist => {
                if payload.len() < 8 {
                    return Err(Error::Corruption("truncated freelist page".into()));
                }
                let next_page = read_u64(payload, 0)?;
                let count = item_count as usize;
                let expected_len = 8 + count * 8;
                if payload.len() != expected_len {
                    return Err(Error::Corruption(format!(
                        "freelist payload len {} != expected {expected_len}",
                        payload.len()
                    )));
                }
                let mut page_ids = Vec::with_capacity(count);
                for i in 0..count {
                    page_ids.push(read_u64(payload, 8 + i * 8)?);
                }
                Ok(DecodedPage::Freelist(FreelistPage {
                    next_page,
                    page_ids,
                }))
            }
            PageKind::Superblock => Err(Error::Corruption(format!(
                "unexpected superblock page at data page_id {expected_page_id}"
            ))),
        }
    }
}

fn encode_raw_page(
    kind: PageKind,
    page_id: PageId,
    lsn_seq: u64,
    item_count: u16,
    payload: &[u8],
) -> [u8; PAGE_SIZE] {
    debug_assert!(payload.len() <= PAGE_PAYLOAD_CAP);
    let mut raw = [0u8; PAGE_SIZE];
    raw[0..4].copy_from_slice(PAGE_MAGIC);
    raw[8] = kind as u8;
    raw[9] = 0; // flags
    raw[10..12].copy_from_slice(&item_count.to_le_bytes());
    raw[12..16].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    raw[16..24].copy_from_slice(&page_id.to_le_bytes());
    raw[24..32].copy_from_slice(&lsn_seq.to_le_bytes());
    raw[PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + payload.len()].copy_from_slice(payload);
    let crc = crc32c::crc32c(&raw[8..]);
    raw[4..8].copy_from_slice(&crc.to_le_bytes());
    raw
}

fn decode_raw_page(
    raw: &[u8; PAGE_SIZE],
    expected_page_id: PageId,
) -> Result<(PageKind, u16, &[u8])> {
    if &raw[0..4] != PAGE_MAGIC {
        return Err(Error::Corruption(format!(
            "page {expected_page_id} magic mismatch"
        )));
    }
    let stored_crc = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let computed_crc = crc32c::crc32c(&raw[8..]);
    if stored_crc != computed_crc {
        return Err(Error::Corruption(format!(
            "page {expected_page_id} CRC32C mismatch (stored {stored_crc:#x}, computed {computed_crc:#x})"
        )));
    }
    let kind = PageKind::from_u8(raw[8])?;
    let item_count = u16::from_le_bytes([raw[10], raw[11]]);
    let payload_len = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]) as usize;
    if payload_len > PAGE_PAYLOAD_CAP {
        return Err(Error::Corruption(format!(
            "page {expected_page_id} payload_len {payload_len} exceeds {PAGE_PAYLOAD_CAP}"
        )));
    }
    let stored_page_id = u64::from_le_bytes([
        raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
    ]);
    if stored_page_id != expected_page_id {
        return Err(Error::Corruption(format!(
            "page_id mismatch: header says {stored_page_id}, expected {expected_page_id}"
        )));
    }
    Ok((
        kind,
        item_count,
        &raw[PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + payload_len],
    ))
}

#[inline]
fn read_u16(buf: &[u8], off: usize) -> Result<u16> {
    let s = read_slice(buf, off, 2)?;
    Ok(u16::from_le_bytes([s[0], s[1]]))
}

#[inline]
fn read_u32(buf: &[u8], off: usize) -> Result<u32> {
    let s = read_slice(buf, off, 4)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

#[inline]
fn read_u64(buf: &[u8], off: usize) -> Result<u64> {
    let s = read_slice(buf, off, 8)?;
    Ok(u64::from_le_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}

#[inline]
fn read_slice(buf: &[u8], off: usize, len: usize) -> Result<&[u8]> {
    let end = off
        .checked_add(len)
        .ok_or_else(|| Error::Corruption("offset overflow while decoding page".into()))?;
    buf.get(off..end)
        .ok_or_else(|| Error::Corruption("unexpected EOF while decoding page".into()))
}
