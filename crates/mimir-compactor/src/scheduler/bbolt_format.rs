//! bbolt version-2 on-disk page format: a reader for databases written by Go
//! and a copy-on-write writer whose output Go's bbolt opens.
//!
//! Ported from go.etcd.io/bbolt internal/common/{meta,page,bucket,types}.go and
//! the page layout of db.go / node.go / bucket.go (inline buckets).
//!
//! Only the shape the compactor scheduler uses is supported: a root bucket of
//! named buckets, each holding plain key/value pairs. Nested buckets are
//! rejected explicitly.

use std::collections::BTreeMap;

use super::persistence::PersistenceError;

pub(crate) type Bucket = BTreeMap<Vec<u8>, Vec<u8>>;
pub(crate) type Buckets = BTreeMap<Vec<u8>, Bucket>;

pub(crate) const MAGIC: u32 = 0xED0C_DAED;
pub(crate) const VERSION: u32 = 2;
pub(crate) const DEFAULT_PAGE_SIZE: usize = 4096;
pub(crate) const PGID_NO_FREELIST: u64 = u64::MAX;

const PAGE_HEADER_SIZE: usize = 16;
const ELEMENT_SIZE: usize = 16;
const META_SIZE: usize = 64;
const META_CHECKSUM_OFFSET: usize = 56;
const BRANCH_PAGE_FLAG: u16 = 0x01;
const LEAF_PAGE_FLAG: u16 = 0x02;
const META_PAGE_FLAG: u16 = 0x04;
const FREELIST_PAGE_FLAG: u16 = 0x10;
const BUCKET_LEAF_FLAG: u32 = 0x01;
const BUCKET_HEADER_SIZE: usize = 16;
const MAX_TREE_DEPTH: usize = 64;
const MIN_PAGE_SIZE: usize = 512;
const MAX_PAGE_SIZE: usize = 1 << 24;

fn invalid(msg: impl std::fmt::Display) -> PersistenceError {
    PersistenceError::Message(format!("invalid bbolt database: {msg}"))
}

pub(crate) fn fnv1a64(data: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn le_u16(data: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([data[at], data[at + 1]])
}

fn le_u32(data: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]])
}

fn le_u64(data: &[u8], at: usize) -> u64 {
    let mut raw = [0u8; 8];
    raw.copy_from_slice(&data[at..at + 8]);
    u64::from_le_bytes(raw)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Meta {
    pub page_size: u32,
    pub flags: u32,
    pub root: u64,
    pub root_sequence: u64,
    pub freelist: u64,
    pub pgid: u64,
    pub txid: u64,
}

impl Meta {
    fn body(&self) -> [u8; META_SIZE] {
        let mut out = [0u8; META_SIZE];
        out[0..4].copy_from_slice(&MAGIC.to_le_bytes());
        out[4..8].copy_from_slice(&VERSION.to_le_bytes());
        out[8..12].copy_from_slice(&self.page_size.to_le_bytes());
        out[12..16].copy_from_slice(&self.flags.to_le_bytes());
        out[16..24].copy_from_slice(&self.root.to_le_bytes());
        out[24..32].copy_from_slice(&self.root_sequence.to_le_bytes());
        out[32..40].copy_from_slice(&self.freelist.to_le_bytes());
        out[40..48].copy_from_slice(&self.pgid.to_le_bytes());
        out[48..56].copy_from_slice(&self.txid.to_le_bytes());
        let checksum = fnv1a64(&out[..META_CHECKSUM_OFFSET]);
        out[META_CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
        out
    }

    /// Encodes the full meta page (header + meta body, zero padded to the page size).
    pub(crate) fn encode_page(&self) -> Vec<u8> {
        let mut page = vec![0u8; self.page_size as usize];
        write_page_header(&mut page, self.txid % 2, META_PAGE_FLAG, 0, 0);
        page[PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + META_SIZE].copy_from_slice(&self.body());
        page
    }

    pub(crate) fn page_id(&self) -> u64 {
        self.txid % 2
    }

    fn decode(page: &[u8]) -> Result<Self, PersistenceError> {
        if page.len() < PAGE_HEADER_SIZE + META_SIZE {
            return Err(invalid("meta page truncated"));
        }
        let body = &page[PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + META_SIZE];
        if le_u32(body, 0) != MAGIC {
            return Err(invalid("bad magic"));
        }
        if le_u32(body, 4) != VERSION {
            return Err(invalid(format!("unsupported version {}", le_u32(body, 4))));
        }
        if le_u64(body, META_CHECKSUM_OFFSET) != fnv1a64(&body[..META_CHECKSUM_OFFSET]) {
            return Err(invalid("meta checksum mismatch"));
        }
        let page_size = le_u32(body, 8);
        if !(MIN_PAGE_SIZE..=MAX_PAGE_SIZE).contains(&(page_size as usize))
            || !(page_size as usize).is_power_of_two()
        {
            return Err(invalid(format!("bad page size {page_size}")));
        }
        Ok(Self {
            page_size,
            flags: le_u32(body, 12),
            root: le_u64(body, 16),
            root_sequence: le_u64(body, 24),
            freelist: le_u64(body, 32),
            pgid: le_u64(body, 40),
            txid: le_u64(body, 48),
        })
    }
}

fn write_page_header(page: &mut [u8], id: u64, flags: u16, count: u16, overflow: u32) {
    page[0..8].copy_from_slice(&id.to_le_bytes());
    page[8..10].copy_from_slice(&flags.to_le_bytes());
    page[10..12].copy_from_slice(&count.to_le_bytes());
    page[12..16].copy_from_slice(&overflow.to_le_bytes());
}

/// Bytes of a fresh database, laid out exactly like bbolt's `DB.init`:
/// two meta pages, an empty freelist at page 2 and an empty root leaf at page 3.
pub(crate) fn initial_file(page_size: usize) -> Vec<u8> {
    let mut out = vec![0u8; page_size * 4];
    for txid in 0..2u64 {
        let meta = Meta {
            page_size: page_size as u32,
            flags: 0,
            root: 3,
            root_sequence: 0,
            freelist: 2,
            pgid: 4,
            txid,
        };
        let at = txid as usize * page_size;
        out[at..at + page_size].copy_from_slice(&meta.encode_page());
    }
    write_page_header(
        &mut out[2 * page_size..3 * page_size],
        2,
        FREELIST_PAGE_FLAG,
        0,
        0,
    );
    write_page_header(
        &mut out[3 * page_size..4 * page_size],
        3,
        LEAF_PAGE_FLAG,
        0,
        0,
    );
    out
}

/// A decoded database: its active meta, contents and the pages the active meta
/// references (so the next commit never overwrites them).
#[derive(Debug, Clone)]
pub(crate) struct Loaded {
    pub page_size: usize,
    pub meta: Meta,
    pub buckets: Buckets,
    pub used: Vec<bool>,
}

struct PageView<'a> {
    data: &'a [u8],
    flags: u16,
    count: usize,
}

struct Reader<'a> {
    bytes: &'a [u8],
    page_size: usize,
    hwm: u64,
    used: Vec<bool>,
}

type LeafItem<'a> = (u32, &'a [u8], &'a [u8]);

impl<'a> Reader<'a> {
    fn page(&mut self, id: u64) -> Result<PageView<'a>, PersistenceError> {
        if id < 2 || id >= self.hwm {
            return Err(invalid(format!(
                "page {id} outside data region (high water mark {})",
                self.hwm
            )));
        }
        let start = (id as usize)
            .checked_mul(self.page_size)
            .ok_or_else(|| invalid("page offset overflow"))?;
        let header = self
            .bytes
            .get(start..start + PAGE_HEADER_SIZE)
            .ok_or_else(|| invalid(format!("page {id} beyond end of file")))?;
        if le_u64(header, 0) != id {
            return Err(invalid(format!(
                "page {id} identifies itself as {}",
                le_u64(header, 0)
            )));
        }
        let flags = le_u16(header, 8);
        let count = le_u16(header, 10) as usize;
        let overflow = le_u32(header, 12) as u64;
        let last = id
            .checked_add(overflow)
            .filter(|last| *last < self.hwm)
            .ok_or_else(|| invalid(format!("page {id} overflow {overflow} exceeds file")))?;
        let end = (last as usize + 1) * self.page_size;
        let data = self
            .bytes
            .get(start..end)
            .ok_or_else(|| invalid(format!("page {id} beyond end of file")))?;
        for used in id..=last {
            let slot = &mut self.used[used as usize];
            if *slot {
                return Err(invalid(format!("page {used} referenced more than once")));
            }
            *slot = true;
        }
        Ok(PageView { data, flags, count })
    }

    fn element_range(
        data: &[u8],
        element: usize,
        pos: usize,
        len: usize,
    ) -> Result<std::ops::Range<usize>, PersistenceError> {
        let start = element
            .checked_add(pos)
            .ok_or_else(|| invalid("element offset overflow"))?;
        let end = start
            .checked_add(len)
            .filter(|end| *end <= data.len())
            .ok_or_else(|| invalid("element data beyond page"))?;
        Ok(start..end)
    }

    fn leaf_items(data: &'a [u8], count: usize) -> Result<Vec<LeafItem<'a>>, PersistenceError> {
        let mut items = Vec::with_capacity(count);
        for index in 0..count {
            let element = PAGE_HEADER_SIZE + index * ELEMENT_SIZE;
            if element + ELEMENT_SIZE > data.len() {
                return Err(invalid("leaf element table beyond page"));
            }
            let flags = le_u32(data, element);
            let pos = le_u32(data, element + 4) as usize;
            let ksize = le_u32(data, element + 8) as usize;
            let vsize = le_u32(data, element + 12) as usize;
            let key = Self::element_range(data, element, pos, ksize)?;
            let value = Self::element_range(data, element, pos + ksize, vsize)?;
            items.push((flags, &data[key], &data[value]));
        }
        Ok(items)
    }

    fn collect(
        &mut self,
        id: u64,
        depth: usize,
        out: &mut Vec<LeafItem<'a>>,
    ) -> Result<(), PersistenceError> {
        if depth > MAX_TREE_DEPTH {
            return Err(invalid("tree too deep"));
        }
        let page = self.page(id)?;
        match page.flags {
            LEAF_PAGE_FLAG => out.extend(Self::leaf_items(page.data, page.count)?),
            BRANCH_PAGE_FLAG => {
                let mut children = Vec::with_capacity(page.count);
                for index in 0..page.count {
                    let element = PAGE_HEADER_SIZE + index * ELEMENT_SIZE;
                    if element + ELEMENT_SIZE > page.data.len() {
                        return Err(invalid("branch element table beyond page"));
                    }
                    children.push(le_u64(page.data, element + 8));
                }
                for child in children {
                    self.collect(child, depth + 1, out)?;
                }
            }
            other => {
                return Err(invalid(format!(
                    "page {id} has unexpected flags {other:#x}"
                )))
            }
        }
        Ok(())
    }
}

fn pick_meta(bytes: &[u8]) -> Result<Meta, PersistenceError> {
    let meta0 = bytes
        .get(..PAGE_HEADER_SIZE + META_SIZE)
        .map(Meta::decode)
        .transpose()
        .ok()
        .flatten();
    let meta1 = match meta0 {
        Some(m0) => bytes
            .get(m0.page_size as usize..)
            .and_then(|rest| Meta::decode(rest).ok()),
        None => {
            let mut candidate = MIN_PAGE_SIZE;
            let mut found = None;
            while candidate <= 1 << 16 {
                if let Some(meta) = bytes
                    .get(candidate..)
                    .and_then(|rest| Meta::decode(rest).ok())
                    .filter(|meta| meta.page_size as usize == candidate)
                {
                    found = Some(meta);
                    break;
                }
                candidate <<= 1;
            }
            found
        }
    };
    match (meta0, meta1) {
        (Some(a), Some(b)) => Ok(if b.txid > a.txid { b } else { a }),
        (Some(m), None) | (None, Some(m)) => Ok(m),
        (None, None) => Err(invalid("both meta pages are invalid")),
    }
}

/// Decodes a complete bbolt database file.
pub(crate) fn load(bytes: &[u8]) -> Result<Loaded, PersistenceError> {
    let meta = pick_meta(bytes)?;
    let page_size = meta.page_size as usize;
    if meta.pgid < 2 || (meta.pgid as usize).saturating_mul(page_size) > bytes.len() {
        return Err(invalid(format!(
            "high water mark {} beyond end of file ({} bytes)",
            meta.pgid,
            bytes.len()
        )));
    }
    let mut reader = Reader {
        bytes,
        page_size,
        hwm: meta.pgid,
        used: vec![false; meta.pgid as usize],
    };
    reader.used[0] = true;
    reader.used[1] = true;

    if meta.freelist != PGID_NO_FREELIST {
        let freelist = reader.page(meta.freelist)?;
        if freelist.flags != FREELIST_PAGE_FLAG {
            return Err(invalid("freelist page has wrong flags"));
        }
    }

    let mut root_items = Vec::new();
    reader.collect(meta.root, 0, &mut root_items)?;
    let mut buckets = Buckets::new();
    for (flags, name, value) in root_items {
        if flags & BUCKET_LEAF_FLAG == 0 {
            return Err(invalid("root bucket holds a non-bucket key"));
        }
        if value.len() < BUCKET_HEADER_SIZE {
            return Err(invalid("bucket value shorter than its header"));
        }
        let root = le_u64(value, 0);
        let mut items = Vec::new();
        if root == 0 {
            let inline = &value[BUCKET_HEADER_SIZE..];
            if inline.len() < PAGE_HEADER_SIZE || le_u16(inline, 8) != LEAF_PAGE_FLAG {
                return Err(invalid("inline bucket is not a leaf page"));
            }
            items.extend(Reader::leaf_items(inline, le_u16(inline, 10) as usize)?);
        } else {
            reader.collect(root, 0, &mut items)?;
        }
        let mut bucket = Bucket::new();
        for (item_flags, key, val) in items {
            if item_flags & BUCKET_LEAF_FLAG != 0 {
                return Err(invalid("nested buckets are not supported"));
            }
            bucket.insert(key.to_vec(), val.to_vec());
        }
        buckets.insert(name.to_vec(), bucket);
    }
    Ok(Loaded {
        page_size,
        meta,
        buckets,
        used: reader.used,
    })
}

/// Pages and the new meta produced by one copy-on-write commit.
#[derive(Debug)]
pub(crate) struct Commit {
    pub meta: Meta,
    pub pages: Vec<(u64, Vec<u8>)>,
    pub used: Vec<bool>,
}

struct Allocator<'a> {
    blocked: &'a [bool],
    taken: Vec<bool>,
    hwm: u64,
}

impl Allocator<'_> {
    fn is_free(&self, id: usize) -> bool {
        id >= 2
            && !self.blocked.get(id).copied().unwrap_or(false)
            && !self.taken.get(id).copied().unwrap_or(false)
    }

    fn find(&self, count: usize) -> usize {
        let mut start = 2usize;
        'search: loop {
            for offset in 0..count {
                if !self.is_free(start + offset) {
                    start += offset + 1;
                    continue 'search;
                }
            }
            return start;
        }
    }

    fn alloc(&mut self, count: usize) -> u64 {
        let start = self.find(count);
        if self.taken.len() < start + count {
            self.taken.resize(start + count, false);
        }
        for slot in &mut self.taken[start..start + count] {
            *slot = true;
        }
        self.hwm = self.hwm.max((start + count) as u64);
        start as u64
    }
}

fn leaf_node_size(items: &[LeafItem<'_>]) -> usize {
    PAGE_HEADER_SIZE
        + items
            .iter()
            .map(|(_, key, value)| ELEMENT_SIZE + key.len() + value.len())
            .sum::<usize>()
}

fn encode_leaf(id: u64, items: &[LeafItem<'_>], overflow: u32) -> Vec<u8> {
    let mut out = vec![0u8; leaf_node_size(items)];
    write_page_header(&mut out, id, LEAF_PAGE_FLAG, items.len() as u16, overflow);
    let mut data = PAGE_HEADER_SIZE + items.len() * ELEMENT_SIZE;
    for (index, (flags, key, value)) in items.iter().enumerate() {
        let element = PAGE_HEADER_SIZE + index * ELEMENT_SIZE;
        out[element..element + 4].copy_from_slice(&flags.to_le_bytes());
        out[element + 4..element + 8].copy_from_slice(&((data - element) as u32).to_le_bytes());
        out[element + 8..element + 12].copy_from_slice(&(key.len() as u32).to_le_bytes());
        out[element + 12..element + 16].copy_from_slice(&(value.len() as u32).to_le_bytes());
        out[data..data + key.len()].copy_from_slice(key);
        data += key.len();
        out[data..data + value.len()].copy_from_slice(value);
        data += value.len();
    }
    out
}

fn encode_branch(id: u64, children: &[(Vec<u8>, u64)], overflow: u32) -> Vec<u8> {
    let size = PAGE_HEADER_SIZE
        + children
            .iter()
            .map(|(key, _)| ELEMENT_SIZE + key.len())
            .sum::<usize>();
    let mut out = vec![0u8; size];
    write_page_header(
        &mut out,
        id,
        BRANCH_PAGE_FLAG,
        children.len() as u16,
        overflow,
    );
    let mut data = PAGE_HEADER_SIZE + children.len() * ELEMENT_SIZE;
    for (index, (key, pgid)) in children.iter().enumerate() {
        let element = PAGE_HEADER_SIZE + index * ELEMENT_SIZE;
        out[element..element + 4].copy_from_slice(&((data - element) as u32).to_le_bytes());
        out[element + 4..element + 8].copy_from_slice(&(key.len() as u32).to_le_bytes());
        out[element + 8..element + 16].copy_from_slice(&pgid.to_le_bytes());
        out[data..data + key.len()].copy_from_slice(key);
        data += key.len();
    }
    out
}

struct TreeWriter<'a, 'b> {
    alloc: &'a mut Allocator<'b>,
    page_size: usize,
    pages: &'a mut Vec<(u64, Vec<u8>)>,
}

impl TreeWriter<'_, '_> {
    fn emit(&mut self, span: usize, build: impl FnOnce(u64, u32) -> Vec<u8>) -> u64 {
        let id = self.alloc.alloc(span);
        let mut bytes = build(id, (span - 1) as u32);
        bytes.resize(span * self.page_size, 0);
        self.pages.push((id, bytes));
        id
    }

    /// Writes a B+tree for the sorted `items` and returns its root page id.
    fn write_tree(&mut self, items: &[LeafItem<'_>]) -> u64 {
        let mut groups: Vec<&[LeafItem<'_>]> = Vec::new();
        let mut start = 0usize;
        let mut size = PAGE_HEADER_SIZE;
        for (index, (_, key, value)) in items.iter().enumerate() {
            let item = ELEMENT_SIZE + key.len() + value.len();
            if index > start && size + item > self.page_size {
                groups.push(&items[start..index]);
                start = index;
                size = PAGE_HEADER_SIZE;
            }
            size += item;
        }
        groups.push(&items[start..]);

        let mut level: Vec<(Vec<u8>, u64)> = Vec::with_capacity(groups.len());
        for group in groups {
            let span = leaf_node_size(group).div_ceil(self.page_size).max(1);
            let id = self.emit(span, |id, overflow| encode_leaf(id, group, overflow));
            let first = group
                .first()
                .map(|(_, key, _)| key.to_vec())
                .unwrap_or_default();
            level.push((first, id));
        }

        while level.len() > 1 {
            let mut next: Vec<(Vec<u8>, u64)> = Vec::new();
            let mut start = 0usize;
            let mut size = PAGE_HEADER_SIZE;
            let mut ranges = Vec::new();
            for (index, (key, _)) in level.iter().enumerate() {
                let entry = ELEMENT_SIZE + key.len();
                if index - start >= 2 && size + entry > self.page_size {
                    ranges.push(start..index);
                    start = index;
                    size = PAGE_HEADER_SIZE;
                }
                size += entry;
            }
            ranges.push(start..level.len());
            for range in ranges {
                let children = &level[range];
                let node_size = PAGE_HEADER_SIZE
                    + children
                        .iter()
                        .map(|(key, _)| ELEMENT_SIZE + key.len())
                        .sum::<usize>();
                let span = node_size.div_ceil(self.page_size).max(1);
                let id = self.emit(span, |id, overflow| encode_branch(id, children, overflow));
                next.push((children[0].0.clone(), id));
            }
            level = next;
        }
        level[0].1
    }
}

/// Plans a copy-on-write commit of `buckets` on top of the state described by
/// `prev` / `prev_used`. No page referenced by `prev` is reused, so the previous
/// meta stays valid until the new meta page lands.
pub(crate) fn plan_commit(
    page_size: usize,
    prev: &Meta,
    prev_used: &[bool],
    buckets: &Buckets,
) -> Commit {
    let mut alloc = Allocator {
        blocked: prev_used,
        taken: vec![false; 2],
        hwm: 2,
    };
    let mut pages: Vec<(u64, Vec<u8>)> = Vec::new();
    let max_inline = page_size / 4;

    let mut bucket_values: Vec<(&Vec<u8>, Vec<u8>)> = Vec::with_capacity(buckets.len());
    for (name, bucket) in buckets {
        let items: Vec<LeafItem<'_>> = bucket
            .iter()
            .map(|(key, value)| (0u32, key.as_slice(), value.as_slice()))
            .collect();
        let mut value = vec![0u8; BUCKET_HEADER_SIZE];
        if leaf_node_size(&items) <= max_inline {
            value.extend_from_slice(&encode_leaf(0, &items, 0));
        } else {
            let root = TreeWriter {
                alloc: &mut alloc,
                page_size,
                pages: &mut pages,
            }
            .write_tree(&items);
            value[0..8].copy_from_slice(&root.to_le_bytes());
        }
        bucket_values.push((name, value));
    }
    let root_items: Vec<LeafItem<'_>> = bucket_values
        .iter()
        .map(|(name, value)| (BUCKET_LEAF_FLAG, name.as_slice(), value.as_slice()))
        .collect();
    let root = TreeWriter {
        alloc: &mut alloc,
        page_size,
        pages: &mut pages,
    }
    .write_tree(&root_items);

    // The freelist lists every page outside the new tree. Where the span lands decides both the
    // final high-water mark and the id count, so size the span from the ids the page the
    // allocator actually selects has to hold, until it fits.
    let taken_pages = alloc.taken.iter().filter(|taken| **taken).count();
    let mut list_span = 1usize;
    loop {
        let start = alloc.find(list_span);
        let hwm = alloc.hwm.max((start + list_span) as u64) as usize;
        let free_ids = hwm - 2 - taken_pages - list_span;
        let needed = (PAGE_HEADER_SIZE + 8 * (free_ids + 1))
            .div_ceil(page_size)
            .max(1);
        if needed <= list_span {
            break;
        }
        list_span = needed;
    }
    let list_id = alloc.alloc(list_span);
    let free: Vec<u64> = (2..alloc.hwm)
        .filter(|id| !alloc.taken.get(*id as usize).copied().unwrap_or(false))
        .collect();
    let mut list = vec![0u8; list_span * page_size];
    let (count, ids_at) = if free.len() >= 0xFFFF {
        list[PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + 8]
            .copy_from_slice(&(free.len() as u64).to_le_bytes());
        (0xFFFFu16, PAGE_HEADER_SIZE + 8)
    } else {
        (free.len() as u16, PAGE_HEADER_SIZE)
    };
    write_page_header(
        &mut list,
        list_id,
        FREELIST_PAGE_FLAG,
        count,
        (list_span - 1) as u32,
    );
    for (index, id) in free.iter().enumerate() {
        let at = ids_at + index * 8;
        list[at..at + 8].copy_from_slice(&id.to_le_bytes());
    }
    pages.push((list_id, list));

    let meta = Meta {
        page_size: page_size as u32,
        flags: 0,
        root,
        root_sequence: prev.root_sequence,
        freelist: list_id,
        pgid: alloc.hwm,
        txid: prev.txid + 1,
    };
    let mut used = alloc.taken;
    used.resize(alloc.hwm as usize, false);
    used[0] = true;
    used[1] = true;
    Commit { meta, pages, used }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GO_SHARD: &[u8] = include_bytes!("../../tests/data/go_bbolt_shard");

    fn apply(file: &mut Vec<u8>, commit: &Commit, page_size: usize, with_meta: bool) {
        let len = commit.meta.pgid as usize * page_size;
        if file.len() < len {
            file.resize(len, 0);
        }
        for (id, bytes) in &commit.pages {
            let at = *id as usize * page_size;
            file[at..at + bytes.len()].copy_from_slice(bytes);
        }
        if with_meta {
            let at = commit.meta.page_id() as usize * page_size;
            file[at..at + page_size].copy_from_slice(&commit.meta.encode_page());
        }
    }

    fn large_value(i: usize) -> Vec<u8> {
        format!("v{i:04};").repeat(8).into_bytes()
    }

    fn go_expected() -> Buckets {
        let mut buckets = Buckets::new();
        buckets.insert(
            b".".to_vec(),
            Bucket::from([(b"metadata".to_vec(), b"metadata-bytes".to_vec())]),
        );
        buckets.insert(
            b"tenant-inline".to_vec(),
            (0..3)
                .map(|i| {
                    (
                        format!("job-{i}").into_bytes(),
                        format!("inline-value-{i}").into_bytes(),
                    )
                })
                .collect(),
        );
        buckets.insert(b"tenant-empty".to_vec(), Bucket::new());
        buckets.insert(
            b"tenant-large".to_vec(),
            (0..200)
                .filter(|i| i % 7 != 0)
                .map(|i| (format!("job-{i:04}").into_bytes(), large_value(i)))
                .collect(),
        );
        buckets.insert(
            b"tenant-bigvalue".to_vec(),
            Bucket::from([(
                b"blob".to_vec(),
                (0..10_000usize)
                    .map(|i| (i.wrapping_mul(31).wrapping_add(7)) as u8)
                    .collect(),
            )]),
        );
        buckets
    }

    fn sample_buckets() -> Buckets {
        let mut buckets = go_expected();
        buckets.insert(
            b"tenant-many".to_vec(),
            (0..5000)
                .map(|i| {
                    (
                        format!("job-{i:05}").into_bytes(),
                        vec![(i % 251) as u8; 100],
                    )
                })
                .collect(),
        );
        buckets
    }

    #[test]
    fn fnv1a64_matches_reference_vectors() {
        assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a64(b"foobar"), 0x8594_4171_f739_67e8);
    }

    #[test]
    fn initial_file_has_bbolt_header_and_checksums() {
        let file = initial_file(DEFAULT_PAGE_SIZE);
        assert_eq!(file.len(), 4 * DEFAULT_PAGE_SIZE);
        for (page, txid) in [(0usize, 0u64), (1, 1)] {
            let at = page * DEFAULT_PAGE_SIZE;
            assert_eq!(le_u64(&file, at), page as u64);
            assert_eq!(le_u16(&file, at + 8), META_PAGE_FLAG);
            assert_eq!(&file[at + 16..at + 20], &[0xED, 0xDA, 0x0C, 0xED]);
            assert_eq!(le_u32(&file, at + 20), 2);
            assert_eq!(le_u32(&file, at + 24), DEFAULT_PAGE_SIZE as u32);
            assert_eq!(le_u64(&file, at + 16 + 16), 3);
            assert_eq!(le_u64(&file, at + 16 + 32), 2);
            assert_eq!(le_u64(&file, at + 16 + 40), 4);
            assert_eq!(le_u64(&file, at + 16 + 48), txid);
            assert_eq!(
                le_u64(&file, at + 16 + 56),
                fnv1a64(&file[at + 16..at + 16 + 56])
            );
        }
        let loaded = load(&file).expect("load initial");
        assert!(loaded.buckets.is_empty());
        assert_eq!(loaded.meta.txid, 1);
    }

    #[test]
    fn reads_database_written_by_go_bbolt() {
        let loaded = load(GO_SHARD).expect("load go shard");
        assert_eq!(loaded.page_size, 4096);
        assert_eq!(loaded.meta.txid, 3);
        assert_eq!(loaded.buckets, go_expected());
    }

    #[test]
    fn commit_round_trips_and_keeps_previous_meta_valid() {
        let mut file = initial_file(DEFAULT_PAGE_SIZE);
        let mut state = load(&file).expect("load");
        let mut previous = Buckets::new();
        for step in 0..6usize {
            let mut next = if step % 2 == 0 {
                sample_buckets()
            } else {
                go_expected()
            };
            next.insert(
                format!("step-{step}").into_bytes(),
                Bucket::from([(b"k".to_vec(), vec![step as u8; 10 + step * 900])]),
            );
            let commit = plan_commit(state.page_size, &state.meta, &state.used, &next);
            apply(&mut file, &commit, state.page_size, false);
            assert_eq!(
                load(&file).expect("previous meta still valid").buckets,
                previous,
                "pages written before the meta must not disturb the active meta (step {step})"
            );
            apply(&mut file, &commit, state.page_size, true);
            file.truncate(commit.meta.pgid as usize * state.page_size);
            state = load(&file).expect("load committed");
            assert_eq!(state.buckets, next, "step {step}");
            assert_eq!(state.meta.txid, step as u64 + 2);
            assert_eq!(state.meta.pgid, commit.meta.pgid);
            previous = next;
        }
    }

    #[test]
    fn commit_on_top_of_go_file_preserves_data_and_page_layout() {
        let loaded = load(GO_SHARD).expect("load");
        let mut file = GO_SHARD.to_vec();
        let mut next = loaded.buckets.clone();
        next.get_mut(b"tenant-large".as_slice())
            .expect("bucket")
            .insert(b"job-rust".to_vec(), b"from-rust".to_vec());
        let commit = plan_commit(loaded.page_size, &loaded.meta, &loaded.used, &next);
        for (id, _) in &commit.pages {
            assert!(
                !loaded.used.get(*id as usize).copied().unwrap_or(false),
                "page {id} of the active Go tree must not be overwritten"
            );
        }
        apply(&mut file, &commit, loaded.page_size, true);
        let reloaded = load(&file).expect("reload");
        assert_eq!(reloaded.buckets, next);
        assert_eq!(reloaded.meta.txid, loaded.meta.txid + 1);
        assert_eq!(reloaded.meta.page_id(), (loaded.meta.txid + 1) % 2);
    }

    #[test]
    fn bulk_deletion_after_large_shard_does_not_overflow_freelist_page() {
        let page_size = DEFAULT_PAGE_SIZE;
        let mut file = initial_file(page_size);
        let mut state = load(&file).expect("load");

        let big: Buckets = Buckets::from([(
            b"tenant".to_vec(),
            (0..700usize)
                .map(|i| {
                    (
                        format!("job-{i:05}").into_bytes(),
                        vec![(i % 251) as u8; 3000],
                    )
                })
                .collect(),
        )]);
        let commit = plan_commit(page_size, &state.meta, &state.used, &big);
        apply(&mut file, &commit, page_size, true);
        file.truncate(commit.meta.pgid as usize * page_size);
        state = load(&file).expect("load big");
        assert!(state.meta.pgid > 700, "pgid {}", state.meta.pgid);
        assert_eq!(state.buckets, big);

        let tiny: Buckets = Buckets::from([(
            b"tenant".to_vec(),
            Bucket::from([(b"job-00000".to_vec(), vec![1u8; 3000])]),
        )]);
        let commit = plan_commit(page_size, &state.meta, &state.used, &tiny);
        apply(&mut file, &commit, page_size, true);
        file.truncate(commit.meta.pgid as usize * page_size);
        let reloaded = load(&file).expect("load after bulk deletion");
        assert_eq!(reloaded.buckets, tiny);

        let list_at = reloaded.meta.freelist as usize * page_size;
        let span = le_u32(&file, list_at + 12) as usize + 1;
        assert!(span > 1, "freelist must span several pages, got {span}");
        let count = le_u16(&file, list_at + 8 + 2) as usize;
        assert!(
            count > 510,
            "expected a freelist beyond one page, got {count}"
        );
        let (listed, ids_at) = if count == 0xFFFF {
            (
                le_u64(&file, list_at + PAGE_HEADER_SIZE) as usize,
                list_at + PAGE_HEADER_SIZE + 8,
            )
        } else {
            (count, list_at + PAGE_HEADER_SIZE)
        };
        let serialized: Vec<u64> = (0..listed).map(|i| le_u64(&file, ids_at + i * 8)).collect();
        let live_complement: Vec<u64> = (2..reloaded.meta.pgid)
            .filter(|id| !reloaded.used[*id as usize])
            .collect();
        assert_eq!(
            serialized, live_complement,
            "freelist must list exactly the pages outside the live tree"
        );

        let back = plan_commit(page_size, &reloaded.meta, &reloaded.used, &big);
        apply(&mut file, &back, page_size, true);
        file.truncate(back.meta.pgid as usize * page_size);
        assert_eq!(load(&file).expect("reload").buckets, big);
    }

    #[test]
    fn corrupt_meta_falls_back_to_the_other_meta() {
        let mut file = initial_file(DEFAULT_PAGE_SIZE);
        let state = load(&file).expect("load");
        let next = go_expected();
        let commit = plan_commit(state.page_size, &state.meta, &state.used, &next);
        apply(&mut file, &commit, state.page_size, true);

        let active = commit.meta.page_id() as usize * state.page_size;
        file[active + 40] ^= 0xff;
        let fallback = load(&file).expect("fallback meta");
        assert_eq!(fallback.meta.txid, 1);
        assert!(fallback.buckets.is_empty());

        let other = (1 - commit.meta.page_id()) as usize * state.page_size;
        file[other + 40] ^= 0xff;
        assert!(load(&file).is_err());
    }

    #[test]
    fn rejects_truncated_and_foreign_files() {
        assert!(load(b"MIMIRSH1\0\0\0\0").is_err());
        assert!(load(&[]).is_err());
        let file = initial_file(DEFAULT_PAGE_SIZE);
        assert!(load(&file[..2 * DEFAULT_PAGE_SIZE]).is_err());
    }
}
