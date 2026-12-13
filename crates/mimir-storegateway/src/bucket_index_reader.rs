//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_index_reader.go

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use mimir_storage::indexheader::index::{PostingListOffset, Range};
use mimir_storage::indexheader::{
    IndexHeaderError, LabelFilter, Reader as IndexHeaderReader, SymbolsReader,
};
use mimir_storage::tsdb_blocks::indexcache::{Label as CacheLabel, LabelMatchersKey, SeriesRef};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::encoding::Decbuf;
use mimir_tsdb::index::IndexReader;
use mimir_tsdb::labels::{Label, Labels};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::postings::PostingsSource;

use crate::bucket::BucketBlock;
use crate::bucket_index_postings::{
    all_postings_key, to_raw_posting_group, PostingGroup, PostingsSelectionStrategy,
    RawPostingGroup,
};
use crate::stats::{QueryStats, SafeQueryStats};

#[allow(non_camel_case_types)]
pub type bucketIndexLoadedSeries = BucketIndexLoadedSeries;
#[allow(non_camel_case_types)]
pub type labelPostingOffset = LabelPostingOffset;

const SERIES_BYTE_ALIGN: u64 = 16;
const MAX_SERIES_SIZE: u64 = 10 * 1024 * 1024;
const MAX_VARINT_LEN64: u64 = 10;
const POSTINGS_CACHE_MAGIC: &[u8] = b"sgpost1:";
const EXPANDED_CACHE_MAGIC: &[u8] = b"sgexp1:";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LabelPostingOffset {
    pub label: Label,
    pub off: Range,
}

impl LabelPostingOffset {
    pub fn new(label: Label, off: Range) -> Self {
        Self { label, off }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BucketIndexLoadedSeries {
    pub series: HashMap<SeriesRef, Vec<u8>>,
}

impl BucketIndexLoadedSeries {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_series(&mut self, id: SeriesRef, data: Vec<u8>) {
        self.series.insert(id, data);
    }

    pub fn unsafe_load_series(&self, id: SeriesRef) -> Option<&[u8]> {
        self.series.get(&id).map(Vec::as_slice)
    }
}

pub fn new_bucket_index_loaded_series() -> BucketIndexLoadedSeries {
    BucketIndexLoadedSeries::new()
}

pub struct BucketIndexReader {
    pub block: Arc<BucketBlock>,
    pub postings_strategy: Arc<dyn PostingsSelectionStrategy>,
    index: parking_lot::Mutex<Option<Arc<IndexReader>>>,
    optional_index: bool,
    /// Per-request stats (Go passes `*safeQueryStats` to every reader call).
    pub stats: Arc<SafeQueryStats>,
}

impl BucketIndexReader {
    pub fn new(
        block: Arc<BucketBlock>,
        postings_strategy: Arc<dyn PostingsSelectionStrategy>,
    ) -> Self {
        Self {
            block,
            postings_strategy,
            index: parking_lot::Mutex::new(None),
            optional_index: false,
            stats: Arc::new(SafeQueryStats::new()),
        }
    }

    fn block_on<F: Future + Send>(future: F) -> F::Output
    where
        F::Output: Send,
    {
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| handle.block_on(future))
            }
            Ok(_) => std::thread::scope(|scope| {
                let task = scope.spawn(move || crate::runtime::shared_runtime().block_on(future));
                match task.join() {
                    Ok(output) => output,
                    Err(_) => panic!("index-header runtime thread panicked"),
                }
            }),
            Err(_) => crate::runtime::shared_runtime().block_on(future),
        }
    }

    /// Full-index fallback used only when the block has no index-header.
    ///
    /// Normal blocks are served from the index-header plus targeted range reads;
    /// they must never download the whole index.
    fn index(&self) -> Result<Arc<IndexReader>, String> {
        if let Some(index) = self.index.lock().as_ref() {
            return Ok(index.clone());
        }
        if self.optional_index || self.block.has_index_header {
            return Err("full index is not available for a block with an index-header".to_string());
        }
        let data = self
            .block
            .bkt
            .read_all(&self.block.index_filename())
            .map_err(|e| e.to_string())?;
        let index =
            Arc::new(IndexReader::from_bytes(Bytes::from(data)).map_err(|e| e.to_string())?);
        *self.index.lock() = Some(index.clone());
        Ok(index)
    }

    fn unscale_ref(&self, id: u64) -> Result<u64, String> {
        if self.header_index_version()? >= 2 {
            if !id.is_multiple_of(SERIES_BYTE_ALIGN) {
                return Err(format!("invalid padded series reference {id}"));
            }
            Ok(id / SERIES_BYTE_ALIGN)
        } else {
            Ok(id)
        }
    }

    fn header_index_version(&self) -> Result<u8, String> {
        if !self.block.has_index_header {
            return self.index().map(|i| i.version());
        }
        let version = Self::block_on(self.block.index_header_reader.index_version())
            .map_err(|e| e.to_string())?;
        u8::try_from(version).map_err(|_| format!("invalid index version {version}"))
    }

    fn read_postings_range(&self, off: Range) -> Result<Vec<u64>, String> {
        if off.end <= off.start {
            return Ok(Vec::new());
        }
        let data = self
            .block
            .read_index_range(off.start, off.end - off.start)
            .map_err(|e| e.to_string())?;
        let mut dec = Decbuf::new(&data);
        let count = dec.be32().map_err(|e| e.to_string())? as usize;
        let expected = count
            .checked_mul(4)
            .ok_or_else(|| "postings length overflow".to_string())?;
        if dec.len() < expected {
            return Err(format!(
                "invalid postings list: expected {expected} bytes, got {}",
                dec.len()
            ));
        }
        let mut refs = Vec::with_capacity(count);
        for _ in 0..count {
            refs.push(u64::from(dec.be32().map_err(|e| e.to_string())?));
        }
        Ok(refs)
    }

    fn read_series_entry(&self, id: SeriesRef) -> Result<(Labels, Vec<ChunkMeta>), String> {
        let entry = self.read_series_entry_bytes(id)?;
        self.series_from_entry(id, &entry)
    }

    /// Go: bucketIndexReader.preloadSeries + loadSeries. Series entries are looked up in the
    /// index cache first (`FetchMultiSeriesForRefs`); every entry read from the bucket is stored
    /// back (`StoreSeriesForRef`) with `indexcache.BlockTTL`.
    pub fn preload_series_entries(&self, ids: &[SeriesRef]) -> Result<HashMap<SeriesRef, Vec<u8>>, String> {
        if ids.is_empty() || !self.block.has_index_header {
            return Ok(HashMap::new());
        }
        let (mut loaded, missing) = self.block.index_cache.FetchMultiSeriesForRefs(
            &(),
            &self.block.user_id,
            self.block.meta.ulid,
            ids,
        );
        let ttl = mimir_storage::tsdb_blocks::indexcache::block_ttl(
            self.block.meta.min_time,
            self.block.meta.max_time,
        );
        for id in missing {
            let entry = self.read_series_entry_bytes(id)?;
            self.block.index_cache.StoreSeriesForRef(
                &self.block.user_id,
                self.block.meta.ulid,
                id,
                entry.clone(),
                ttl,
            );
            loaded.insert(id, entry);
        }
        Ok(loaded)
    }

    pub fn series_from_entry(&self, id: SeriesRef, entry: &[u8]) -> Result<(Labels, Vec<ChunkMeta>), String> {
        self.stats.update(|s| {
            s.series_processed += 1;
            s.series_processed_size_sum += entry.len();
        });
        self.decode_series_entry(id, entry)
    }

    fn read_series_entry_bytes(&self, id: SeriesRef) -> Result<Vec<u8>, String> {
        // Series refs returned by expanded_postings are byte offsets into the
        // index (padded for v2+). They already point at the series entry.
        let mut prefix = self
            .block
            .read_index_range(id as i64, MAX_VARINT_LEN64 as i64)
            .map_err(|e| format!("read series {id}: {e}"))?;
        let mut dec = Decbuf::new(&prefix);
        let entry_len = dec
            .uvarint()
            .map_err(|e| format!("read series {id}: {e}"))?;
        let header_len = prefix.len() - dec.len();
        let entry_end = header_len
            .checked_add(entry_len)
            .ok_or_else(|| format!("invalid series length for {id}"))?;
        if prefix.len() < entry_end {
            prefix = self
                .block
                .read_index_range(id as i64, entry_end as i64)
                .map_err(|e| format!("read series {id}: {e}"))?;
            if prefix.len() < entry_end {
                return Err(format!("read series {id}: unexpected EOF"));
            }
        }
        Ok(prefix[header_len..entry_end].to_vec())
    }
    fn decode_series_entry(
        &self,
        id: SeriesRef,
        data: &[u8],
    ) -> Result<(Labels, Vec<ChunkMeta>), String> {
        let mut dec = Decbuf::new(data);
        let label_count = dec.uvarint().map_err(|e| e.to_string())?;
        let mut symbol_offsets = Vec::with_capacity(label_count.saturating_mul(2));
        for _ in 0..label_count {
            symbol_offsets.push(dec.uvarint32().map_err(|e| e.to_string())?);
            symbol_offsets.push(dec.uvarint32().map_err(|e| e.to_string())?);
        }

        let index = if self.block.has_index_header {
            None
        } else {
            Some(self.index()?)
        };
        let mut labels = Vec::with_capacity(label_count);
        let (pairs, remainder) = symbol_offsets.as_chunks::<2>();
        debug_assert!(remainder.is_empty());
        for pair in pairs {
            let name = match &index {
                Some(index) => index
                    .lookup_symbol(pair[0])
                    .map_err(|e| e.to_string())?
                    .to_string(),
                None => Self::block_on(self.block.index_header_reader.lookup_symbol(pair[0]))
                    .map_err(|e| e.to_string())?,
            };
            let value = match &index {
                Some(index) => index
                    .lookup_symbol(pair[1])
                    .map_err(|e| e.to_string())?
                    .to_string(),
                None => Self::block_on(self.block.index_header_reader.lookup_symbol(pair[1]))
                    .map_err(|e| e.to_string())?,
            };
            labels.push(Label::new(name, value));
        }
        let labels = Labels::from_labels(labels);

        let chunk_count = dec.uvarint().map_err(|e| e.to_string())?;
        let mut chunks = Vec::with_capacity(chunk_count);
        if chunk_count > 0 {
            let mut mint = dec.varint64().map_err(|e| e.to_string())?;
            let mut maxt = mint.wrapping_add(dec.uvarint64().map_err(|e| e.to_string())? as i64);
            let mut chunk_ref = dec.uvarint64().map_err(|e| e.to_string())? as i64;
            chunks.push(ChunkMeta {
                ref_id: chunk_ref as u64,
                min_time: mint,
                max_time: maxt,
                chunk: None,
            });
            for _ in 1..chunk_count {
                mint = maxt.wrapping_add(dec.uvarint64().map_err(|e| e.to_string())? as i64);
                maxt = mint.wrapping_add(dec.uvarint64().map_err(|e| e.to_string())? as i64);
                chunk_ref = chunk_ref
                    .checked_add(dec.varint64().map_err(|e| e.to_string())?)
                    .ok_or_else(|| format!("invalid chunk ref for series {id}"))?;
                chunks.push(ChunkMeta {
                    ref_id: chunk_ref as u64,
                    min_time: mint,
                    max_time: maxt,
                    chunk: None,
                });
            }
        }
        Ok((labels, chunks))
    }

    fn scaled_refs(&self, refs: Vec<u64>) -> Result<Vec<u64>, String> {
        if self.header_index_version()? >= 2 {
            Ok(refs
                .into_iter()
                .map(|r| r.saturating_mul(SERIES_BYTE_ALIGN))
                .collect())
        } else {
            Ok(refs)
        }
    }

    pub fn index_version(&self) -> Result<i32, String> {
        Ok(i32::from(self.header_index_version()?))
    }

    /// Go: bucketIndexReader.expandedPostings.
    pub fn new_optional_index(
        block: Arc<BucketBlock>,
        postings_strategy: Arc<dyn PostingsSelectionStrategy>,
    ) -> Self {
        Self {
            block,
            postings_strategy,
            index: parking_lot::Mutex::new(None),
            optional_index: true,
            stats: Arc::new(SafeQueryStats::new()),
        }
    }

    pub fn expanded_postings(&self, matchers: &[LabelMatcher]) -> Result<Vec<u64>, String> {
        self.expanded_postings_with_pending(matchers)
            .map(|(refs, _)| refs)
    }

    pub fn expanded_postings_with_pending(
        &self,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<u64>, Vec<LabelMatcher>), String> {
        let key = matcher_cache_key(matchers);
        if let Some((refs, pending)) = self.fetch_cached_expanded_postings(&key)? {
            return Ok((refs, pending));
        }

        let groups = self.to_posting_groups(matchers)?;
        if groups.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let (selected, omitted) = self.postings_strategy.select_postings(&mut groups.clone());
        let pending = omitted
            .iter()
            .filter_map(|g| g.matcher.clone())
            .collect::<Vec<_>>();
        let fetched = self.fetch_postings_for_groups(&selected)?;
        let refs = self.combine_postings(&selected, &fetched)?;
        let refs = self.scaled_refs(refs)?;
        self.cache_expanded_postings(&key, &refs, &pending);
        Ok((refs, pending))
    }

    /// Go: bucketIndexReader.expandedPostingsPromise.
    pub fn expanded_postings_promise(
        &self,
        matchers: &[LabelMatcher],
        stats: &SafeQueryStats,
    ) -> Result<(Vec<u64>, Vec<LabelMatcher>), String> {
        let key = matcher_cache_key(matchers);
        let entry = {
            let mut promises = self.block.expanded_postings_promises.lock();
            promises
                .entry(key.clone())
                .or_insert_with(|| Arc::new(std::sync::OnceLock::new()))
                .clone()
        };
        if let Some((refs, pending, _cached, err)) = entry.get() {
            return match err {
                Some(err) => Err(err.clone()),
                None => Ok((refs.clone(), pending.clone())),
            };
        }
        let _ = stats;
        let result = self.expanded_postings_with_pending(matchers);
        let value = match &result {
            Ok((refs, pending)) => (refs.clone(), pending.clone(), false, None),
            Err(err) => (Vec::new(), Vec::new(), false, Some(err.clone())),
        };
        let _ = entry.set(value);
        self.block.expanded_postings_promises.lock().remove(&key);
        result
    }

    fn to_posting_groups(&self, matchers: &[LabelMatcher]) -> Result<Vec<PostingGroup>, String> {
        let mut raw: Vec<RawPostingGroup> = matchers.iter().map(to_raw_posting_group).collect();
        raw.sort_by(|a, b| {
            a.is_lazy
                .cmp(&b.is_lazy)
                .then_with(|| a.keys.len().cmp(&b.keys.len()))
                .then_with(|| a.label_name.cmp(&b.label_name))
        });

        let mut groups = Vec::with_capacity(raw.len() + 1);
        let mut all_requested = false;
        let mut has_adds = false;
        for raw in raw {
            let group = self.to_posting_group(&raw)?;
            if !group.is_subtract && group.keys.is_empty() {
                return Ok(Vec::new());
            }
            all_requested |= group.is_subtract;
            has_adds |= !group.is_subtract;
            groups.push(group);
        }

        if all_requested && !has_adds {
            let key = all_postings_key();
            match self.postings_offset(&key.name, &key.value) {
                Ok(off) => groups.push(PostingGroup {
                    is_subtract: false,
                    matcher: None,
                    keys: vec![key],
                    offsets: vec![off],
                    total_size: off.end - off.start,
                }),
                Err(err) if err == "not found" => return Ok(Vec::new()),
                Err(err) => return Err(err),
            }
        }
        if !all_requested && !has_adds {
            return Ok(Vec::new());
        }
        Ok(groups)
    }

    fn to_posting_group(&self, raw: &RawPostingGroup) -> Result<PostingGroup, String> {
        let mut keys = Vec::new();
        let mut offsets = Vec::new();
        let mut total_size = 0i64;
        if raw.is_lazy {
            let matcher = raw.matcher.clone();
            let subtract = raw.is_subtract;
            let filter: Option<Arc<dyn LabelFilter>> = matcher.map(|m| {
                Arc::new(move |value: &str| {
                    let matched = m.matches(value);
                    if subtract {
                        !matched
                    } else {
                        matched
                    }
                }) as Arc<dyn LabelFilter>
            });
            let values = Self::block_on(self.block.index_header_reader.label_values_offsets(
                &raw.label_name,
                &raw.prefix,
                filter,
            ))
            .map_err(|e| e.to_string())?;
            for value in values {
                keys.push(Label::new(raw.label_name.clone(), value.label_value));
                total_size += value.off.end - value.off.start;
                offsets.push(value.off);
            }
        } else {
            for key in &raw.keys {
                match self.postings_offset(&key.name, &key.value) {
                    Ok(off) => {
                        keys.push(key.clone());
                        total_size += off.end - off.start;
                        offsets.push(off);
                    }
                    Err(err) if err == "not found" => {}
                    Err(err) => return Err(format!("filter posting keys: {err}")),
                }
            }
        }
        Ok(PostingGroup {
            is_subtract: raw.is_subtract,
            matcher: raw.matcher.clone(),
            keys,
            offsets,
            total_size,
        })
    }

    fn postings_offset(&self, name: &str, value: &str) -> Result<Range, String> {
        match Self::block_on(self.block.index_header_reader.postings_offset(name, value)) {
            Ok(off) => Ok(Range::new(off.start, off.end)),
            Err(IndexHeaderError::NotFoundRange) => Err("not found".to_string()),
            Err(err) => Err(err.to_string()),
        }
    }

    fn fetch_postings_for_groups(&self, groups: &[PostingGroup]) -> Result<Vec<Vec<u64>>, String> {
        let mut keys = Vec::new();
        let mut offsets = Vec::new();
        for group in groups {
            for (i, key) in group.keys.iter().enumerate() {
                keys.push(key.clone());
                offsets.push(group.offsets.get(i).copied().unwrap_or_default());
            }
        }
        self.fetch_postings(&keys, &offsets, &self.stats)
    }

    /// Go: bucketIndexReader.FetchPostingsIndexV2.
    pub fn fetch_postings_index_v2(
        &self,
        keys_offsets: &[LabelPostingOffset],
        stats: &SafeQueryStats,
    ) -> Result<Vec<Vec<u64>>, String> {
        let keys: Vec<Label> = keys_offsets.iter().map(|k| k.label.clone()).collect();
        let offsets: Vec<Range> = keys_offsets.iter().map(|k| k.off).collect();
        let raw = self.fetch_postings(&keys, &offsets, stats)?;
        let version = self.index_version()?;
        Ok(raw
            .into_iter()
            .map(|refs| {
                if version >= 2 {
                    refs.into_iter()
                        .map(|r| r.saturating_mul(SERIES_BYTE_ALIGN))
                        .collect()
                } else {
                    refs
                }
            })
            .collect())
    }

    fn fetch_postings(
        &self,
        keys: &[Label],
        offsets: &[Range],
        stats: &SafeQueryStats,
    ) -> Result<Vec<Vec<u64>>, String> {
        let mut output = vec![Vec::new(); keys.len()];
        let cache_keys: Vec<CacheLabel> = keys
            .iter()
            .map(|l| CacheLabel::new(&l.name, &l.value))
            .collect();
        let mut cache_result = self.block.index_cache.FetchMultiPostings(
            &(),
            &self.block.user_id,
            self.block.meta.ulid,
            &cache_keys,
        );
        let mut local = QueryStats::default();
        for (i, key) in keys.iter().enumerate() {
            if let (Some(bytes), true) = cache_result.next() {
                if let Some(refs) = decode_postings_cache(&bytes) {
                    local.postings_touched += 1;
                    local.postings_touched_size_sum += bytes.len();
                    output[i] = refs;
                    continue;
                }
            }

            let mut off = offsets.get(i).copied().unwrap_or_default();
            if off == Range::default() {
                match self.postings_offset(&key.name, &key.value) {
                    Ok(found) => off = found,
                    Err(err) if err == "not found" => {
                        output[i] = Vec::new();
                        continue;
                    }
                    Err(err) => return Err(format!("index header PostingsOffset: {err}")),
                }
            }
            let refs = if self.block.has_index_header {
                self.read_postings_range(off)?
            } else {
                let index = self.index()?;
                if key.name.is_empty() && key.value.is_empty() {
                    index.all_postings().map_err(|e| e.to_string())?
                } else {
                    index
                        .postings(&key.name, &[&key.value])
                        .map_err(|e| e.to_string())?
                }
            };
            local.postings_to_fetch += 1;
            local.postings_fetch_count += 1;
            local.postings_fetched += 1;
            local.postings_fetched_size_sum += (off.end - off.start).max(0) as usize;
            local.postings_touched += 1;
            local.postings_touched_size_sum += refs.len() * 4;
            let encoded = encode_postings_cache(&refs);
            self.block.index_cache.StorePostings(
                &self.block.user_id,
                self.block.meta.ulid,
                cache_keys[i].clone(),
                encoded,
                mimir_storage::tsdb_blocks::indexcache::block_ttl(
                    self.block.meta.min_time,
                    self.block.meta.max_time,
                ),
            );
            output[i] = refs;
        }
        stats.merge(&local);
        Ok(output)
    }

    fn combine_postings(
        &self,
        groups: &[PostingGroup],
        fetched: &[Vec<u64>],
    ) -> Result<Vec<u64>, String> {
        let mut index = 0usize;
        let mut adds: Vec<Vec<u64>> = Vec::new();
        let mut removals: Vec<Vec<u64>> = Vec::new();
        for group in groups {
            let mut group_lists = Vec::new();
            for _ in &group.keys {
                if let Some(list) = fetched.get(index) {
                    group_lists.push(list.clone());
                }
                index += 1;
            }
            if group.is_subtract {
                removals.extend(group_lists);
            } else if !group_lists.is_empty() {
                adds.push(union_postings(&group_lists));
            }
        }
        let mut result = if adds.is_empty() {
            Vec::new()
        } else {
            let mut iter = adds.into_iter();
            let first = iter.next().unwrap_or_default();
            iter.fold(first, |acc, next| intersect_postings(&acc, &next))
        };
        if !removals.is_empty() {
            let remove = union_postings(&removals);
            result = without_postings(&result, &remove);
        }
        Ok(result)
    }

    fn cache_expanded_postings(&self, key: &str, refs: &[u64], pending: &[LabelMatcher]) {
        let mut data = Vec::new();
        data.extend_from_slice(EXPANDED_CACHE_MAGIC);
        put_uvarint(&mut data, key.len() as u64);
        data.extend_from_slice(key.as_bytes());
        put_uvarint(&mut data, refs.len() as u64);
        for r in refs {
            put_uvarint(&mut data, *r);
        }
        put_uvarint(&mut data, pending.len() as u64);
        for m in pending {
            data.push(matcher_type_code(m.match_type));
            put_uvarint(&mut data, m.name.len() as u64);
            data.extend_from_slice(m.name.as_bytes());
            put_uvarint(&mut data, m.value.len() as u64);
            data.extend_from_slice(m.value.as_bytes());
        }
        self.block.index_cache.StoreExpandedPostings(
            &self.block.user_id,
            self.block.meta.ulid,
            key.to_string(),
            self.postings_strategy.name(),
            data,
        );
    }

    fn fetch_cached_expanded_postings(
        &self,
        key: &str,
    ) -> Result<Option<(Vec<u64>, Vec<LabelMatcher>)>, String> {
        let (data, ok) = self.block.index_cache.FetchExpandedPostings(
            &(),
            &self.block.user_id,
            self.block.meta.ulid,
            key.to_string(),
            self.postings_strategy.name(),
        );
        let Some(data) = data.filter(|_| ok) else {
            return Ok(None);
        };
        let Some((cached_key, refs, pending)) = decode_expanded_cache(&data) else {
            return Ok(None);
        };
        if cached_key != key {
            return Ok(None);
        }
        Ok(Some((refs, pending)))
    }
    /// Go: bucketIndexReader.loadSeries.
    pub fn load_series(
        &self,
        ids: &[SeriesRef],
        refetch: bool,
        start: u64,
        end: u64,
        loaded: &mut BucketIndexLoadedSeries,
        stats: &SafeQueryStats,
    ) -> Result<(), String> {
        let started = Instant::now();
        if refetch {
            stats.update(|s| s.series_refetches += 1);
        } else {
            stats.update(|s| s.series_fetch_duration_sum += started.elapsed());
        }
        stats.update(|s| {
            s.series_fetched += ids.len();
            s.series_fetched_size_sum += end.saturating_sub(start) as usize;
        });
        if ids.is_empty() {
            return Ok(());
        }
        let data = self
            .block
            .read_index_range(start as i64, end.saturating_sub(start) as i64)
            .map_err(|e| e.to_string())?;
        let mut pos = start;
        for (i, id) in ids.iter().copied().enumerate() {
            if id < pos || id < start {
                return Err(format!("cannot reverse reader: offset {pos}, at {id}"));
            }
            let rel = (id - start) as usize;
            let Some(slice) = data.get(rel..) else {
                return Err(format!(
                    "fetching series {id} from block {}: unexpected EOF",
                    self.block.meta.ulid
                ));
            };
            let (series_size, varint_len) = read_uvarint(slice).map_err(|e| {
                format!(
                    "fetching series {id} from block {}: {e}",
                    self.block.meta.ulid
                )
            })?;
            let body_start = varint_len;
            let body_end = body_start.saturating_add(series_size as usize);
            if body_end > slice.len() {
                if i == 0 && refetch {
                    return Err(format!(
                        "invalid remaining size, even after refetch, read {}, expected {series_size}",
                        slice.len().saturating_sub(body_start)
                    ));
                }
                let next_end = id
                    .saturating_add(MAX_VARINT_LEN64)
                    .saturating_add(series_size)
                    .saturating_add(1);
                return self.load_series(&ids[i..], true, id, next_end, loaded, stats);
            }
            loaded.add_series(id, slice[body_start..body_end].to_vec());
            pos = id.saturating_add(body_end as u64);
        }
        Ok(())
    }

    pub fn preload_series(
        &self,
        ids: &[SeriesRef],
        stats: &SafeQueryStats,
    ) -> Result<BucketIndexLoadedSeries, String> {
        let mut loaded = BucketIndexLoadedSeries::new();
        if ids.is_empty() {
            return Ok(loaded);
        }
        self.load_series(
            ids,
            false,
            ids[0],
            ids[0] + MAX_SERIES_SIZE,
            &mut loaded,
            stats,
        )?;
        Ok(loaded)
    }

    pub fn label_names(&self) -> Result<Vec<String>, String> {
        Self::block_on(self.block.index_header_reader.label_names()).map_err(|e| e.to_string())
    }

    pub fn label_values(&self, label_name: &str) -> Result<Vec<String>, String> {
        let offsets = Self::block_on(
            self.block
                .index_header_reader
                .label_values_offsets(label_name, "", None),
        )
        .map_err(|e| e.to_string())?;
        Ok(offsets.into_iter().map(|o| o.label_value).collect())
    }

    pub fn series_labels(&self, id: SeriesRef) -> Result<Labels, String> {
        if self.block.has_index_header {
            return self.read_series_entry(id).map(|(labels, _)| labels);
        }
        let id = self.unscale_ref(id)?;
        self.index()
            .and_then(|index| index.series_labels(id).map_err(|e| e.to_string()))
    }

    pub fn series(&self, id: SeriesRef) -> Result<(Labels, Vec<ChunkMeta>), String> {
        if self.block.has_index_header {
            return self.read_series_entry(id);
        }
        let id = self.unscale_ref(id)?;
        self.index()
            .and_then(|index| index.series(id).map_err(|e| e.to_string()))
    }

    pub fn read_series_refs(
        &self,
        postings: &[u64],
    ) -> Result<Vec<(u64, Labels, Vec<crate::series_refs::seriesChunkRef>)>, String> {
        let mut out = Vec::with_capacity(postings.len());
        for id in postings {
            let (labels, chunks) = self.series(*id)?;
            let refs = chunks
                .into_iter()
                .map(|c| crate::series_refs::seriesChunkRef {
                    blockID: self.block.meta.ulid,
                    segmentFile: (c.ref_id >> 32) as u32,
                    segFileOffset: c.ref_id as u32,
                    length: 0,
                    minTime: c.min_time,
                    maxTime: c.max_time,
                })
                .collect();
            out.push((*id, labels, refs));
        }
        Ok(out)
    }

    pub fn close(&self) {
        self.block
            .pending_readers
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |v| Some(v.saturating_sub(1)),
            )
            .ok();
    }
}

impl Drop for BucketIndexReader {
    fn drop(&mut self) {
        self.close();
    }
}

fn matcher_cache_key(matchers: &[LabelMatcher]) -> LabelMatchersKey {
    let converted: Vec<mimir_storage::tsdb_blocks::indexcache::LabelMatcher> = matchers
        .iter()
        .map(|m| {
            let ty = match m.match_type {
                MatchType::Equal => mimir_storage::tsdb_blocks::indexcache::MatchType::Equal,
                MatchType::NotEqual => mimir_storage::tsdb_blocks::indexcache::MatchType::NotEqual,
                MatchType::RegexMatch => {
                    mimir_storage::tsdb_blocks::indexcache::MatchType::RegexMatch
                }
                MatchType::RegexNotMatch => {
                    mimir_storage::tsdb_blocks::indexcache::MatchType::RegexNotMatch
                }
            };
            mimir_storage::tsdb_blocks::indexcache::LabelMatcher::new(ty, &m.name, &m.value)
        })
        .collect();
    mimir_storage::tsdb_blocks::indexcache::canonical_label_matchers_key(&converted)
}

fn matcher_type_code(ty: MatchType) -> u8 {
    match ty {
        MatchType::Equal => 0,
        MatchType::NotEqual => 1,
        MatchType::RegexMatch => 2,
        MatchType::RegexNotMatch => 3,
    }
}

fn matcher_type_from_code(code: u8) -> Option<MatchType> {
    match code {
        0 => Some(MatchType::Equal),
        1 => Some(MatchType::NotEqual),
        2 => Some(MatchType::RegexMatch),
        3 => Some(MatchType::RegexNotMatch),
        _ => None,
    }
}

fn put_uvarint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn read_uvarint(mut data: &[u8]) -> Result<(u64, usize), String> {
    let mut value = 0u64;
    let mut shift = 0u32;
    for i in 0..10 {
        let Some((&byte, rest)) = data.split_first() else {
            return Err("unexpected EOF".to_string());
        };
        data = rest;
        if byte < 0x80 {
            if i == 9 && byte > 1 {
                return Err("varint overflow".to_string());
            }
            return Ok((value | ((byte as u64) << shift), i + 1));
        }
        value |= ((byte & 0x7f) as u64) << shift;
        shift += 7;
    }
    Err("varint overflow".to_string())
}

fn encode_postings_cache(refs: &[u64]) -> Vec<u8> {
    let mut out = Vec::from(POSTINGS_CACHE_MAGIC);
    put_uvarint(&mut out, refs.len() as u64);
    for r in refs {
        put_uvarint(&mut out, *r);
    }
    out
}

fn decode_postings_cache(data: &[u8]) -> Option<Vec<u64>> {
    let mut data = data.strip_prefix(POSTINGS_CACHE_MAGIC)?;
    let (count, n) = read_uvarint(data).ok()?;
    data = &data[n..];
    let mut out = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let (v, n) = read_uvarint(data).ok()?;
        data = &data[n..];
        out.push(v);
    }
    Some(out)
}

fn decode_expanded_cache(data: &[u8]) -> Option<(String, Vec<u64>, Vec<LabelMatcher>)> {
    let mut data = data.strip_prefix(EXPANDED_CACHE_MAGIC)?;
    let (key_len, n) = read_uvarint(data).ok()?;
    data = &data[n..];
    let key = std::str::from_utf8(data.get(..key_len as usize)?)
        .ok()?
        .to_string();
    data = &data[key_len as usize..];
    let (refs_len, n) = read_uvarint(data).ok()?;
    data = &data[n..];
    let mut refs = Vec::with_capacity(refs_len as usize);
    for _ in 0..refs_len {
        let (v, n) = read_uvarint(data).ok()?;
        data = &data[n..];
        refs.push(v);
    }
    let (pending_len, n) = read_uvarint(data).ok()?;
    data = &data[n..];
    let mut pending = Vec::with_capacity(pending_len as usize);
    for _ in 0..pending_len {
        let (&code, rest) = data.split_first()?;
        data = rest;
        let ty = matcher_type_from_code(code)?;
        let (name_len, n) = read_uvarint(data).ok()?;
        data = &data[n..];
        let name = std::str::from_utf8(data.get(..name_len as usize)?)
            .ok()?
            .to_string();
        data = &data[name_len as usize..];
        let (value_len, n) = read_uvarint(data).ok()?;
        data = &data[n..];
        let value = std::str::from_utf8(data.get(..value_len as usize)?)
            .ok()?
            .to_string();
        data = &data[value_len as usize..];
        pending.push(LabelMatcher::new(ty, name, value).ok()?);
    }
    Some((key, refs, pending))
}

fn union_postings(lists: &[Vec<u64>]) -> Vec<u64> {
    let mut all: Vec<u64> = lists.iter().flatten().copied().collect();
    all.sort_unstable();
    all.dedup();
    all
}

fn intersect_postings(a: &[u64], b: &[u64]) -> Vec<u64> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

fn without_postings(full: &[u64], remove: &[u64]) -> Vec<u64> {
    let mut out = Vec::with_capacity(full.len());
    let mut j = 0usize;
    for &id in full {
        while j < remove.len() && remove[j] < id {
            j += 1;
        }
        if j == remove.len() || remove[j] != id {
            out.push(id);
        }
    }
    out
}
/// In-memory index-header reader used to exercise bucket paths without a
/// separate on-disk index-header writer.
pub struct IndexBytesHeaderReader {
    index: Arc<IndexReader>,
    postings_ranges: BTreeMap<(String, String), Range>,
}

impl IndexBytesHeaderReader {
    pub fn new(index_bytes: Vec<u8>) -> Result<Self, String> {
        let postings_ranges = parse_index_postings_ranges(&index_bytes)?;
        Ok(Self {
            index: Arc::new(
                IndexReader::from_bytes(Bytes::from(index_bytes)).map_err(|e| e.to_string())?,
            ),
            postings_ranges,
        })
    }

    pub fn index(&self) -> Arc<IndexReader> {
        self.index.clone()
    }
}

#[async_trait::async_trait]
impl IndexHeaderReader for IndexBytesHeaderReader {
    async fn close(&self) -> Result<(), IndexHeaderError> {
        Ok(())
    }

    async fn index_version(&self) -> Result<i32, IndexHeaderError> {
        Ok(self.index.version() as i32)
    }

    async fn postings_offset(
        &self,
        name: &str,
        value: &str,
    ) -> Result<mimir_storage::indexheader::Range, IndexHeaderError> {
        match self
            .postings_ranges
            .get(&(name.to_string(), value.to_string()))
        {
            Some(off) => Ok(mimir_storage::indexheader::Range::new(off.start, off.end)),
            None => Err(IndexHeaderError::NotFoundRange),
        }
    }

    async fn lookup_symbol(&self, offset: u32) -> Result<String, IndexHeaderError> {
        self.index
            .lookup_symbol(offset)
            .map(str::to_string)
            .map_err(|e| IndexHeaderError::Other(e.to_string()))
    }

    async fn symbols_reader(&self) -> Result<Arc<dyn SymbolsReader>, IndexHeaderError> {
        Ok(Arc::new(IndexBytesSymbolsReader {
            index: self.index.clone(),
        }))
    }

    async fn label_values_offsets(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<Arc<dyn LabelFilter>>,
    ) -> Result<Vec<PostingListOffset>, IndexHeaderError> {
        Ok(self
            .postings_ranges
            .range((name.to_string(), String::new())..)
            .take_while(|((entry_name, _), _)| entry_name == name)
            .filter(|((_, value), _)| value.starts_with(prefix))
            .filter(|((_, value), _)| filter.as_ref().is_none_or(|f| f.matches(value)))
            .map(|((_, value), off)| PostingListOffset {
                label_value: value.clone(),
                off: *off,
            })
            .collect())
    }

    async fn label_names(&self) -> Result<Vec<String>, IndexHeaderError> {
        Ok(self.index.label_names())
    }
}

/// Parses the postings offset table into exact per-label-value ranges.
/// `Range.start` points at the entry count and `Range.end` at the CRC, matching
/// the index-header reader contract.
fn parse_index_postings_ranges(
    index_bytes: &[u8],
) -> Result<BTreeMap<(String, String), Range>, String> {
    let toc = mimir_tsdb::index::IndexToc::parse(index_bytes).map_err(|e| e.to_string())?;
    let table_offset = usize::try_from(toc.postings_table).map_err(|_| "invalid TOC")?;
    let table = index_bytes
        .get(table_offset..)
        .ok_or_else(|| "postings offset table out of bounds".to_string())?;
    if table.len() < 8 {
        return Err("short postings offset table".to_string());
    }
    let payload_len =
        u32::from_be_bytes(table[..4].try_into().map_err(|_| "short table")?) as usize;
    let payload = table
        .get(4..4 + payload_len)
        .ok_or_else(|| "postings offset table payload out of bounds".to_string())?;
    let mut dec = Decbuf::new(payload);
    let count = dec.be32().map_err(|e| e.to_string())?;
    let mut entries: Vec<(String, String, u64)> = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let key_count = dec.uvarint().map_err(|e| e.to_string())?;
        if key_count != 2 {
            return Err(format!("unexpected postings offset key count {key_count}"));
        }
        let name = dec.uvarint_str().map_err(|e| e.to_string())?.to_string();
        let value = dec.uvarint_str().map_err(|e| e.to_string())?.to_string();
        let offset = dec.uvarint64().map_err(|e| e.to_string())?;
        entries.push((name, value, offset));
    }

    let mut out = BTreeMap::new();
    for (i, (name, value, offset)) in entries.iter().enumerate() {
        let start = (*offset as i64).saturating_add(4);
        let end = match entries.get(i + 1) {
            Some((_, _, next)) => (*next as i64).saturating_sub(4),
            // Go: the last posting list ends at the start of the label
            // indices table minus the CRC32.
            None => (toc.label_indices_table as i64).saturating_sub(4),
        };
        out.insert((name.clone(), value.clone()), Range::new(start, end));
    }
    Ok(out)
}

struct IndexBytesSymbolsReader {
    index: Arc<IndexReader>,
}

impl SymbolsReader for IndexBytesSymbolsReader {
    fn read(&self, offset: u32) -> Result<String, IndexHeaderError> {
        self.index
            .lookup_symbol(offset)
            .map(str::to_string)
            .map_err(|e| IndexHeaderError::Other(e.to_string()))
    }
}

/// Convenience for constructing a BucketBlock backed by a raw TSDB index.
pub fn test_bucket_block(
    meta: mimir_storage::BlockMeta,
    index_bytes: Vec<u8>,
    bucket: Arc<dyn crate::bucket::BucketReader>,
) -> Result<BucketBlock, String> {
    let header = Arc::new(IndexBytesHeaderReader::new(index_bytes)?);
    Ok(BucketBlock::new(
        "test-user".to_string(),
        meta,
        bucket,
        "test-dir".to_string(),
        crate::bucket::new_noop_index_cache(),
        header,
        crate::partitioner::new_gap_based_partitioners(1, 1, 1, None),
    ))
}

