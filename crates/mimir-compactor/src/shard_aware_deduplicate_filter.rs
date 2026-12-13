//! Shard-aware block deduplication metadata filter.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/shard_aware_deduplicate_filter.go

use std::collections::{BTreeMap, HashMap, HashSet};

use parking_lot::Mutex;
use prometheus::GaugeVec;
use ulid::Ulid;

use mimir_storage::sharding::parse_shard_id_label_value;
use mimir_storage::shipper::BlockMeta;
use mimir_storage::tsdb_blocks::block::fetcher::{
    MetaFetcherError, MetadataFilter, DUPLICATE_META,
};
use mimir_storage::tsdb_blocks::block::validation::COMPACTOR_SHARD_ID_EXTERNAL_LABEL;

const BLOOM_FILTER_SIZE_BITS: u32 = 6;
const BLOOM_FILTER_SIZE_MASK: u64 = (1 << BLOOM_FILTER_SIZE_BITS) - 1;
const BLOOM_FILTER_BITS: u32 = 6;
const BLOOM_FILTER_MASK: u64 = (1 << BLOOM_FILTER_BITS) - 1;

/// 4096-bit bloom filter used to cheaply rule out source-set inclusion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BloomFilter {
    buckets: [u64; 1 << BLOOM_FILTER_SIZE_BITS],
}

impl Default for BloomFilter {
    fn default() -> Self {
        Self {
            buckets: [0; 1 << BLOOM_FILTER_SIZE_BITS],
        }
    }
}

impl BloomFilter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, block_id: Ulid) {
        let h: u64 = xxhash_rust::xxh64::xxh64(&block_id.to_bytes(), 0);
        let bucket = ((h >> BLOOM_FILTER_BITS) & BLOOM_FILTER_SIZE_MASK) as usize;
        self.buckets[bucket] |= 1 << (h & BLOOM_FILTER_MASK);
    }

    /// Returns true when every bit set in `self` is also set in `other`.
    pub fn is_included_in(&self, other: &BloomFilter) -> bool {
        self.buckets
            .iter()
            .zip(other.buckets.iter())
            .all(|(mine, theirs)| (mine & !theirs) == 0)
    }
}

/// MetadataFilter that filters out older blocks fully contained in newer
/// compacted blocks, taking split-and-merge shard IDs into account.
///
/// Not safe for concurrent use of the same instance.
pub struct ShardAwareDeduplicateFilter {
    duplicate_ids: Mutex<Vec<Ulid>>,
}

impl ShardAwareDeduplicateFilter {
    pub fn new() -> Self {
        Self {
            duplicate_ids: Mutex::new(Vec::new()),
        }
    }

    /// Block IDs removed by the most recent Filter call.
    pub fn duplicate_ids(&self) -> Vec<Ulid> {
        self.duplicate_ids.lock().clone()
    }
}

impl Default for ShardAwareDeduplicateFilter {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl MetadataFilter for ShardAwareDeduplicateFilter {
    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        let mut duplicate_ids = Vec::new();

        let mut metas_by_resolution: BTreeMap<i64, Vec<BlockMeta>> = BTreeMap::new();
        for meta in metas.values() {
            metas_by_resolution
                .entry(meta.thanos.downsample.resolution)
                .or_default()
                .push(meta.clone());
        }

        for (_, mut input) in metas_by_resolution {
            let duplicates = find_duplicates(&mut input);
            for id in duplicates {
                if metas.contains_key(&id) {
                    duplicate_ids.push(id);
                }
                synced.with_label_values(&[DUPLICATE_META]).inc();
                metas.remove(&id);
            }
        }

        *self.duplicate_ids.lock() = duplicate_ids;
        Ok(())
    }
}

struct BlockWithSources {
    meta: BlockMeta,
    shard_id: String,
    sources: HashSet<Ulid>,
    sources_bloom_filter: BloomFilter,
}

impl BlockWithSources {
    fn new(meta: BlockMeta) -> Self {
        let shard_id = meta
            .thanos
            .labels
            .get(COMPACTOR_SHARD_ID_EXTERNAL_LABEL)
            .cloned()
            .unwrap_or_default();
        let mut sources = HashSet::with_capacity(meta.compaction.sources.len());
        let mut sources_bloom_filter = BloomFilter::new();
        for source in &meta.compaction.sources {
            if sources.insert(*source) {
                sources_bloom_filter.add(*source);
            }
        }
        Self {
            meta,
            shard_id,
            sources,
            sources_bloom_filter,
        }
    }

    fn is_included_in(&self, other: &BlockWithSources) -> bool {
        if !self.shard_id.is_empty() && self.shard_id != other.shard_id {
            return false;
        }
        if other.sources.len() < self.sources.len() {
            return false;
        }
        if !self
            .sources_bloom_filter
            .is_included_in(&other.sources_bloom_filter)
        {
            return false;
        }
        self.sources
            .iter()
            .all(|source| other.sources.contains(source))
    }
}

fn compare_by_sources_count(a: &BlockMeta, b: &BlockMeta) -> std::cmp::Ordering {
    match a.compaction.sources.len().cmp(&b.compaction.sources.len()) {
        std::cmp::Ordering::Equal => a.ulid.cmp(&b.ulid),
        other => other,
    }
}

fn min_source(sources: &HashSet<Ulid>) -> Option<Ulid> {
    sources.iter().copied().min()
}

fn find_duplicates(input: &mut [BlockMeta]) -> HashSet<Ulid> {
    input.sort_by(compare_by_sources_count);

    let blocks: Vec<BlockWithSources> = input.iter().cloned().map(BlockWithSources::new).collect();
    let mut min_sources = vec![None; blocks.len()];
    let mut candidates_by_source: HashMap<Ulid, Vec<usize>> = HashMap::new();

    for (i, block) in blocks.iter().enumerate() {
        if block.sources.is_empty() {
            continue;
        }
        let Some(min) = min_source(&block.sources) else {
            continue;
        };
        min_sources[i] = Some(min);
        candidates_by_source.entry(min).or_default();
    }

    for (i, block) in blocks.iter().enumerate() {
        for source in &block.sources {
            if let Some(candidates) = candidates_by_source.get_mut(source) {
                candidates.push(i);
            }
        }
    }

    let mut duplicate_ids = HashSet::new();
    let mut successor_shard_ids: Vec<&str> = Vec::new();
    for (i, block) in blocks.iter().enumerate() {
        successor_shard_ids.clear();
        let mut add_if_successor = |j: usize| {
            if block.is_included_in(&blocks[j]) {
                successor_shard_ids.push(blocks[j].shard_id.as_str());
            }
        };

        if block.sources.is_empty() {
            for j in (i + 1)..blocks.len() {
                add_if_successor(j);
            }
        } else if let Some(min) = min_sources[i] {
            if let Some(candidates) = candidates_by_source.get(&min) {
                let start = candidates.partition_point(|candidate| *candidate < i + 1);
                for &j in &candidates[start..] {
                    add_if_successor(j);
                }
            }
        }

        if is_fully_included_in_successors(&block.shard_id, &successor_shard_ids) {
            duplicate_ids.insert(block.meta.ulid);
        }
    }

    duplicate_ids
}

fn is_fully_included_in_successors(shard_id: &str, successor_shard_ids: &[&str]) -> bool {
    if successor_shard_ids.is_empty() {
        return false;
    }
    if !shard_id.is_empty() {
        return true;
    }

    let mut shard_count = 0u64;
    let mut shards = HashSet::new();
    for successor in successor_shard_ids {
        if successor.is_empty() {
            return true;
        }
        let Ok((index, count)) = parse_shard_id_label_value(successor) else {
            return false;
        };
        if shard_count == 0 {
            shard_count = count;
        }
        shards.insert(index);
    }
    shards.len() as u64 == shard_count
}
