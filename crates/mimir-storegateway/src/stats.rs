//! Per-query statistics.
//!
//! Ported from github.com/grafana/mimir/pkg/storegateway/stats.go.

use std::collections::HashMap;
use std::time::Duration;

use mimir_storage::shipper::SourceType;
use parking_lot::Mutex;

/// Go: blockQueriedMeta.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BlockQueriedMeta {
    pub source: String,
    pub level: String,
    pub out_of_order: bool,
}

pub fn new_block_queried_meta(
    source: SourceType,
    compaction_level: i32,
    out_of_order: bool,
) -> BlockQueriedMeta {
    let mut source = source.as_str().to_string();
    if source.is_empty() {
        source = "unknown/old_block".to_string();
    }
    let level = if compaction_level == 0 {
        "unknown/old_block".to_string()
    } else {
        compaction_level.to_string()
    };
    BlockQueriedMeta {
        source,
        level,
        out_of_order,
    }
}

impl BlockQueriedMeta {
    pub fn source(&self) -> &str {
        &self.source
    }
    pub fn level(&self) -> &str {
        &self.level
    }
    pub fn out_of_order(&self) -> bool {
        self.out_of_order
    }
}

/// Go: queryStats.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryStats {
    pub blocks_queried: usize,
    pub blocks_queried_by_block_meta: HashMap<BlockQueriedMeta, usize>,
    pub postings_touched: usize,
    pub postings_touched_size_sum: usize,
    pub postings_to_fetch: usize,
    pub postings_fetched: usize,
    pub postings_fetched_size_sum: usize,
    pub postings_fetch_count: usize,
    pub postings_fetch_duration_sum: Duration,
    pub cached_postings_compressions: usize,
    pub cached_postings_compression_errors: usize,
    pub cached_postings_original_size_sum: usize,
    pub cached_postings_compressed_size_sum: usize,
    pub cached_postings_compression_time_sum: Duration,
    pub cached_postings_decompressions: usize,
    pub cached_postings_decompression_errors: usize,
    pub cached_postings_decompression_time_sum: Duration,
    pub series_processed: usize,
    pub series_processed_size_sum: usize,
    pub series_omitted: usize,
    pub series_fetched: usize,
    pub series_fetched_size_sum: usize,
    pub series_fetch_duration_sum: Duration,
    pub series_refetches: usize,
    pub series_hash_cache_requests: usize,
    pub series_hash_cache_hits: usize,
    pub chunks_touched: usize,
    pub chunks_touched_size_sum: usize,
    pub chunks_fetched: usize,
    pub chunks_fetched_size_sum: usize,
    pub chunks_refetched: usize,
    pub chunks_refetched_size_sum: usize,
    pub chunks_processed: usize,
    pub chunks_processed_size_sum: usize,
    pub chunks_returned: usize,
    pub chunks_returned_size_sum: usize,
    pub chunks_inferred_size_count: usize,
    pub chunks_fallback_size_count: usize,
    pub merged_series_count: usize,
    pub merged_chunks_count: usize,
    pub streaming_series_batch_count: usize,
    pub streaming_series_batch_load_duration: Duration,
    pub streaming_series_wait_batch_loaded_duration: Duration,
    pub streaming_series_expand_postings_duration: Duration,
    pub streaming_series_encode_response_duration: Duration,
    pub streaming_series_send_response_duration: Duration,
    pub streaming_series_index_header_load_duration: Duration,
    pub streaming_series_concurrency_limit_wait_duration: Duration,
    pub streaming_series_ambient_time: Duration,
}

pub fn new_query_stats() -> QueryStats {
    QueryStats::default()
}

impl QueryStats {
    /// Go: queryStats.merge.
    pub fn merge(&mut self, o: &QueryStats) {
        self.blocks_queried += o.blocks_queried;
        for (m, count) in &o.blocks_queried_by_block_meta {
            *self
                .blocks_queried_by_block_meta
                .entry(m.clone())
                .or_insert(0) += count;
        }
        self.postings_touched += o.postings_touched;
        self.postings_touched_size_sum += o.postings_touched_size_sum;
        self.postings_to_fetch += o.postings_to_fetch;
        self.postings_fetched += o.postings_fetched;
        self.postings_fetched_size_sum += o.postings_fetched_size_sum;
        self.postings_fetch_count += o.postings_fetch_count;
        self.postings_fetch_duration_sum += o.postings_fetch_duration_sum;
        self.cached_postings_compressions += o.cached_postings_compressions;
        self.cached_postings_compression_errors += o.cached_postings_compression_errors;
        self.cached_postings_original_size_sum += o.cached_postings_original_size_sum;
        self.cached_postings_compressed_size_sum += o.cached_postings_compressed_size_sum;
        self.cached_postings_compression_time_sum += o.cached_postings_compression_time_sum;
        self.cached_postings_decompressions += o.cached_postings_decompressions;
        self.cached_postings_decompression_errors += o.cached_postings_decompression_errors;
        self.cached_postings_decompression_time_sum += o.cached_postings_decompression_time_sum;
        self.series_processed += o.series_processed;
        self.series_processed_size_sum += o.series_processed_size_sum;
        self.series_omitted += o.series_omitted;
        self.series_fetched += o.series_fetched;
        self.series_fetched_size_sum += o.series_fetched_size_sum;
        self.series_fetch_duration_sum += o.series_fetch_duration_sum;
        self.series_refetches += o.series_refetches;
        self.series_hash_cache_requests += o.series_hash_cache_requests;
        self.series_hash_cache_hits += o.series_hash_cache_hits;
        self.chunks_touched += o.chunks_touched;
        self.chunks_touched_size_sum += o.chunks_touched_size_sum;
        self.chunks_fetched += o.chunks_fetched;
        self.chunks_fetched_size_sum += o.chunks_fetched_size_sum;
        self.chunks_refetched += o.chunks_refetched;
        self.chunks_refetched_size_sum += o.chunks_refetched_size_sum;
        self.chunks_processed += o.chunks_processed;
        self.chunks_processed_size_sum += o.chunks_processed_size_sum;
        self.chunks_returned += o.chunks_returned;
        self.chunks_returned_size_sum += o.chunks_returned_size_sum;
        self.chunks_inferred_size_count += o.chunks_inferred_size_count;
        self.chunks_fallback_size_count += o.chunks_fallback_size_count;
        self.merged_series_count += o.merged_series_count;
        self.merged_chunks_count += o.merged_chunks_count;
        self.streaming_series_batch_count += o.streaming_series_batch_count;
        self.streaming_series_batch_load_duration += o.streaming_series_batch_load_duration;
        self.streaming_series_wait_batch_loaded_duration +=
            o.streaming_series_wait_batch_loaded_duration;
        self.streaming_series_expand_postings_duration +=
            o.streaming_series_expand_postings_duration;
        self.streaming_series_encode_response_duration +=
            o.streaming_series_encode_response_duration;
        self.streaming_series_send_response_duration += o.streaming_series_send_response_duration;
        self.streaming_series_index_header_load_duration +=
            o.streaming_series_index_header_load_duration;
        self.streaming_series_concurrency_limit_wait_duration +=
            o.streaming_series_concurrency_limit_wait_duration;
        self.streaming_series_ambient_time += o.streaming_series_ambient_time;
    }
}

/// Go: safeQueryStats.
#[derive(Default)]
pub struct SafeQueryStats {
    inner: Mutex<QueryStats>,
}

impl SafeQueryStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&self, f: impl FnOnce(&mut QueryStats)) {
        f(&mut self.inner.lock());
    }

    pub fn merge(&self, other: &QueryStats) {
        self.inner.lock().merge(other);
    }

    pub fn export(&self) -> QueryStats {
        self.inner.lock().clone()
    }

    pub fn series_and_chunks_count(&self) -> (usize, usize) {
        let stats = self.inner.lock();
        (stats.merged_series_count, stats.merged_chunks_count)
    }
}
