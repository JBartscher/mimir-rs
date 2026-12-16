//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache/{cache.go,config.go,stats.go}.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_proto::querierpb;
use mimir_proto::streamingpromqlpb::rangevectorsplittingcache::CachedSeries;
use mimir_proto::streamingpromqlpb::types::EncodedOperatorEvaluationStats;
use prost::Message;

use crate::caching::{
    static_prefix_generator, versioning_and_item_type_prefix_generator, CacheKeyGenerator,
};
use crate::operators::functions::Function;
use crate::optimize::plan::rangevectorsplitting::cache::CacheBackend;
use crate::optimize::plan::splitandcache::planning::CachePrefixGenerator;
use crate::planning::QueryContext;

/// Increased every time the cache format changes.
pub const RESULTS_CACHE_VERSION: u64 = 3;
/// Identifies range vector splitting intermediate-result entries.
pub const CACHE_ITEM_TYPE_PREFIX: &str = "MQERVSIR";

/// Go `rangevectorsplitting.limitsProvider` and `cache.TTLProvider`, both satisfied by the
/// engine's `QueryLimitsProvider`.
pub trait LimitsProvider: Send + Sync {
    fn get_max_out_of_order_time_window(
        &self,
        ctx: Option<&QueryContext>,
    ) -> Result<Duration, String>;
    fn get_min_results_cache_ttl(&self, ctx: Option<&QueryContext>) -> Result<Duration, String>;
}

/// Go `cache.SplitCodec`.
pub trait SplitCodec<T>: Send + Sync {
    fn marshal(&self, results: &[T]) -> Result<Vec<u8>, String>;
    fn unmarshal(&self, data: &[u8]) -> Result<Vec<T>, String>;
}

#[derive(Clone)]
struct CacheMetrics {
    cache_requests: prometheus::Counter,
    cache_hits: prometheus::Counter,
}

impl CacheMetrics {
    fn new(
        registry: Option<&prometheus::Registry>,
        const_labels: &HashMap<String, String>,
    ) -> Result<Self, String> {
        let requests = prometheus::Counter::with_opts(
            prometheus::Opts::new(
                "mimir_query_engine_intermediate_result_cache_requests_total",
                "Total number of requests (or partial requests) looked up in the results cache.",
            )
            .const_labels(const_labels.clone()),
        )
        .map_err(|e| e.to_string())?;
        let hits = prometheus::Counter::with_opts(
            prometheus::Opts::new(
                "mimir_query_engine_intermediate_result_cache_hits_total",
                "Total number of requests (or partial requests) fetched from the results cache.",
            )
            .const_labels(const_labels.clone()),
        )
        .map_err(|e| e.to_string())?;
        if let Some(registry) = registry {
            registry
                .register(Box::new(requests.clone()))
                .map_err(|e| e.to_string())?;
            registry
                .register(Box::new(hits.clone()))
                .map_err(|e| e.to_string())?;
        }
        Ok(Self {
            cache_requests: requests,
            cache_hits: hits,
        })
    }
}

/// Go `cache.CacheFactory`.
#[derive(Clone)]
pub struct CacheFactory {
    backend: Option<Arc<dyn CacheBackend>>,
    limits: Arc<dyn LimitsProvider>,
    prefix_generator: CachePrefixGenerator,
    metrics: CacheMetrics,
}

impl CacheFactory {
    /// Go `NewCacheFactory` / `NewCacheFactoryWithBackend`. The query-frontend passes no
    /// backend: intermediate results are only cached by operators running in queriers.
    pub fn new(
        backend: Option<Arc<dyn CacheBackend>>,
        limits: Arc<dyn LimitsProvider>,
        prefix_generator: CachePrefixGenerator,
        registry: Option<&prometheus::Registry>,
        const_labels: &HashMap<String, String>,
    ) -> Result<Self, String> {
        Ok(Self {
            backend,
            limits,
            prefix_generator,
            metrics: CacheMetrics::new(registry, const_labels)?,
        })
    }

    pub fn limits(&self) -> &Arc<dyn LimitsProvider> {
        &self.limits
    }
}

/// Go `generateKeySuffix`: the tenant prefix is prepended by the key generator before hashing.
pub fn generate_key_suffix(function: Function, selector: &[u8], start: i64, end: i64) -> Vec<u8> {
    let mut key = format!("{}:", function as i32).into_bytes();
    key.extend_from_slice(selector);
    key.extend_from_slice(format!(":{start}:{end}").as_bytes());
    key
}

/// Go `cache.GetRange`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GetRange {
    pub start: i64,
    pub end: i64,
}

/// Go `cache.GetResult`: data fields are empty when `found` is false.
#[derive(Clone, Debug)]
pub struct GetResult<T> {
    pub series_metadata: Vec<querierpb::SeriesMetadata>,
    pub annotations: querierpb::Annotations,
    pub results: Vec<T>,
    pub stats: EncodedOperatorEvaluationStats,
    pub start: i64,
    pub end: i64,
    pub found: bool,
}

impl<T> Default for GetResult<T> {
    fn default() -> Self {
        Self {
            series_metadata: Vec::new(),
            annotations: querierpb::Annotations::default(),
            results: Vec::new(),
            stats: EncodedOperatorEvaluationStats::default(),
            start: 0,
            end: 0,
            found: false,
        }
    }
}

/// Go `cache.Cache[T]`.
pub struct Cache<T> {
    factory: CacheFactory,
    codec: Arc<dyn SplitCodec<T>>,
}

impl<T> Cache<T> {
    pub fn new(factory: &CacheFactory, codec: Arc<dyn SplitCodec<T>>) -> Self {
        Self {
            factory: factory.clone(),
            codec,
        }
    }

    fn backend(&self) -> Result<&Arc<dyn CacheBackend>, String> {
        self.factory
            .backend
            .as_ref()
            .ok_or_else(|| "intermediate results cache client is not configured".to_string())
    }

    /// Go `Cache.cacheKeys`: the full key is stored in the entry for collision detection, the
    /// hashed key is used for backend interactions.
    fn cache_keys(
        &self,
        ctx: Option<&QueryContext>,
        function: Function,
        inner_key: &[u8],
        start: i64,
        end: i64,
    ) -> Result<(Vec<u8>, String), String> {
        let key = generate_key_suffix(function, inner_key, start, end);
        let prefix = (self.factory.prefix_generator)(ctx)?;
        CacheKeyGenerator::new(
            Some(versioning_and_item_type_prefix_generator(
                CACHE_ITEM_TYPE_PREFIX,
                RESULTS_CACHE_VERSION,
            )),
            Some(static_prefix_generator(prefix)),
            false,
        )
        .compute_cache_key(None, &key)
    }

    /// Go `Cache.GetMulti`: one backend request for all ranges; entries that are missing, fail to
    /// decode or collide are reported as not found.
    pub fn get_multi(
        &self,
        ctx: Option<&QueryContext>,
        function: Function,
        inner_key: &[u8],
        ranges: &[GetRange],
        stats: &mut CacheStats,
    ) -> Result<Vec<GetResult<T>>, String> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        self.factory
            .metrics
            .cache_requests
            .inc_by(ranges.len() as f64);

        let mut cache_keys = Vec::with_capacity(ranges.len());
        let mut hashed_keys = Vec::with_capacity(ranges.len());
        for r in ranges {
            let (key, hashed) = self.cache_keys(ctx, function, inner_key, r.start, r.end)?;
            cache_keys.push(key);
            hashed_keys.push(hashed);
        }

        let found_data = self
            .backend()?
            .get_multi(&hashed_keys)
            .map_err(|e| format!("getting cached results: {e}"))?;

        let mut results = Vec::with_capacity(ranges.len());
        for (i, r) in ranges.iter().enumerate() {
            let mut result = GetResult {
                series_metadata: Vec::new(),
                annotations: querierpb::Annotations::default(),
                results: Vec::new(),
                stats: EncodedOperatorEvaluationStats::default(),
                start: r.start,
                end: r.end,
                found: false,
            };
            let hashed_key = &hashed_keys[i];
            let Some(data) = found_data.get(hashed_key).filter(|data| !data.is_empty()) else {
                results.push(result);
                continue;
            };
            let cached = match CachedSeries::decode(data.as_slice()) {
                Ok(cached) => cached,
                Err(err) => {
                    tracing::warn!(hashed_cache_key = %hashed_key, %err, "failed to decode cached result");
                    results.push(result);
                    continue;
                }
            };
            if cached.cache_key != cache_keys[i] {
                tracing::warn!(
                    hashed_cache_key = %hashed_key,
                    "skipped cached result because a cache key collision has been found"
                );
                results.push(result);
                continue;
            }
            let decoded = self
                .codec
                .unmarshal(&cached.results)
                .map_err(|e| format!("unmarshaling cached results: {e}"))?;
            self.factory.metrics.cache_hits.inc();
            tracing::debug!(
                function = %function.promql_name(),
                hashed_cache_key = %hashed_key,
                start = r.start,
                end = r.end,
                "cache hit"
            );
            stats.add_read_entry_stat(cached.series_metadata.len(), data.len());
            result.series_metadata = cached.series_metadata;
            result.annotations = cached.annotations;
            result.results = decoded;
            result.stats = cached.stats;
            result.start = cached.start;
            result.end = cached.end;
            result.found = true;
            results.push(result);
        }
        Ok(results)
    }

    /// Go `Cache.Set`.
    #[allow(clippy::too_many_arguments)]
    pub fn set(
        &self,
        ctx: Option<&QueryContext>,
        function: Function,
        inner_key: &[u8],
        start: i64,
        end: i64,
        series_metadata: Vec<querierpb::SeriesMetadata>,
        annotations: querierpb::Annotations,
        results: &[T],
        operator_stats: EncodedOperatorEvaluationStats,
        total_series_count: usize,
        stats: &mut CacheStats,
    ) -> Result<(), String> {
        let ttl = self
            .factory
            .limits
            .get_min_results_cache_ttl(ctx)
            .map_err(|e| format!("getting results cache TTL: {e}"))?;
        let (cache_key, hashed_key) = self.cache_keys(ctx, function, inner_key, start, end)?;
        let result_bytes = self
            .codec
            .marshal(results)
            .map_err(|e| format!("marshaling results: {e}"))?;
        let series_count = series_metadata.len();
        let data = CachedSeries {
            cache_key,
            start,
            end,
            series_metadata,
            results: result_bytes,
            annotations,
            stats: operator_stats,
        }
        .encode_to_vec();
        let size = data.len();
        self.backend()?
            .set_async(hashed_key.clone(), data, ttl)
            .map_err(|e| format!("storing cached results: {e}"))?;
        tracing::debug!(
            hashed_cache_key = %hashed_key,
            series_count,
            entry_size = size,
            "cache entry written"
        );
        stats.add_write_entry_stat(series_count, total_series_count, size);
        Ok(())
    }
}

/// Go `cache.CacheStats`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub read_entries: usize,
    pub written_entries: usize,
    pub total_series: usize,
    pub min_series: usize,
    pub max_series: usize,
    pub filtered_out_series: usize,
    pub total_bytes: usize,
    pub min_bytes: usize,
    pub max_bytes: usize,
}

impl CacheStats {
    pub fn add_read_entry_stat(&mut self, series_count: usize, size: usize) {
        self.read_entries += 1;
        self.add_entry(series_count, size);
    }

    pub fn add_write_entry_stat(
        &mut self,
        series_count: usize,
        total_series_count: usize,
        size: usize,
    ) {
        self.written_entries += 1;
        self.filtered_out_series += total_series_count.saturating_sub(series_count);
        self.add_entry(series_count, size);
    }

    fn add_entry(&mut self, series_count: usize, size: usize) {
        self.total_series += series_count;
        if self.min_series == 0 || series_count < self.min_series {
            self.min_series = series_count;
        }
        if series_count > self.max_series {
            self.max_series = series_count;
        }
        self.total_bytes += size;
        if self.min_bytes == 0 || size < self.min_bytes {
            self.min_bytes = size;
        }
        if size > self.max_bytes {
            self.max_bytes = size;
        }
    }
}
