//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/cardinality_estimation.go

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use mimir_promql::labels::MatchType;
use mimir_promql::Expr;
use mimir_proto::streamingpromqlpb::sharding::SelectorCardinalityStatistics;

use super::astmapper::SHARD_LABEL;
use crate::caching::{Backend, CacheKeyGenerator, InMemoryCache};
use crate::operators::selectors::compute_queried_time_range;
use crate::planning::core::subquery_children_time_range_with_offset_ms;
use crate::types::{LabelMatcher, QueryTimeRange};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StatsLabelMatcher {
    pub name: String,
    pub value: String,
    pub match_type: MatchType,
}

impl StatsLabelMatcher {
    pub fn new(name: impl Into<String>, value: impl Into<String>, match_type: MatchType) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
            match_type,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectorCardinality {
    pub matchers: Vec<StatsLabelMatcher>,
    pub min_t: i64,
    pub max_t: i64,
    pub series_count: u64,
}

/// Go `streamingpromql.CardinalityEstimationMetrics` / `NewCardinalityEstimationMetrics`
/// (pkg/streamingpromql/config.go).
#[derive(Clone)]
pub struct CardinalityEstimationMetrics {
    keys_per_query: mimir_common::native_histogram::HistogramVec,
    keys_per_query_bytes: mimir_common::native_histogram::HistogramVec,
    key_size: mimir_common::native_histogram::HistogramVec,
    read_cache_keys_per_query: Arc<mimir_common::native_histogram::Histogram>,
    read_cache_keys_per_query_bytes: Arc<mimir_common::native_histogram::Histogram>,
    read_cache_key_size: Arc<mimir_common::native_histogram::Histogram>,
    seen_cache_keys_per_query: Arc<mimir_common::native_histogram::Histogram>,
    seen_cache_keys_per_query_bytes: Arc<mimir_common::native_histogram::Histogram>,
    seen_cache_key_size: Arc<mimir_common::native_histogram::Histogram>,
    write_cache_keys_per_query: Arc<mimir_common::native_histogram::Histogram>,
    write_cache_keys_per_query_bytes: Arc<mimir_common::native_histogram::Histogram>,
    write_cache_key_size: Arc<mimir_common::native_histogram::Histogram>,
    lookups_hit: prometheus::Counter,
    lookups_total_miss: prometheus::Counter,
    lookups_partial_miss: prometheus::Counter,
}

pub type CardinalityEstimationPrometheusMetrics = CardinalityEstimationMetrics;

impl std::fmt::Debug for CardinalityEstimationMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CardinalityEstimationMetrics")
    }
}

/// The observations of one of the per-query or per-key histograms, by operation.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct HistogramObservations {
    pub count: u64,
    pub sum: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CardinalityEstimationHistogram {
    KeysPerQuery,
    KeysPerQueryBytes,
    KeySize,
}

impl CardinalityEstimationMetrics {
    pub fn new(registry: &prometheus::Registry) -> prometheus::Result<Self> {
        use mimir_common::native_histogram::{HistogramOpts, HistogramVec};
        let vec = |name: &str, help: &str| -> prometheus::Result<HistogramVec> {
            let v = HistogramVec::new(
                HistogramOpts::new(name, help).native(1.1, 0, Duration::ZERO),
                &["operation"],
            )?;
            registry.register(Box::new(v.clone()))?;
            Ok(v)
        };
        let keys_per_query = vec(
            "cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query",
            "Number of cardinality estimation cache keys held in memory per query to estimate or store cardinality.",
        )?;
        let keys_per_query_bytes = vec(
            "cortex_mimir_query_engine_cardinality_estimation_cache_keys_per_query_bytes",
            "Total bytes of cardinality estimation cache keys held in memory per query to estimate or store cardinality.",
        )?;
        let key_size = vec(
            "cortex_mimir_query_engine_cardinality_estimation_cache_key_size_bytes",
            "Size in bytes of each cardinality estimation cache key held in memory to estimate or store cardinality.",
        )?;
        let lookups = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "cortex_mimir_query_engine_cardinality_estimation_lookups_total",
                "Total number of query requests where an attempt was made to estimate cardinality from the cardinality cache, by outcome.",
            ),
            &["outcome"],
        )?;
        registry.register(Box::new(lookups.clone()))?;
        Ok(Self {
            read_cache_keys_per_query: keys_per_query.with_label_values(&["read"]),
            read_cache_keys_per_query_bytes: keys_per_query_bytes.with_label_values(&["read"]),
            read_cache_key_size: key_size.with_label_values(&["read"]),
            seen_cache_keys_per_query: keys_per_query.with_label_values(&["seen"]),
            seen_cache_keys_per_query_bytes: keys_per_query_bytes.with_label_values(&["seen"]),
            seen_cache_key_size: key_size.with_label_values(&["seen"]),
            write_cache_keys_per_query: keys_per_query.with_label_values(&["write"]),
            write_cache_keys_per_query_bytes: keys_per_query_bytes.with_label_values(&["write"]),
            write_cache_key_size: key_size.with_label_values(&["write"]),
            lookups_hit: lookups.with_label_values(&["hit"]),
            lookups_total_miss: lookups.with_label_values(&["total_miss"]),
            lookups_partial_miss: lookups.with_label_values(&["partial_miss"]),
            keys_per_query,
            keys_per_query_bytes,
            key_size,
        })
    }

    pub fn lookups_hit(&self) -> u64 {
        self.lookups_hit.get() as u64
    }

    pub fn lookups_total_miss(&self) -> u64 {
        self.lookups_total_miss.get() as u64
    }

    pub fn lookups_partial_miss(&self) -> u64 {
        self.lookups_partial_miss.get() as u64
    }

    /// The count and sum of `histogram` for `operation` ("read", "seen" or "write").
    pub fn observations(
        &self,
        histogram: CardinalityEstimationHistogram,
        operation: &str,
    ) -> HistogramObservations {
        use prometheus::core::Collector;
        let vec = match histogram {
            CardinalityEstimationHistogram::KeysPerQuery => &self.keys_per_query,
            CardinalityEstimationHistogram::KeysPerQueryBytes => &self.keys_per_query_bytes,
            CardinalityEstimationHistogram::KeySize => &self.key_size,
        };
        for family in vec.collect() {
            for metric in family.get_metric() {
                if metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "operation" && label.get_value() == operation)
                {
                    let h = metric.get_histogram();
                    return HistogramObservations {
                        count: h.get_sample_count(),
                        sum: h.get_sample_sum(),
                    };
                }
            }
        }
        HistogramObservations::default()
    }
}

impl Default for CardinalityEstimationMetrics {
    fn default() -> Self {
        Self::new(&prometheus::Registry::new())
            .expect("cardinality estimation metrics on a new registry")
    }
}

/// Go `streamingpromql.NewCardinalityEstimationMetrics`.
pub fn new_cardinality_estimation_metrics(
    registry: &prometheus::Registry,
) -> prometheus::Result<CardinalityEstimationMetrics> {
    CardinalityEstimationMetrics::new(registry)
}

/// Go `streamingpromql.CardinalityEstimationConfig`. `prefix_context` is what the request's
/// cache prefix generator is evaluated against (Go: the request context).
#[derive(Clone)]
pub struct CardinalityEstimationConfig {
    pub backend: Arc<dyn Backend>,
    pub cache_key_generator: CacheKeyGenerator,
    pub metrics: CardinalityEstimationMetrics,
    pub prefix_context: Option<String>,
    pub bucket_size: Duration,
    pub ttl: Duration,
    pub max_buckets_read_per_selector: i64,
    pub estimate_update_threshold: f64,
    pub use_cryptographic_hash: bool,
}

impl std::fmt::Debug for CardinalityEstimationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CardinalityEstimationConfig")
            .field("bucket_size", &self.bucket_size)
            .field("ttl", &self.ttl)
            .field(
                "max_buckets_read_per_selector",
                &self.max_buckets_read_per_selector,
            )
            .field("estimate_update_threshold", &self.estimate_update_threshold)
            .field("use_cryptographic_hash", &self.use_cryptographic_hash)
            .finish()
    }
}

/// The -querier.mimir-query-engine.cardinality-estimation.* flag defaults.
pub const DEFAULT_CARDINALITY_ESTIMATION_BUCKET_SIZE: Duration = Duration::from_secs(4 * 60 * 60);
pub const DEFAULT_CARDINALITY_ESTIMATION_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);
pub const DEFAULT_CARDINALITY_ESTIMATION_MAX_BUCKETS_READ_PER_SELECTOR: i64 = 168;
pub const DEFAULT_CARDINALITY_ESTIMATION_ESTIMATE_UPDATE_THRESHOLD: f64 = 0.1;

impl Default for CardinalityEstimationConfig {
    fn default() -> Self {
        Self {
            backend: Arc::new(InMemoryCache::new()),
            cache_key_generator: CacheKeyGenerator::new(None, None, false),
            metrics: CardinalityEstimationMetrics::default(),
            prefix_context: None,
            bucket_size: DEFAULT_CARDINALITY_ESTIMATION_BUCKET_SIZE,
            ttl: DEFAULT_CARDINALITY_ESTIMATION_TTL,
            max_buckets_read_per_selector:
                DEFAULT_CARDINALITY_ESTIMATION_MAX_BUCKETS_READ_PER_SELECTOR,
            estimate_update_threshold: DEFAULT_CARDINALITY_ESTIMATION_ESTIMATE_UPDATE_THRESHOLD,
            use_cryptographic_hash: false,
        }
    }
}

impl CardinalityEstimationConfig {
    /// Go `CardinalityEstimationConfig.ConfigureCache`: cache entries are written through
    /// `backend`, keyed with the "SC" item type prefix (version 2 with the cryptographic hash).
    pub fn configure_cache(
        &mut self,
        backend: Arc<dyn Backend>,
        cache_prefix_generator: Arc<dyn crate::caching::PrefixGenerator + Send + Sync>,
    ) {
        self.backend = backend;
        let version = if self.use_cryptographic_hash { 2 } else { 1 };
        self.cache_key_generator = CacheKeyGenerator::new(
            Some(crate::caching::versioning_and_item_type_prefix_generator(
                "SC", version,
            )),
            Some(cache_prefix_generator),
            self.use_cryptographic_hash,
        );
    }

    /// Go `CardinalityEstimationConfig.Validate`.
    pub fn validate(&self) -> Result<(), String> {
        if self.bucket_size < Duration::from_millis(1) {
            return Err("cardinality estimation bucket size must be at least 1ms".into());
        }
        if self.ttl.is_zero() {
            return Err("cardinality estimation TTL must be greater than zero".into());
        }
        if self.max_buckets_read_per_selector <= 0 {
            return Err(
                "cardinality estimation max buckets read per selector must be greater than zero"
                    .into(),
            );
        }
        if self.estimate_update_threshold < 0.0 {
            return Err("cardinality estimation update threshold must not be negative".into());
        }
        Ok(())
    }

    /// The configuration for one request, whose cache keys use `prefix_context`.
    pub fn for_request(&self, prefix_context: impl Into<String>) -> Self {
        Self {
            prefix_context: Some(prefix_context.into()),
            ..self.clone()
        }
    }
}

pub trait CardinalityEstimator {
    fn estimate_series_count(
        &mut self,
        original_expression: &str,
        expr: &Expr,
        time_range: QueryTimeRange,
        lookback_delta: Duration,
        query_stats: &mut QueryCardinalityStats,
    ) -> Result<Option<u64>, String>;
}

#[derive(Clone, Debug, Default)]
pub struct QueryCardinalityStats {
    pub estimated_selector_cardinalities: Vec<SelectorCardinality>,
    pub estimated_series_count: u64,
}

#[derive(Clone, Debug)]
pub struct CacheKey {
    pub plain: Option<Vec<u8>>,
    pub hashed: String,
    pub bucket_min_t: i64,
    pub bucket_max_t: i64,
}

impl CacheKey {
    pub fn size(&self) -> usize {
        self.plain.as_ref().map_or(0, Vec::len) + self.hashed.len()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectorTimeRange {
    pub matchers: Vec<LabelMatcher>,
    pub min_t: i64,
    pub max_t: i64,
}

pub fn selector_string(matchers: &[LabelMatcher]) -> String {
    let mut strs: Vec<String> = matchers.iter().map(ToString::to_string).collect();
    strs.sort();
    strs.join(",")
}

pub fn selector_string_without_sharding_matcher(
    matchers: &[StatsLabelMatcher],
) -> (String, String) {
    let mut strs = Vec::new();
    let mut shard = String::new();
    for m in matchers {
        if m.name == SHARD_LABEL {
            shard = m.value.clone();
            continue;
        }
        let matcher = LabelMatcher::new(m.match_type, m.name.clone(), m.value.clone());
        if let Ok(matcher) = matcher {
            strs.push(matcher.to_string());
        } else {
            strs.push(format!("{}{}{:?}", m.name, m.match_type, m.value));
        }
    }
    strs.sort();
    (strs.join(","), shard)
}

pub fn to_stats_matchers(matchers: &[LabelMatcher]) -> Vec<StatsLabelMatcher> {
    matchers
        .iter()
        .map(|m| StatsLabelMatcher {
            name: m.name.clone(),
            value: m.value.clone(),
            match_type: m.match_type,
        })
        .collect()
}

fn ms(duration: Duration) -> i64 {
    duration.as_millis() as i64
}

pub fn collect_selector_time_ranges(
    expr: &Expr,
    time_range: QueryTimeRange,
    lookback_delta: Duration,
) -> Vec<SelectorTimeRange> {
    let mut out = Vec::new();
    visit(expr, time_range, lookback_delta, &mut out);
    out
}

fn visit(
    node: &Expr,
    tr: QueryTimeRange,
    lookback_delta: Duration,
    out: &mut Vec<SelectorTimeRange>,
) {
    match node {
        Expr::MatrixSelector(ms) => {
            let Expr::VectorSelector(vs) = ms.vector_selector.as_ref() else {
                return;
            };
            let lookback = if vs.anchored || vs.smoothed {
                lookback_delta
            } else {
                Duration::ZERO
            };
            let (min_t, max_t) = compute_queried_time_range(
                tr,
                vs.timestamp,
                ms.range_ns / 1_000_000,
                vs.original_offset_ns / 1_000_000,
                lookback.as_millis() as i64,
                vs.anchored,
                vs.smoothed,
            );
            out.push(SelectorTimeRange {
                matchers: vs.label_matchers.clone(),
                min_t,
                max_t,
            });
        }
        Expr::VectorSelector(vs) => {
            let (min_t, max_t) = compute_queried_time_range(
                tr,
                vs.timestamp,
                0,
                vs.original_offset_ns / 1_000_000,
                lookback_delta.as_millis() as i64,
                false,
                false,
            );
            out.push(SelectorTimeRange {
                matchers: vs.label_matchers.clone(),
                min_t,
                max_t,
            });
        }
        Expr::Subquery(s) => {
            let child_time_range = subquery_children_time_range_with_offset_ms(
                tr,
                Duration::from_nanos(s.range_ns.max(0) as u64),
                Duration::from_nanos(s.step_ns.max(1) as u64),
                s.original_offset_ns / 1_000_000,
                s.timestamp,
            );
            visit(&s.expr, child_time_range, lookback_delta, out);
        }
        _ => {
            for child in node.children() {
                visit(&child, tr, lookback_delta, out);
            }
        }
    }
}

fn fnv64a(data: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

pub fn selector_cardinality_cache_keys(
    cfg: &CardinalityEstimationConfig,
    original_expression: &str,
    canonical_selector: &str,
    min_t: i64,
    max_t: i64,
    limit_bucket_count: bool,
) -> Result<Vec<CacheKey>, String> {
    let bucket_ms = ms(cfg.bucket_size);
    if bucket_ms <= 0 {
        return Err("cardinality estimation bucket size must be positive".to_string());
    }
    let offset = (fnv64a(original_expression.as_bytes()) % bucket_ms as u64) as i64;

    let first_bucket = (min_t + offset) / bucket_ms;
    let last_bucket = (max_t + offset) / bucket_ms;
    if last_bucket < first_bucket {
        return Ok(Vec::new());
    }

    let desired_bucket_count = last_bucket - first_bucket + 1;
    let max_buckets = cfg.max_buckets_read_per_selector;
    let need_to_apply_limit = limit_bucket_count && desired_bucket_count > max_buckets;
    let output_bucket_count = if need_to_apply_limit {
        max_buckets
    } else {
        desired_bucket_count
    };

    let mut keys = Vec::with_capacity(output_bucket_count.max(0) as usize);
    for i in 0..output_bucket_count {
        let mut bucket_index = first_bucket + i;
        if need_to_apply_limit {
            bucket_index =
                first_bucket + (i * desired_bucket_count * 2 + max_buckets) / (max_buckets * 2);
        }

        let bucket_min_t = bucket_index * bucket_ms - offset;
        let bucket_max_t = bucket_min_t + bucket_ms - 1;
        keys.push(selector_cardinality_cache_key(
            cfg,
            original_expression,
            canonical_selector,
            bucket_index,
            bucket_min_t,
            bucket_max_t,
        )?);
    }
    Ok(keys)
}

pub fn selector_cardinality_cache_key(
    cfg: &CardinalityEstimationConfig,
    original_expression: &str,
    canonical_selector: &str,
    bucket_index: i64,
    bucket_min_t: i64,
    bucket_max_t: i64,
) -> Result<CacheKey, String> {
    let mut suffix = Vec::new();
    for (idx, part) in [
        original_expression.as_bytes(),
        canonical_selector.as_bytes(),
        ms(cfg.bucket_size).to_string().as_bytes(),
        bucket_index.to_string().as_bytes(),
    ]
    .iter()
    .enumerate()
    {
        if idx > 0 {
            suffix.push(b':');
        }
        suffix.extend_from_slice(part);
    }

    let (mut plain, hashed) = cfg
        .cache_key_generator
        .compute_cache_key(cfg.prefix_context.as_deref(), &suffix)?;
    if cfg.use_cryptographic_hash {
        plain = Vec::new();
    }
    Ok(CacheKey {
        plain: if cfg.use_cryptographic_hash {
            None
        } else {
            Some(plain)
        },
        hashed,
        bucket_min_t,
        bucket_max_t,
    })
}

/// Cardinality estimator backed by the request hints populated by the
/// cardinality-estimation middleware.
#[derive(Clone, Copy, Debug, Default)]
pub struct RequestHintsCardinalityEstimator;

impl RequestHintsCardinalityEstimator {
    pub fn new() -> Self {
        Self
    }

    pub fn estimate_series_count(
        &self,
        estimate: Option<u64>,
        _expr: &Expr,
        _time_range: QueryTimeRange,
        _lookback_delta: Duration,
    ) -> Option<u64> {
        estimate
    }
}

#[derive(Clone, Debug)]
pub struct CacheCardinalityEstimator {
    pub cfg: CardinalityEstimationConfig,
}

impl CacheCardinalityEstimator {
    pub fn new(cfg: CardinalityEstimationConfig) -> Self {
        Self { cfg }
    }
}

impl CardinalityEstimator for CacheCardinalityEstimator {
    fn estimate_series_count(
        &mut self,
        original_expression: &str,
        expr: &Expr,
        time_range: QueryTimeRange,
        lookback_delta: Duration,
        query_stats: &mut QueryCardinalityStats,
    ) -> Result<Option<u64>, String> {
        let selector_ranges = collect_selector_time_ranges(expr, time_range, lookback_delta);
        if selector_ranges.is_empty() {
            return Ok(None);
        }

        let mut selectors_to_look_up: Vec<(Vec<StatsLabelMatcher>, Vec<CacheKey>)> = Vec::new();
        let mut keys_to_look_up: BTreeSet<String> = BTreeSet::new();
        let mut seen_selectors: BTreeSet<(String, i64, i64)> = BTreeSet::new();
        let mut generated_keys = 0usize;
        let mut generated_key_bytes = 0usize;

        for sr in &selector_ranges {
            let selector = selector_string(&sr.matchers);
            let dedup_key = (selector.clone(), sr.min_t, sr.max_t);
            if seen_selectors.contains(&dedup_key) {
                continue;
            }
            seen_selectors.insert(dedup_key);

            let keys = selector_cardinality_cache_keys(
                &self.cfg,
                original_expression,
                &selector,
                sr.min_t,
                sr.max_t,
                true,
            )?;
            generated_keys += keys.len();
            for key in &keys {
                generated_key_bytes += key.size();
                self.cfg
                    .metrics
                    .read_cache_key_size
                    .observe(key.size() as f64);
                keys_to_look_up.insert(key.hashed.clone());
            }
            selectors_to_look_up.push((to_stats_matchers(&sr.matchers), keys));
        }

        self.cfg
            .metrics
            .read_cache_keys_per_query
            .observe(generated_keys as f64);
        self.cfg
            .metrics
            .read_cache_keys_per_query_bytes
            .observe(generated_key_bytes as f64);

        if keys_to_look_up.is_empty() {
            return Ok(None);
        }

        let keys: Vec<String> = keys_to_look_up.into_iter().collect();
        let cached = self.cfg.backend.get_multi(&keys);
        if cached.is_empty() {
            self.cfg.metrics.lookups_total_miss.inc();
            return Ok(None);
        }

        let mut decoded: HashMap<String, SelectorCardinalityStatistics> = HashMap::new();
        for (key, value) in &cached {
            if let Ok(entry) = prost::Message::decode(value.as_slice()) {
                let entry: SelectorCardinalityStatistics = entry;
                decoded.insert(key.clone(), entry);
            }
        }

        let mut overall_estimate = 0u64;
        let mut saw_all_selectors = true;
        let mut saw_any_selectors = false;
        let mut estimated_selector_cardinalities = Vec::new();

        for (matchers, keys) in &selectors_to_look_up {
            let mut hit_count = 0usize;
            let mut selector_estimate = 0u64;
            for key in keys {
                let Some(entry) = decoded.get(&key.hashed) else {
                    continue;
                };
                if entry.key.as_slice() != key.plain.as_deref().unwrap_or_default() {
                    continue;
                }
                hit_count += 1;
                selector_estimate = selector_estimate.max(entry.cardinality);
                estimated_selector_cardinalities.push(SelectorCardinality {
                    matchers: matchers.clone(),
                    min_t: key.bucket_min_t,
                    max_t: key.bucket_max_t,
                    series_count: entry.cardinality,
                });
            }

            if hit_count == 0 {
                saw_all_selectors = false;
                continue;
            }
            saw_any_selectors = true;
            overall_estimate += selector_estimate;
        }

        // Upstream records the estimated selector cardinalities as it goes, so
        // they remain available even when some selectors are missing from the
        // cache and no overall estimate is produced.
        query_stats.estimated_selector_cardinalities = estimated_selector_cardinalities;

        if !saw_all_selectors {
            if saw_any_selectors {
                self.cfg.metrics.lookups_partial_miss.inc();
            } else {
                self.cfg.metrics.lookups_total_miss.inc();
            }
            return Ok(None);
        }

        self.cfg.metrics.lookups_hit.inc();
        query_stats.estimated_series_count = overall_estimate;
        Ok(Some(overall_estimate))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct BucketedSelector {
    selector: String,
    bucket_min_t: i64,
    bucket_max_t: i64,
}

#[derive(Clone, Debug)]
struct BucketedSelectorCardinality {
    cardinality_by_sharding_factor: BTreeMap<u64, Vec<u64>>,
    unsharded_cardinality: u64,
    cache_key: CacheKey,
}

pub struct CardinalityStoringPostProcessor {
    pub cfg: CardinalityEstimationConfig,
}

impl CardinalityStoringPostProcessor {
    pub fn new(cfg: CardinalityEstimationConfig) -> Self {
        Self { cfg }
    }

    pub fn post_process(
        &mut self,
        original_expression: &str,
        seen_cardinalities: &[SelectorCardinality],
        existing_estimates: &[SelectorCardinality],
    ) -> Result<(), String> {
        if seen_cardinalities.is_empty() {
            return Ok(());
        }

        let seen_groups =
            self.summarise_seen_cardinality(seen_cardinalities, original_expression)?;
        let existing_estimates = self.summarise_existing_estimates(existing_estimates);
        self.write_updated_cache_entries(seen_groups, &existing_estimates)
    }

    fn summarise_seen_cardinality(
        &mut self,
        seen_cardinalities: &[SelectorCardinality],
        original_expression: &str,
    ) -> Result<BTreeMap<BucketedSelector, BucketedSelectorCardinality>, String> {
        let mut seen_groups: BTreeMap<BucketedSelector, BucketedSelectorCardinality> =
            BTreeMap::new();
        let mut unique_key_bytes = 0usize;

        for c in seen_cardinalities {
            let (selector, shard) = selector_string_without_sharding_matcher(&c.matchers);
            let keys = selector_cardinality_cache_keys(
                &self.cfg,
                original_expression,
                &selector,
                c.min_t,
                c.max_t,
                false,
            )?;

            for key in keys {
                let group_key = BucketedSelector {
                    selector: selector.clone(),
                    bucket_min_t: key.bucket_min_t,
                    bucket_max_t: key.bucket_max_t,
                };

                let group = seen_groups.entry(group_key).or_insert_with(|| {
                    unique_key_bytes += key.size();
                    self.cfg
                        .metrics
                        .seen_cache_key_size
                        .observe(key.size() as f64);
                    BucketedSelectorCardinality {
                        cardinality_by_sharding_factor: BTreeMap::new(),
                        unsharded_cardinality: 0,
                        cache_key: key.clone(),
                    }
                });

                if shard.is_empty() {
                    group.unsharded_cardinality = group.unsharded_cardinality.max(c.series_count);
                    continue;
                }

                let (index, shard_count) = parse_shard_id_label_value(&shard)?;
                let entries = group
                    .cardinality_by_sharding_factor
                    .entry(shard_count)
                    .or_insert_with(|| vec![0; shard_count as usize]);
                if let Some(slot) = entries.get_mut(index as usize) {
                    *slot = (*slot).max(c.series_count);
                }
            }
        }

        self.cfg
            .metrics
            .seen_cache_keys_per_query
            .observe(seen_groups.len() as f64);
        self.cfg
            .metrics
            .seen_cache_keys_per_query_bytes
            .observe(unique_key_bytes as f64);
        Ok(seen_groups)
    }

    fn summarise_existing_estimates(
        &self,
        estimated_cardinalities: &[SelectorCardinality],
    ) -> BTreeMap<BucketedSelector, u64> {
        let mut existing = BTreeMap::new();
        for c in estimated_cardinalities {
            let (selector, _) = selector_string_without_sharding_matcher(&c.matchers);
            existing.insert(
                BucketedSelector {
                    selector,
                    bucket_min_t: c.min_t,
                    bucket_max_t: c.max_t,
                },
                c.series_count,
            );
        }
        existing
    }

    fn write_updated_cache_entries(
        &mut self,
        seen_groups: BTreeMap<BucketedSelector, BucketedSelectorCardinality>,
        existing_estimates: &BTreeMap<BucketedSelector, u64>,
    ) -> Result<(), String> {
        let mut entries: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut written_key_bytes = 0usize;

        for (group_key, group) in seen_groups {
            let mut seen_cardinality = group.unsharded_cardinality;
            for cardinality_per_shard in group.cardinality_by_sharding_factor.values() {
                let sum: u64 = cardinality_per_shard.iter().sum();
                seen_cardinality = seen_cardinality.max(sum);
            }

            let existing_key = BucketedSelector {
                selector: group_key.selector.clone(),
                bucket_min_t: group_key.bucket_min_t,
                bucket_max_t: group_key.bucket_max_t,
            };
            let existing_estimate = existing_estimates.get(&existing_key).copied();
            let update_threshold =
                existing_estimate.unwrap_or(0) as f64 * (self.cfg.estimate_update_threshold + 1.0);
            if let Some(existing_estimate) = existing_estimate {
                if seen_cardinality == 0 || (seen_cardinality as f64) < update_threshold {
                    let _ = existing_estimate;
                    continue;
                }
            }

            let entry = SelectorCardinalityStatistics {
                key: group.cache_key.plain.clone().unwrap_or_default(),
                cardinality: seen_cardinality,
            };
            let mut data = Vec::new();
            prost::Message::encode(&entry, &mut data).map_err(|e| e.to_string())?;
            entries.insert(group.cache_key.hashed.clone(), data);
            written_key_bytes += group.cache_key.size();
            self.cfg
                .metrics
                .write_cache_key_size
                .observe(group.cache_key.size() as f64);
        }

        self.cfg
            .metrics
            .write_cache_keys_per_query
            .observe(entries.len() as f64);
        self.cfg
            .metrics
            .write_cache_keys_per_query_bytes
            .observe(written_key_bytes as f64);

        if entries.is_empty() {
            return Ok(());
        }
        self.cfg.backend.set_multi_async(entries, self.cfg.ttl);
        Ok(())
    }
}

fn parse_shard_id_label_value(value: &str) -> Result<(u64, u64), String> {
    let parts: Vec<&str> = value.split('_').collect();
    if parts.len() != 3 || parts[1] != "of" {
        return Err(format!("invalid shard ID: {value:?}"));
    }
    let index: u64 = parts[0]
        .parse()
        .map_err(|e| format!("invalid shard ID: {value:?}: {e}"))?;
    let count: u64 = parts[2]
        .parse()
        .map_err(|e| format!("invalid shard ID: {value:?}: {e}"))?;
    if index == 0 || count == 0 || index > count {
        return Err(format!("invalid shard ID: {value:?}"));
    }
    Ok((index - 1, count))
}

/// Go `setupCardinalityEstimationTest`: an in-memory backend and a configuration using it.
pub fn test_config(
    use_cryptographic_hash: bool,
) -> (Arc<InMemoryCache>, CardinalityEstimationConfig) {
    let backend = Arc::new(InMemoryCache::new());
    let mut cfg = CardinalityEstimationConfig {
        backend: backend.clone(),
        use_cryptographic_hash,
        ..CardinalityEstimationConfig::default()
    };
    cfg.cache_key_generator = CacheKeyGenerator::new(
        Some(crate::caching::static_prefix_generator(
            "non-hashable-prefix:",
        )),
        Some(crate::caching::static_prefix_generator("hashable-prefix:")),
        use_cryptographic_hash,
    );
    (backend, cfg)
}

pub fn write_selector_cardinality_entry(
    cfg: &CardinalityEstimationConfig,
    key: &CacheKey,
    cardinality: u64,
) -> Result<(), String> {
    let entry = SelectorCardinalityStatistics {
        key: key.plain.clone().unwrap_or_default(),
        cardinality,
    };
    let mut data = Vec::new();
    prost::Message::encode(&entry, &mut data).map_err(|e| e.to_string())?;
    let mut entries = BTreeMap::new();
    entries.insert(key.hashed.clone(), data);
    cfg.backend.set_multi_async(entries, cfg.ttl);
    Ok(())
}

pub fn cache_key_plain_for_test(key: &CacheKey) -> Vec<u8> {
    key.plain.clone().unwrap_or_default()
}

pub fn parse_shard_for_test(value: &str) -> Result<(u64, u64), String> {
    parse_shard_id_label_value(value)
}
