//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/limits.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::errors::{new_max_query_expression_size_bytes_error, new_max_total_query_length_error};
use super::roundtrip::{
    new_empty_prometheus_response, tenant_ids, Context, HandlerResult, MetricsQueryHandler,
    MetricsQueryMiddleware, MetricsQueryMiddlewareFunc, MetricsQueryRequest, MiddlewareError,
};

pub trait Limits: Send + Sync {
    fn max_query_lookback(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn max_total_query_length(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn max_query_parallelism(&self, _user_id: &str) -> usize {
        14
    }
    fn max_query_expression_size_bytes(&self, _user_id: &str) -> usize {
        0
    }
    fn max_estimated_memory_consumption_per_query(&self, _user_id: &str) -> u64 {
        0
    }
    fn max_cache_freshness(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn query_sharding_total_shards(&self, _user_id: &str) -> usize {
        0
    }
    fn query_sharding_max_sharded_queries(&self, _user_id: &str) -> usize {
        0
    }
    fn query_sharding_max_regexp_size_bytes(&self, _user_id: &str) -> usize {
        0
    }
    fn cardinality_sharding_max_sharded_queries(&self, _user_id: &str) -> usize {
        0
    }
    fn compactor_split_and_merge_shards(&self, _user_id: &str) -> usize {
        0
    }
    fn compactor_blocks_retention_period(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn out_of_order_time_window(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn native_histograms_ingestion_enabled(&self, _user_id: &str) -> bool {
        false
    }
    fn results_cache_ttl(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn results_cache_ttl_for_out_of_order_time_window(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn results_cache_ttl_for_cardinality_query(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn results_cache_ttl_for_labels_query(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn results_cache_ttl_for_errors(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn results_cache_for_unaligned_query_enabled(&self, _user_id: &str) -> bool {
        false
    }
    fn enabled_promql_experimental_functions(&self, _user_id: &str) -> Vec<String> {
        Vec::new()
    }
    fn enabled_promql_binop_fill_modifiers(&self, _user_id: &str) -> Vec<String> {
        Vec::new()
    }
    fn prom2_range_compat(&self, _user_id: &str) -> bool {
        false
    }
    fn align_queries_with_step(&self, _user_id: &str) -> bool {
        false
    }
    fn query_ingesters_within(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
    fn ingest_storage_read_consistency(&self, _user_id: &str) -> String {
        String::new()
    }
    fn subquery_spin_off_enabled(&self, _user_id: &str) -> bool {
        false
    }
    fn labels_query_optimizer_enabled(&self, _user_id: &str) -> bool {
        false
    }
}

pub fn smallest_positive_non_zero_duration(values: &[Duration]) -> Duration {
    let mut smallest = Duration::ZERO;
    for value in values.iter().copied() {
        if !value.is_zero() && (smallest.is_zero() || value < smallest) {
            smallest = value;
        }
    }
    smallest
}

pub fn smallest_positive_non_zero_int<'a>(values: impl Iterator<Item = &'a usize>) -> usize {
    let mut smallest = 0;
    for value in values.copied() {
        if value > 0 && (smallest == 0 || value < smallest) {
            smallest = value;
        }
    }
    smallest
}

pub fn largest_positive_non_zero_duration<'a>(
    values: impl Iterator<Item = &'a Duration>,
) -> Duration {
    values
        .copied()
        .filter(|value| !value.is_zero())
        .max()
        .unwrap_or(Duration::ZERO)
}

pub fn all_true_per_tenant(tenant_ids: &[String], f: impl Fn(&str) -> bool) -> bool {
    tenant_ids.iter().all(|tenant| f(tenant))
}

pub fn new_limits_middleware(limits: Arc<dyn Limits>) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(LimitsMiddleware {
            limits: limits.clone(),
            next,
        })
    })))
}

struct LimitsMiddleware {
    limits: Arc<dyn Limits>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl MetricsQueryHandler for LimitsMiddleware {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        let tenant_ids = tenant_ids(ctx)?;
        let lookbacks: Vec<Duration> = tenant_ids
            .iter()
            .map(|tenant| self.limits.max_query_lookback(tenant))
            .collect();
        let retentions: Vec<Duration> = tenant_ids
            .iter()
            .map(|tenant| self.limits.compactor_blocks_retention_period(tenant))
            .collect();
        let max_lookback = smallest_positive_non_zero_duration(&lookbacks);
        let blocks_retention = largest_positive_non_zero_duration(retentions.iter());
        let max_lookback = smallest_positive_non_zero_duration(&[max_lookback, blocks_retention]);

        let mut request = req.clone();
        if !max_lookback.is_zero() {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            let min_start = now_ms - max_lookback.as_millis() as i64;
            if request.get_end() < min_start {
                return Ok(new_empty_prometheus_response());
            }
            if request.get_start() < min_start {
                request = request.with_start_end(min_start, request.get_end())?;
            }
        }

        let max_size = tenant_ids
            .iter()
            .map(|tenant| self.limits.max_query_expression_size_bytes(tenant))
            .filter(|size| *size > 0)
            .min()
            .unwrap_or(0);
        if max_size > 0 {
            let query_size = request.get_query().len();
            if query_size > max_size {
                return Err(MiddlewareError::from_api(
                    new_max_query_expression_size_bytes_error(query_size, max_size),
                ));
            }
        }

        let max_query_length = smallest_positive_non_zero_duration(
            &tenant_ids
                .iter()
                .map(|tenant| self.limits.max_total_query_length(tenant))
                .collect::<Vec<_>>(),
        );
        if !max_query_length.is_zero() {
            let (mut min_t, mut max_t) = (request.get_start(), request.get_end());
            if min_t == max_t {
                min_t = request.get_min_t();
                max_t = request.get_max_t();
            }
            let query_len = max_t.saturating_sub(min_t);
            if query_len > max_query_length.as_millis() as i64 {
                return Err(MiddlewareError::from_api(new_max_total_query_length_error(
                    Duration::from_millis(query_len as u64),
                    max_query_length,
                )));
            }
        }

        self.next.do_req(ctx, &request)
    }
}

#[derive(Clone, Debug, Default)]
pub struct MockLimits {
    pub max_query_lookback: Duration,
    pub max_query_length: Duration,
    pub max_total_query_length: Duration,
    pub max_query_expression_size_bytes: usize,
    pub max_estimated_memory_consumption_per_query: u64,
    pub max_cache_freshness: Duration,
    pub max_query_parallelism: usize,
    pub max_sharded_queries: usize,
    pub cardinality_max_sharded_queries: usize,
    pub max_regexp_size_bytes: usize,
    pub total_shards: usize,
    pub compactor_shards: usize,
    pub compactor_blocks_retention_period: Duration,
    pub out_of_order_time_window: Duration,
    pub native_histograms_ingestion_enabled: bool,
    pub results_cache_ttl: Duration,
    pub results_cache_out_of_order_window_ttl: Duration,
    pub results_cache_ttl_for_cardinality_query: Duration,
    pub results_cache_ttl_for_labels_query: Duration,
    pub results_cache_ttl_for_errors: Duration,
    pub results_cache_for_unaligned_query_enabled: bool,
    pub enabled_promql_experimental_functions: Vec<String>,
    pub enabled_promql_binop_fill_modifiers: Vec<String>,
    pub prom2_range_compat: bool,
    pub align_queries_with_step: bool,
    pub query_ingesters_within: Duration,
    pub ingest_storage_read_consistency: String,
    pub subquery_spin_off_enabled: bool,
    pub labels_query_optimizer_enabled: bool,
}

impl Limits for MockLimits {
    fn max_query_lookback(&self, _: &str) -> Duration {
        self.max_query_lookback
    }
    fn max_total_query_length(&self, _: &str) -> Duration {
        if self.max_total_query_length.is_zero() {
            self.max_query_length
        } else {
            self.max_total_query_length
        }
    }
    fn max_query_parallelism(&self, _: &str) -> usize {
        if self.max_query_parallelism == 0 {
            14
        } else {
            self.max_query_parallelism
        }
    }
    fn max_query_expression_size_bytes(&self, _: &str) -> usize {
        self.max_query_expression_size_bytes
    }
    fn max_estimated_memory_consumption_per_query(&self, _: &str) -> u64 {
        self.max_estimated_memory_consumption_per_query
    }
    fn max_cache_freshness(&self, _: &str) -> Duration {
        self.max_cache_freshness
    }
    fn query_sharding_total_shards(&self, _: &str) -> usize {
        self.total_shards
    }
    fn query_sharding_max_sharded_queries(&self, _: &str) -> usize {
        self.max_sharded_queries
    }
    fn query_sharding_max_regexp_size_bytes(&self, _: &str) -> usize {
        self.max_regexp_size_bytes
    }
    fn cardinality_sharding_max_sharded_queries(&self, _: &str) -> usize {
        self.cardinality_max_sharded_queries
    }
    fn compactor_split_and_merge_shards(&self, _: &str) -> usize {
        self.compactor_shards
    }
    fn compactor_blocks_retention_period(&self, _: &str) -> Duration {
        self.compactor_blocks_retention_period
    }
    fn out_of_order_time_window(&self, _: &str) -> Duration {
        self.out_of_order_time_window
    }
    fn native_histograms_ingestion_enabled(&self, _: &str) -> bool {
        self.native_histograms_ingestion_enabled
    }
    fn results_cache_ttl(&self, _: &str) -> Duration {
        self.results_cache_ttl
    }
    fn results_cache_ttl_for_out_of_order_time_window(&self, _: &str) -> Duration {
        self.results_cache_out_of_order_window_ttl
    }
    fn results_cache_ttl_for_cardinality_query(&self, _: &str) -> Duration {
        self.results_cache_ttl_for_cardinality_query
    }
    fn results_cache_ttl_for_labels_query(&self, _: &str) -> Duration {
        self.results_cache_ttl_for_labels_query
    }
    fn results_cache_ttl_for_errors(&self, _: &str) -> Duration {
        self.results_cache_ttl_for_errors
    }
    fn results_cache_for_unaligned_query_enabled(&self, _: &str) -> bool {
        self.results_cache_for_unaligned_query_enabled
    }
    fn enabled_promql_experimental_functions(&self, _: &str) -> Vec<String> {
        self.enabled_promql_experimental_functions.clone()
    }
    fn enabled_promql_binop_fill_modifiers(&self, _: &str) -> Vec<String> {
        self.enabled_promql_binop_fill_modifiers.clone()
    }
    fn prom2_range_compat(&self, _: &str) -> bool {
        self.prom2_range_compat
    }
    fn align_queries_with_step(&self, _: &str) -> bool {
        self.align_queries_with_step
    }
    fn query_ingesters_within(&self, _: &str) -> Duration {
        self.query_ingesters_within
    }
    fn ingest_storage_read_consistency(&self, _: &str) -> String {
        self.ingest_storage_read_consistency.clone()
    }
    fn subquery_spin_off_enabled(&self, _: &str) -> bool {
        self.subquery_spin_off_enabled
    }
    fn labels_query_optimizer_enabled(&self, _: &str) -> bool {
        self.labels_query_optimizer_enabled
    }
}

#[derive(Clone, Debug, Default)]
pub struct MultiTenantMockLimits {
    pub by_tenant: HashMap<String, MockLimits>,
}

impl MultiTenantMockLimits {
    fn get(&self, user_id: &str) -> &MockLimits {
        static EMPTY: std::sync::OnceLock<MockLimits> = std::sync::OnceLock::new();
        self.by_tenant
            .get(user_id)
            .unwrap_or_else(|| EMPTY.get_or_init(MockLimits::default))
    }
}

macro_rules! delegate_limits {
    ($($name:ident -> $ret:ty),* $(,)?) => {
        impl Limits for MultiTenantMockLimits {
            $(fn $name(&self, user_id: &str) -> $ret { self.get(user_id).$name(user_id) })*
        }
    };
}

delegate_limits!(
    max_query_lookback -> Duration,
    max_total_query_length -> Duration,
    max_query_parallelism -> usize,
    max_query_expression_size_bytes -> usize,
    max_estimated_memory_consumption_per_query -> u64,
    max_cache_freshness -> Duration,
    query_sharding_total_shards -> usize,
    query_sharding_max_sharded_queries -> usize,
    query_sharding_max_regexp_size_bytes -> usize,
    cardinality_sharding_max_sharded_queries -> usize,
    compactor_split_and_merge_shards -> usize,
    compactor_blocks_retention_period -> Duration,
    out_of_order_time_window -> Duration,
    native_histograms_ingestion_enabled -> bool,
    results_cache_ttl -> Duration,
    results_cache_ttl_for_out_of_order_time_window -> Duration,
    results_cache_ttl_for_cardinality_query -> Duration,
    results_cache_ttl_for_labels_query -> Duration,
    results_cache_ttl_for_errors -> Duration,
    results_cache_for_unaligned_query_enabled -> bool,
    prom2_range_compat -> bool,
    align_queries_with_step -> bool,
    query_ingesters_within -> Duration,
    subquery_spin_off_enabled -> bool,
    labels_query_optimizer_enabled -> bool,
    enabled_promql_experimental_functions -> Vec<String>,
    enabled_promql_binop_fill_modifiers -> Vec<String>,
    ingest_storage_read_consistency -> String,
);

pub fn context_with_request_hints(ctx: &Context, hints: super::model_extra::Hints) -> Context {
    let mut clone = ctx.clone();
    clone.request_hints = Some(hints);
    clone
}

pub fn request_hints_from_context(ctx: &Context) -> Option<super::model_extra::Hints> {
    ctx.request_hints.clone()
}

pub fn context_with_parallelism_limiter(
    ctx: &Context,
    limiter: Arc<ParallelismLimiter>,
) -> Context {
    ctx.clone().with_value("parallelism_limiter", limiter)
}

pub fn parallelism_limiter_from_context(ctx: &Context) -> Option<Arc<ParallelismLimiter>> {
    ctx.value::<Arc<ParallelismLimiter>>("parallelism_limiter")
        .map(|limiter| Arc::clone(&*limiter))
}

pub struct ParallelismLimiter {
    permits: tokio::sync::Semaphore,
    max_parallelism: usize,
}

impl ParallelismLimiter {
    pub fn new(max_parallelism: usize) -> Self {
        Self {
            permits: tokio::sync::Semaphore::new(
                max_parallelism.min(tokio::sync::Semaphore::MAX_PERMITS),
            ),
            max_parallelism,
        }
    }

    pub fn max_parallelism(&self) -> usize {
        self.max_parallelism
    }

    pub async fn begin_request(&self) -> Result<tokio::sync::SemaphorePermit<'_>, MiddlewareError> {
        self.permits
            .acquire()
            .await
            .map_err(|_| MiddlewareError::from("could not acquire work: context canceled"))
    }
}
