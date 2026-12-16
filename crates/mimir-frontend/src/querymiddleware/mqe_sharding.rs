//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/optimization_pass.go,
//! the estimators and post-processor of optimize/ast/sharding/cardinality_estimation.go,
//! pkg/streamingpromql/caching/adaptor.go and caching.TenantPrefixGenerator /
//! labelaccess.CachePrefixGenerator.
//!
//! The pass wraps the query-frontend's QuerySharder like Go does, so it lives with it in this
//! crate.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, CacheContext};
use mimir_promql::labels::MatchType;
use mimir_proto::statspb;
use mimir_streamingpromql::caching::Backend;
use mimir_streamingpromql::optimize::ast::sharding::cardinality_estimation::{
    CacheCardinalityEstimator, CardinalityEstimationConfig, CardinalityEstimator as _,
    CardinalityStoringPostProcessor as SelectorCardinalityStore, QueryCardinalityStats,
    SelectorCardinality, StatsLabelMatcher,
};
use mimir_streamingpromql::query::QueryPostProcessor;

use mimir_promql::{Call, Expr, Expressions};
use mimir_streamingpromql::optimize::ast::sharding::astmapper::{
    avg_function, children_mut, concat_function, contains_spun_off_subquery,
};
use mimir_streamingpromql::planning::core::{
    is_evaluation_root_function_name, subquery_children_time_range_with_offset_ms,
};
use mimir_streamingpromql::planning::{AstOptimizationPass, QueryContext, QueryParameters};
use mimir_streamingpromql::types::QueryTimeRange;

use super::astmapper::embedded::{EmbeddedQuery, Squasher};
use super::querysharding::{QuerySharder, ShardingSquasher};
use crate::v2::frontend::{ApiError, ApiErrorKind, FrontendError};
use crate::v2::remoteexec::RemoteExecutionQueryContext;

/// Go `ConcatSquasher`: squashes sharded legs into a `__sharded_concat__` call.
#[derive(Clone, Copy, Debug, Default)]
pub struct ConcatSquasher;

impl Squasher for ConcatSquasher {
    fn squash(&self, exprs: &[EmbeddedQuery]) -> Result<Expr, String> {
        let mut args = Vec::with_capacity(exprs.len());
        for expr in exprs {
            if expr
                .params
                .as_ref()
                .is_some_and(|params| !params.is_empty())
            {
                return Err(
                    "concatSquasher does not support squashing embedded queries with params"
                        .to_string(),
                );
            }
            args.push(expr.expr.clone());
        }
        Ok(Expr::Call(Box::new(Call {
            func: concat_function(),
            args: Expressions(args),
            pos_range: Default::default(),
        })))
    }

    fn wrap_avg_result(&self, expr: Expr) -> Result<Expr, String> {
        Ok(Expr::Call(Box::new(Call {
            func: avg_function(),
            args: Expressions(vec![expr]),
            pos_range: Default::default(),
        })))
    }
}

/// Go `CardinalityEstimator` choices for the sharding pass.
#[derive(Clone, Debug, Default)]
pub enum CardinalityEstimator {
    #[default]
    None,
    /// Go `NewRequestHintsCardinalityEstimator`: the estimate the cardinality estimation
    /// middleware put in the request hints.
    RequestHints,
    /// Go `NewCacheCardinalityEstimator`: the estimate from the per-selector cardinality cache
    /// written by the cardinality-storing post-processor.
    Cache(Arc<CardinalityEstimation>),
}

/// Go `streamingpromql.CardinalityEstimationConfig` as configured for the query-frontend
/// (`ConfigureCache` with `t.Cfg.Querier.EngineConfig.MimirQueryEngine.CachePrefixGenerator`).
#[derive(Debug)]
pub struct CardinalityEstimation {
    cfg: CardinalityEstimationConfig,
    label_access_control_enabled: bool,
}

impl CardinalityEstimation {
    /// `cfg` has its bucket size, TTL and thresholds set; the cache keys are prefixed like Go's
    /// (`SC@v1:` / `SC@v2:`, then the tenant prefix, with the LBAC policy hash when enabled).
    pub fn new(
        mut cfg: CardinalityEstimationConfig,
        cache: Arc<dyn Cache>,
        label_access_control_enabled: bool,
    ) -> Self {
        cfg.configure_cache(
            Arc::new(CacheAdaptor { inner: cache }),
            Arc::new(|prefix: Option<&str>| {
                prefix
                    .map(str::to_string)
                    .ok_or_else(|| "no org id".to_string())
            }),
        );
        Self {
            cfg,
            label_access_control_enabled,
        }
    }

    pub fn config(&self) -> &CardinalityEstimationConfig {
        &self.cfg
    }

    fn config_for_request(
        &self,
        qctx: &RemoteExecutionQueryContext,
    ) -> Result<CardinalityEstimationConfig, String> {
        Ok(self
            .cfg
            .for_request(cache_prefix(qctx, self.label_access_control_enabled)?))
    }

    /// Go `cacheCardinalityEstimator.EstimateSeriesCount`, recording the estimates in the
    /// request's query stats.
    pub fn estimate_series_count(
        &self,
        qctx: &RemoteExecutionQueryContext,
        original_expression: &str,
        expr: &Expr,
        time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<Option<u64>, String> {
        let mut estimator = CacheCardinalityEstimator::new(self.config_for_request(qctx)?);
        let mut query_stats = QueryCardinalityStats::default();
        let estimate = estimator.estimate_series_count(
            original_expression,
            expr,
            time_range,
            lookback_delta,
            &mut query_stats,
        )?;
        if let Some(stats) = qctx.request.stats() {
            for cardinality in &query_stats.estimated_selector_cardinalities {
                stats
                    .add_estimated_selector_cardinality(to_stats_selector_cardinality(cardinality));
            }
            if let Some(estimate) = estimate {
                stats.add_estimated_series_count(estimate);
            }
        }
        Ok(estimate)
    }
}

/// Go `caching.TenantPrefixGenerator`, wrapped by `labelaccess.CachePrefixGenerator` when label
/// access control is enabled.
fn cache_prefix(
    qctx: &RemoteExecutionQueryContext,
    label_access_control_enabled: bool,
) -> Result<String, String> {
    let mut tenant_ids: Vec<&str> = Vec::new();
    let resolved = tenant_ids_or_bad_data(qctx)?;
    for ids in &resolved {
        tenant_ids.extend(ids.split(mimir_common::tenant::TENANT_IDS_SEPARATOR));
    }
    tenant_ids.sort_unstable();
    tenant_ids.dedup();
    let inner = format!("{}:", mimir_common::tenant::join_tenant_ids(&tenant_ids));
    if !label_access_control_enabled {
        return Ok(inner);
    }
    match crate::labelaccess::tripperware::label_policy_hash_from_context(&qctx.middleware) {
        Some(hash) if !hash.is_empty() => Ok(format!(
            "{hash}{}{inner}",
            crate::labelaccess::LABEL_POLICY_SEPARATOR
        )),
        _ => Ok(inner),
    }
}

/// Go `caching.Adaptor`: the cardinality cache backend over a dskit-style cache client.
struct CacheAdaptor {
    inner: Arc<dyn Cache>,
}

impl Backend for CacheAdaptor {
    fn get_multi(&self, keys: &[String]) -> BTreeMap<String, Vec<u8>> {
        super::tripperware::block_on(self.inner.get_multi(&CacheContext::background(), keys, &[]))
            .into_iter()
            .collect()
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.inner.set_async(key, value, ttl);
    }

    fn set_multi_async(&self, entries: BTreeMap<String, Vec<u8>>, ttl: Duration) {
        self.inner
            .set_multi_async(entries.into_iter().collect(), ttl);
    }
}

/// Go `NewCardinalityStoringPostProcessor`: stores the cardinality of each selector evaluated by
/// a successful query in the per-selector cardinality cache.
pub struct CardinalityStoringPostProcessor {
    estimation: Arc<CardinalityEstimation>,
}

impl CardinalityStoringPostProcessor {
    pub fn new(estimation: Arc<CardinalityEstimation>) -> Self {
        Self { estimation }
    }
}

impl QueryPostProcessor for CardinalityStoringPostProcessor {
    fn post_process(
        &self,
        ctx: Option<&QueryContext>,
        original_expression: &str,
    ) -> Result<(), String> {
        let Some(qctx) = RemoteExecutionQueryContext::from_query_context(ctx) else {
            return Ok(());
        };
        let Some(stats) = qctx.request.stats() else {
            return Ok(());
        };
        let seen = stats.load_seen_selector_cardinalities();
        if seen.is_empty() {
            return Ok(());
        }
        let seen: Vec<SelectorCardinality> =
            seen.iter().map(from_stats_selector_cardinality).collect();
        let existing: Vec<SelectorCardinality> = stats
            .load_estimated_selector_cardinalities()
            .iter()
            .map(from_stats_selector_cardinality)
            .collect();
        SelectorCardinalityStore::new(self.estimation.config_for_request(qctx)?).post_process(
            original_expression,
            &seen,
            &existing,
        )
    }
}

fn match_type_from_stats(match_type: i64) -> MatchType {
    match match_type {
        1 => MatchType::NotEqual,
        2 => MatchType::RegexMatch,
        3 => MatchType::RegexNotMatch,
        _ => MatchType::Equal,
    }
}

fn match_type_to_stats(match_type: MatchType) -> i64 {
    match match_type {
        MatchType::Equal => 0,
        MatchType::NotEqual => 1,
        MatchType::RegexMatch => 2,
        MatchType::RegexNotMatch => 3,
    }
}

fn from_stats_selector_cardinality(sc: &statspb::SelectorCardinality) -> SelectorCardinality {
    SelectorCardinality {
        matchers: sc
            .matchers
            .iter()
            .map(|m| {
                StatsLabelMatcher::new(
                    m.name.clone(),
                    m.value.clone(),
                    match_type_from_stats(m.r#type),
                )
            })
            .collect(),
        min_t: sc.min_t,
        max_t: sc.max_t,
        series_count: sc.series_count,
    }
}

fn to_stats_selector_cardinality(sc: &SelectorCardinality) -> statspb::SelectorCardinality {
    statspb::SelectorCardinality {
        matchers: sc
            .matchers
            .iter()
            .map(|m| statspb::LabelMatcher {
                r#type: match_type_to_stats(m.match_type),
                name: m.name.clone(),
                value: m.value.clone(),
            })
            .collect(),
        min_t: sc.min_t,
        max_t: sc.max_t,
        series_count: sc.series_count,
    }
}

pub struct ShardingOptimizationPass {
    sharder: Arc<QuerySharder>,
    estimator: CardinalityEstimator,
}

impl ShardingOptimizationPass {
    /// `sharder` must use `ShardingSquasher::Concat` and the MQE engine's metrics registry.
    pub fn new(sharder: QuerySharder, estimator: CardinalityEstimator) -> Self {
        Self {
            sharder: Arc::new(sharder.with_squasher(ShardingSquasher::Concat)),
            estimator,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn shard(
        &self,
        qctx: &RemoteExecutionQueryContext,
        tenant_ids: &[String],
        original_expression: &str,
        expr: Expr,
        time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<Expr, String> {
        let requested_shard_count = qctx.options.total_shards.max(0) as usize;
        let mut total_queries = 1i32;
        let series_count = match &self.estimator {
            CardinalityEstimator::None => None,
            CardinalityEstimator::RequestHints => qctx
                .hints
                .as_ref()
                .and_then(|hints| hints.estimated_series_count.as_ref())
                .map(|estimate| estimate.estimated_series_count),
            CardinalityEstimator::Cache(estimation) => estimation.estimate_series_count(
                qctx,
                original_expression,
                &expr,
                time_range,
                lookback_delta,
            )?,
        };
        if let Some(hints) = &qctx.hints {
            if hints.total_queries > 0 {
                total_queries = hints.total_queries;
            }
        }
        let sharded = self
            .sharder
            .shard(
                &qctx.middleware,
                tenant_ids,
                &expr,
                requested_shard_count,
                series_count,
                total_queries,
            )
            .map_err(|err| record_middleware_error(qctx, err))?;
        Ok(sharded.unwrap_or(expr))
    }

    #[allow(clippy::too_many_arguments)]
    fn shard_evaluation_roots(
        &self,
        qctx: &RemoteExecutionQueryContext,
        tenant_ids: &[String],
        original_expression: &str,
        expr: &mut Expr,
        time_range: QueryTimeRange,
        lookback_delta: Duration,
        found: &mut bool,
    ) -> Result<(), String> {
        if let Expr::Call(call) = expr {
            if is_evaluation_root_function_name(&call.func.name) {
                *found = true;
                if let Some(inner) = call.args.0.first_mut() {
                    let child = std::mem::replace(inner, placeholder());
                    *inner = self.shard(
                        qctx,
                        tenant_ids,
                        original_expression,
                        child,
                        time_range,
                        lookback_delta,
                    )?;
                }
                return Ok(());
            }
        }
        let children_time_range = match expr {
            Expr::Subquery(s) => subquery_children_time_range_with_offset_ms(
                time_range,
                Duration::from_nanos(s.range_ns.max(0) as u64),
                Duration::from_nanos(s.step_ns.max(0) as u64),
                s.original_offset_ns / 1_000_000,
                s.timestamp,
            ),
            _ => time_range,
        };
        for child in children_mut(expr) {
            self.shard_evaluation_roots(
                qctx,
                tenant_ids,
                original_expression,
                child,
                children_time_range,
                lookback_delta,
                found,
            )?;
        }
        Ok(())
    }
}

fn placeholder() -> Expr {
    Expr::NumberLiteral(mimir_promql::NumberLiteral {
        val: 0.0,
        duration: false,
        pos_range: Default::default(),
    })
}

fn record_middleware_error(
    qctx: &RemoteExecutionQueryContext,
    err: super::roundtrip::MiddlewareError,
) -> String {
    match err.api_error {
        Some(api) => {
            let kind = api_error_kind(api.error_type);
            qctx.record_error(FrontendError::Api(ApiError::new(kind, api.message)))
                .to_string()
        }
        None => err.message,
    }
}

pub(crate) fn api_error_kind(t: super::roundtrip::APIErrorType) -> ApiErrorKind {
    use super::roundtrip::APIErrorType as T;
    match t {
        T::None => ApiErrorKind::None,
        T::Timeout => ApiErrorKind::Timeout,
        T::Canceled => ApiErrorKind::Canceled,
        T::Exec => ApiErrorKind::Exec,
        T::BadData => ApiErrorKind::BadData,
        T::Internal => ApiErrorKind::Internal,
        T::Unavailable => ApiErrorKind::Unavailable,
        T::NotFound => ApiErrorKind::NotFound,
        T::TooManyRequests => ApiErrorKind::TooManyRequests,
        T::TooLargeEntry => ApiErrorKind::TooLargeEntry,
        T::NotAcceptable => ApiErrorKind::NotAcceptable,
        T::CostLimit => ApiErrorKind::CostLimit,
    }
}

pub(crate) fn tenant_ids_or_bad_data(
    qctx: &RemoteExecutionQueryContext,
) -> Result<Vec<String>, String> {
    match crate::v2::frontend::extract_tenant_ids(&qctx.request) {
        Ok(tenants) if !tenants.is_empty() => Ok(tenants),
        Ok(_) => Err(qctx
            .record_error(FrontendError::Api(ApiError::new(
                ApiErrorKind::BadData,
                "no org id",
            )))
            .to_string()),
        Err(err) => Err(qctx
            .record_error(FrontendError::Api(ApiError::new(
                ApiErrorKind::BadData,
                err.to_string(),
            )))
            .to_string()),
    }
}

impl AstOptimizationPass for ShardingOptimizationPass {
    fn name(&self) -> &str {
        "Sharding"
    }

    fn apply(
        &self,
        ctx: Option<&QueryContext>,
        mut expr: Expr,
        params: &QueryParameters,
    ) -> Result<Expr, String> {
        if contains_spun_off_subquery(&expr) {
            return Ok(expr);
        }
        let Some(qctx) = RemoteExecutionQueryContext::from_query_context(ctx) else {
            return Err(
                "sharding optimization pass requires the query-frontend request context".into(),
            );
        };
        if qctx.options.sharding_disabled {
            return Ok(expr);
        }
        let tenant_ids = tenant_ids_or_bad_data(qctx)?;

        // Each evaluation root of a query rewritten to spin off subqueries is sharded
        // independently.
        let mut found = false;
        self.shard_evaluation_roots(
            qctx,
            &tenant_ids,
            &params.original_expression,
            &mut expr,
            params.time_range,
            params.lookback_delta,
            &mut found,
        )?;
        if found {
            return Ok(expr);
        }
        self.shard(
            qctx,
            &tenant_ids,
            &params.original_expression,
            expr,
            params.time_range,
            params.lookback_delta,
        )
    }
}
