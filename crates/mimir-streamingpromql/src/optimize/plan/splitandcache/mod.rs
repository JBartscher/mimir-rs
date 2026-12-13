//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache.

pub mod buffer;
pub mod cache;
pub mod cache_key;
pub mod cache_operator;
pub mod limits;
pub mod materializer;
pub mod merge_series_metadata;
pub mod metrics;
pub mod planning;
pub mod split_operator;

pub use buffer::InstantVectorBuffer;
pub use cache::{
    CacheEntry, CacheStore, CachedExtent, MemoryCache, MemoryCacheEntry, CACHE_VERSION,
};
pub use cache_key::{compute_cache_key, CacheKey, DEFAULT_CACHE_ENTRY_INTERVAL_MS};
pub use cache_operator::{
    calculate_last_step_aligned_point, CacheOperator, InstantVectorMaterializer,
    WRITE_CACHE_BEFORE_FINISHED_READING_ERROR,
};
pub use limits::{CacheLimits, LimitsProvider};
pub use materializer::{
    materialize_split_ranges, next_interval_boundary, MaterializedSplit, MaterializedSplitOperator,
    SplitNodeMaterializer, TimeRangeSplitMaterializer, FIVE_MINUTES_MS,
};
pub use merge_series_metadata::{
    merge_series_metadata, merge_series_metadata_from_metadata_sources,
    merge_series_metadata_from_sources, merge_series_metadata_from_sources_mut,
    SeriesMetadataSource, SeriesMetadataSourceMut, SplitOrCacheOutputSeries,
};
pub use metrics::ResultsCacheMetrics;
pub use split_operator::{SplitRange, TimeRangeSplitOperator};

use crate::optimize::plan::kinds::ValueType;
use crate::optimize::plan::model::{QueryPlan, QueryPlanVersion, QueryTimeRange};
use crate::optimize::plan::node::{Cache, Duplicate, NoOp, PlanNode, TimeRangeSplit};
use crate::optimize::plan::QueryPlanOptimizationPass;

pub const NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE: &str = "unaligned-time-range";
pub const NOT_CACHABLE_REASON_TOO_NEW: &str = "too-new";
pub const NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE: &str = "has-modifiers";

pub fn is_step_aligned(time_range: &QueryTimeRange) -> bool {
    time_range.interval_milliseconds != 0
        && time_range.start_t % time_range.interval_milliseconds == 0
}

pub fn timestamp_allows_caching(
    timestamp_ms: Option<i64>,
    time_range: &QueryTimeRange,
    freshness_threshold_ms: i64,
) -> bool {
    timestamp_ms.is_none_or(|ts| ts <= time_range.end_t && ts < freshness_threshold_ms)
}

pub fn modifiers_allow_caching(
    node: &PlanNode,
    time_range: &QueryTimeRange,
    freshness_threshold_ms: i64,
) -> bool {
    match node {
        PlanNode::VectorSelector(selector) => {
            selector.offset_ms >= 0
                && timestamp_allows_caching(
                    selector.timestamp_ms,
                    time_range,
                    freshness_threshold_ms,
                )
        }
        PlanNode::MatrixSelector(selector) => {
            selector.offset_ms >= 0
                && timestamp_allows_caching(
                    selector.timestamp_ms,
                    time_range,
                    freshness_threshold_ms,
                )
        }
        PlanNode::Subquery(subquery) => {
            subquery.offset_ms >= 0
                && timestamp_allows_caching(
                    subquery.timestamp_ms,
                    time_range,
                    freshness_threshold_ms,
                )
                && modifiers_allow_caching(&subquery.inner, time_range, freshness_threshold_ms)
        }
        _ => {
            for idx in 0..node.child_count() {
                if let Some(child) = node.child(idx) {
                    if !modifiers_allow_caching(child, time_range, freshness_threshold_ms) {
                        return false;
                    }
                }
            }
            true
        }
    }
}

#[derive(Default)]
pub struct OptimizationPass {
    pub split_enabled: bool,
    pub split_interval_ms: i64,
    pub cache_enabled: bool,
    pub cache_attempted: u64,
    pub cache_skipped: Vec<String>,
    pub now_ms: Option<i64>,
    pub max_cache_freshness_ms: i64,
    pub allow_caching_unaligned_queries: bool,
}

impl OptimizationPass {
    pub fn new(split_enabled: bool, split_interval_ms: i64, cache_enabled: bool) -> Self {
        Self {
            split_enabled,
            split_interval_ms,
            cache_enabled,
            ..Default::default()
        }
    }

    pub fn override_time_now(&mut self, now_ms: i64) {
        self.now_ms = Some(now_ms);
    }

    fn apply_node(
        &mut self,
        node: &mut PlanNode,
        time_range: &QueryTimeRange,
        freshness_threshold_ms: i64,
        cache_disabled_by_request: bool,
    ) -> Result<(), String> {
        if time_range.is_instant
            || matches!(node, PlanNode::Cache(_) | PlanNode::TimeRangeSplit(_))
            || node.result_type()? != ValueType::Vector
        {
            return Ok(());
        }
        if self.cache_enabled && !cache_disabled_by_request {
            self.cache_attempted += 1;
            let cacheable = if !is_step_aligned(time_range) && !self.allow_caching_unaligned_queries
            {
                self.cache_skipped
                    .push(NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE.to_string());
                false
            } else if time_range.start_t > freshness_threshold_ms {
                self.cache_skipped
                    .push(NOT_CACHABLE_REASON_TOO_NEW.to_string());
                false
            } else if !modifiers_allow_caching(node, time_range, freshness_threshold_ms) {
                self.cache_skipped
                    .push(NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE.to_string());
                false
            } else {
                true
            };
            if cacheable {
                let inner = std::mem::replace(node, placeholder_node());
                *node = PlanNode::Cache(Cache {
                    inner: Box::new(inner),
                    cache_key: Vec::new(),
                });
            }
        }
        if self.split_enabled {
            self.inject_duplicate_nodes_for_step_invariant_expressions(node);
            let inner = std::mem::replace(node, placeholder_node());
            *node = PlanNode::TimeRangeSplit(TimeRangeSplit {
                inner: Box::new(inner),
                split_interval_ms: self.split_interval_ms,
                ranges: Vec::new(),
            });
        }
        Ok(())
    }

    fn inject_duplicate_nodes_for_step_invariant_expressions(&self, node: &mut PlanNode) {
        if let PlanNode::StepInvariantExpression(step_invariant) = node {
            if !matches!(step_invariant.inner.as_ref(), PlanNode::Duplicate(_)) {
                let inner =
                    std::mem::replace(&mut step_invariant.inner, Box::new(placeholder_node()));
                *step_invariant.inner = PlanNode::Duplicate(Duplicate { inner });
            }
        }
        for idx in 0..node.child_count() {
            if let Some(child) = node.child_mut(idx) {
                self.inject_duplicate_nodes_for_step_invariant_expressions(child);
            }
        }
    }

    fn apply_to_evaluation_roots(
        &mut self,
        node: &mut PlanNode,
        time_range: &QueryTimeRange,
        freshness_threshold_ms: i64,
        cache_disabled_by_request: bool,
    ) -> Result<(), String> {
        if let PlanNode::EvaluationRoot(root) = node {
            self.apply_node(
                &mut root.inner,
                time_range,
                freshness_threshold_ms,
                cache_disabled_by_request,
            )?;
            return Ok(());
        }
        let child_range = node.children_time_range(time_range);
        for idx in 0..node.child_count() {
            if let Some(child) = node.child_mut(idx) {
                self.apply_to_evaluation_roots(
                    child,
                    &child_range,
                    freshness_threshold_ms,
                    cache_disabled_by_request,
                )?;
            }
        }
        Ok(())
    }

    fn contains_evaluation_root(node: &PlanNode) -> bool {
        if matches!(node, PlanNode::EvaluationRoot(_)) {
            return true;
        }
        (0..node.child_count())
            .any(|idx| node.child(idx).is_some_and(Self::contains_evaluation_root))
    }
}

fn placeholder_node() -> PlanNode {
    PlanNode::NoOp(NoOp {
        inner: Box::new(PlanNode::number(0.0)),
        matrix: false,
    })
}

impl QueryPlanOptimizationPass for OptimizationPass {
    fn name(&self) -> &str {
        "Range query splitting and caching"
    }

    fn apply(
        &mut self,
        mut plan: QueryPlan,
        _maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        let time_range = plan.parameters.time_range;
        let now_ms = self.now_ms.unwrap_or(i64::MAX / 4);
        let freshness_threshold_ms = now_ms.saturating_sub(self.max_cache_freshness_ms);
        let cache_disabled_by_request = plan.parameters.cache_disabled;
        if Self::contains_evaluation_root(&plan.root) {
            self.apply_to_evaluation_roots(
                &mut plan.root,
                &time_range,
                freshness_threshold_ms,
                cache_disabled_by_request,
            )?;
        } else {
            self.apply_node(
                &mut plan.root,
                &time_range,
                freshness_threshold_ms,
                cache_disabled_by_request,
            )?;
        }
        Ok(plan)
    }
}
