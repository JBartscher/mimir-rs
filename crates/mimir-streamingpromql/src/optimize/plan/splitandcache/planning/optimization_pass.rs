//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/optimization_pass.go.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_promql::ValueType;

use super::cache_operator::{LimitsProvider, TimeNow};
use super::metrics::{
    NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE, NOT_CACHABLE_REASON_TOO_NEW,
    NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE,
};
use super::node::{Cache, TimeRangeSplit};
use crate::optimize::plan::commonsubexpressionelimination::planning_nodes::Duplicate;
use crate::planning::core::{
    timestamp_ms, EvaluationRoot, MatrixSelector, StepInvariantExpression, Subquery, VectorSelector,
};
use crate::planning::{
    children_iter, Node, NodeType, QueryContext, QueryPlan, QueryPlanOptimizationPass,
    QueryPlanVersion,
};
use crate::types::QueryTimeRange;

/// Go `splitandcache.OptimizationPass`.
pub struct OptimizationPass {
    split_enabled: bool,
    split_interval: Duration,
    cache_enabled: bool,
    limits: Arc<dyn LimitsProvider>,
    cache_attempt_counter: Option<prometheus::Counter>,
    cache_skipped_counter: Option<prometheus::CounterVec>,
    time_now: TimeNow,
}

fn unix_nanos(t: SystemTime) -> i128 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(err) => -(err.duration().as_nanos() as i128),
    }
}

/// Go's freshness threshold, a time with nanosecond precision.
#[derive(Clone, Copy)]
struct FreshnessThreshold {
    nanos: i128,
}

impl FreshnessThreshold {
    /// Go `timestamp.FromTime(freshnessThreshold)`.
    fn ms(self) -> i64 {
        self.nanos.div_euclid(1_000_000) as i64
    }

    /// Go `timestamp.Time(ms).Before(freshnessThreshold)`.
    fn is_after_ms(self, ms: i64) -> bool {
        (ms as i128) * 1_000_000 < self.nanos
    }
}

impl OptimizationPass {
    pub fn new(
        split_enabled: bool,
        split_interval: Duration,
        cache_enabled: bool,
        limits: Arc<dyn LimitsProvider>,
        cache_attempt_counter: Option<prometheus::Counter>,
        cache_skipped_counter: Option<prometheus::CounterVec>,
    ) -> Self {
        Self {
            split_enabled,
            split_interval,
            cache_enabled,
            limits,
            cache_attempt_counter,
            cache_skipped_counter,
            time_now: Arc::new(SystemTime::now),
        }
    }

    /// Go `OverrideTimeNow`.
    pub fn override_time_now(mut self, time_now: TimeNow) -> Self {
        self.time_now = time_now;
        self
    }

    fn skipped(&self, reason: &str) {
        if let Some(counter) = &self.cache_skipped_counter {
            counter.with_label_values(&[reason]).inc();
        }
    }

    fn apply_to_evaluation_roots(
        &self,
        ctx: Option<&QueryContext>,
        mut node: Box<dyn Node>,
        time_range: QueryTimeRange,
        freshness_threshold: FreshnessThreshold,
    ) -> Result<Box<dyn Node>, String> {
        if node.as_any().is::<EvaluationRoot>() {
            let inner = node
                .child(0)
                .ok_or("EvaluationRoot node has no child")?
                .clone_box();
            let inner =
                self.apply_splitting_and_caching(ctx, inner, time_range, freshness_threshold)?;
            node.replace_child(0, inner)?;
            return Ok(node);
        }
        let children_time_range = node.children_time_range(time_range);
        for idx in 0..node.child_count() {
            let Some(child) = node.child(idx).map(|child| child.clone_box()) else {
                continue;
            };
            let child = self.apply_to_evaluation_roots(
                ctx,
                child,
                children_time_range,
                freshness_threshold,
            )?;
            node.replace_child(idx, child)?;
        }
        Ok(node)
    }

    fn apply_splitting_and_caching(
        &self,
        ctx: Option<&QueryContext>,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
        freshness_threshold: FreshnessThreshold,
    ) -> Result<Box<dyn Node>, String> {
        if time_range.is_instant || is_splitting_or_caching_node(node.as_ref()) {
            return Ok(node);
        }
        if node.result_type()? != ValueType::Vector {
            return Ok(node);
        }
        let node = self.apply_caching(ctx, node, time_range, freshness_threshold)?;
        self.apply_splitting(node)
    }

    fn apply_caching(
        &self,
        ctx: Option<&QueryContext>,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
        freshness_threshold: FreshnessThreshold,
    ) -> Result<Box<dyn Node>, String> {
        if !self.cache_enabled {
            return Ok(node);
        }
        if ctx.is_some_and(|ctx| ctx.cache_disabled()) {
            return Ok(node);
        }
        if let Some(counter) = &self.cache_attempt_counter {
            counter.inc();
        }
        if !is_step_aligned(time_range) && !self.limits.allow_caching_unaligned_queries(ctx)? {
            self.skipped(NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE);
            return Ok(node);
        }
        if time_range.start_t > freshness_threshold.ms() {
            self.skipped(NOT_CACHABLE_REASON_TOO_NEW);
            return Ok(node);
        }
        if !modifiers_allow_caching(node.as_ref(), time_range, freshness_threshold) {
            self.skipped(NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE);
            return Ok(node);
        }
        Ok(Box::new(Cache::new(self.split_interval, node)))
    }

    fn apply_splitting(&self, node: Box<dyn Node>) -> Result<Box<dyn Node>, String> {
        if !self.split_enabled {
            return Ok(node);
        }
        let node = inject_duplicate_nodes_for_step_invariant_expressions(node)?;
        Ok(Box::new(TimeRangeSplit::new(self.split_interval, node)))
    }
}

fn contains_evaluation_root(node: &dyn Node) -> bool {
    node.as_any().is::<EvaluationRoot>() || children_iter(node).any(contains_evaluation_root)
}

fn is_splitting_or_caching_node(node: &dyn Node) -> bool {
    matches!(node.node_type(), NodeType::Cache | NodeType::TimeRangeSplit)
}

fn is_step_aligned(time_range: QueryTimeRange) -> bool {
    time_range.start_t % time_range.interval_milliseconds == 0
}

fn timestamp_allows_caching(
    timestamp: Option<&mimir_proto::well_known::GoTimestamp>,
    time_range: QueryTimeRange,
    freshness_threshold: FreshnessThreshold,
) -> bool {
    let Some(ts) = timestamp else {
        return true;
    };
    let ts_ms = timestamp_ms(ts);
    ts_ms <= time_range.end_t && freshness_threshold.is_after_ms(ts_ms)
}

fn modifiers_allow_caching(
    node: &dyn Node,
    time_range: QueryTimeRange,
    freshness_threshold: FreshnessThreshold,
) -> bool {
    if let Some(selector) = node.as_any().downcast_ref::<VectorSelector>() {
        return selector.details.offset.0 >= 0
            && timestamp_allows_caching(
                selector.details.timestamp.as_ref(),
                time_range,
                freshness_threshold,
            );
    }
    if let Some(selector) = node.as_any().downcast_ref::<MatrixSelector>() {
        return selector.details.offset.0 >= 0
            && timestamp_allows_caching(
                selector.details.timestamp.as_ref(),
                time_range,
                freshness_threshold,
            );
    }
    if let Some(subquery) = node.as_any().downcast_ref::<Subquery>() {
        return subquery.details.offset.0 >= 0
            && timestamp_allows_caching(
                subquery.details.timestamp.as_ref(),
                time_range,
                freshness_threshold,
            )
            && subquery.inner.as_deref().is_none_or(|inner| {
                modifiers_allow_caching(inner, time_range, freshness_threshold)
            });
    }
    children_iter(node).all(|child| modifiers_allow_caching(child, time_range, freshness_threshold))
}

/// Go `injectDuplicateNodesForStepInvariantExpressions`: every split range shares the result
/// of a step invariant expression.
fn inject_duplicate_nodes_for_step_invariant_expressions(
    mut node: Box<dyn Node>,
) -> Result<Box<dyn Node>, String> {
    if node.as_any().is::<StepInvariantExpression>() {
        if let Some(inner) = node.child(0) {
            if !inner.as_any().is::<Duplicate>() {
                let duplicate = Duplicate::new(inner.clone_box());
                node.replace_child(0, Box::new(duplicate))?;
            }
        }
    }
    for idx in 0..node.child_count() {
        let Some(child) = node.child(idx).map(|child| child.clone_box()) else {
            continue;
        };
        let child = inject_duplicate_nodes_for_step_invariant_expressions(child)?;
        node.replace_child(idx, child)?;
    }
    Ok(node)
}

impl QueryPlanOptimizationPass for OptimizationPass {
    fn name(&self) -> &str {
        "Range query splitting and caching"
    }

    fn apply(
        &self,
        ctx: Option<&QueryContext>,
        mut plan: QueryPlan,
        _maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        let max_freshness = self.limits.get_max_cache_freshness(ctx)?;
        let freshness_threshold = FreshnessThreshold {
            nanos: unix_nanos((self.time_now)()) - max_freshness.as_nanos() as i128,
        };
        let time_range = plan
            .parameters
            .as_ref()
            .map(|parameters| parameters.time_range)
            .unwrap_or_default();
        let Some(root) = plan.root.take() else {
            return Ok(plan);
        };
        let root = if contains_evaluation_root(root.as_ref()) {
            self.apply_to_evaluation_roots(ctx, root, time_range, freshness_threshold)?
        } else {
            self.apply_splitting_and_caching(ctx, root, time_range, freshness_threshold)?
        };
        plan.root = Some(root);
        Ok(plan)
    }
}
