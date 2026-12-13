//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/node.go.

use std::sync::Arc;

use std::time::Duration;

use crate::optimize::plan::model::{QueryParameters, QueryTimeRange, RangeParams};
use crate::optimize::plan::node::{PlanNode, SplitFunctionCall};
use crate::optimize::plan::rangevectorsplitting::cache::CacheFactory;
use crate::optimize::plan::rangevectorsplitting::ranges::{
    calculate_inner_time_range, compute_block_aligned_start, compute_split_ranges,
    new_ooo_cacheability_checker, Range,
};
use crate::planning::core::subquery_children_time_range_with_offset_ms;

fn has_any_data_queried(
    node: &PlanNode,
    time_range: &QueryTimeRange,
    _lookback_delta_ms: i64,
) -> bool {
    if matches!(
        node,
        PlanNode::VectorSelector(_) | PlanNode::MatrixSelector(_)
    ) {
        return true;
    }
    let child_range = match node {
        PlanNode::Subquery(subquery) => subquery_children_time_range_with_offset_ms(
            *time_range,
            Duration::from_millis(subquery.range_ms.max(0) as u64),
            Duration::from_millis(subquery.step_ms.max(1) as u64),
            subquery.offset_ms,
            subquery.timestamp_ms,
        ),
        _ => *time_range,
    };
    if node.child_count() == 0 {
        return false;
    }
    (0..node.child_count())
        .filter_map(|idx| node.child(idx))
        .any(|child| has_any_data_queried(child, &child_range, _lookback_delta_ms))
}

pub trait LimitsProvider: Send + Sync {
    fn get_max_out_of_order_time_window(&self) -> Result<i64, String>;
}

#[derive(Clone, Debug, Default)]
pub struct StaticLimits {
    pub ooo_window_ms: i64,
}

impl LimitsProvider for StaticLimits {
    fn get_max_out_of_order_time_window(&self) -> Result<i64, String> {
        Ok(self.ooo_window_ms)
    }
}

pub struct Materializer {
    pub enabled: bool,
    pub split_interval_ms: i64,
    pub enable_subquery_splitting: bool,
    pub limits: Arc<dyn LimitsProvider>,
    pub now_ms: i64,
    pub cache: Option<Arc<CacheFactory>>,
    pub nodes_split: u64,
    pub nodes_unsplit: Vec<String>,
}

impl Materializer {
    pub fn new(
        enabled: bool,
        split_interval_ms: i64,
        enable_subquery_splitting: bool,
        limits: Arc<dyn LimitsProvider>,
        now_ms: i64,
        cache: Option<Arc<CacheFactory>>,
    ) -> Self {
        Self {
            enabled,
            split_interval_ms,
            enable_subquery_splitting,
            limits,
            now_ms,
            cache,
            nodes_split: 0,
            nodes_unsplit: Vec::new(),
        }
    }

    pub fn compute_ranges(
        &mut self,
        inner: &PlanNode,
        time_range: &QueryTimeRange,
        lookback_delta_ms: i64,
        cache_disabled: bool,
    ) -> Result<(Vec<Range>, String), String> {
        let params = crate::optimize::plan::node::range_params_from(inner)
            .filter(|params| params.is_set)
            .ok_or_else(|| "time range params not specified".to_string())?;
        let (start, end) = calculate_inner_time_range(time_range.start_t, &params);
        let aligned_start = compute_block_aligned_start(start, self.split_interval_ms);
        if aligned_start + self.split_interval_ms > end {
            return Ok((Vec::new(), "no_complete_cache_block".to_string()));
        }

        let ooo_window = self.limits.get_max_out_of_order_time_window()?;
        let ooo_threshold = if ooo_window <= 0 {
            0
        } else {
            self.now_ms.saturating_sub(ooo_window)
        };
        let is_subquery = super::duplicates::contains_subquery(inner);
        let checker = if is_subquery {
            let inner = inner.clone();
            let lookback_delta_ms = lookback_delta_ms.max(0);
            // Subquery cacheability is evaluated against the queried time range, so the
            // current-time threshold applies even when the OOO window is zero.
            let threshold = self.now_ms.saturating_sub(ooo_window);
            Box::new(move |range: Range| {
                let (split_range, _) =
                    crate::optimize::plan::rangevectorsplitting::ranges::query_time_range_for_split(
                        range.start,
                        range.end,
                        range.end - range.start,
                    );
                let max_t = estimate_queried_max_t(&inner, &split_range, lookback_delta_ms)?;
                Ok(max_t == i64::MIN || max_t < threshold)
            }) as Box<dyn Fn(Range) -> Result<bool, String>>
        } else {
            let threshold = ooo_threshold;
            Box::new(move |range: Range| new_ooo_cacheability_checker(threshold)(range))
                as Box<dyn Fn(Range) -> Result<bool, String>>
        };

        let mut ranges =
            compute_split_ranges(start, end, self.split_interval_ms, checker.as_ref())?;
        if !ranges.iter().any(|range| range.cacheable) {
            let reason = if is_subquery {
                "no_cacheable_blocks_after_subquery_range_filter"
            } else {
                "no_cacheable_blocks_after_ooo_filter"
            };
            return Ok((Vec::new(), reason.to_string()));
        }
        if cache_disabled {
            for range in &mut ranges {
                range.cacheable = false;
            }
        }
        Ok((ranges, String::new()))
    }

    pub fn record_materialized(&mut self, split: bool, reason: &str) {
        if split {
            self.nodes_split += 1;
        } else {
            self.nodes_unsplit.push(reason.to_string());
        }
    }
}

fn estimate_queried_max_t(
    node: &PlanNode,
    time_range: &QueryTimeRange,
    lookback_delta_ms: i64,
) -> Result<i64, String> {
    match node {
        PlanNode::VectorSelector(selector) => {
            let mut end = time_range.end_t;
            if let Some(timestamp) = selector.timestamp_ms {
                end = timestamp;
            }
            end -= selector.offset_ms;
            if selector.smoothed {
                end += lookback_delta_ms;
            }
            Ok(end)
        }
        PlanNode::MatrixSelector(selector) => {
            let mut end = time_range.end_t;
            if let Some(timestamp) = selector.timestamp_ms {
                end = timestamp;
            }
            Ok(end - selector.offset_ms)
        }
        PlanNode::Subquery(subquery) => {
            let child_range = subquery_children_time_range_with_offset_ms(
                *time_range,
                Duration::from_millis(subquery.range_ms.max(0) as u64),
                Duration::from_millis(subquery.step_ms.max(1) as u64),
                subquery.offset_ms,
                subquery.timestamp_ms,
            );
            let mut max_t =
                estimate_queried_max_t(&subquery.inner, &child_range, lookback_delta_ms)?;
            if !has_any_data_queried(&subquery.inner, &child_range, lookback_delta_ms) {
                max_t = i64::MIN;
            }
            Ok(max_t)
        }
        _ => {
            let mut max_t = i64::MIN;
            for idx in 0..node.child_count() {
                if let Some(child) = node.child(idx) {
                    max_t = max_t.max(estimate_queried_max_t(
                        child,
                        time_range,
                        lookback_delta_ms,
                    )?);
                }
            }
            if max_t == i64::MIN {
                Ok(time_range.end_t)
            } else {
                Ok(max_t)
            }
        }
    }
}

pub fn split_function_call(
    function: crate::optimize::plan::kinds::Function,
    inner: PlanNode,
    split_interval_ms: i64,
) -> PlanNode {
    PlanNode::SplitFunctionCall(SplitFunctionCall {
        inner: Box::new(PlanNode::function(function, vec![inner])),
        ranges: Vec::new(),
        split_interval_ms,
        cache_key: Vec::new(),
    })
}

/// Produces the deterministic key used to cache split intermediate results.
///
/// The compact plan model has no protobuf encoder yet, so this uses its stable
/// structural debug representation plus the cache-affecting query parameters.
pub fn splitting_cache_key(node: &PlanNode, params: &QueryParameters) -> Vec<u8> {
    let mut key = Vec::new();
    key.extend_from_slice(b"MQE_RVS_CACHE_KEY:");
    key.push(u8::from(params.enable_delayed_name_removal));
    key.extend_from_slice(&params.lookback_delta_ms.to_le_bytes());
    key.extend_from_slice(format!("{node:?}").as_bytes());
    key
}

pub fn materializer_time_range(params: &RangeParams, eval_time: i64) -> (i64, i64) {
    calculate_inner_time_range(eval_time, params)
}
