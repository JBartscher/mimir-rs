//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/node.go
//! and node_gen.go: the SplitFunctionCall planning node and its materializer.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_promql::{PositionRange, ValueType};
use mimir_proto::streamingpromqlpb::rangevectorsplitting::SplitFunctionCallDetails;
use prost::Message;

use super::cache::CacheFactory;
use super::functions::split_operator_factory;
use super::operator::SplitOperatorArgs;
use super::ranges::{
    calculate_inner_time_range, compute_block_aligned_start, compute_split_ranges,
    new_ooo_cacheability_checker, query_time_range_for_split, CacheabilityChecker, Range,
};
use crate::engine::NodeMaterializer;
use crate::materialize::{materialize_node, MaterializeContext, MaterializedOperator};
use crate::operators::functions::Function;
use crate::optimize::plan::remoteexec::go_type_name;
use crate::planning::core::{FunctionCall, Subquery};
use crate::planning::{
    as_split_node, children_iter, Node, NodeFactory, NodeType, QueriedTimeRange, QueryParameters,
    QueryPlan, QueryPlanEncodingOptions, QueryPlanVersion, SplitNode, QUERY_PLAN_V18,
    QUERY_PLAN_V21, QUERY_PLAN_VERSION_ZERO,
};
use crate::types::{Error, QueryTimeRange};

pub fn node_factories() -> Vec<NodeFactory> {
    vec![|| Box::new(SplitFunctionCall::default())]
}

#[derive(Default)]
pub struct SplitFunctionCall {
    pub node_id: i64,
    pub details: SplitFunctionCallDetails,
    inner: Option<Box<dyn Node>>,
}

impl Clone for SplitFunctionCall {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            inner: self.inner.as_ref().map(|inner| inner.clone_box()),
        }
    }
}

impl SplitFunctionCall {
    pub fn new(inner: Box<dyn Node>) -> Self {
        Self {
            node_id: 0,
            details: SplitFunctionCallDetails::default(),
            inner: Some(inner),
        }
    }

    pub fn inner(&self) -> Result<&dyn Node, String> {
        self.inner
            .as_deref()
            .ok_or_else(|| "node of type SplitFunctionCall has no child".to_string())
    }

    fn check_inner_type(node: &dyn Node) -> Result<(), String> {
        if node.as_any().is::<FunctionCall>() {
            return Ok(());
        }
        Err(format!(
            "node of type SplitFunctionCall expects child Inner to be of type *core.FunctionCall, but got {}",
            go_type_name(node)
        ))
    }
}

/// Go `containsSubquery`.
pub fn contains_subquery(node: &dyn Node) -> bool {
    node.as_any().is::<Subquery>() || children_iter(node).any(contains_subquery)
}

impl Node for SplitFunctionCall {
    fn node_type(&self) -> NodeType {
        NodeType::SplitFunctionOverRangeVector
    }

    fn child(&self, idx: usize) -> Option<&dyn Node> {
        if idx == 0 {
            self.inner.as_deref()
        } else {
            None
        }
    }

    fn child_count(&self) -> usize {
        1
    }

    fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
        if children.len() != 1 {
            return Err(format!(
                "node of type SplitFunctionCall expects one child, but got {}",
                children.len()
            ));
        }
        let child = children.into_iter().next().ok_or("missing child")?;
        Self::check_inner_type(child.as_ref())?;
        self.inner = Some(child);
        Ok(())
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
        if idx != 0 {
            return Err(format!(
                "node of type SplitFunctionCall supports 1 child, but attempted to replace child at index {idx}"
            ));
        }
        Self::check_inner_type(child.as_ref())?;
        self.inner = Some(child);
        Ok(())
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other.as_any().is::<SplitFunctionCall>()
    }

    fn merge_hints(&mut self, _other: &dyn Node) -> Result<(), String> {
        Ok(())
    }

    fn describe(&self) -> String {
        String::new()
    }

    fn children_labels(&self) -> Vec<String> {
        vec![String::new()]
    }

    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        time_range
    }

    fn result_type(&self) -> Result<ValueType, String> {
        self.inner()?.result_type()
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        self.inner()?
            .queried_time_range(query_time_range, lookback_delta)
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        self.inner()?.expression_position()
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        if contains_subquery(self.inner()?) {
            return Ok(QUERY_PLAN_V21);
        }
        Ok(QUERY_PLAN_V18)
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "SplitFunctionCall"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        Ok(self.details.encode_to_vec())
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = SplitFunctionCallDetails::decode(details).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new(self.clone())
    }
}

pub type TimeNow = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// Go `rangevectorsplitting.Materializer`.
pub struct Materializer {
    enabled: bool,
    split_interval: Duration,
    enable_subquery_splitting: bool,
    time_now: TimeNow,
    cache: Option<CacheFactory>,
    nodes_split: Option<prometheus::Counter>,
    nodes_unsplit: Option<prometheus::CounterVec>,
}

impl Materializer {
    /// Go `NewMaterializer`: `cache` carries the tenant limits; without one, splitting can only
    /// fall back to unsplit evaluation. The counters are registered by the engine.
    pub fn new(
        enabled: bool,
        split_interval: Duration,
        enable_subquery_splitting: bool,
        time_now: Option<TimeNow>,
        cache: Option<CacheFactory>,
        nodes_split: Option<prometheus::Counter>,
        nodes_unsplit: Option<prometheus::CounterVec>,
    ) -> Self {
        Self {
            enabled,
            split_interval,
            enable_subquery_splitting,
            time_now: time_now.unwrap_or_else(|| Arc::new(SystemTime::now)),
            cache,
            nodes_split,
            nodes_unsplit,
        }
    }

    fn unsplit(&self, reason: &str) {
        if let Some(counter) = &self.nodes_unsplit {
            counter.with_label_values(&[reason]).inc();
        }
    }

    /// Go `computeRanges`: the split ranges, or the reason splitting isn't worthwhile, from the
    /// checks that depend on runtime state (the current time and the tenant's out-of-order window).
    fn compute_ranges(
        &self,
        ctx: &MaterializeContext,
        inner: &dyn SplitNode,
        time_range: QueryTimeRange,
        lookback_delta: Duration,
        cache_disabled: bool,
    ) -> Result<Result<Vec<Range>, &'static str>, Error> {
        let time_params = inner.get_range_params();
        if !time_params.is_set {
            return Err(Error::Message("time range params not specified".into()));
        }
        let (start_ts, end_ts) = calculate_inner_time_range(time_range.start_t, &time_params);
        let split_interval_ms = i64::try_from(self.split_interval.as_millis()).unwrap_or(i64::MAX);
        let aligned_start = compute_block_aligned_start(start_ts, self.split_interval);
        if aligned_start + split_interval_ms > end_ts {
            return Ok(Err("no_complete_cache_block"));
        }

        let limits = self
            .cache
            .as_ref()
            .map(|cache| Arc::clone(cache.limits()))
            .ok_or_else(|| {
                Error::Message("range vector splitting has no limits provider".into())
            })?;
        let ooo_window = limits
            .get_max_out_of_order_time_window(ctx.query_context.as_ref())
            .map_err(Error::Message)?;
        let ooo_window_ms = i64::try_from(ooo_window.as_millis()).unwrap_or(i64::MAX);

        // Matrix selector split boundaries are in storage time, so comparing the split end with
        // the OOO threshold is enough, and a zero OOO window disables the check. A subquery's
        // nested offsets and @ modifiers can move the storage query away from its split
        // boundaries, so subqueries check the queried range of every split, using the current
        // time as the threshold even with a zero OOO window.
        let mut ooo_threshold = unix_millis((self.time_now)()) - ooo_window_ms;
        let inner_is_subquery = contains_subquery(inner);
        let subquery_checker;
        let selector_checker;
        let is_range_cacheable: &CacheabilityChecker<'_> = if inner_is_subquery {
            subquery_checker = move |split_range: Range| -> Result<bool, String> {
                let (split_time_range, override_range_params) = query_time_range_for_split(
                    split_range.start,
                    split_range.end,
                    split_range.end - split_range.start,
                );
                let queried = inner
                    .queried_time_range_with_sub_range(
                        split_time_range,
                        override_range_params,
                        lookback_delta,
                    )
                    .map_err(|err| {
                        format!(
                            "computing queried time range for split ({}, {}]: {err}",
                            split_range.start, split_range.end
                        )
                    })?;
                Ok(!queried.any_data_queried || queried.max_t < ooo_threshold)
            };
            &subquery_checker
        } else {
            if ooo_window_ms == 0 {
                ooo_threshold = 0;
            }
            selector_checker = new_ooo_cacheability_checker(ooo_threshold);
            &selector_checker
        };

        let mut ranges =
            compute_split_ranges(start_ts, end_ts, self.split_interval, is_range_cacheable)
                .map_err(Error::Message)?;
        if !ranges.iter().any(|r| r.cacheable) {
            return Ok(Err(if inner_is_subquery {
                "no_cacheable_blocks_after_subquery_range_filter"
            } else {
                "no_cacheable_blocks_after_ooo_filter"
            }));
        }
        if cache_disabled {
            for r in &mut ranges {
                r.cacheable = false;
            }
        }
        Ok(Ok(ranges))
    }
}

fn unix_millis(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
        Err(err) => -i64::try_from(err.duration().as_millis()).unwrap_or(i64::MAX),
    }
}

impl NodeMaterializer for Materializer {
    fn materialize(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        ctx: &MaterializeContext,
    ) -> Result<MaterializedOperator, Error> {
        let split = node
            .as_any()
            .downcast_ref::<SplitFunctionCall>()
            .ok_or_else(|| {
                Error::Message(format!(
                    "unexpected type passed to materializer: expected SplitFunctionCall, got {}",
                    go_type_name(node)
                ))
            })?;
        let inner = split.inner()?;

        if !self.enabled {
            tracing::warn!("split function node is present but range vector splitting is disabled, falling back to unsplit execution; this can happen if splitting is enabled on the query-frontend but not yet on the querier");
            self.unsplit("disabled");
            return materialize_node(inner, time_range, ctx);
        }

        let function_call = inner
            .as_any()
            .downcast_ref::<FunctionCall>()
            .ok_or_else(|| {
                Error::Message("SplitFunctionCall inner node is not a FunctionCall".into())
            })?;
        let function =
            Function::from_i32(function_call.details.function).unwrap_or(Function::Unknown);
        let split_factory = split_operator_factory(function).ok_or_else(|| {
            Error::Message(format!(
                "function {} does not support range vector splitting",
                function.promql_name()
            ))
        })?;
        if function_call.child_count() != 1 {
            return Err(Error::Message(format!(
                "expected exactly 1 child for range vector splitting function {}, got {}",
                function.promql_name(),
                function_call.child_count()
            )));
        }
        let inner_node = function_call
            .child(0)
            .ok_or_else(|| Error::Message("missing child of split function call".into()))?;
        let split_node = as_split_node(inner_node).ok_or_else(|| {
            Error::Message(format!(
                "inner node of split function call does not implement SplitNode: {}",
                go_type_name(inner_node)
            ))
        })?;

        if contains_subquery(inner_node) && !self.enable_subquery_splitting {
            tracing::warn!("split function node wraps a subquery but subquery splitting is disabled, falling back to unsplit execution; this can happen if subquery splitting is enabled on the query-frontend but not yet on the querier");
            self.unsplit("subquery_splitting_disabled");
            return materialize_node(inner, time_range, ctx);
        }

        // Split ranges depend on the querier's current time and the tenant's out-of-order window,
        // so they're computed here rather than at planning time.
        let ranges = match self.compute_ranges(
            ctx,
            split_node,
            time_range,
            ctx.query_params.lookback_delta,
            ctx.query_params.cache_disabled,
        )? {
            Ok(ranges) => ranges,
            Err(reason) => {
                tracing::debug!(
                    function = %function.promql_name(),
                    reason,
                    "range vector splitting not applied at materialize time, falling back to unsplit execution"
                );
                self.unsplit(reason);
                return materialize_node(inner, time_range, ctx);
            }
        };
        if let Some(counter) = &self.nodes_split {
            counter.inc();
        }

        let expression_position = function_call
            .expression_position()
            .map_err(Error::Message)?;
        let cache_key = splitting_cache_key(inner_node, &ctx.query_params)
            .map_err(|err| Error::Message(format!("computing splitting cache key: {err}")))?;
        let cache_factory = self
            .cache
            .clone()
            .ok_or_else(|| Error::Message("range vector splitting has no cache".into()))?;
        let operator = split_factory(SplitOperatorArgs {
            inner_node: inner_node.clone_box(),
            materialize_ctx: ctx.clone(),
            time_range,
            ranges,
            cache_key,
            cache_factory,
            expression_position,
        })?;
        Ok(MaterializedOperator::Instant(operator))
    }
}

/// Go `SplittingCacheKey`: the encoded plan for `node`, with the query time range, original
/// expression and cache-disabled flag cleared so overlapping and no-store queries share entries.
pub fn splitting_cache_key(node: &dyn Node, params: &QueryParameters) -> Result<Vec<u8>, String> {
    let mut cache_key_params = params.clone();
    cache_key_params.time_range = QueryTimeRange::default();
    cache_key_params.original_expression = String::new();
    cache_key_params.cache_disabled = false;
    let plan = QueryPlan {
        root: Some(node.clone_box()),
        parameters: Some(cache_key_params),
        version: QUERY_PLAN_VERSION_ZERO,
    };
    let (encoded, _) = plan
        .to_encoded_plan(
            QueryPlanEncodingOptions {
                include_descriptions: false,
                include_details: true,
                include_node_id: false,
            },
            &[],
        )
        .map_err(|err| {
            format!(
                "encoding {} for splitting cache key: {err}",
                go_type_name(node)
            )
        })?;
    Ok(encoded.encode_to_vec())
}
