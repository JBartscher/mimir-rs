//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/node.go
//! and node_gen.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_promql::{PositionRange, ValueType};
use mimir_proto::streamingpromqlpb::splitandcache::{CacheDetails, TimeRangeSplitDetails};
use mimir_proto::well_known::GoDuration;
use prost::Message;

use super::cache_operator::{CacheOperator, CachePrefixGenerator, LimitsProvider, TimeNow};
use super::metrics::ResultsCacheMetrics;
use super::split_operator::{SplitRange, TimeRangeSplitOperator};
use crate::engine::{Engine, NodeMaterializer};
use crate::materialize::{materialize_instant, MaterializeContext, MaterializedOperator};
use crate::optimize::plan::rangevectorsplitting::cache::CacheBackend;
use crate::optimize::plan::remoteexec::go_type_name;
use crate::planning::core::go_duration_string;
use crate::planning::{
    Node, NodeFactory, NodeType, QueriedTimeRange, QueryPlanVersion, QUERY_PLAN_V14, QUERY_PLAN_V16,
};
use crate::types::{Error, QueryTimeRange};

pub fn node_factories() -> Vec<NodeFactory> {
    vec![|| Box::new(TimeRangeSplit::default()), || {
        Box::new(Cache::default())
    }]
}

fn duration_from_go(d: &GoDuration) -> Duration {
    Duration::from_nanos(d.0.max(0) as u64)
}

macro_rules! split_and_cache_node {
    ($name:ident, $details:ident, $node_type:expr, $describe_prefix:literal, $min_version:expr) => {
        #[derive(Default)]
        pub struct $name {
            pub node_id: i64,
            pub details: $details,
            pub inner: Option<Box<dyn Node>>,
        }

        impl Clone for $name {
            fn clone(&self) -> Self {
                Self {
                    node_id: self.node_id,
                    details: self.details.clone(),
                    inner: self.inner.as_ref().map(|inner| inner.clone_box()),
                }
            }
        }

        impl $name {
            pub fn new(split_interval: Duration, inner: Box<dyn Node>) -> Self {
                Self {
                    node_id: 0,
                    details: $details {
                        split_interval: GoDuration(
                            i64::try_from(split_interval.as_nanos()).unwrap_or(i64::MAX),
                        ),
                    },
                    inner: Some(inner),
                }
            }

            pub fn split_interval(&self) -> Duration {
                duration_from_go(&self.details.split_interval)
            }

            pub fn inner(&self) -> Result<&dyn Node, String> {
                self.inner.as_deref().ok_or_else(|| {
                    format!("node of type {} has no child", stringify!($name))
                })
            }
        }

        impl Node for $name {
            fn node_type(&self) -> NodeType {
                $node_type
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
                        "node of type {} expects one child, but got {}",
                        stringify!($name),
                        children.len()
                    ));
                }
                self.inner = children.into_iter().next();
                Ok(())
            }

            fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
                if idx != 0 {
                    return Err(format!(
                        "node of type {} supports 1 child, but attempted to replace child at index {idx}",
                        stringify!($name)
                    ));
                }
                self.inner = Some(child);
                Ok(())
            }

            fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
                other
                    .as_any()
                    .downcast_ref::<$name>()
                    .is_some_and(|other| self.details.split_interval == other.details.split_interval)
            }

            fn merge_hints(&mut self, _other: &dyn Node) -> Result<(), String> {
                Ok(())
            }

            fn describe(&self) -> String {
                format!(
                    concat!($describe_prefix, " {}"),
                    go_duration_string(self.details.split_interval.0)
                )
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
                Ok($min_version)
            }

            fn get_node_id(&self) -> i64 {
                self.node_id
            }

            fn set_node_id(&mut self, id: i64) {
                self.node_id = id;
            }

            fn type_name(&self) -> &'static str {
                stringify!($name)
            }

            fn as_any(&self) -> &dyn std::any::Any {
                self
            }

            fn to_proto_details(&self) -> Result<Vec<u8>, String> {
                Ok(self.details.encode_to_vec())
            }

            fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
                self.details = $details::decode(details).map_err(|e| e.to_string())?;
                Ok(())
            }

            fn clone_box(&self) -> Box<dyn Node> {
                Box::new(self.clone())
            }
        }
    };
}

split_and_cache_node!(
    TimeRangeSplit,
    TimeRangeSplitDetails,
    NodeType::TimeRangeSplit,
    "interval",
    QUERY_PLAN_V14
);
split_and_cache_node!(
    Cache,
    CacheDetails,
    NodeType::Cache,
    "split interval",
    QUERY_PLAN_V16
);

/// Go `nextIntervalBoundary`.
pub fn next_interval_boundary(t: i64, step: i64, interval: Duration) -> i64 {
    let interval_millis = interval.as_millis() as i64;
    let start_of_next_interval = ((t / interval_millis) + 1) * interval_millis;
    let mut target = start_of_next_interval - ((start_of_next_interval - t) % step);
    if target == start_of_next_interval {
        target -= step;
    }
    target
}

/// What Go passes to `NewCacheMaterializer`.
#[derive(Clone)]
pub struct CacheMaterializerOptions {
    pub enabled: bool,
    pub backend: Option<Arc<dyn CacheBackend>>,
    pub prefix_generator: CachePrefixGenerator,
    pub limits: Arc<dyn LimitsProvider>,
    pub min_cache_extent: Duration,
    pub metrics: Option<Arc<ResultsCacheMetrics>>,
    pub cache_unconsumed_results: bool,
    pub time_now: TimeNow,
}

/// Go `CacheMaterializer`.
pub struct CacheMaterializer {
    options: CacheMaterializerOptions,
}

impl CacheMaterializer {
    pub fn new(options: CacheMaterializerOptions) -> Self {
        Self { options }
    }

    pub fn new_operator(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        ctx: &MaterializeContext,
    ) -> Result<CacheOperator, Error> {
        let (true, Some(backend), Some(metrics)) = (
            self.options.enabled,
            self.options.backend.as_ref(),
            self.options.metrics.as_ref(),
        ) else {
            return Err(Error::Message(format!(
                "attempted to materialize a node of type {}, but caching is disabled",
                go_type_name(node)
            )));
        };
        let cache = node.as_any().downcast_ref::<Cache>().ok_or_else(|| {
            Error::Message(format!(
                "unexpected type passed to CacheMaterializer: got {}",
                go_type_name(node)
            ))
        })?;
        let expression_position = cache.expression_position()?;
        Ok(CacheOperator::new(
            Arc::clone(backend),
            Arc::clone(&self.options.prefix_generator),
            ctx.clone(),
            cache.inner()?.clone_box(),
            time_range,
            expression_position,
            Arc::clone(&self.options.limits),
            cache.split_interval(),
            self.options.min_cache_extent,
            Arc::clone(metrics),
            self.options.cache_unconsumed_results,
            Arc::clone(&self.options.time_now),
        ))
    }
}

impl NodeMaterializer for CacheMaterializer {
    fn materialize(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        ctx: &MaterializeContext,
    ) -> Result<MaterializedOperator, Error> {
        Ok(MaterializedOperator::Instant(Box::new(
            self.new_operator(node, time_range, ctx)?,
        )))
    }
}

/// Go `TimeRangeSplitMaterializer`.
pub struct TimeRangeSplitMaterializer {
    splitting_enabled: bool,
    split_queries_counter: Option<prometheus::Counter>,
    split_requests_counter: Option<prometheus::Counter>,
    cache: Arc<CacheMaterializer>,
    time_now: TimeNow,
}

impl TimeRangeSplitMaterializer {
    pub fn new(
        splitting_enabled: bool,
        split_queries_counter: Option<prometheus::Counter>,
        split_requests_counter: Option<prometheus::Counter>,
        cache: Arc<CacheMaterializer>,
        time_now: TimeNow,
    ) -> Self {
        Self {
            splitting_enabled,
            split_queries_counter,
            split_requests_counter,
            cache,
            time_now,
        }
    }

    fn split_range(
        &self,
        inner: &dyn Node,
        time_range: QueryTimeRange,
        ctx: &MaterializeContext,
    ) -> Result<SplitRange, Error> {
        let tracker = Arc::clone(&ctx.memory_tracker);
        if inner.as_any().is::<Cache>() {
            return Ok(SplitRange::new_cache(
                self.cache.new_operator(inner, time_range, ctx)?,
                tracker,
            ));
        }
        Ok(SplitRange::new(
            materialize_instant(inner, time_range, ctx)?,
            tracker,
        ))
    }
}

impl NodeMaterializer for TimeRangeSplitMaterializer {
    fn materialize(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        ctx: &MaterializeContext,
    ) -> Result<MaterializedOperator, Error> {
        if !self.splitting_enabled {
            return Err(Error::Message(
                "attempted to materialize a TimeRangeSplit node, but splitting is disabled".into(),
            ));
        }
        let split = node
            .as_any()
            .downcast_ref::<TimeRangeSplit>()
            .ok_or_else(|| {
                Error::Message(format!(
                    "unexpected type passed to TimeRangeSplitMaterializer: got {}",
                    go_type_name(node)
                ))
            })?;
        let inner = split.inner()?;
        let step = time_range.interval_milliseconds;
        let mut ranges = Vec::new();
        let mut start = time_range.start_t;
        while start <= time_range.end_t {
            let mut end =
                next_interval_boundary(start, step, split.split_interval()).min(time_range.end_t);
            if end + step == time_range.end_t && step <= 5 * 60 * 1000 {
                end = time_range.end_t;
            }
            let inner_time_range = QueryTimeRange::new_range(start, end, step);
            ranges.push(self.split_range(inner, inner_time_range, ctx)?);
            start = end + step;
        }

        let query_stats = ctx
            .query_context
            .as_ref()
            .and_then(|ctx| ctx.query_stats())
            .unwrap_or_default();
        query_stats.add_split_queries(ranges.len() as u32);
        if let Some(counter) = &self.split_queries_counter {
            counter.inc_by(ranges.len() as f64);
        }
        if let Some(counter) = &self.split_requests_counter {
            counter.inc();
        }

        if ranges.len() == 1 {
            return Ok(MaterializedOperator::Instant(
                ranges.remove(0).into_operator(),
            ));
        }
        Ok(MaterializedOperator::Instant(Box::new(
            TimeRangeSplitOperator::new(
                ranges,
                Arc::clone(&ctx.memory_tracker),
                time_range,
                query_stats,
                Arc::clone(&self.time_now),
            ),
        )))
    }
}

/// Registers the TimeRangeSplit and Cache materializers on `engine`, like the two entries in Go's
/// `NewEngineWithCache` node materializer map.
pub fn register_split_and_cache_materializers(
    engine: &Engine,
    splitting_enabled: bool,
    split_queries_counter: Option<prometheus::Counter>,
    split_requests_counter: Option<prometheus::Counter>,
    cache: CacheMaterializerOptions,
) -> Result<(), String> {
    let time_now = Arc::clone(&cache.time_now);
    let cache = Arc::new(CacheMaterializer::new(cache));
    engine
        .register_node_materializer(
            NodeType::TimeRangeSplit,
            Arc::new(TimeRangeSplitMaterializer::new(
                splitting_enabled,
                split_queries_counter,
                split_requests_counter,
                Arc::clone(&cache),
                time_now,
            )),
        )
        .map_err(|err| format!("unable to register time range split materializer: {err}"))?;
    engine
        .register_node_materializer(NodeType::Cache, cache)
        .map_err(|err| format!("unable to register cache materializer: {err}"))?;
    Ok(())
}
