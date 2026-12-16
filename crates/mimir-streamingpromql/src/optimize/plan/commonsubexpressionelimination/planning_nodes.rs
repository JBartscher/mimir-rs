//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/node.go
//! and node_gen.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_promql::{PositionRange, ValueType};
use mimir_proto::streamingpromqlpb::commonsubexpressionelimination::{
    DuplicateDetails, DuplicateFilterDetails,
};
use mimir_proto::streamingpromqlpb::core::LabelMatcher as LabelMatcherProto;
use prost::Message;

use super::{
    InstantVectorDuplicationBuffer, InstantVectorDuplicationConsumer, RangeVectorDuplicationBuffer,
    RangeVectorDuplicationConsumer, ScalarDuplicationBuffer, ScalarDuplicationConsumer,
};
use crate::materialize::{
    materialize_node_with_sub_range, MaterializeContext, MaterializedOperator, OperatorFactory,
};
use crate::optimize::plan::model::{LabelMatcher, MatcherType};
use crate::optimize::plan::remoteexec::go_type_name;
use crate::planning::core::{format_matchers, label_matchers_to_prometheus};
use crate::planning::{
    as_split_node, next_graph_id, Node, NodeFactory, NodeType, QueriedTimeRange, QueryPlanVersion,
    RangeParams, SplitNode, QUERY_PLAN_V11, QUERY_PLAN_V19, QUERY_PLAN_V7, QUERY_PLAN_VERSION_ZERO,
};
use crate::types::{Error, QueryTimeRange};

impl SplitNode for Duplicate {
    fn is_splittable(&self) -> bool {
        self.inner
            .as_deref()
            .and_then(as_split_node)
            .is_some_and(|inner| inner.is_splittable())
    }

    fn get_range_params(&self) -> RangeParams {
        self.inner
            .as_deref()
            .and_then(as_split_node)
            .map(|inner| inner.get_range_params())
            .unwrap_or_default()
    }

    fn queried_time_range_with_sub_range(
        &self,
        query_time_range: QueryTimeRange,
        override_range_params: RangeParams,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        let inner = self.inner()?;
        let Some(split_node) = as_split_node(inner) else {
            return Err(format!(
                "inner node of Duplicate does not implement SplitNode: {}",
                go_type_name(inner)
            ));
        };
        split_node.queried_time_range_with_sub_range(
            query_time_range,
            override_range_params,
            lookback_delta,
        )
    }
}

impl SplitNode for DuplicateFilter {
    fn is_splittable(&self) -> bool {
        self.inner().is_ok_and(|inner| inner.is_splittable())
    }

    fn get_range_params(&self) -> RangeParams {
        self.inner()
            .map(|inner| inner.get_range_params())
            .unwrap_or_default()
    }

    fn queried_time_range_with_sub_range(
        &self,
        query_time_range: QueryTimeRange,
        override_range_params: RangeParams,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        self.inner()?.queried_time_range_with_sub_range(
            query_time_range,
            override_range_params,
            lookback_delta,
        )
    }
}

pub fn node_factories() -> Vec<NodeFactory> {
    vec![|| Box::new(Duplicate::default()), || {
        Box::new(DuplicateFilter::default())
    }]
}

pub struct Duplicate {
    pub node_id: i64,
    pub details: DuplicateDetails,
    pub inner: Option<Box<dyn Node>>,
    graph_id: usize,
}

impl Default for Duplicate {
    fn default() -> Self {
        Self {
            node_id: 0,
            details: DuplicateDetails::default(),
            inner: None,
            graph_id: next_graph_id(),
        }
    }
}

impl Clone for Duplicate {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            inner: self.inner.as_ref().map(|inner| inner.clone_box()),
            graph_id: self.graph_id,
        }
    }
}

impl Duplicate {
    pub fn new(inner: Box<dyn Node>) -> Self {
        Self {
            inner: Some(inner),
            ..Self::default()
        }
    }

    pub fn inner(&self) -> Result<&dyn Node, String> {
        self.inner
            .as_deref()
            .ok_or_else(|| "node of type Duplicate has no child".to_string())
    }
}

impl Node for Duplicate {
    fn node_type(&self) -> NodeType {
        NodeType::Duplicate
    }

    fn graph_id(&self) -> usize {
        self.graph_id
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
                "node of type Duplicate expects one child, but got {}",
                children.len()
            ));
        }
        self.inner = children.into_iter().next();
        Ok(())
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
        if idx != 0 {
            return Err(format!(
                "node of type Duplicate supports 1 child, but attempted to replace child at index {idx}"
            ));
        }
        self.inner = Some(child);
        Ok(())
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other.as_any().is::<Duplicate>()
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
        time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        let inner_result_type = self.inner()?.result_type()?;
        if !time_range.is_instant && inner_result_type == ValueType::Matrix {
            return Ok(QUERY_PLAN_V11);
        }
        if inner_result_type == ValueType::Scalar {
            return Ok(QUERY_PLAN_V19);
        }
        Ok(QUERY_PLAN_VERSION_ZERO)
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "Duplicate"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        Ok(self.details.encode_to_vec())
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = DuplicateDetails::decode(details).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new(self.clone())
    }
}

#[derive(Default)]
pub struct DuplicateFilter {
    pub node_id: i64,
    pub details: DuplicateFilterDetails,
    inner: Option<Box<dyn Node>>,
}

impl Clone for DuplicateFilter {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            inner: self.inner.as_ref().map(|inner| inner.clone_box()),
        }
    }
}

impl DuplicateFilter {
    pub fn new(filters: Vec<LabelMatcherProto>, subset_index: i64, inner: Duplicate) -> Self {
        Self {
            node_id: 0,
            details: DuplicateFilterDetails {
                filters,
                subset_index,
            },
            inner: Some(Box::new(inner)),
        }
    }

    pub fn inner(&self) -> Result<&Duplicate, String> {
        self.inner
            .as_deref()
            .and_then(|inner| inner.as_any().downcast_ref::<Duplicate>())
            .ok_or_else(|| "node of type DuplicateFilter has no child".to_string())
    }

    fn check_inner_type(node: &dyn Node) -> Result<(), String> {
        if node.as_any().is::<Duplicate>() {
            return Ok(());
        }
        Err(format!(
            "node of type DuplicateFilter expects child Inner to be of type *Duplicate, but got {}",
            go_type_name(node)
        ))
    }
}

impl Node for DuplicateFilter {
    fn node_type(&self) -> NodeType {
        NodeType::DuplicateFilter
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
                "node of type DuplicateFilter expects one child, but got {}",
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
                "node of type DuplicateFilter supports 1 child, but attempted to replace child at index {idx}"
            ));
        }
        Self::check_inner_type(child.as_ref())?;
        self.inner = Some(child);
        Ok(())
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other
            .as_any()
            .downcast_ref::<DuplicateFilter>()
            .is_some_and(|other| {
                label_matchers_equal(&self.details.filters, &other.details.filters)
                    && self.details.subset_index == other.details.subset_index
            })
    }

    fn merge_hints(&mut self, _other: &dyn Node) -> Result<(), String> {
        Ok(())
    }

    fn describe(&self) -> String {
        format!(
            "{}, subset index: {}",
            format_matchers(&self.details.filters),
            self.details.subset_index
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
        Ok(QUERY_PLAN_V7)
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "DuplicateFilter"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        Ok(self.details.encode_to_vec())
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = DuplicateFilterDetails::decode(details).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new(self.clone())
    }
}

pub(crate) fn label_matchers_equal(a: &[LabelMatcherProto], b: &[LabelMatcherProto]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(a, b)| a.name == b.name && a.r#type == b.r#type && a.value == b.value)
}

/// Go `core.LabelMatchersToPrometheusType`, producing the matcher type the duplication and
/// multi-aggregation operators filter with.
pub(crate) fn label_matchers_to_filters(
    matchers: &[LabelMatcherProto],
) -> Result<Vec<LabelMatcher>, Error> {
    label_matchers_to_prometheus(matchers)?;
    Ok(matchers
        .iter()
        .map(|matcher| {
            let match_type = match matcher.r#type {
                1 => MatcherType::NotEqual,
                2 => MatcherType::Regexp,
                3 => MatcherType::NotRegexp,
                _ => MatcherType::Equal,
            };
            LabelMatcher::new(matcher.name.clone(), match_type, matcher.value.clone())
        })
        .collect())
}

enum DuplicationBuffer {
    Instant(InstantVectorDuplicationBuffer),
    Range(RangeVectorDuplicationBuffer),
    Scalar(ScalarDuplicationBuffer),
}

pub enum DuplicationConsumer {
    Instant(InstantVectorDuplicationConsumer),
    Range(RangeVectorDuplicationConsumer),
    Scalar(ScalarDuplicationConsumer),
}

impl DuplicationConsumer {
    pub fn set_filters(&mut self, filters: Vec<LabelMatcher>, subset_index: usize) {
        match self {
            Self::Instant(consumer) => consumer.set_filters(filters, subset_index),
            Self::Range(consumer) => consumer.set_filters(filters, subset_index),
            Self::Scalar(consumer) => consumer.set_filters(filters, subset_index),
        }
    }

    pub fn into_operator(self) -> MaterializedOperator {
        match self {
            Self::Instant(consumer) => MaterializedOperator::Instant(Box::new(consumer)),
            Self::Range(consumer) => MaterializedOperator::Range(Box::new(consumer)),
            Self::Scalar(consumer) => MaterializedOperator::Scalar(Box::new(consumer)),
        }
    }
}

/// Go `{InstantVector,RangeVector,Scalar}DuplicationConsumerOperatorFactory`.
pub struct DuplicationConsumerOperatorFactory {
    buffer: DuplicationBuffer,
}

impl DuplicationConsumerOperatorFactory {
    pub fn produce_consumer(&self) -> DuplicationConsumer {
        match &self.buffer {
            DuplicationBuffer::Instant(buffer) => {
                DuplicationConsumer::Instant(buffer.add_consumer())
            }
            DuplicationBuffer::Range(buffer) => DuplicationConsumer::Range(buffer.add_consumer()),
            DuplicationBuffer::Scalar(buffer) => DuplicationConsumer::Scalar(buffer.add_consumer()),
        }
    }
}

impl OperatorFactory for DuplicationConsumerOperatorFactory {
    fn produce(&self) -> Result<MaterializedOperator, Error> {
        Ok(self.produce_consumer().into_operator())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn duplicate_factory(
    node: &Duplicate,
    time_range: QueryTimeRange,
    override_time_params: RangeParams,
    ctx: &MaterializeContext,
) -> Result<Arc<dyn OperatorFactory>, Error> {
    ctx.factory_for_node_with_sub_range(node, time_range, override_time_params, || {
        let buffer = match materialize_node_with_sub_range(
            node.inner()?,
            time_range,
            override_time_params,
            ctx,
        )? {
            MaterializedOperator::Instant(inner) => DuplicationBuffer::Instant(
                InstantVectorDuplicationBuffer::new(inner, Arc::clone(&ctx.memory_tracker), time_range),
            ),
            MaterializedOperator::Range(inner) => DuplicationBuffer::Range(
                RangeVectorDuplicationBuffer::new(inner, Arc::clone(&ctx.memory_tracker), time_range),
            ),
            MaterializedOperator::Scalar(inner) => DuplicationBuffer::Scalar(
                ScalarDuplicationBuffer::new(inner, Arc::clone(&ctx.memory_tracker)),
            ),
            other => {
                return Err(Error::Message(format!(
                    "expected InstantVectorOperator, RangeVectorOperator or ScalarOperator as child of Duplicate, got {:?}",
                    other.kind()
                )))
            }
        };
        Ok(Arc::new(DuplicationConsumerOperatorFactory { buffer }) as Arc<dyn OperatorFactory>)
    })
}

/// Go `MaterializeDuplicate`.
pub fn materialize_duplicate(
    node: &Duplicate,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    materialize_duplicate_with_sub_range(node, time_range, RangeParams::default(), ctx)
}

pub fn materialize_duplicate_with_sub_range(
    node: &Duplicate,
    time_range: QueryTimeRange,
    override_time_params: RangeParams,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    duplicate_factory(node, time_range, override_time_params, ctx)?.produce()
}

/// Go `MaterializeDuplicateFilter`.
pub fn materialize_duplicate_filter(
    node: &DuplicateFilter,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    materialize_duplicate_filter_with_sub_range(node, time_range, RangeParams::default(), ctx)
}

pub fn materialize_duplicate_filter_with_sub_range(
    node: &DuplicateFilter,
    time_range: QueryTimeRange,
    override_time_params: RangeParams,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    let factory = duplicate_factory(node.inner()?, time_range, override_time_params, ctx)?;
    let factory = factory
        .as_any()
        .downcast_ref::<DuplicationConsumerOperatorFactory>()
        .ok_or_else(|| {
            Error::Message(
                "expected operator that supports filtering as child of DuplicateFilter".into(),
            )
        })?;
    let mut consumer = factory.produce_consumer();
    let filters = label_matchers_to_filters(&node.details.filters)?;
    let subset_index = usize::try_from(node.details.subset_index).map_err(|_| {
        Error::Message(format!(
            "invalid subset index {} for DuplicateFilter",
            node.details.subset_index
        ))
    })?;
    consumer.set_filters(filters, subset_index);
    Ok(consumer.into_operator())
}
