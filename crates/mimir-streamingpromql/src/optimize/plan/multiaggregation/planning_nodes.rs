//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/multiaggregation/node.go
//! and node_gen.go.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_promql::{PositionRange, ValueType};
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::streamingpromqlpb::core::{AggregateExpressionDetails, AggregationOperation};
use mimir_proto::streamingpromqlpb::multiaggregation::{
    MultiAggregationGroupDetails, MultiAggregationInstanceDetails,
};
use prost::Message;

use super::MultiAggregatorGroupEvaluator;
use crate::materialize::{
    aggregation_item, materialize_instant, materialize_scalar, MaterializeContext,
    MaterializedOperator, OperatorFactory,
};
use crate::optimize::plan::commonsubexpressionelimination::planning_nodes::{
    label_matchers_equal, label_matchers_to_filters,
};
use crate::optimize::plan::remoteexec::go_type_name;
use crate::planning::core::{aggregation_operation_describe, format_matchers};
use crate::planning::{
    next_graph_id, Node, NodeFactory, NodeType, QueriedTimeRange, QueryPlanVersion, QUERY_PLAN_V15,
    QUERY_PLAN_V5, QUERY_PLAN_V8,
};
use crate::types::{
    Annotations, Error, InstantVectorOperator, InstantVectorSeriesData, Matcher, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, SeriesMetadata, SeriesOperator,
};

pub fn node_factories() -> Vec<NodeFactory> {
    vec![|| Box::new(MultiAggregationGroup::default()), || {
        Box::new(MultiAggregationInstance::default())
    }]
}

pub struct MultiAggregationGroup {
    pub node_id: i64,
    pub details: MultiAggregationGroupDetails,
    pub inner: Option<Box<dyn Node>>,
    graph_id: usize,
}

impl Default for MultiAggregationGroup {
    fn default() -> Self {
        Self {
            node_id: 0,
            details: MultiAggregationGroupDetails::default(),
            inner: None,
            graph_id: next_graph_id(),
        }
    }
}

impl Clone for MultiAggregationGroup {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            inner: self.inner.as_ref().map(|inner| inner.clone_box()),
            graph_id: self.graph_id,
        }
    }
}

impl MultiAggregationGroup {
    pub fn new(inner: Box<dyn Node>) -> Self {
        Self {
            inner: Some(inner),
            ..Self::default()
        }
    }

    pub fn inner(&self) -> Result<&dyn Node, String> {
        self.inner
            .as_deref()
            .ok_or_else(|| "node of type MultiAggregationGroup has no child".to_string())
    }
}

impl Node for MultiAggregationGroup {
    fn node_type(&self) -> NodeType {
        NodeType::MultiAggregationGroup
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
                "node of type MultiAggregationGroup expects one child, but got {}",
                children.len()
            ));
        }
        self.inner = children.into_iter().next();
        Ok(())
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
        if idx != 0 {
            return Err(format!(
                "node of type MultiAggregationGroup supports 1 child, but attempted to replace child at index {idx}"
            ));
        }
        self.inner = Some(child);
        Ok(())
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other.as_any().is::<MultiAggregationGroup>()
    }

    fn merge_hints(&mut self, other: &dyn Node) -> Result<(), String> {
        if !other.as_any().is::<MultiAggregationGroup>() {
            return Err(format!(
                "cannot merge hints from {} into *multiaggregation.MultiAggregationGroup",
                go_type_name(other)
            ));
        }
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
        Ok(QUERY_PLAN_V5)
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "MultiAggregationGroup"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        Ok(self.details.encode_to_vec())
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = MultiAggregationGroupDetails::decode(details).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new(self.clone())
    }
}

#[derive(Default)]
pub struct MultiAggregationInstance {
    pub node_id: i64,
    pub details: MultiAggregationInstanceDetails,
    group: Option<Box<dyn Node>>,
    param: Option<Box<dyn Node>>,
}

impl Clone for MultiAggregationInstance {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            group: self.group.as_ref().map(|group| group.clone_box()),
            param: self.param.as_ref().map(|param| param.clone_box()),
        }
    }
}

impl MultiAggregationInstance {
    pub fn new(
        details: MultiAggregationInstanceDetails,
        group: MultiAggregationGroup,
        param: Option<Box<dyn Node>>,
    ) -> Self {
        Self {
            node_id: 0,
            details,
            group: Some(Box::new(group)),
            param,
        }
    }

    pub fn group(&self) -> Result<&MultiAggregationGroup, String> {
        self.group
            .as_deref()
            .and_then(|group| group.as_any().downcast_ref::<MultiAggregationGroup>())
            .ok_or_else(|| "node of type MultiAggregationInstance has no group".to_string())
    }

    pub fn param(&self) -> Option<&dyn Node> {
        self.param.as_deref()
    }

    fn check_group_type(node: &dyn Node) -> Result<(), String> {
        if node.as_any().is::<MultiAggregationGroup>() {
            return Ok(());
        }
        Err(format!(
            "node of type MultiAggregationInstance expects child Group to be of type *MultiAggregationGroup, but got {}",
            go_type_name(node)
        ))
    }
}

fn aggregate_expression_details_equal(
    a: &Option<AggregateExpressionDetails>,
    b: &Option<AggregateExpressionDetails>,
) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a.grouping == b.grouping && a.op == b.op && a.without == b.without,
        _ => false,
    }
}

impl Node for MultiAggregationInstance {
    fn node_type(&self) -> NodeType {
        NodeType::MultiAggregationInstance
    }

    fn child(&self, idx: usize) -> Option<&dyn Node> {
        match idx {
            0 => self.group.as_deref(),
            1 => self.param.as_deref(),
            _ => None,
        }
    }

    fn child_count(&self) -> usize {
        if self.param.is_none() {
            1
        } else {
            2
        }
    }

    fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
        let count = children.len();
        if count != 1 && count != 2 {
            return Err(format!(
                "node of type MultiAggregationInstance expects 1 or 2 children, but got {count}"
            ));
        }
        let mut children = children.into_iter();
        let group = children.next().ok_or("missing child")?;
        Self::check_group_type(group.as_ref())?;
        self.group = Some(group);
        self.param = children.next();
        Ok(())
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
        match idx {
            0 => {
                Self::check_group_type(child.as_ref())?;
                self.group = Some(child);
                Ok(())
            }
            1 => {
                self.param = Some(child);
                Ok(())
            }
            _ => Err(format!(
                "node of type MultiAggregationInstance supports 2 children, but attempted to replace child at index {idx}"
            )),
        }
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other
            .as_any()
            .downcast_ref::<MultiAggregationInstance>()
            .is_some_and(|other| {
                aggregate_expression_details_equal(
                    &self.details.aggregation,
                    &other.details.aggregation,
                ) && label_matchers_equal(&self.details.filters, &other.details.filters)
                    && self.details.subset_index == other.details.subset_index
            })
    }

    fn merge_hints(&mut self, other: &dyn Node) -> Result<(), String> {
        if !other.as_any().is::<MultiAggregationInstance>() {
            return Err(format!(
                "cannot merge hints from {} into *multiaggregation.MultiAggregationInstance",
                go_type_name(other)
            ));
        }
        Ok(())
    }

    fn describe(&self) -> String {
        let mut builder = String::new();
        if let Some(aggregation) = &self.details.aggregation {
            builder.push_str(&aggregation_operation_describe(aggregation.op));
            if aggregation.without || !aggregation.grouping.is_empty() {
                builder.push_str(if aggregation.without {
                    " without ("
                } else {
                    " by ("
                });
                builder.push_str(&aggregation.grouping.join(", "));
                builder.push(')');
            }
        }
        if !self.details.filters.is_empty() {
            builder.push_str(", filters: ");
            builder.push_str(&format_matchers(&self.details.filters));
            builder.push_str(", subset index: ");
            builder.push_str(&self.details.subset_index.to_string());
        }
        builder
    }

    fn children_labels(&self) -> Vec<String> {
        if self.param.is_none() {
            vec![String::new()]
        } else {
            vec!["expression".to_string(), "parameter".to_string()]
        }
    }

    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        time_range
    }

    fn result_type(&self) -> Result<ValueType, String> {
        self.group()?.result_type()
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        let group_range = self
            .group()?
            .queried_time_range(query_time_range, lookback_delta)?;
        let Some(param) = &self.param else {
            return Ok(group_range);
        };
        let param_range = param.queried_time_range(query_time_range, lookback_delta)?;
        Ok(group_range.union(param_range))
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        self.group()?.expression_position()
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        if self.param.is_some() {
            return Ok(QUERY_PLAN_V15);
        }
        if !self.details.filters.is_empty() {
            return Ok(QUERY_PLAN_V8);
        }
        Ok(QUERY_PLAN_V5)
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "MultiAggregationInstance"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        Ok(self.details.encode_to_vec())
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details =
            MultiAggregationInstanceDetails::decode(details).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new(self.clone())
    }
}

/// Go `MultiAggregationInstanceFactory`.
pub struct MultiAggregationInstanceFactory {
    group: Arc<Mutex<MultiAggregatorGroupEvaluator>>,
}

impl MultiAggregationInstanceFactory {
    pub fn add_instance(&self) -> Result<MultiAggregationInstanceHandle, Error> {
        let index = lock_group(&self.group)?.add_instance();
        Ok(MultiAggregationInstanceHandle {
            group: Arc::clone(&self.group),
            index,
            expression_position: PositionRange::default(),
        })
    }
}

impl OperatorFactory for MultiAggregationInstanceFactory {
    fn produce(&self) -> Result<MaterializedOperator, Error> {
        Ok(MaterializedOperator::Instant(Box::new(
            self.add_instance()?,
        )))
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn lock_group(
    group: &Mutex<MultiAggregatorGroupEvaluator>,
) -> Result<std::sync::MutexGuard<'_, MultiAggregatorGroupEvaluator>, Error> {
    group
        .lock()
        .map_err(|_| Error::Message("multi-aggregation group lock poisoned".into()))
}

/// Go `*MultiAggregatorInstanceOperator` as handed out to the consuming operator: the instance
/// lives in its group, shared with the group's other instances.
pub struct MultiAggregationInstanceHandle {
    group: Arc<Mutex<MultiAggregatorGroupEvaluator>>,
    index: usize,
    expression_position: PositionRange,
}

impl Operator for MultiAggregationInstanceHandle {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        if let Ok(mut group) = self.group.lock() {
            group.close_instance(self.index);
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        lock_group(&self.group)?.prepare_instance(self.index, params)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        lock_group(&self.group)?.after_prepare_instance(self.index)
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        lock_group(&self.group)?.finished_reading_instance(self.index)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        lock_group(&self.group)?.finalize_instance(self.index)
    }
}

impl SeriesOperator for MultiAggregationInstanceHandle {
    fn series_metadata(
        &mut self,
        _matchers: &[Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        lock_group(&self.group)?.series_metadata_for_instance(self.index)
    }
}

impl InstantVectorOperator for MultiAggregationInstanceHandle {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        lock_group(&self.group)?.next_series_for_instance(self.index)
    }
}

fn group_factory(
    node: &MultiAggregationGroup,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<Arc<dyn OperatorFactory>, Error> {
    ctx.factory_for_node(node, time_range, || {
        let inner = materialize_instant(node.inner()?, time_range, ctx)?;
        let evaluator =
            MultiAggregatorGroupEvaluator::new(inner, Arc::clone(&ctx.memory_tracker), time_range);
        Ok(Arc::new(MultiAggregationInstanceFactory {
            group: Arc::new(Mutex::new(evaluator)),
        }) as Arc<dyn OperatorFactory>)
    })
}

/// Go `MaterializeMultiAggregationGroup`.
pub fn materialize_multi_aggregation_group(
    node: &MultiAggregationGroup,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    group_factory(node, time_range, ctx)?.produce()
}

fn aggregation_operation_name(op: i32) -> String {
    AggregationOperation::try_from(op)
        .map(|op| format!("{op:?}"))
        .unwrap_or_else(|_| op.to_string())
}

/// Go `MaterializeMultiAggregationInstance`.
pub fn materialize_multi_aggregation_instance(
    node: &MultiAggregationInstance,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    let factory = group_factory(node.group()?, time_range, ctx)?;
    let factory = factory
        .as_any()
        .downcast_ref::<MultiAggregationInstanceFactory>()
        .ok_or_else(|| Error::Message("expected MultiAggregatorInstanceOperator".into()))?;
    let mut instance = factory.add_instance()?;
    let aggregation = node.details.aggregation.clone().unwrap_or_default();
    let op = aggregation_item(aggregation.op).ok_or_else(|| {
        Error::Message(format!(
            "unknown aggregation operation {}",
            aggregation_operation_name(aggregation.op)
        ))
    })?;
    let filters = label_matchers_to_filters(&node.details.filters)?;
    let param = match node.param() {
        Some(param) => Some(materialize_scalar(param, time_range, ctx).map_err(|err| {
            Error::Message(format!(
                "could not create parameter operator for MultiAggregationInstance {}: {err}",
                aggregation_operation_name(aggregation.op)
            ))
        })?),
        None => None,
    };
    let expression_position =
        crate::planning::position_range_from_proto(&aggregation.expression_position);
    lock_group(&instance.group)?.configure_instance(
        instance.index,
        op,
        aggregation.grouping,
        aggregation.without,
        filters,
        node.details.subset_index,
        Arc::clone(&ctx.memory_tracker),
        time_range,
        expression_position,
        param,
    )?;
    instance.expression_position = expression_position;
    Ok(MaterializedOperator::Instant(Box::new(instance)))
}
