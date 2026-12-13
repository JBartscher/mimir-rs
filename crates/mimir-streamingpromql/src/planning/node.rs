//! Node interfaces and plan version handling.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/plan.go

use std::fmt;
use std::time::Duration;

use mimir_promql::{PositionRange, ValueType};

use crate::types::QueryTimeRange;

/// A query plan format version. Values must never be changed once released.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QueryPlanVersion(pub u64);

pub const QUERY_PLAN_VERSION_ZERO: QueryPlanVersion = QueryPlanVersion(0);
pub const QUERY_PLAN_V1: QueryPlanVersion = QueryPlanVersion(1);
pub const QUERY_PLAN_V2: QueryPlanVersion = QueryPlanVersion(2);
pub const QUERY_PLAN_V3: QueryPlanVersion = QueryPlanVersion(3);
pub const QUERY_PLAN_V4: QueryPlanVersion = QueryPlanVersion(4);
pub const QUERY_PLAN_V5: QueryPlanVersion = QueryPlanVersion(5);
pub const QUERY_PLAN_V6: QueryPlanVersion = QueryPlanVersion(6);
pub const QUERY_PLAN_V7: QueryPlanVersion = QueryPlanVersion(7);
pub const QUERY_PLAN_V8: QueryPlanVersion = QueryPlanVersion(8);
pub const QUERY_PLAN_V9: QueryPlanVersion = QueryPlanVersion(9);
pub const QUERY_PLAN_V10: QueryPlanVersion = QueryPlanVersion(10);
pub const QUERY_PLAN_V11: QueryPlanVersion = QueryPlanVersion(11);
pub const QUERY_PLAN_V12: QueryPlanVersion = QueryPlanVersion(12);
pub const QUERY_PLAN_V13: QueryPlanVersion = QueryPlanVersion(13);
pub const QUERY_PLAN_V14: QueryPlanVersion = QueryPlanVersion(14);
pub const QUERY_PLAN_V15: QueryPlanVersion = QueryPlanVersion(15);
pub const QUERY_PLAN_V16: QueryPlanVersion = QueryPlanVersion(16);
pub const QUERY_PLAN_V17: QueryPlanVersion = QueryPlanVersion(17);
pub const QUERY_PLAN_V18: QueryPlanVersion = QueryPlanVersion(18);
pub const QUERY_PLAN_V19: QueryPlanVersion = QueryPlanVersion(19);
pub const QUERY_PLAN_V20: QueryPlanVersion = QueryPlanVersion(20);
pub const QUERY_PLAN_V21: QueryPlanVersion = QueryPlanVersion(21);
pub const MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION: QueryPlanVersion = QUERY_PLAN_V21;

impl fmt::Display for QueryPlanVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum NodeType {
    #[default]
    Unknown = 0,
    VectorSelector = 1,
    MatrixSelector = 2,
    AggregateExpression = 3,
    BinaryExpression = 4,
    FunctionCall = 5,
    NumberLiteral = 6,
    StringLiteral = 7,
    UnaryExpression = 8,
    Subquery = 9,
    Duplicate = 10,
    DeduplicateAndMerge = 11,
    RemoteExecGroup = 12,
    Test = 13,
    DropName = 14,
    StepInvariantExpression = 15,
    RemoteExecConsumer = 16,
    MultiAggregationGroup = 17,
    MultiAggregationInstance = 18,
    SplitFunctionOverRangeVector = 19,
    DuplicateFilter = 20,
    NoOp = 21,
    DataLabelSelector = 22,
    TimeRangeSplit = 23,
    Cache = 24,
    EvaluationRoot = 25,
}

impl NodeType {
    pub fn from_i32(value: i32) -> Self {
        match value {
            1 => Self::VectorSelector,
            2 => Self::MatrixSelector,
            3 => Self::AggregateExpression,
            4 => Self::BinaryExpression,
            5 => Self::FunctionCall,
            6 => Self::NumberLiteral,
            7 => Self::StringLiteral,
            8 => Self::UnaryExpression,
            9 => Self::Subquery,
            10 => Self::Duplicate,
            11 => Self::DeduplicateAndMerge,
            12 => Self::RemoteExecGroup,
            13 => Self::Test,
            14 => Self::DropName,
            15 => Self::StepInvariantExpression,
            16 => Self::RemoteExecConsumer,
            17 => Self::MultiAggregationGroup,
            18 => Self::MultiAggregationInstance,
            19 => Self::SplitFunctionOverRangeVector,
            20 => Self::DuplicateFilter,
            21 => Self::NoOp,
            22 => Self::DataLabelSelector,
            23 => Self::TimeRangeSplit,
            24 => Self::Cache,
            25 => Self::EvaluationRoot,
            _ => Self::Unknown,
        }
    }

    pub fn as_i32(self) -> i32 {
        self as i32
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueryParameters {
    pub original_expression: String,
    pub time_range: QueryTimeRange,
    pub enable_delayed_name_removal: bool,
    pub lookback_delta: Duration,
    pub explain: Vec<i32>,
    pub cache_disabled: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueryPlanEncodingOptions {
    pub include_descriptions: bool,
    pub include_details: bool,
    pub include_node_id: bool,
}

/// A node in a query plan graph.
pub trait Node: Send + Sync {
    fn node_type(&self) -> NodeType;
    fn graph_id(&self) -> usize {
        0
    }
    fn child(&self, idx: usize) -> Option<&dyn Node>;
    fn child_count(&self) -> usize;
    fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String>;
    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String>;
    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool;
    fn merge_hints(&mut self, other: &dyn Node) -> Result<(), String>;
    fn describe(&self) -> String;
    fn children_labels(&self) -> Vec<String>;
    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange;
    fn result_type(&self) -> Result<ValueType, String>;
    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String>;
    fn expression_position(&self) -> Result<PositionRange, String>;
    fn minimum_required_plan_version(
        &self,
        time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String>;
    fn get_node_id(&self) -> i64;
    fn set_node_id(&mut self, id: i64);
    fn type_name(&self) -> &'static str;
    fn as_any(&self) -> &dyn std::any::Any;
    fn to_proto_details(&self) -> Result<Vec<u8>, String>;
    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String>;
    fn clone_box(&self) -> Box<dyn Node>;
}

pub fn children_iter(node: &dyn Node) -> impl Iterator<Item = &dyn Node> {
    (0..node.child_count()).filter_map(move |i| node.child(i))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueriedTimeRange {
    pub min_t: i64,
    pub max_t: i64,
    pub any_data_queried: bool,
}

impl QueriedTimeRange {
    pub const fn new(min_t: i64, max_t: i64) -> Self {
        Self {
            min_t,
            max_t,
            any_data_queried: true,
        }
    }

    pub const fn no_data() -> Self {
        Self {
            min_t: 0,
            max_t: 0,
            any_data_queried: false,
        }
    }

    pub fn union(self, other: Self) -> Self {
        if !self.any_data_queried {
            return other;
        }
        if !other.any_data_queried {
            return self;
        }
        Self::new(self.min_t.min(other.min_t), self.max_t.max(other.max_t))
    }
}

pub fn no_data_queried() -> QueriedTimeRange {
    QueriedTimeRange::no_data()
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RangeParams {
    pub is_set: bool,
    pub range: Duration,
    pub offset_ms: i64,
    pub has_timestamp: bool,
    pub timestamp_ms: i64,
}

pub trait SplitNode: Node {
    fn is_splittable(&self) -> bool;
    fn get_range_params(&self) -> RangeParams;
    fn queried_time_range_with_sub_range(
        &self,
        query_time_range: QueryTimeRange,
        override_range_params: RangeParams,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String>;
}

/// Go `n.(planning.SplitNode)`.
pub fn as_split_node(node: &dyn Node) -> Option<&dyn SplitNode> {
    use crate::optimize::plan::commonsubexpressionelimination::planning_nodes::{
        Duplicate, DuplicateFilter,
    };
    let any = node.as_any();
    if let Some(n) = any.downcast_ref::<crate::planning::core::MatrixSelector>() {
        return Some(n);
    }
    if let Some(n) = any.downcast_ref::<crate::planning::core::Subquery>() {
        return Some(n);
    }
    if let Some(n) = any.downcast_ref::<Duplicate>() {
        return Some(n);
    }
    if let Some(n) = any.downcast_ref::<DuplicateFilter>() {
        return Some(n);
    }
    None
}

static NEXT_GRAPH_ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1);

/// Allocates an identity for a node that may be referenced by several parents. Clones keep the
/// identity, standing in for Go's shared node pointers.
pub fn next_graph_id() -> usize {
    NEXT_GRAPH_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

pub(crate) fn node_key(node: &dyn Node) -> usize {
    match node.graph_id() {
        0 => node as *const dyn Node as *const () as usize,
        id => id,
    }
}
