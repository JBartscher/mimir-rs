//! Plan node model used by the optimization passes.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/plan.go and
//! planning/core/*.go. Nodes keep the upstream names and semantics; children are
//! owned values rather than protobuf pointers.

use std::collections::BTreeSet;
use std::fmt;

use crate::optimize::plan::kinds::{
    AggregationOperation, BinaryOperation, Function, UnaryOperation, ValueType,
};
use crate::optimize::plan::model::{LabelMatcher, QueryPlanVersion, RangeParams, SubsetMatchers};
pub use crate::types::data::QueryTimeRange;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct VectorMatchFillValues {
    pub lhs_set: bool,
    pub lhs: u64,
    pub rhs_set: bool,
    pub rhs: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct VectorMatching {
    pub card: String,
    pub matching_labels: Vec<String>,
    pub on: bool,
    pub include: Vec<String>,
    pub fill_values: VectorMatchFillValues,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct BinaryExpressionHints {
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}

impl BinaryExpressionHints {
    pub fn is_exclude_matching(&self) -> bool {
        self.include.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggregateExpression {
    pub op: AggregationOperation,
    pub grouping: Vec<String>,
    pub without: bool,
    pub param: Option<Box<PlanNode>>,
    pub inner: Box<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BinaryExpression {
    pub op: BinaryOperation,
    pub lhs: Box<PlanNode>,
    pub rhs: Box<PlanNode>,
    pub vector_matching: Option<VectorMatching>,
    pub hints: Option<BinaryExpressionHints>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DeduplicateAndMerge {
    pub inner: Box<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DropName {
    pub inner: Box<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EvaluationRoot {
    pub inner: Box<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FunctionCall {
    pub function: Function,
    pub args: Vec<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DataLabelSelector {
    pub matchers: Vec<LabelMatcher>,
    pub label_matchers: Vec<LabelMatcher>,
    pub timestamp_ms: Option<i64>,
    pub offset_ms: i64,
    pub range_ms: i64,
    pub inner: Box<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MatrixSelector {
    pub matchers: Vec<LabelMatcher>,
    pub timestamp_ms: Option<i64>,
    pub offset_ms: i64,
    pub range_ms: i64,
    pub skip_histogram_buckets: bool,
    pub anchored: bool,
    pub smoothed: bool,
    pub counter_aware: bool,
    pub anchored_resets_changes: bool,
    pub subsets: Vec<SubsetMatchers>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NoOp {
    pub inner: Box<PlanNode>,
    pub matrix: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NumberLiteral {
    pub value: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StepInvariantExpression {
    pub inner: Box<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StringLiteral {
    pub value: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Subquery {
    pub inner: Box<PlanNode>,
    pub range_ms: i64,
    pub offset_ms: i64,
    pub timestamp_ms: Option<i64>,
    pub step_ms: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UnaryExpression {
    pub op: UnaryOperation,
    pub inner: Box<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VectorSelector {
    pub matchers: Vec<LabelMatcher>,
    pub timestamp_ms: Option<i64>,
    pub offset_ms: i64,
    pub skip_histogram_buckets: bool,
    pub return_sample_timestamps: bool,
    pub return_sample_timestamps_preserve_histograms: bool,
    pub smoothed: bool,
    pub subsets: Vec<SubsetMatchers>,
}

/// Optimization-pass nodes.
#[derive(Clone, Debug, PartialEq)]
pub struct Duplicate {
    pub inner: Box<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DuplicateFilter {
    pub inner: Box<PlanNode>,
    pub filters: Vec<LabelMatcher>,
    pub subset_index: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SplitFunctionCall {
    pub inner: Box<PlanNode>,
    pub ranges: Vec<SplitRange>,
    pub split_interval_ms: i64,
    pub cache_key: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SplitRange {
    /// Exclusive.
    pub start: i64,
    /// Inclusive.
    pub end: i64,
    pub cacheable: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TimeRangeSplit {
    pub inner: Box<PlanNode>,
    pub split_interval_ms: i64,
    pub ranges: Vec<SplitRange>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Cache {
    pub inner: Box<PlanNode>,
    pub cache_key: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MultiAggregationGroup {
    pub inner: Box<PlanNode>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MultiAggregationInstance {
    pub group: Box<PlanNode>,
    pub param: Option<Box<PlanNode>>,
    pub aggregation: AggregateExpression,
    pub filters: Vec<LabelMatcher>,
    pub subset_index: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RemoteExecutionGroup {
    pub nodes: Vec<PlanNode>,
    pub eager_load: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RemoteExecutionConsumer {
    pub group: Box<PlanNode>,
    pub node_index: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum PlanNode {
    NumberLiteral(NumberLiteral),
    StringLiteral(StringLiteral),
    VectorSelector(VectorSelector),
    MatrixSelector(MatrixSelector),
    AggregateExpression(AggregateExpression),
    BinaryExpression(BinaryExpression),
    FunctionCall(FunctionCall),
    Subquery(Subquery),
    UnaryExpression(UnaryExpression),
    StepInvariantExpression(StepInvariantExpression),
    DeduplicateAndMerge(DeduplicateAndMerge),
    DropName(DropName),
    EvaluationRoot(EvaluationRoot),
    DataLabelSelector(DataLabelSelector),
    NoOp(NoOp),
    Duplicate(Duplicate),
    DuplicateFilter(DuplicateFilter),
    SplitFunctionCall(SplitFunctionCall),
    TimeRangeSplit(TimeRangeSplit),
    Cache(Cache),
    MultiAggregationGroup(MultiAggregationGroup),
    MultiAggregationInstance(MultiAggregationInstance),
    RemoteExecutionGroup(RemoteExecutionGroup),
    RemoteExecutionConsumer(RemoteExecutionConsumer),
}

impl PlanNode {
    pub fn number(value: f64) -> Self {
        Self::NumberLiteral(NumberLiteral { value })
    }

    pub fn string(value: impl Into<String>) -> Self {
        Self::StringLiteral(StringLiteral {
            value: value.into(),
        })
    }

    pub fn vector_selector(matchers: Vec<LabelMatcher>) -> Self {
        Self::VectorSelector(VectorSelector {
            matchers,
            timestamp_ms: None,
            offset_ms: 0,
            skip_histogram_buckets: false,
            return_sample_timestamps: false,
            return_sample_timestamps_preserve_histograms: false,
            smoothed: false,
            subsets: Vec::new(),
        })
    }

    pub fn matrix_selector(matchers: Vec<LabelMatcher>, range_ms: i64) -> Self {
        Self::MatrixSelector(MatrixSelector {
            matchers,
            timestamp_ms: None,
            offset_ms: 0,
            range_ms,
            skip_histogram_buckets: false,
            anchored: false,
            smoothed: false,
            counter_aware: false,
            anchored_resets_changes: false,
            subsets: Vec::new(),
        })
    }

    pub fn function(function: Function, args: Vec<PlanNode>) -> Self {
        Self::FunctionCall(FunctionCall { function, args })
    }

    pub fn aggregate(op: AggregationOperation, inner: PlanNode) -> Self {
        Self::AggregateExpression(AggregateExpression {
            op,
            grouping: Vec::new(),
            without: false,
            param: None,
            inner: Box::new(inner),
        })
    }

    pub fn child_count(&self) -> usize {
        match self {
            Self::NumberLiteral(_) | Self::StringLiteral(_) => 0,
            Self::VectorSelector(_) | Self::MatrixSelector(_) => 0,
            Self::AggregateExpression(n) => 1 + usize::from(n.param.is_some()),
            Self::BinaryExpression(_) => 2,
            Self::FunctionCall(n) => n.args.len(),
            Self::Subquery(n) => {
                let _ = n;
                1
            }
            Self::UnaryExpression(_) => 1,
            Self::StepInvariantExpression(_) => 1,
            Self::DeduplicateAndMerge(_) => 1,
            Self::DropName(_) => 1,
            Self::EvaluationRoot(_) => 1,
            Self::DataLabelSelector(_) => 1,
            Self::NoOp(_) => 1,
            Self::Duplicate(_) => 1,
            Self::DuplicateFilter(_) => 1,
            Self::SplitFunctionCall(_) => 1,
            Self::TimeRangeSplit(_) => 1,
            Self::Cache(_) => 1,
            Self::MultiAggregationGroup(_) => 1,
            Self::MultiAggregationInstance(n) => 1 + usize::from(n.param.is_some()),
            Self::RemoteExecutionGroup(n) => n.nodes.len(),
            Self::RemoteExecutionConsumer(_) => 1,
        }
    }

    pub fn child(&self, idx: usize) -> Option<&PlanNode> {
        match self {
            Self::NumberLiteral(_) | Self::StringLiteral(_) => None,
            Self::VectorSelector(_) | Self::MatrixSelector(_) => None,
            Self::AggregateExpression(n) => {
                if idx == 0 {
                    Some(&n.inner)
                } else if idx == 1 {
                    n.param.as_deref()
                } else {
                    None
                }
            }
            Self::BinaryExpression(n) => match idx {
                0 => Some(&n.lhs),
                1 => Some(&n.rhs),
                _ => None,
            },
            Self::FunctionCall(n) => n.args.get(idx),
            Self::Subquery(n) => (idx == 0).then_some(&n.inner),
            Self::UnaryExpression(n) => (idx == 0).then_some(&n.inner),
            Self::StepInvariantExpression(n) => (idx == 0).then_some(&n.inner),
            Self::DeduplicateAndMerge(n) => (idx == 0).then_some(&n.inner),
            Self::DropName(n) => (idx == 0).then_some(&n.inner),
            Self::EvaluationRoot(n) => (idx == 0).then_some(&n.inner),
            Self::DataLabelSelector(n) => (idx == 0).then_some(&n.inner),
            Self::NoOp(n) => (idx == 0).then_some(&n.inner),
            Self::Duplicate(n) => (idx == 0).then_some(&n.inner),
            Self::DuplicateFilter(n) => (idx == 0).then_some(&n.inner),
            Self::SplitFunctionCall(n) => (idx == 0).then_some(&n.inner),
            Self::TimeRangeSplit(n) => (idx == 0).then_some(&n.inner),
            Self::Cache(n) => (idx == 0).then_some(&n.inner),
            Self::MultiAggregationGroup(n) => (idx == 0).then_some(&n.inner),
            Self::MultiAggregationInstance(n) => {
                if idx == 0 {
                    Some(&n.group)
                } else if idx == 1 {
                    n.param.as_deref()
                } else {
                    None
                }
            }
            Self::RemoteExecutionGroup(n) => n.nodes.get(idx),
            Self::RemoteExecutionConsumer(n) => (idx == 0).then_some(&n.group),
        }
    }

    pub fn child_mut(&mut self, idx: usize) -> Option<&mut PlanNode> {
        match self {
            Self::NumberLiteral(_) | Self::StringLiteral(_) => None,
            Self::VectorSelector(_) | Self::MatrixSelector(_) => None,
            Self::AggregateExpression(n) => {
                if idx == 0 {
                    Some(&mut n.inner)
                } else if idx == 1 {
                    n.param.as_deref_mut()
                } else {
                    None
                }
            }
            Self::BinaryExpression(n) => match idx {
                0 => Some(&mut n.lhs),
                1 => Some(&mut n.rhs),
                _ => None,
            },
            Self::FunctionCall(n) => n.args.get_mut(idx),
            Self::Subquery(n) => (idx == 0).then_some(&mut n.inner),
            Self::UnaryExpression(n) => (idx == 0).then_some(&mut n.inner),
            Self::StepInvariantExpression(n) => (idx == 0).then_some(&mut n.inner),
            Self::DeduplicateAndMerge(n) => (idx == 0).then_some(&mut n.inner),
            Self::DropName(n) => (idx == 0).then_some(&mut n.inner),
            Self::EvaluationRoot(n) => (idx == 0).then_some(&mut n.inner),
            Self::DataLabelSelector(n) => (idx == 0).then_some(&mut n.inner),
            Self::NoOp(n) => (idx == 0).then_some(&mut n.inner),
            Self::Duplicate(n) => (idx == 0).then_some(&mut n.inner),
            Self::DuplicateFilter(n) => (idx == 0).then_some(&mut n.inner),
            Self::SplitFunctionCall(n) => (idx == 0).then_some(&mut n.inner),
            Self::TimeRangeSplit(n) => (idx == 0).then_some(&mut n.inner),
            Self::Cache(n) => (idx == 0).then_some(&mut n.inner),
            Self::MultiAggregationGroup(n) => (idx == 0).then_some(&mut n.inner),
            Self::MultiAggregationInstance(n) => {
                if idx == 0 {
                    Some(&mut n.group)
                } else if idx == 1 {
                    n.param.as_deref_mut()
                } else {
                    None
                }
            }
            Self::RemoteExecutionGroup(n) => n.nodes.get_mut(idx),
            Self::RemoteExecutionConsumer(n) => (idx == 0).then_some(&mut n.group),
        }
    }

    pub fn replace_child(&mut self, idx: usize, child: PlanNode) -> Result<(), String> {
        let node_type = self.node_type();
        let slot = self
            .child_mut(idx)
            .ok_or_else(|| format!("child index {idx} out of range for {node_type}"))?;
        *slot = child;
        Ok(())
    }

    pub fn children_time_range(&self, parent: &QueryTimeRange) -> QueryTimeRange {
        match self {
            Self::Subquery(subquery) => {
                crate::planning::core::subquery_children_time_range_with_offset_ms(
                    *parent,
                    std::time::Duration::from_millis(subquery.range_ms.max(0) as u64),
                    std::time::Duration::from_millis(subquery.step_ms.max(1) as u64),
                    subquery.offset_ms,
                    subquery.timestamp_ms,
                )
            }
            // The time range used doesn't matter as long as it is a single step,
            // given the expression is step invariant.
            Self::StepInvariantExpression(_) => QueryTimeRange::new_instant(0),
            _ => *parent,
        }
    }

    pub fn result_type(&self) -> Result<ValueType, String> {
        match self {
            Self::NumberLiteral(_) => Ok(ValueType::Scalar),
            Self::StringLiteral(_) => Ok(ValueType::String),
            Self::VectorSelector(_) => Ok(ValueType::Vector),
            Self::MatrixSelector(_) => Ok(ValueType::Matrix),
            Self::AggregateExpression(n) => n.inner.result_type().map(|t| {
                if t == ValueType::Scalar {
                    ValueType::Scalar
                } else {
                    ValueType::Vector
                }
            }),
            Self::BinaryExpression(n) => {
                let lhs = n.lhs.result_type()?;
                let rhs = n.rhs.result_type()?;
                if lhs == ValueType::Scalar && rhs == ValueType::Scalar {
                    Ok(ValueType::Scalar)
                } else {
                    Ok(ValueType::Vector)
                }
            }
            Self::FunctionCall(n) => match n.function {
                Function::SCALAR | Function::TIME | Function::PI => Ok(ValueType::Scalar),
                _ => Ok(ValueType::Vector),
            },
            Self::Subquery(_) => Ok(ValueType::Matrix),
            Self::UnaryExpression(n) => n.inner.result_type(),
            Self::StepInvariantExpression(n) => n.inner.result_type(),
            Self::DeduplicateAndMerge(n) => n.inner.result_type(),
            Self::DropName(n) => n.inner.result_type(),
            Self::EvaluationRoot(n) => n.inner.result_type(),
            Self::DataLabelSelector(_) => Ok(ValueType::Vector),
            Self::NoOp(n) => {
                if n.matrix {
                    Ok(ValueType::Matrix)
                } else {
                    n.inner.result_type()
                }
            }
            Self::Duplicate(n) => n.inner.result_type(),
            Self::DuplicateFilter(n) => n.inner.result_type(),
            Self::SplitFunctionCall(n) => n.inner.result_type(),
            Self::TimeRangeSplit(n) => n.inner.result_type(),
            Self::Cache(n) => n.inner.result_type(),
            Self::MultiAggregationGroup(n) => n.inner.result_type(),
            Self::MultiAggregationInstance(n) => n.group.result_type(),
            Self::RemoteExecutionGroup(_) => {
                Err("cannot call ResultType on RemoteExecutionGroup node directly, call ResultType on consumer node instead".into())
            }
            Self::RemoteExecutionConsumer(n) => match n.group.as_ref() {
                Self::RemoteExecutionGroup(g) => g
                    .nodes
                    .get(n.node_index as usize)
                    .ok_or_else(|| {
                        format!(
                            "remote execution group has {} nodes, but attempted to get node at index {}",
                            g.nodes.len(),
                            n.node_index
                        )
                    })?
                    .result_type(),
                _ => Err("remote execution consumer group is not a RemoteExecutionGroup".into()),
            },
        }
    }

    pub fn equivalent_to_ignoring_hints_and_children(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::NumberLiteral(a), Self::NumberLiteral(b)) => {
                a.value.to_bits() == b.value.to_bits()
            }
            (Self::StringLiteral(a), Self::StringLiteral(b)) => a.value == b.value,
            (Self::VectorSelector(a), Self::VectorSelector(b)) => {
                a.timestamp_ms == b.timestamp_ms
                    && a.offset_ms == b.offset_ms
                    && a.return_sample_timestamps == b.return_sample_timestamps
                    && a.return_sample_timestamps_preserve_histograms
                        == b.return_sample_timestamps_preserve_histograms
                    && a.smoothed == b.smoothed
            }
            (Self::MatrixSelector(a), Self::MatrixSelector(b)) => {
                a.timestamp_ms == b.timestamp_ms
                    && a.offset_ms == b.offset_ms
                    && a.range_ms == b.range_ms
                    && a.anchored == b.anchored
                    && a.smoothed == b.smoothed
                    && a.counter_aware == b.counter_aware
                    && a.anchored_resets_changes == b.anchored_resets_changes
            }
            (Self::AggregateExpression(a), Self::AggregateExpression(b)) => {
                a.op == b.op && a.grouping == b.grouping && a.without == b.without
            }
            (Self::BinaryExpression(a), Self::BinaryExpression(b)) => {
                a.op == b.op && a.vector_matching == b.vector_matching
            }
            (Self::FunctionCall(a), Self::FunctionCall(b)) => a.function == b.function,
            (Self::Subquery(a), Self::Subquery(b)) => {
                a.range_ms == b.range_ms
                    && a.offset_ms == b.offset_ms
                    && a.timestamp_ms == b.timestamp_ms
                    && a.step_ms == b.step_ms
            }
            (Self::UnaryExpression(a), Self::UnaryExpression(b)) => a.op == b.op,
            (Self::StepInvariantExpression(_), Self::StepInvariantExpression(_)) => true,
            (Self::DeduplicateAndMerge(_), Self::DeduplicateAndMerge(_)) => true,
            (Self::DropName(_), Self::DropName(_)) => true,
            (Self::EvaluationRoot(_), Self::EvaluationRoot(_)) => true,
            (Self::NoOp(a), Self::NoOp(b)) => a.matrix == b.matrix,
            (Self::Duplicate(_), Self::Duplicate(_)) => true,
            (Self::DuplicateFilter(a), Self::DuplicateFilter(b)) => {
                a.filters == b.filters && a.subset_index == b.subset_index
            }
            (Self::SplitFunctionCall(a), Self::SplitFunctionCall(b)) => {
                a.ranges == b.ranges && a.split_interval_ms == b.split_interval_ms
            }
            (Self::TimeRangeSplit(a), Self::TimeRangeSplit(b)) => {
                a.ranges == b.ranges && a.split_interval_ms == b.split_interval_ms
            }
            (Self::Cache(_), Self::Cache(_)) => true,
            (Self::MultiAggregationGroup(_), Self::MultiAggregationGroup(_)) => true,
            (Self::MultiAggregationInstance(a), Self::MultiAggregationInstance(b)) => {
                a.aggregation.op == b.aggregation.op
                    && a.aggregation.grouping == b.aggregation.grouping
                    && a.aggregation.without == b.aggregation.without
                    && a.filters == b.filters
                    && a.subset_index == b.subset_index
            }
            (Self::RemoteExecutionGroup(a), Self::RemoteExecutionGroup(b)) => {
                a.eager_load == b.eager_load
            }
            (Self::RemoteExecutionConsumer(a), Self::RemoteExecutionConsumer(b)) => {
                a.node_index == b.node_index
            }
            _ => false,
        }
    }

    pub fn describe(&self) -> String {
        match self {
            Self::NumberLiteral(n) => format!("{}", n.value),
            Self::StringLiteral(s) => format!("{:?}", s.value),
            Self::VectorSelector(v) => describe_selector(&v.matchers, v.range_ms_opt()),
            Self::MatrixSelector(m) => describe_selector(&m.matchers, Some(m.range_ms)),
            Self::AggregateExpression(n) => {
                let mut s = n.op.name().to_string();
                if !n.grouping.is_empty() || n.without {
                    s.push_str(if n.without { " without (" } else { " by (" });
                    s.push_str(&n.grouping.join(", "));
                    s.push(')');
                }
                s
            }
            Self::BinaryExpression(n) => n.op.name().to_string(),
            Self::FunctionCall(n) => n.function.promql_name().to_string(),
            Self::Subquery(_) => "subquery".into(),
            Self::UnaryExpression(_) => "unary".into(),
            Self::StepInvariantExpression(_) => "step invariant".into(),
            Self::DeduplicateAndMerge(_) => "dedup".into(),
            Self::DropName(_) => "drop name".into(),
            Self::EvaluationRoot(_) => "evaluation root".into(),
            Self::DataLabelSelector(_) => "info".into(),
            Self::NoOp(_) => "noop".into(),
            Self::Duplicate(_) => String::new(),
            Self::DuplicateFilter(n) => {
                format!(
                    "{}, subset index: {}",
                    format_matchers(&n.filters),
                    n.subset_index
                )
            }
            Self::SplitFunctionCall(_) => "split function call".into(),
            Self::TimeRangeSplit(_) => "time range split".into(),
            Self::Cache(_) => "cache".into(),
            Self::MultiAggregationGroup(_) => "multi-aggregation group".into(),
            Self::MultiAggregationInstance(n) => n.aggregation.op.name().to_string(),
            Self::RemoteExecutionGroup(n) => {
                if n.eager_load {
                    "eager load".into()
                } else {
                    String::new()
                }
            }
            Self::RemoteExecutionConsumer(n) => format!("node {}", n.node_index),
        }
    }

    pub fn node_type(&self) -> &'static str {
        match self {
            Self::NumberLiteral(_) => "NumberLiteral",
            Self::StringLiteral(_) => "StringLiteral",
            Self::VectorSelector(_) => "VectorSelector",
            Self::MatrixSelector(_) => "MatrixSelector",
            Self::AggregateExpression(_) => "AggregateExpression",
            Self::BinaryExpression(_) => "BinaryExpression",
            Self::FunctionCall(_) => "FunctionCall",
            Self::Subquery(_) => "Subquery",
            Self::UnaryExpression(_) => "UnaryExpression",
            Self::StepInvariantExpression(_) => "StepInvariantExpression",
            Self::DeduplicateAndMerge(_) => "DeduplicateAndMerge",
            Self::DropName(_) => "DropName",
            Self::EvaluationRoot(_) => "EvaluationRoot",
            Self::DataLabelSelector(_) => "DataLabelSelector",
            Self::NoOp(_) => "NoOp",
            Self::Duplicate(_) => "Duplicate",
            Self::DuplicateFilter(_) => "DuplicateFilter",
            Self::SplitFunctionCall(_) => "SplitFunctionCall",
            Self::TimeRangeSplit(_) => "TimeRangeSplit",
            Self::Cache(_) => "Cache",
            Self::MultiAggregationGroup(_) => "MultiAggregationGroup",
            Self::MultiAggregationInstance(_) => "MultiAggregationInstance",
            Self::RemoteExecutionGroup(_) => "RemoteExecutionGroup",
            Self::RemoteExecutionConsumer(_) => "RemoteExecutionConsumer",
        }
    }

    pub fn minimum_required_plan_version(&self, time_range: &QueryTimeRange) -> QueryPlanVersion {
        let own = match self {
            Self::VectorSelector(v) => {
                if v.smoothed {
                    QueryPlanVersion::V4
                } else {
                    QueryPlanVersion::ZERO
                }
            }
            Self::MatrixSelector(_) => QueryPlanVersion::ZERO,
            Self::Duplicate(d) => match d.inner.result_type() {
                Ok(ValueType::Matrix) if !time_range.is_instant => QueryPlanVersion::V11,
                Ok(ValueType::Scalar) => QueryPlanVersion::V19,
                _ => QueryPlanVersion::ZERO,
            },
            Self::DuplicateFilter(_) => QueryPlanVersion::V7,
            Self::MultiAggregationInstance(n) => {
                if n.param.is_some() {
                    QueryPlanVersion::V15
                } else if !n.filters.is_empty() {
                    QueryPlanVersion::V8
                } else {
                    QueryPlanVersion::V5
                }
            }
            Self::MultiAggregationGroup(_) => QueryPlanVersion::V5,
            Self::RemoteExecutionGroup(n) => {
                if n.nodes.len() > 1 {
                    QueryPlanVersion::V3
                } else {
                    QueryPlanVersion::ZERO
                }
            }
            Self::RemoteExecutionConsumer(_) => QueryPlanVersion::ZERO,
            Self::SplitFunctionCall(_) => QueryPlanVersion::V13,
            Self::TimeRangeSplit(_) => QueryPlanVersion::V14,
            Self::Cache(_) => QueryPlanVersion::V16,
            Self::EvaluationRoot(_) => QueryPlanVersion::V17,
            Self::NoOp(n) => {
                if n.matrix {
                    QueryPlanVersion::V10
                } else {
                    QueryPlanVersion::V9
                }
            }
            _ => QueryPlanVersion::ZERO,
        };
        let mut max_version = own;
        for idx in 0..self.child_count() {
            if let Some(child) = self.child(idx) {
                let child_range = self.children_time_range(time_range);
                max_version = max_version.max(child.minimum_required_plan_version(&child_range));
            }
        }
        max_version
    }

    pub fn walk(&self, visitor: &mut impl FnMut(&PlanNode, &mut Vec<PlanNode>) -> bool) {
        let mut path = Vec::new();
        walk_inner(self, &mut path, visitor);
    }

    pub fn walk_mut(&mut self, visitor: &mut impl FnMut(&mut PlanNode) -> bool) {
        if !visitor(self) {
            return;
        }
        for idx in 0..self.child_count() {
            if let Some(child) = self.child_mut(idx) {
                child.walk_mut(visitor);
            }
        }
    }

    pub fn matchers(&self) -> Option<&[LabelMatcher]> {
        match self {
            Self::VectorSelector(v) => Some(&v.matchers),
            Self::MatrixSelector(m) => Some(&m.matchers),
            _ => None,
        }
    }

    pub fn matchers_mut(&mut self) -> Option<&mut Vec<LabelMatcher>> {
        match self {
            Self::VectorSelector(v) => Some(&mut v.matchers),
            Self::MatrixSelector(m) => Some(&mut m.matchers),
            _ => None,
        }
    }

    pub fn subsets_mut(&mut self) -> Option<&mut Vec<SubsetMatchers>> {
        match self {
            Self::VectorSelector(v) => Some(&mut v.subsets),
            Self::MatrixSelector(m) => Some(&mut m.subsets),
            _ => None,
        }
    }
}

fn walk_inner(
    node: &PlanNode,
    path: &mut Vec<PlanNode>,
    visitor: &mut impl FnMut(&PlanNode, &mut Vec<PlanNode>) -> bool,
) {
    if !visitor(node, path) {
        return;
    }
    if node.child_count() > 0 {
        path.push(node.clone());
        for idx in 0..node.child_count() {
            if let Some(child) = node.child(idx) {
                walk_inner(child, path, visitor);
            }
        }
        path.pop();
    }
}

fn describe_selector(matchers: &[LabelMatcher], range_ms: Option<i64>) -> String {
    let mut s = format_matchers(matchers);
    if let Some(range) = range_ms {
        s.push_str(&format!("[{range}ms]"));
    }
    s
}

pub fn format_matchers(matchers: &[LabelMatcher]) -> String {
    let mut s = String::from("{");
    for (idx, matcher) in matchers.iter().enumerate() {
        if idx > 0 {
            s.push_str(", ");
        }
        s.push_str(&format!(
            "{}{}\"{}\"",
            matcher.name,
            matcher.match_type.operator_symbol(),
            matcher.value
        ));
    }
    s.push('}');
    s
}

pub fn compare_matchers(a: &LabelMatcher, b: &LabelMatcher) -> std::cmp::Ordering {
    a.name
        .cmp(&b.name)
        .then_with(|| (a.match_type as u8).cmp(&(b.match_type as u8)))
        .then_with(|| a.value.cmp(&b.value))
}

pub fn label_matcher_slices_equal(a: &[LabelMatcher], b: &[LabelMatcher]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.equal(b))
}

pub fn collect_selector_matchers(node: &PlanNode) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    node.walk(&mut |n, _| {
        if let Some(matchers) = n.matchers() {
            for matcher in matchers {
                names.insert(matcher.name.clone());
            }
        }
        true
    });
    names
}

impl fmt::Display for PlanNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.describe())
    }
}

impl VectorSelector {
    fn range_ms_opt(&self) -> Option<i64> {
        None
    }
}

pub fn matrix_selector_from(node: &PlanNode) -> Option<&MatrixSelector> {
    match node {
        PlanNode::MatrixSelector(m) => Some(m),
        _ => None,
    }
}

pub fn vector_selector_from(node: &PlanNode) -> Option<&VectorSelector> {
    match node {
        PlanNode::VectorSelector(v) => Some(v),
        _ => None,
    }
}

pub fn aggregate_from(node: &PlanNode) -> Option<&AggregateExpression> {
    match node {
        PlanNode::AggregateExpression(a) => Some(a),
        _ => None,
    }
}

pub fn function_from(node: &PlanNode) -> Option<&FunctionCall> {
    match node {
        PlanNode::FunctionCall(f) => Some(f),
        _ => None,
    }
}

pub fn subquery_from(node: &PlanNode) -> Option<&Subquery> {
    match node {
        PlanNode::Subquery(s) => Some(s),
        _ => None,
    }
}

pub fn duplicate_from(node: &PlanNode) -> Option<&Duplicate> {
    match node {
        PlanNode::Duplicate(d) => Some(d),
        _ => None,
    }
}

pub fn remote_execution_group_from(node: &PlanNode) -> Option<&RemoteExecutionGroup> {
    match node {
        PlanNode::RemoteExecutionGroup(g) => Some(g),
        _ => None,
    }
}

pub fn range_params_from(node: &PlanNode) -> Option<RangeParams> {
    match node {
        PlanNode::MatrixSelector(m) => Some(RangeParams {
            is_set: true,
            range_ms: m.range_ms,
            offset_ms: m.offset_ms,
            has_timestamp: m.timestamp_ms.is_some(),
            timestamp_ms: m.timestamp_ms.unwrap_or(0),
        }),
        PlanNode::Subquery(s) => Some(RangeParams {
            is_set: true,
            range_ms: s.range_ms,
            offset_ms: s.offset_ms,
            has_timestamp: s.timestamp_ms.is_some(),
            timestamp_ms: s.timestamp_ms.unwrap_or(0),
        }),
        PlanNode::Duplicate(d) => range_params_from(&d.inner),
        PlanNode::DuplicateFilter(f) => range_params_from(&f.inner),
        PlanNode::SplitFunctionCall(s) => range_params_from(&s.inner),
        _ => None,
    }
}

pub fn is_splittable(node: &PlanNode) -> bool {
    match node {
        PlanNode::MatrixSelector(m) => !m.smoothed && !m.anchored,
        PlanNode::Subquery(_) => true,
        PlanNode::Duplicate(d) => is_splittable(&d.inner),
        PlanNode::DuplicateFilter(f) => is_splittable(&f.inner),
        PlanNode::SplitFunctionCall(_) => true,
        _ => false,
    }
}

pub fn unwrap_duplicate(node: &PlanNode) -> &PlanNode {
    match node {
        PlanNode::Duplicate(d) => unwrap_duplicate(&d.inner),
        PlanNode::DuplicateFilter(f) => unwrap_duplicate(&f.inner),
        _ => node,
    }
}

pub fn has_selector(node: &PlanNode) -> bool {
    let mut found = false;
    node.walk(&mut |n, _| {
        if matches!(n, PlanNode::VectorSelector(_) | PlanNode::MatrixSelector(_)) {
            found = true;
            return false;
        }
        true
    });
    found
}

pub fn is_spun_off(node: &PlanNode) -> bool {
    match node {
        PlanNode::MatrixSelector(m) => m.matchers.iter().any(|m| {
            m.name == crate::optimize::plan::model::METRIC_NAME_LABEL
                && m.match_type == crate::optimize::plan::model::MatcherType::Equal
                && m.value == "__subquery_spinoff__"
        }),
        _ => false,
    }
}

pub fn is_sharded(node: &PlanNode) -> bool {
    match node {
        PlanNode::VectorSelector(v) => v.matchers.iter().any(|m| {
            m.name == crate::optimize::plan::model::METRIC_NAME_LABEL
                && m.match_type == crate::optimize::plan::model::MatcherType::Equal
                && m.value == "__embedded_queries__"
        }),
        _ => false,
    }
}
