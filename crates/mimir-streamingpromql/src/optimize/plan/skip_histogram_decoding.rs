//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/skip_histogram_decoding.go.

use crate::optimize::plan::kinds::{AggregationOperation, BinaryOperation, Function};
use crate::optimize::plan::model::{QueryPlan, QueryPlanVersion};
use crate::optimize::plan::node::PlanNode;
use crate::optimize::plan::QueryPlanOptimizationPass;

#[derive(Default)]
pub struct SkipHistogramDecodingOptimizationPass;

impl SkipHistogramDecodingOptimizationPass {
    pub fn new() -> Self {
        Self
    }

    fn apply_to_node(node: &mut PlanNode, skip_histogram_buckets: bool) {
        match node {
            PlanNode::VectorSelector(v) => {
                v.skip_histogram_buckets = skip_histogram_buckets;
                return;
            }
            PlanNode::MatrixSelector(m) => {
                m.skip_histogram_buckets = skip_histogram_buckets;
                return;
            }
            _ => {}
        }

        let child_skip = can_skip_histogram_buckets_below(node, skip_histogram_buckets);
        for idx in 0..node.child_count() {
            if let Some(child) = node.child_mut(idx) {
                Self::apply_to_node(child, child_skip);
            }
        }
    }
}

impl QueryPlanOptimizationPass for SkipHistogramDecodingOptimizationPass {
    fn name(&self) -> &str {
        "Skip decoding histogram buckets"
    }

    fn apply(
        &mut self,
        mut plan: QueryPlan,
        _maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        Self::apply_to_node(&mut plan.root, false);
        Ok(plan)
    }
}

pub fn can_skip_histogram_buckets_below(node: &PlanNode, skip_histogram_buckets: bool) -> bool {
    match node {
        PlanNode::FunctionCall(n) => match n.function {
            Function::HISTOGRAM_COUNT | Function::HISTOGRAM_SUM | Function::HISTOGRAM_AVG => true,
            _ => skip_histogram_buckets && is_histogram_stats_safe_function(n.function),
        },
        PlanNode::AggregateExpression(n) => match n.op {
            AggregationOperation::Sum
            | AggregationOperation::Avg
            | AggregationOperation::Count
            | AggregationOperation::Group
            | AggregationOperation::Limitk
            | AggregationOperation::LimitRatio => skip_histogram_buckets,
            _ => false,
        },
        PlanNode::BinaryExpression(n) => match n.op {
            BinaryOperation::Mul
            | BinaryOperation::Div
            | BinaryOperation::Land
            | BinaryOperation::Lor
            | BinaryOperation::Lunless
            | BinaryOperation::Add
            | BinaryOperation::Sub => skip_histogram_buckets,
            _ => false,
        },
        PlanNode::DeduplicateAndMerge(_)
        | PlanNode::DropName(_)
        | PlanNode::EvaluationRoot(_)
        | PlanNode::StepInvariantExpression(_)
        | PlanNode::UnaryExpression(_) => skip_histogram_buckets,
        _ => false,
    }
}

pub fn is_histogram_stats_safe_function(f: Function) -> bool {
    matches!(
        f,
        Function::RATE
            | Function::INCREASE
            | Function::IRATE
            | Function::DELTA
            | Function::IDELTA
            | Function::SUM_OVER_TIME
            | Function::AVG_OVER_TIME
            | Function::FIRST_OVER_TIME
            | Function::LAST_OVER_TIME
            | Function::COUNT_OVER_TIME
            | Function::PRESENT_OVER_TIME
            | Function::ABSENT_OVER_TIME
            | Function::TS_OF_FIRST_OVER_TIME
            | Function::TS_OF_LAST_OVER_TIME
            | Function::LABEL_REPLACE
            | Function::LABEL_JOIN
            | Function::SORT_BY_LABEL
            | Function::SORT_BY_LABEL_DESC
            | Function::INFO
            | Function::SHARDING_CONCAT
            | Function::SHARDING_AVG
    )
}
