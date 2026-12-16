#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go.

use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::optimization_pass::OptimizationPass;
use mimir_streamingpromql::optimize::plan::kinds::{BinaryOperation, Function};
use mimir_streamingpromql::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryParameters, QueryPlan, QueryPlanVersion, METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::node::{BinaryExpression, PlanNode};
use mimir_streamingpromql::optimize::plan::QueryPlanOptimizationPass;
use mimir_streamingpromql::types::QueryTimeRange;

fn matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(name, MatcherType::Equal, value)
}

fn vector(name: &str) -> PlanNode {
    PlanNode::vector_selector(vec![matcher(METRIC_NAME_LABEL, name)])
}

fn matrix(name: &str) -> PlanNode {
    PlanNode::matrix_selector(vec![matcher(METRIC_NAME_LABEL, name)], 300_000)
}

fn binary(lhs: PlanNode, rhs: PlanNode) -> PlanNode {
    PlanNode::BinaryExpression(BinaryExpression {
        op: BinaryOperation::Add,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        vector_matching: None,
        hints: None,
    })
}

fn apply(
    root: PlanNode,
    time_range: QueryTimeRange,
    range_vector_cse: bool,
    max_version: QueryPlanVersion,
) -> QueryPlan {
    let mut pass = OptimizationPass::new(true, range_vector_cse);
    pass.apply(
        QueryPlan::new(
            root,
            QueryParameters {
                time_range,
                ..Default::default()
            },
        ),
        max_version,
    )
    .unwrap()
}

fn duplicate_count(node: &PlanNode) -> usize {
    let mut count = usize::from(matches!(node, PlanNode::Duplicate(_)));
    for idx in 0..node.child_count() {
        if let Some(child) = node.child(idx) {
            count += duplicate_count(child);
        }
    }
    count
}

fn range_matrix_expr() -> PlanNode {
    binary(
        PlanNode::function(Function::RATE, vec![matrix("foo")]),
        PlanNode::function(Function::INCREASE, vec![matrix("foo")]),
    )
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestOptimizationPass_RangeQueryRangeVectorCSEDisabled
#[test]
fn test_optimization_pass_range_query_range_vector_cse_disabled() {
    let range = QueryTimeRange::new_range(0, 3_600_000, 60_000);
    assert_eq!(
        0,
        duplicate_count(&apply(range_matrix_expr(), range, false, QueryPlanVersion::V21).root)
    );
    assert_eq!(
        2,
        duplicate_count(&apply(range_matrix_expr(), range, true, QueryPlanVersion::V21).root)
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestOptimizationPass_RangeQueryRangeVectorCSEVersionGating
#[test]
fn test_optimization_pass_range_query_range_vector_cse_version_gating() {
    let instant = QueryTimeRange::new_instant(0);
    let range = QueryTimeRange::new_range(0, 3_600_000, 60_000);
    assert_eq!(
        2,
        duplicate_count(&apply(range_matrix_expr(), instant, true, QueryPlanVersion::V11).root)
    );
    assert_eq!(
        2,
        duplicate_count(&apply(range_matrix_expr(), range, true, QueryPlanVersion::V11).root)
    );
    assert_eq!(
        0,
        duplicate_count(&apply(range_matrix_expr(), range, true, QueryPlanVersion::V10).root)
    );
    assert_eq!(
        QueryPlanVersion::V11,
        apply(range_matrix_expr(), range, true, QueryPlanVersion::V11).version
    );
    assert_eq!(
        QueryPlanVersion::ZERO,
        apply(range_matrix_expr(), range, true, QueryPlanVersion::V10).version
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestOptimizationPass_ScalarCSEVersionGating
#[test]
fn test_optimization_pass_scalar_cse_version_gating() {
    let scalar = || PlanNode::function(Function::SCALAR, vec![vector("foo")]);
    let root = binary(scalar(), binary(scalar(), PlanNode::number(2.0)));
    let instant = QueryTimeRange::new_instant(0);
    assert_eq!(
        2,
        duplicate_count(&apply(root.clone(), instant, true, QueryPlanVersion::V19).root)
    );
    assert_eq!(
        0,
        duplicate_count(&apply(root.clone(), instant, true, QueryPlanVersion::V18).root)
    );
    assert_eq!(
        QueryPlanVersion::V19,
        apply(root.clone(), instant, true, QueryPlanVersion::V19).version
    );
    assert_eq!(
        QueryPlanVersion::ZERO,
        apply(root, instant, true, QueryPlanVersion::V18).version
    );
}
