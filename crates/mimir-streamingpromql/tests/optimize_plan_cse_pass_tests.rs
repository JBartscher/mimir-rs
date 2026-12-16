#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go.

use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::optimization_pass::OptimizationPass;
use mimir_streamingpromql::optimize::plan::kinds::BinaryOperation;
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

fn vector_with_extra(name: &str, extra: (&str, &str)) -> PlanNode {
    PlanNode::vector_selector(vec![
        matcher(METRIC_NAME_LABEL, name),
        matcher(extra.0, extra.1),
    ])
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

fn plan(root: PlanNode, time_range: QueryTimeRange) -> QueryPlan {
    QueryPlan::new(
        root,
        QueryParameters {
            time_range,
            ..Default::default()
        },
    )
}

fn count_node(node: &PlanNode, node_type: &str) -> usize {
    let mut count = usize::from(node.node_type() == node_type);
    for idx in 0..node.child_count() {
        if let Some(child) = node.child(idx) {
            count += count_node(child, node_type);
        }
    }
    count
}

fn vector_skip_flags(node: &PlanNode, flags: &mut Vec<bool>) {
    if let PlanNode::VectorSelector(selector) = node {
        flags.push(selector.skip_histogram_buckets);
    }
    for idx in 0..node.child_count() {
        if let Some(child) = node.child(idx) {
            vector_skip_flags(child, flags);
        }
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestOptimizationPass
#[test]
fn test_optimization_pass() {
    let mut pass = OptimizationPass::new(true, true);
    let result = pass
        .apply(
            plan(
                binary(vector("foo"), vector("foo")),
                QueryTimeRange::new_instant(0),
            ),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert_eq!(2, count_node(&result.root, "Duplicate"));
    assert_eq!(1, pass.duplication_nodes_introduced);
    assert_eq!(1, pass.duplicate_selectors_eliminated);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestOptimizationPass_HintsHandling
#[test]
fn test_optimization_pass_hints_handling() {
    for (left_skip, right_skip) in [(true, false), (false, true)] {
        let mut lhs = vector("some_metric");
        let mut rhs = vector("some_metric");
        if let PlanNode::VectorSelector(selector) = &mut lhs {
            selector.skip_histogram_buckets = left_skip;
        }
        if let PlanNode::VectorSelector(selector) = &mut rhs {
            selector.skip_histogram_buckets = right_skip;
        }
        let mut pass = OptimizationPass::new(true, true);
        let result = pass
            .apply(
                plan(binary(lhs, rhs), QueryTimeRange::new_instant(0)),
                QueryPlanVersion::V21,
            )
            .unwrap();
        assert_eq!(2, count_node(&result.root, "Duplicate"));
        let mut flags = Vec::new();
        vector_skip_flags(&result.root, &mut flags);
        assert!(flags.iter().all(|skip| !skip), "skip flags: {flags:?}");
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestOptimizationPass_SubsetSelectorEliminationDisabled
#[test]
fn test_optimization_pass_subset_selector_elimination_disabled() {
    let root = binary(vector("foo"), vector_with_extra("foo", ("env", "bar")));
    for (enabled, max_version, expected_duplicates, expected_filters) in [
        (true, QueryPlanVersion::V7, 2, 1),
        (false, QueryPlanVersion::V7, 0, 0),
        (true, QueryPlanVersion::V6, 0, 0),
        (false, QueryPlanVersion::V6, 0, 0),
    ] {
        let mut pass = OptimizationPass::new(enabled, true);
        let result = pass
            .apply(
                plan(root.clone(), QueryTimeRange::new_instant(0)),
                max_version,
            )
            .unwrap();
        assert_eq!(
            expected_duplicates,
            count_node(&result.root, "Duplicate"),
            "enabled={enabled} max_version={max_version:?}"
        );
        assert_eq!(
            expected_filters,
            count_node(&result.root, "DuplicateFilter"),
            "enabled={enabled} max_version={max_version:?}"
        );
    }
}
