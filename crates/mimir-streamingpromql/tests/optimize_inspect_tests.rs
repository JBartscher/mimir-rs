#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/inspect_test.go.

use mimir_streamingpromql::optimize::inspect::{self, InspectSelectorsResult};
use mimir_streamingpromql::optimize::plan::kinds::{
    AggregationOperation, BinaryOperation, Function,
};
use mimir_streamingpromql::optimize::plan::model::{LabelMatcher, MatcherType};
use mimir_streamingpromql::optimize::plan::node::{BinaryExpression, PlanNode};

fn matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(name, MatcherType::Equal, value)
}

fn vector(name: &str) -> PlanNode {
    PlanNode::vector_selector(vec![matcher("__name__", name)])
}

fn walk_tree() -> PlanNode {
    let matrix = |name: &str| PlanNode::matrix_selector(vec![matcher("__name__", name)], 300_000);
    let rate = |name: &str| PlanNode::function(Function::RATE, vec![matrix(name)]);
    let sum = |inner| PlanNode::aggregate(AggregationOperation::Sum, inner);
    let binary = PlanNode::BinaryExpression(BinaryExpression {
        op: BinaryOperation::Add,
        lhs: Box::new(sum(rate("a"))),
        rhs: Box::new(sum(rate("b"))),
        vector_matching: None,
        hints: None,
    });
    sum(binary)
}

// Upstream: pkg/streamingpromql/optimize/inspect_test.go::TestWalk
#[test]
fn test_walk() {
    let root = walk_tree();
    let mut visits = 0;
    let mut depths = Vec::new();
    inspect::walk(&root, &mut |node: &PlanNode, path: &[PlanNode]| {
        visits += 1;
        depths.push((node.node_type().to_string(), path.len()));
        Ok(true)
    })
    .unwrap();
    assert_eq!(8, visits);
    let expected: Vec<(&str, usize)> = vec![
        ("AggregateExpression", 0),
        ("BinaryExpression", 1),
        ("AggregateExpression", 2),
        ("FunctionCall", 3),
        ("MatrixSelector", 4),
        ("AggregateExpression", 2),
        ("FunctionCall", 3),
        ("MatrixSelector", 4),
    ];
    assert_eq!(
        expected,
        depths
            .iter()
            .map(|(t, d)| (t.as_str(), *d))
            .collect::<Vec<_>>()
    );

    let mut visits = 0;
    inspect::walk(&root, &mut |_: &PlanNode, path: &[PlanNode]| {
        visits += 1;
        Ok(path.len() < 2)
    })
    .unwrap();
    assert_eq!(4, visits);
}

// Upstream: pkg/streamingpromql/optimize/inspect_test.go::TestInspectSelectors
#[test]
fn test_inspect_selectors() {
    let cases = [
        (
            "raw vector selector",
            vector("some_metric"),
            InspectSelectorsResult {
                has_selectors: true,
                is_rewritten_by_middleware: false,
            },
        ),
        (
            "raw range selector",
            PlanNode::matrix_selector(vec![matcher("__name__", "some_metric")], 300_000),
            InspectSelectorsResult {
                has_selectors: true,
                is_rewritten_by_middleware: false,
            },
        ),
        (
            "function call around selector",
            PlanNode::function(
                Function::RATE,
                vec![PlanNode::matrix_selector(
                    vec![matcher("__name__", "some_metric")],
                    300_000,
                )],
            ),
            InspectSelectorsResult {
                has_selectors: true,
                is_rewritten_by_middleware: false,
            },
        ),
        (
            "middleware sharded query",
            PlanNode::aggregate(AggregationOperation::Sum, vector("__embedded_queries__")),
            InspectSelectorsResult {
                has_selectors: true,
                is_rewritten_by_middleware: true,
            },
        ),
        (
            "middleware subquery spin off",
            PlanNode::aggregate(
                AggregationOperation::Sum,
                PlanNode::function(
                    Function::SUM_OVER_TIME,
                    vec![PlanNode::matrix_selector(
                        vec![matcher("__name__", "__subquery_spinoff__")],
                        300_000,
                    )],
                ),
            ),
            InspectSelectorsResult {
                has_selectors: true,
                is_rewritten_by_middleware: true,
            },
        ),
    ];
    for (name, node, expected) in cases {
        assert_eq!(expected, inspect::inspect_selectors(&node), "{name}");
    }

    assert_eq!(
        InspectSelectorsResult::default(),
        inspect::inspect_selectors(&PlanNode::number(1.0))
    );
}
