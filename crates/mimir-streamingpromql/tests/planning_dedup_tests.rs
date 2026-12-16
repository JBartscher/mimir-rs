#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning_test.go.

use mimir_streamingpromql::expression::build_plan;
use mimir_streamingpromql::planning::Node;
use mimir_streamingpromql::types::QueryTimeRange;

fn plan_root(expr: &str) -> Box<dyn Node> {
    build_plan(
        expr,
        QueryTimeRange::new_instant(1_000),
        300_000,
        false,
        Vec::new(),
    )
    .unwrap()
    .root
    .unwrap()
}

// Upstream: pkg/streamingpromql/planning_test.go::TestDeduplicateAndMergePlanning
#[test]
fn test_deduplicate_and_merge_planning() {
    let cases = [
        ("-some_metric", "DeduplicateAndMerge", "UnaryExpression"),
        (
            "metric_a or metric_b",
            "DeduplicateAndMerge",
            "BinaryExpression",
        ),
        ("hour(some_metric)", "DeduplicateAndMerge", "FunctionCall"),
        (
            "rate(some_metric[5m])",
            "DeduplicateAndMerge",
            "FunctionCall",
        ),
        ("abs(some_metric)", "DeduplicateAndMerge", "FunctionCall"),
        (
            "label_join(some_metric, \"new_label\", \"-\", \"label1\")",
            "DeduplicateAndMerge",
            "FunctionCall",
        ),
        ("some_metric * 2", "DeduplicateAndMerge", "BinaryExpression"),
        ("some_metric > 2", "BinaryExpression", ""),
        (
            "some_metric > bool 2",
            "DeduplicateAndMerge",
            "BinaryExpression",
        ),
        ("sort(some_metric)", "FunctionCall", ""),
        ("absent_over_time(some_metric[5m])", "FunctionCall", ""),
    ];
    for (expr, root_type, child_type) in cases {
        let root = plan_root(expr);
        assert_eq!(root_type, root.type_name(), "{expr}");
        if !child_type.is_empty() {
            assert_eq!(child_type, root.child(0).unwrap().type_name(), "{expr}");
        }
    }
}

// Upstream: pkg/streamingpromql/planning_test.go::TestFunctionNeedsDeduplicationHandlesAllKnownFunctions
#[test]
fn test_function_needs_deduplication_handles_all_known_functions() {
    use mimir_streamingpromql::expression::function_needs_deduplication;

    for name in mimir_promql::FUNCTIONS.keys() {
        let _ = function_needs_deduplication(name);
    }
    assert!(function_needs_deduplication("rate"));
    assert!(function_needs_deduplication("histogram_quantile"));
    assert!(!function_needs_deduplication("time"));
}
