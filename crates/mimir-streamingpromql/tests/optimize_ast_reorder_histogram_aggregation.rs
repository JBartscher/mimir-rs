#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/reorder_histogram_aggregation_test.go

use mimir_streamingpromql::expression::parse_expression;
use mimir_streamingpromql::optimize::ast::ReorderHistogramAggregation;

fn test_cases() -> Vec<(&'static str, &'static str)> {
    vec![
        ("histogram_sum(sum(foo))", "sum(histogram_sum(foo))"),
        ("sum(histogram_sum(foo))", "sum(histogram_sum(foo))"),
        ("histogram_sum(avg(foo))", "avg(histogram_sum(foo))"),
        ("avg(histogram_sum(foo))", "avg(histogram_sum(foo))"),
        (
            "histogram_sum(sum(rate(foo[2m])))",
            "sum(histogram_sum(rate(foo[2m])))",
        ),
        (
            "sum(histogram_sum(rate(foo[2m])))",
            "sum(histogram_sum(rate(foo[2m])))",
        ),
        (
            "histogram_sum(avg(rate(foo[2m])))",
            "avg(histogram_sum(rate(foo[2m])))",
        ),
        (
            "avg(histogram_sum(rate(foo[2m])))",
            "avg(histogram_sum(rate(foo[2m])))",
        ),
        ("histogram_count(sum(foo))", "sum(histogram_count(foo))"),
        ("sum(histogram_count(foo))", "sum(histogram_count(foo))"),
        ("histogram_count(avg(foo))", "avg(histogram_count(foo))"),
        ("avg(histogram_count(foo))", "avg(histogram_count(foo))"),
        (
            "histogram_count(sum(rate(foo[2m])))",
            "sum(histogram_count(rate(foo[2m])))",
        ),
        (
            "sum(histogram_count(rate(foo[2m])))",
            "sum(histogram_count(rate(foo[2m])))",
        ),
        (
            "histogram_count(avg(rate(foo[2m])))",
            "avg(histogram_count(rate(foo[2m])))",
        ),
        (
            "avg(histogram_count(rate(foo[2m])))",
            "avg(histogram_count(rate(foo[2m])))",
        ),
        (
            "(((histogram_sum(sum(foo)))))",
            "(((sum(histogram_sum(foo)))))",
        ),
        (
            "histogram_count((((avg(((rate((foo[2m])))))))))",
            "avg(histogram_count(rate(foo[2m])))",
        ),
        ("histogram_sum(sum(foo+bar))", "sum(histogram_sum(foo+bar))"),
        (
            "histogram_sum(sum(foo)+sum(bar))",
            "histogram_sum(sum(foo)+sum(bar))",
        ),
        (
            "histogram_sum(sum by (job) (foo))",
            "sum by (job) (histogram_sum(foo))",
        ),
        (
            "histogram_sum(sum without (job) (foo))",
            "sum without (job) (histogram_sum(foo))",
        ),
        (
            "histogram_sum(rate(foo[2m]))",
            "histogram_sum(rate(foo[2m]))",
        ),
        (
            "3 + (((histogram_sum(sum(foo)))))",
            "3 + (((sum(histogram_sum(foo)))))",
        ),
        (
            "vector(3) + (((histogram_sum(sum(foo)))))",
            "vector(3) + (((sum(histogram_sum(foo)))))",
        ),
        (
            "histogram_sum(sum(foo @ 1234 * bar))",
            "sum(histogram_sum(foo @ 1234 * bar))",
        ),
        ("histogram_sum(max(foo))", "histogram_sum(max(foo))"),
        ("max(histogram_sum(foo))", "max(histogram_sum(foo))"),
        ("histogram_count(max(foo))", "histogram_count(max(foo))"),
        ("max(histogram_count(foo))", "max(histogram_count(foo))"),
        ("histogram_sum(count(foo))", "histogram_sum(count(foo))"),
        ("count(histogram_sum(foo))", "count(histogram_sum(foo))"),
        ("histogram_count(group(foo))", "histogram_count(group(foo))"),
        ("group(histogram_count(foo))", "group(histogram_count(foo))"),
        (
            "histogram_sum(sum by (__name__) (foo))",
            "histogram_sum(sum by (__name__) (foo))",
        ),
        (
            r#"histogram_sum(sum({__name__=~"foo.*"}))"#,
            r#"histogram_sum(sum({__name__=~"foo.*"}))"#,
        ),
        (
            r#"histogram_sum(sum(rate({__name__=~"foo.*"}[2m])))"#,
            r#"histogram_sum(sum(rate({__name__=~"foo.*"}[2m])))"#,
        ),
    ]
}

// Upstream: pkg/streamingpromql/optimize/ast/reorder_histogram_aggregation_test.go::TestReorderHistogramAggregation
#[test]
fn test_reorder_histogram_aggregation() {
    for (input, expected) in test_cases() {
        let expected_expr = parse_expression(expected).unwrap_or_else(|e| panic!("{e}"));
        let mut input_expr = parse_expression(input).unwrap_or_else(|e| panic!("{e}"));
        // Match the upstream test, which runs Prometheus' preprocessing step
        // before applying the mapper.
        mimir_streamingpromql::expression::preprocess_expr(&mut input_expr, 1000, 1000, 0)
            .unwrap_or_else(|e| panic!("{e}"));
        let mut pass = ReorderHistogramAggregation::new();
        pass.apply_expr(&mut input_expr)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            expected_expr.to_string(),
            input_expr.to_string(),
            "input: {input}"
        );
        assert_eq!(input != expected, pass.has_changed(), "input: {input}");
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/reorder_histogram_aggregation_test.go::TestReorderHistogramAggregationWithData
#[test]
fn test_reorder_histogram_aggregation_with_data() {
    use mimir_streamingpromql::test_engine::TestEngine;

    let mut data = String::from(
        "load 1m
",
    );
    data.push_str("  foo {{schema:0 sum:4 count:4 buckets:[1 2 1]}}+{{sum:2 count:1 buckets:[1] offset:1}}x100
");
    data.push_str("  bar {{schema:0 sum:4 count:4 buckets:[1 2 1]}}+{{sum:4 count:2 buckets:[1 2] offset:1}}x100
");
    let engine = TestEngine::new(&data).unwrap_or_else(|e| panic!("{e}"));

    for (input, expected) in test_cases() {
        if input == expected {
            continue;
        }
        for (name, original, rewritten) in [
            (
                "instant",
                engine.eval_instant(input, 100 * 60_000),
                engine.eval_instant(expected, 100 * 60_000),
            ),
            (
                "range",
                engine.eval_range(input, 0, 100 * 60_000, 20_000),
                engine.eval_range(expected, 0, 100 * 60_000, 20_000),
            ),
        ] {
            assert_eq!(original.error, rewritten.error, "{name} input: {input}");
            assert_eq!(original.value, rewritten.value, "{name} input: {input}");
        }
    }
}
