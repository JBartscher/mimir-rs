#![allow(clippy::unwrap_used)]
//! Ports github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/parallel_test.go.

use mimir_frontend::querymiddleware::astmapper::parallel::{
    any_node, can_parallelize, count_vector_selectors, parallelizable_func,
    FUNCS_WITH_DEFAULT_TIME_ARG,
};
use mimir_promql::promqlext::new_promql_parser;
use mimir_promql::{Expr, Parser};

fn parse(expr: &str) -> Expr {
    let (parsed, err) = new_promql_parser().parse_expr(expr);
    assert!(err.is_ok(), "parse error for {expr:?}: {err:?}");
    parsed.unwrap_or_else(|| panic!("no expression for {expr:?}"))
}

// Upstream: pkg/frontend/querymiddleware/astmapper/parallel_test.go::TestCanParallel
#[test]
fn test_can_parallel() {
    let cases = [
        ("sum without (foo) (some_metric)", true),
        ("group without (foo) (some_metric)", true),
        (
            r#"sum(sum by (foo) (bar1{baz="blip"}) / sum by (foo) (bar2{baz="blip"}))"#,
            false,
        ),
        (r#"sum by (foo) (bar1{baz="blip"})"#, true),
    ];
    for (i, (query, expected)) in cases.iter().enumerate() {
        assert_eq!(
            can_parallelize(&parse(query)),
            *expected,
            "case {i}: {query}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/astmapper/parallel_test.go::TestCanParallel_String
#[test]
fn test_can_parallel_string() {
    let cases = [
        (r#"sum by (foo) (rate(bar1{baz="blip"}[1m]))"#, true),
        (
            r#"sum by (foo) (histogram_quantile(0.9, rate(http_request_duration_seconds_bucket[10m])))"#,
            false,
        ),
        (
            "sum by (foo) (quantile_over_time(0.9, http_request_duration_seconds_bucket[10m]))",
            true,
        ),
        (
            r#"sum(count(count(foo{bar="baz"}) by (a,b)) by (instance))"#,
            false,
        ),
        (
            "min_over_time(sum by(group_1) (rate(metric_counter[5m]))[10m:2m])",
            false,
        ),
        ("sum_over_time(rate(metric_counter[5m])[10m:2m])", true),
        (
            "sum by(group_1) (min_over_time(rate(metric_counter[5m])[10m:2m]))",
            true,
        ),
        (
            "max_over_time(deriv(rate(metric_counter[10m])[5m:1m])[10m:])",
            true,
        ),
        (
            "max_over_time(stddev_over_time(deriv(rate(metric_counter[10m])[5m:1m])[2m:1m])[10m:])",
            true,
        ),
        (
            "max_over_time(deriv(sum by (foo) (rate(metric_counter[10m]))[5m:1m])[10m:])",
            false,
        ),
        (
            "max_over_time(stddev_over_time(deriv(count by (foo) (rate(metric_counter[10m]))[5m:1m])[2m:1m])[10m:])",
            false,
        ),
    ];
    for (i, (query, expected)) in cases.iter().enumerate() {
        assert_eq!(
            can_parallelize(&parse(query)),
            *expected,
            "case {i}: {query}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/astmapper/parallel_test.go::TestFunctionsWithDefaultsIsUpToDate
#[test]
fn test_functions_with_defaults_is_up_to_date() {
    let mut names: Vec<&str> = mimir_promql::FUNCTIONS.keys().copied().collect();
    names.sort_unstable();
    for name in names {
        let f = &mimir_promql::FUNCTIONS[name];
        if f.variadic == 0
            || matches!(
                name,
                "label_join"
                    | "round"
                    | "sort_by_label"
                    | "sort_by_label_desc"
                    | "info"
                    | "histogram_quantiles"
                    | "integral"
            )
        {
            continue;
        }
        assert!(
            FUNCS_WITH_DEFAULT_TIME_ARG.contains(&name),
            "function {name:?} has variable arguments and no default time argument entry"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/astmapper/parallel_test.go::TestCountVectorSelectors
#[test]
fn test_count_vector_selectors() {
    let cases = [
        ("1", 0),
        ("metric", 1),
        ("1 + metric", 1),
        ("1 + metric + sum(metric) + sum(rate(metric[1m]))", 3),
    ];
    for (i, (query, expected)) in cases.iter().enumerate() {
        assert_eq!(
            count_vector_selectors(&parse(query)),
            *expected,
            "case {i}: {query}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/astmapper/parallel_test.go::TestEvalPredicate
#[test]
fn test_eval_predicate() {
    let cases = [
        (
            "selector1{} or selector2{}",
            false,
            "should return false if the predicate returns false for all nodes",
        ),
        (
            "selector1{} or selector2{}",
            true,
            "should return true if the predicate returns true for at least one node",
        ),
    ];
    for (i, (query, expected, name)) in cases.iter().enumerate() {
        let expr = parse(query);
        let mut selector_index = 0;
        let mut predicate = |node: &Expr| {
            if let Expr::VectorSelector(_) = node {
                let matched = *expected && selector_index == 0;
                selector_index += 1;
                return matched;
            }
            false
        };
        assert_eq!(
            any_node(&expr, &mut predicate),
            *expected,
            "case {i}: {name}"
        );
    }
}

#[allow(dead_code)]
fn _parallelizable_func_is_exported(name: &str) -> bool {
    parallelizable_func(name)
}
