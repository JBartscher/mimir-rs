#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/subqueryspinoff/spinoff_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::astmapper::astmapper::MapContext;
use mimir_frontend::querymiddleware::astmapper::subquery_spin_off_wrapper::{
    SelectorSubquerySpinOffWrapper, SubquerySpinOffWrapper,
};
use mimir_frontend::querymiddleware::subqueryspinoff::metrics::{
    Metrics, SKIPPED_REASON_DOWNSTREAM_QUERIES, SKIPPED_REASON_MAPPING_FAILED,
    SKIPPED_REASON_NO_SUBQUERIES, SKIPPED_REASON_PARSING_FAILED,
};
use mimir_frontend::querymiddleware::subqueryspinoff::{map, Options};
use mimir_promql::{parse_expr, Expr};

const MAPPER_TIMEOUT: Duration = Duration::from_secs(10);

fn parse(input: &str) -> Expr {
    let (expr, result) = parse_expr(input);
    assert!(result.is_ok(), "parse error for {input:?}: {result:?}");
    expr.unwrap_or_else(|| panic!("no expression for {input:?}"))
}

fn default_step(_: i64) -> i64 {
    60_000
}

fn map_query(input: &str, opts: Options) -> (Option<Expr>, Metrics) {
    let metrics = Metrics::new(None);
    let wrapper = SelectorSubquerySpinOffWrapper::new();
    let expr = parse(input);
    let outcome = map(
        &MapContext::background(),
        &expr,
        &wrapper,
        &metrics,
        &default_step,
        MAPPER_TIMEOUT,
        opts,
    );
    (outcome.expr, metrics)
}

fn skipped_counts(metrics: &Metrics) -> [f64; 4] {
    [
        metrics.skipped_count(SKIPPED_REASON_PARSING_FAILED),
        metrics.skipped_count(SKIPPED_REASON_MAPPING_FAILED),
        metrics.skipped_count(SKIPPED_REASON_NO_SUBQUERIES),
        metrics.skipped_count(SKIPPED_REASON_DOWNSTREAM_QUERIES),
    ]
}

// Upstream: pkg/frontend/querymiddleware/subqueryspinoff/spinoff_test.go::TestMap
#[test]
fn test_map() {
    let worth_spinning_off = "avg_over_time((foo * bar)[3d:1m])";
    let with_downstream = "avg_over_time((foo * bar)[3d:1m]) * avg_over_time(foo[3d])";
    let many_spinoffs = "avg_over_time((foo * bar)[3d:1m]) * max_over_time((foo * bar)[2d:5m])";
    let excess_downstream =
        "avg_over_time((foo * bar)[3d:1m]) * avg_over_time(foo[3d]) * avg_over_time(baz[3d])";

    for (input, expected_spinoffs) in [
        (worth_spinning_off, 1),
        (with_downstream, 1),
        (many_spinoffs, 2),
        ("max_over_time(rate(metric_counter[1m])[2h:1m] offset 1h)", 1),
        (
            "min_over_time(sum by(group_1) (rate(metric_counter[5m]))[2h:])",
            1,
        ),
        (
            "max_over_time(deriv(rate(metric_counter[10m])[5m:1m])[2h:])",
            1,
        ),
        (
            "max_over_time(stddev_over_time(deriv(rate(metric_counter[10m])[5m:1m])[2m:])[2h:])",
            1,
        ),
        (
            "max_over_time(rate(metric_counter[1m])[2h:1m]) * on (group_1) group_left() max by (group_1)(rate(metric_counter[1m]))",
            1,
        ),
    ] {
        let (mapped, metrics) = map_query(input, Options::default());
        assert!(mapped.is_some(), "expected spin-off for {input:?}");
        assert_eq!(metrics.spin_off_successes.get(), 1.0);
        assert_eq!(metrics.spun_off_subqueries.get(), expected_spinoffs as f64);
        assert_eq!(metrics.histogram_sample_count(), 1);
        assert_eq!(skipped_counts(&metrics), [0.0, 0.0, 0.0, 0.0]);
    }

    for (input, expected_reason) in [
        ("avg_over_time(foo[3d:1m])", SKIPPED_REASON_NO_SUBQUERIES),
        (
            "sum(count(count(metric_counter) by (group_1, group_2)) by (group_1))",
            SKIPPED_REASON_NO_SUBQUERIES,
        ),
        (
            "max_over_time(rate(metric_counter[1m])[30m:1m])",
            SKIPPED_REASON_NO_SUBQUERIES,
        ),
        (
            "max_over_time(rate(metric_counter[1m])[2h:15m])",
            SKIPPED_REASON_NO_SUBQUERIES,
        ),
        (excess_downstream, SKIPPED_REASON_DOWNSTREAM_QUERIES),
    ] {
        let (mapped, metrics) = map_query(input, Options::default());
        assert!(mapped.is_none(), "expected no spin-off for {input:?}");
        assert_eq!(metrics.spin_off_successes.get(), 0.0);
        assert_eq!(metrics.spun_off_subqueries.get(), 0.0);
        assert_eq!(metrics.histogram_sample_count(), 0);
        assert_eq!(metrics.skipped_count(expected_reason), 1.0);
    }

    let (mapped, metrics) = map_query(
        excess_downstream,
        Options {
            spin_off_with_excess_downstream_queries: true,
            ..Options::default()
        },
    );
    assert!(mapped.is_some());
    assert_eq!(metrics.spin_off_successes.get(), 1.0);
    assert_eq!(metrics.spun_off_subqueries.get(), 1.0);
    assert_eq!(skipped_counts(&metrics), [0.0, 0.0, 0.0, 0.0]);

    let wrapper = SelectorSubquerySpinOffWrapper::new();
    let metrics = Metrics::new(None);
    let expr = parse(worth_spinning_off);
    let outcome = map(
        &MapContext::cancelled(),
        &expr,
        &wrapper,
        &metrics,
        &default_step,
        MAPPER_TIMEOUT,
        Options::default(),
    );
    assert!(outcome.expr.is_none());
    assert_eq!(metrics.skipped_count(SKIPPED_REASON_MAPPING_FAILED), 1.0);
    assert_eq!(metrics.spin_off_successes.get(), 0.0);
    assert_eq!(metrics.histogram_sample_count(), 0);
}

#[test]
fn test_selector_wrapper_exact_output() {
    let wrapper = SelectorSubquerySpinOffWrapper::new();
    let expr = parse("(foo * bar)[3d:1m]");
    let Expr::Subquery(subquery) = expr else {
        panic!("expected subquery");
    };
    let wrapped = wrapper
        .wrap_subquery(&subquery, Duration::from_secs(60))
        .unwrap_or_else(|err| panic!("{err}"));
    let rendered = wrapped.to_string();
    for expected in [
        "__subquery_spinoff__",
        "__query__=\"(foo * bar)\"",
        "__range__=\"72h0m0s\"",
        "__step__=\"1m0s\"",
    ] {
        assert!(
            rendered.contains(expected),
            "expected {rendered:?} to contain {expected:?}"
        );
    }

    let downstream = wrapper
        .wrap_downstream_query(&parse("foo"))
        .unwrap_or_else(|err| panic!("{err}"));
    assert!(downstream.to_string().contains("__downstream_query__"));
}
