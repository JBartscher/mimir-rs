#![allow(clippy::unwrap_used)]
//! Hints, @ modifier, info and subquery tests from upstream engine_test.go (part 2).

mod engine_unit_support;

use std::time::{Duration, UNIX_EPOCH};

use engine_unit_support::*;
use mimir_promql::engine::Value;
use mimir_promql::engine::{find_min_max_time_public, preprocess_expr, Engine, EngineOpts};
use mimir_promql::labels::Labels;
use mimir_promql::Expr;
use mimir_promql::{Options, Parser, PromQLParser};

fn vector_at(value: Value) -> Vec<mimir_promql::engine::EvalSample> {
    as_vector(value)
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestFindMinMaxTimeForInfo
fn test_find_min_max_time_for_info() {
    let parser = PromQLParser::new(Options {
        enable_experimental_functions: true,
        ..Options::default()
    });
    let cases = [
        ("mixed fixed references", "info(metric @ 120 or other_metric @ 480)", 480_000, 540_000, 115_001, 540_000),
        ("mixed offsets", "info(metric offset 2m or other_metric offset 6m)", 480_000, 540_000, 115_001, 540_000),
        ("selector-free input", "info(label_replace(label_replace(vector(1), \"instance\", \"a\", \"__name__\", \".*\"), \"job\", \"1\", \"__name__\", \".*\"))", 480_000, 540_000, 475_001, 540_000),
        ("offset subquery", "last_over_time((info(metric @ 120 or other_metric @ 480))[5m:1m] offset 6m)", 1_200_000, 1_260_000, 115_001, 900_000),
        ("anchored offset subquery", "last_over_time((info(metric @ 120 or other_metric @ 480))[5m:1m] @ 1200 offset 6m)", 1_200_000, 1_260_000, 115_001, 840_000),
        ("uniform fixed reference remains narrow", "info(metric @ 120 or other_metric @ 120)", 480_000, 540_000, 115_001, 120_000),
        ("uniform short range includes metadata lookback", "info(last_over_time(metric[1s]))", 480_000, 540_000, 475_001, 540_000),
        ("uniform fixed short range includes metadata lookback", "info(last_over_time(metric[1s] @ 120))", 480_000, 540_000, 115_001, 120_000),
        ("uniform offset short range includes metadata lookback", "info(last_over_time(metric[1s] offset 2m))", 480_000, 540_000, 355_001, 420_000),
    ];
    for (name, query, start, end, want_min, want_max) in cases {
        let (expr, result) = parser.parse_expr(query);
        result.unwrap_or_else(|e| panic!("{name}: {e}"));
        let expr = preprocess_expr(
            expr.unwrap(),
            UNIX_EPOCH + Duration::from_millis(start as u64),
            UNIX_EPOCH + Duration::from_millis(end as u64),
            Duration::from_secs(60),
            true,
            true,
        )
        .unwrap_or_else(|e| panic!("{name}: {e}"));
        let stmt = mimir_promql::EvalStmt {
            expr,
            start_ms: start,
            end_ms: end,
            interval_ms: 60_000,
            lookback_delta_ms: 5000,
        };
        assert_eq!(
            (want_min, want_max),
            find_min_max_time_public(&stmt),
            "{name}"
        );
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestInfoIncludesMetadataLookbackInQuerierBounds
fn test_info_includes_metadata_lookback_in_querier_bounds() {
    let (_, queryable) = loaded(
        "load 1m
  metric{instance=\"a\",job=\"1\"} _ _ _ _ _ _ _ _ _ _ 1
  target_info{instance=\"a\",job=\"1\",version=\"v1\"} _ _ _ _ _ _ 1
",
    );
    let eng = Engine::new(EngineOpts {
        lookback_delta: Duration::from_secs(300),
        enable_experimental_functions: true,
        ..EngineOpts::default()
    });
    let value = instant(&eng, queryable, "info(last_over_time(metric[1m]))", 600_000);
    let vector = vector_at(value);
    assert_eq!(1, vector.len());
    assert_eq!(
        Labels::from_strings(&["__name__", "metric", "instance", "a", "job", "1", "version", "v1"]),
        vector[0].metric
    );
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestPreprocessExpr
fn test_preprocess_expr() {
    let parser = PromQLParser::new(Options {
        enable_experimental_functions: true,
        ..Options::default()
    });
    for input in ["foo[1h / 2:1h / 2]", "foo[1h / 2:30m]", "foo[1h / 2:]"] {
        let (expr, result) = parser.parse_expr(input);
        result.unwrap_or_else(|e| panic!("{input}: {e}"));
        let expr = preprocess_expr(
            expr.unwrap(),
            UNIX_EPOCH + Duration::from_secs(1000),
            UNIX_EPOCH + Duration::from_secs(9999),
            Duration::from_secs(60),
            true,
            true,
        )
        .unwrap_or_else(|e| panic!("{input}: {e}"));
        assert_eq!(input, expr.to_string(), "{input}");
    }

    let cases = [
        ("123.4567", false),
        ("\"foo\"", false),
        ("foo * bar", false),
        ("foo * bar @ 10", false),
        ("foo @ 20 * bar @ 10", true),
        ("test[5s]", false),
        ("test{a=\"b\"}[5y] @ 1603774699", true),
        ("sum by (foo)(some_metric)", false),
        ("sum by (foo)(some_metric @ 10)", true),
        ("sum(some_metric1 @ 10) + sum(some_metric2 @ 20)", true),
        ("some_metric and topk(5, rate(some_metric[1m] @ 20))", false),
        ("some_metric and topk(5, rate(some_metric[1m]))", false),
        ("sum by (foo)(some_metric) + 1", false),
        ("vector(1)", true),
        ("(foo)", false),
    ];
    for (input, wrapped) in cases {
        let (expr, result) = parser.parse_expr(input);
        result.unwrap_or_else(|e| panic!("{input}: {e}"));
        let expr = preprocess_expr(
            expr.unwrap(),
            UNIX_EPOCH + Duration::from_secs(1000),
            UNIX_EPOCH + Duration::from_secs(9999),
            Duration::from_secs(60),
            true,
            true,
        )
        .unwrap_or_else(|e| panic!("{input}: {e}"));
        if input == "test{a=\"b\"}[5y] @ 1603774699" {
            assert!(!matches!(expr, Expr::StepInvariant(_)), "{input}: {expr}");
        } else {
            assert_eq!(
                wrapped,
                matches!(expr, Expr::StepInvariant(_)),
                "{input}: {expr}"
            );
        }
    }

    let (expr, result) = parser.parse_expr("foo * bar @ 10");
    result.unwrap_or_else(|e| panic!("{e}"));
    let expr = preprocess_expr(
        expr.unwrap(),
        UNIX_EPOCH + Duration::from_secs(1000),
        UNIX_EPOCH + Duration::from_secs(9999),
        Duration::from_secs(60),
        true,
        true,
    )
    .unwrap();
    let Expr::Binary(binary) = expr else {
        panic!("expected binary expression");
    };
    let Expr::VectorSelector(lhs) = binary.lhs.as_ref() else {
        panic!("expected vector selector lhs");
    };
    assert_eq!(None, lhs.timestamp);
    let Expr::StepInvariant(rhs) = binary.rhs.as_ref() else {
        panic!("expected step-invariant rhs");
    };
    let Expr::VectorSelector(rhs) = rhs.expr.as_ref() else {
        panic!("expected vector selector rhs");
    };
    assert_eq!(Some(10_000), rhs.timestamp);
    assert_eq!("foo * bar @ 10.000", binary.to_string());
}
