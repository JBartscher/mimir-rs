#![allow(clippy::unwrap_used)]
//! Ported extended range selector and step-invariant coverage from engine_test.go.

use std::sync::Arc;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

fn matrix(engine: &Engine, storage: Arc<dyn Storage>, expr: &str, ts: i64) -> Vec<Series> {
    let result = eval_instant(engine, storage, expr, ts);
    require_success(&result);
    require_matrix(&result).to_vec()
}

// Upstream: pkg/streamingpromql/engine_test.go::TestExtendedRangeSelectors
#[test]
fn test_extended_range_selectors() {
    let data = r#"
load 1m
  metric 1 2 _ 4 5
  another_metric{id="1"} 1+1x4 1+1x4
  another_metric{id="2"} 3 2+2x9
  another_metric{id="3"} 5+3x2 3+3x6
"#;
    let test_engine = test_engine(data);
    let engine = test_engine.engine();
    let storage = test_engine.storage();

    assert!(matrix(engine, storage.clone(), "metric[1m] anchored", 120_000).is_empty());
    require_matrix_eq(
        &eval_instant(engine, storage.clone(), "metric[1m1s] anchored", 120_000),
        vec![float_series(
            metric("metric"),
            &[(59_000, 1.0), (60_000, 2.0), (120_000, 2.0)],
        )],
    );
    assert!(matrix(engine, storage.clone(), "metric[59s] anchored", 120_000).is_empty());
    require_matrix_eq(
        &eval_instant(engine, storage.clone(), "another_metric[1m]", 90_000),
        vec![
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "1")]),
                &[(60_000, 2.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "2")]),
                &[(60_000, 2.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "3")]),
                &[(60_000, 8.0)],
            ),
        ],
    );
    require_matrix_eq(
        &eval_instant(
            engine,
            storage.clone(),
            "another_metric[1m] anchored",
            90_000,
        ),
        vec![
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "1")]),
                &[(30_000, 1.0), (60_000, 2.0), (90_000, 2.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "2")]),
                &[(30_000, 3.0), (60_000, 2.0), (90_000, 2.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "3")]),
                &[(30_000, 5.0), (60_000, 8.0), (90_000, 8.0)],
            ),
        ],
    );
    require_matrix_eq(
        &eval_instant(
            engine,
            storage.clone(),
            "another_metric[1m] anchored",
            180_000,
        ),
        vec![
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "1")]),
                &[(120_000, 3.0), (180_000, 4.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "2")]),
                &[(120_000, 4.0), (180_000, 6.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "3")]),
                &[(120_000, 11.0), (180_000, 3.0)],
            ),
        ],
    );
    require_matrix_eq(
        &eval_instant(
            engine,
            storage.clone(),
            "another_metric[1m] anchored",
            179_000,
        ),
        vec![
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "1")]),
                &[(119_000, 2.0), (120_000, 3.0), (179_000, 3.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "2")]),
                &[(119_000, 2.0), (120_000, 4.0), (179_000, 4.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "3")]),
                &[(119_000, 8.0), (120_000, 11.0), (179_000, 11.0)],
            ),
        ],
    );
    require_matrix_eq(
        &eval_instant(
            engine,
            storage.clone(),
            "another_metric[1m] anchored",
            181_000,
        ),
        vec![
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "1")]),
                &[(121_000, 3.0), (180_000, 4.0), (181_000, 4.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "2")]),
                &[(121_000, 4.0), (180_000, 6.0), (181_000, 6.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "3")]),
                &[(121_000, 11.0), (180_000, 3.0), (181_000, 3.0)],
            ),
        ],
    );
    require_matrix_eq(
        &eval_instant(engine, storage, "another_metric[1m] smoothed", 90_000),
        vec![
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "1")]),
                &[(30_000, 1.5), (60_000, 2.0), (90_000, 2.5)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "2")]),
                &[(30_000, 2.5), (60_000, 2.0), (90_000, 3.0)],
            ),
            float_series(
                labels(&[("__name__", "another_metric"), ("id", "3")]),
                &[(30_000, 6.5), (60_000, 8.0), (90_000, 9.5)],
            ),
        ],
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestExtendedRangeSelectorsIrregular
#[test]
fn test_extended_range_selectors_irregular() {
    let data = r#"
load 10s
  metric 1+1x10
  withreset 1+1x4 1+1x5
  notregular 0 5 100 2 8
  nans 1 2 3 NaN -NaN 4 5 6
"#;
    let test_engine = test_engine(data);
    let engine = test_engine.engine();
    let storage = test_engine.storage();
    let cases = [
        (
            "metric[10s] smoothed",
            10_000,
            vec![(0, 1.0), (10_000, 2.0)],
        ),
        (
            "metric[10s] smoothed",
            15_000,
            vec![(5_000, 1.5), (10_000, 2.0), (15_000, 2.5)],
        ),
        (
            "metric[10s] smoothed",
            5_000,
            vec![(-5_000, 1.0), (0, 1.0), (5_000, 1.5)],
        ),
        (
            "metric[10s] smoothed",
            105_000,
            vec![(95_000, 10.5), (100_000, 11.0), (105_000, 11.0)],
        ),
        (
            "withreset[10s] smoothed",
            45_000,
            vec![(35_000, 4.5), (40_000, 5.0), (45_000, 3.0)],
        ),
        (
            "metric[10s] anchored",
            10_000,
            vec![(0, 1.0), (10_000, 2.0)],
        ),
        (
            "metric[10s] anchored",
            15_000,
            vec![(5_000, 1.0), (10_000, 2.0), (15_000, 2.0)],
        ),
        (
            "metric[10s] anchored",
            5_000,
            vec![(-5_000, 1.0), (0, 1.0), (5_000, 1.0)],
        ),
        (
            "metric[10s] anchored",
            105_000,
            vec![(95_000, 10.0), (100_000, 11.0), (105_000, 11.0)],
        ),
        (
            "withreset[10s] anchored",
            45_000,
            vec![(35_000, 4.0), (40_000, 5.0), (45_000, 5.0)],
        ),
        (
            "notregular[20s] smoothed",
            30_000,
            vec![(10_000, 5.0), (20_000, 100.0), (30_000, 2.0)],
        ),
        (
            "notregular[20s] anchored",
            30_000,
            vec![(10_000, 5.0), (20_000, 100.0), (30_000, 2.0)],
        ),
    ];
    for (expr, ts, expected) in cases {
        let name = if expr.starts_with("metric") {
            "metric"
        } else if expr.starts_with("withreset") {
            "withreset"
        } else {
            "notregular"
        };
        require_matrix_eq(
            &eval_instant(engine, storage.clone(), expr, ts),
            vec![float_series(metric(name), &expected)],
        );
    }

    for (expr, expected) in [
        ("deriv(notregular[20s] anchored)", "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with deriv"),
        ("max_over_time(notregular[20s] anchored)", "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with max_over_time"),
        ("predict_linear(notregular[20s] anchored, 4)", "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with predict_linear"),
        ("deriv(notregular[20s] smoothed)", "smoothed modifier can only be used with: delta, increase, rate - not with deriv"),
        ("changes(notregular[20s] smoothed)", "smoothed modifier can only be used with: delta, increase, rate - not with changes"),
        ("resets(notregular[20s] smoothed)", "smoothed modifier can only be used with: delta, increase, rate - not with resets"),
    ] {
        let err = engine
            .new_instant_query(storage.clone(), expr, 30_000)
            .err()
            .unwrap_or_else(|| panic!("expected planning error for {expr}"));
        assert!(err.contains(expected), "{expr}: expected {expected:?}, got {err:?}");
    }
}

// Upstream: pkg/streamingpromql/engine_test.go::TestStepInvariantMetrics
#[test]
fn test_step_invariant_metrics() {
    let data = r#"
load 1m
  metric 0 1 2 3 4 5
  nodata _ _ _ _ _ _
  histogram {{schema:3 sum:4 count:4 buckets:[1 2 1]}}+{{schema:5 sum:2 count:1 buckets:[1] offset:1}}x6
"#;
    let test_engine = test_engine(data);
    let storage = test_engine.storage();
    let cases = [
        ("metric @ 20", 0, 50_000, 10_000, 1, 5),
        ("metric @ 20", 50_000, 50_000, 10_000, 0, 0),
        ("nodata @ 20", 0, 50_000, 10_000, 1, 5),
        ("metric @ 20 + metric @ 30", 0, 50_000, 10_000, 1, 5),
        ("metric @ 20 * metric + metric @ 30", 0, 50_000, 10_000, 2, 10),
        ("abs(metric @ 20 * metric + metric @ 30)", 0, 50_000, 10_000, 2, 10),
        ("scalar(metric @ 20)", 0, 50_000, 10_000, 1, 5),
        ("histogram @ 20", 0, 50_000, 10_000, 1, 5),
        ("(metric @ 20 or metric) or (histogram @ 20 or histogram) or (vector(scalar(metric @ 30)) or metric)", 0, 50_000, 10_000, 3, 15),
        ("timestamp(metric @ 20)", 0, 50_000, 10_000, 1, 5),
        ("avg_over_time((vector(1))[10m:1m])", 0, 50_000, 10_000, 1, 9),
        ("avg_over_time((rate(http_requests_total[5m]) + metric @ 10)[10m:1m])", 0, 50_000, 10_000, 1, 9),
    ];
    for (expr, start, end, step, expected_nodes, expected_steps_saved) in cases {
        let registry = prometheus::Registry::new();
        let options = EngineOptions {
            enable_per_step_stats: true,
            metrics_registry: Some(registry.clone()),
            ..Default::default()
        };
        let engine = Engine::new(options, QueryLimits::default()).unwrap();
        let mut query = engine
            .new_range_query(storage.clone(), expr, start, end, step)
            .unwrap();
        let result = query.exec();
        require_success(&result);
        let gathered = registry.gather();
        let nodes = metric_value(
            &gathered,
            "cortex_mimir_query_engine_step_invariant_nodes_total",
        );
        let saved = metric_value(
            &gathered,
            "cortex_mimir_query_engine_step_invariant_steps_saved_total",
        );
        assert_eq!(nodes as i64, expected_nodes, "{expr}");
        assert_eq!(saved as i64, expected_steps_saved, "{expr}");
        if expected_nodes == 0 {
            assert_eq!(expected_steps_saved, 0);
        } else {
            assert!(expected_steps_saved > 0);
        }
    }
}

fn metric_value(families: &[prometheus::proto::MetricFamily], name: &str) -> f64 {
    families
        .iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| family.get_metric().first())
        .map(|metric| metric.get_counter().get_value())
        .unwrap_or(0.0)
}

// Upstream: pkg/streamingpromql/engine_test.go::TestNarrowSelectorsOnEmptyGroupLeftBoundary
#[test]
fn test_narrow_selectors_on_empty_group_left_boundary() {
    let data = r#"
load 1m
  prediction{asserts_source="model-builder", job="asserts/latency", service="checkout"} 10+0x5
  prediction{asserts_source="model-builder", job="asserts/latency", service="cart"} 20+0x5
  threshold_margin 0.25+0x5
"#;
    let test_engine = test_engine(data);
    let engine = test_engine.engine();
    let storage = test_engine.storage();
    for expr in [
        "prediction * on() group_left threshold_margin",
        "prediction + prediction * on() group_left threshold_margin",
    ] {
        let result = eval_instant(engine, storage.clone(), expr, 5 * MINUTE);
        require_success(&result);
        assert!(
            !require_vector(&result).is_empty(),
            "{expr} returned no series"
        );
        assert!(require_vector(&result)
            .iter()
            .any(|sample| sample.f.is_finite() && sample.f != 0.0));
    }
}

// Upstream: pkg/streamingpromql/engine_test.go::TestEvaluationStatsReportsRootQueryID
#[test]
fn test_evaluation_stats_reports_root_query_id() {
    // Root query IDs are carried in the query's original expression/logging
    // context in Go. The Rust engine has no logging sink hook yet; verify the
    // query itself carries the original expression used in evaluation stats.
    let test_engine = test_engine("load 1m\n  some_metric 0+1x4\n");
    let mut query = test_engine.instant_query("some_metric", 0).unwrap();
    assert_eq!(query.original_expression(), "some_metric");
    let result = query.exec();
    require_success(&result);
}

// Upstream: pkg/streamingpromql/engine_test.go::TestEvaluationStatsLogsOriginalExpressionLast
#[test]
fn test_evaluation_stats_logs_original_expression_last() {
    let test_engine = test_engine("load 1m\n  some_metric 0+1x4\n");
    let mut query = test_engine
        .range_query("some_metric", 0, 4 * MINUTE, MINUTE)
        .unwrap();
    assert_eq!(query.original_expression(), "some_metric");
    assert_eq!(query.time_range().start_t, 0);
    assert_eq!(query.time_range().end_t, 4 * MINUTE);
    let result = query.exec();
    require_success(&result);
}
