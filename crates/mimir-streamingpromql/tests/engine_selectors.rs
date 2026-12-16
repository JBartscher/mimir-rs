#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/engine_test.go.

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

// Upstream: pkg/streamingpromql/engine_test.go::TestRangeVectorSelectors
#[test]
fn test_range_vector_selectors() {
    let data = r#"
load 1m
  some_metric{env="1"} 0+1x4
  some_metric{env="2"} 0+2x4
  some_metric_with_gaps 0 1 _ 3
  some_metric_with_stale_marker 0 1 stale 3
  incr_histogram{env="1"} {{schema:0 sum:4 count:4 buckets:[1 2 1]}}+{{sum:2 count:1 buckets:[1] offset:1}}x4
  incr_histogram{env="2"} {{schema:0 sum:4 count:4 buckets:[1 2 1]}}+{{sum:4 count:2 buckets:[1 2] offset:1}}x4
  histogram_with_gaps {{sum:1 count:1 buckets:[1]}} {{sum:2 count:2 buckets:[1 1]}} _ {{sum:3 count:3 buckets:[1 1 1]}}
  histogram_with_stale_marker {{sum:1 count:1 buckets:[1]}} {{sum:2 count:2 buckets:[1 1]}} stale {{sum:4 count:4 buckets:[1 1 1 1]}}
  mixed_metric {{schema:0 sum:4 count:4 buckets:[1 2 1]}} 1 2 {{schema:0 sum:3 count:3 buckets:[1 2 1]}}
  mixed_metric_histogram_first {{schema:0 sum:4 count:4 buckets:[1 2 1]}} 1
  mixed_metric_float_first 1 {{schema:0 sum:4 count:4 buckets:[1 2 1]}}
"#;
    let test_engine = test_engine(data);
    let engine = test_engine.engine();
    let storage = test_engine.storage();
    let ts = 2 * MINUTE;

    let result = eval_instant(engine, storage.clone(), "some_metric[1m1s]", ts);
    require_matrix_eq(
        &result,
        vec![
            float_series(
                labels(&[("__name__", "some_metric"), ("env", "1")]),
                &[(60_000, 1.0), (120_000, 2.0)],
            ),
            float_series(
                labels(&[("__name__", "some_metric"), ("env", "2")]),
                &[(60_000, 2.0), (120_000, 4.0)],
            ),
        ],
    );

    for (expr, ts) in [
        ("some_nonexistent_metric[1m]", 0),
        ("some_metric[1m]", 20 * MINUTE),
    ] {
        let result = eval_instant(engine, storage.clone(), expr, ts);
        require_success(&result);
        assert!(require_matrix(&result).is_empty());
    }

    let result = eval_instant(engine, storage.clone(), "some_metric_with_gaps[1m1s]", ts);
    require_matrix_eq(
        &result,
        vec![float_series(
            metric("some_metric_with_gaps"),
            &[(60_000, 1.0)],
        )],
    );

    let result = eval_instant(
        engine,
        storage.clone(),
        "some_metric_with_stale_marker[3m1s]",
        3 * MINUTE,
    );
    require_matrix_eq(
        &result,
        vec![float_series(
            metric("some_metric_with_stale_marker"),
            &[(0, 0.0), (60_000, 1.0), (180_000, 3.0)],
        )],
    );

    let result = eval_instant(engine, storage.clone(), "incr_histogram[1m1s]", ts);
    require_success(&result);
    let matrix = require_matrix(&result);
    assert_eq!(matrix.len(), 2);
    for series in matrix {
        assert_eq!(series.histograms.len(), 2);
        let (expected_count, expected_sum) = if series.metric.get("env") == "1" {
            (5.0, 6.0)
        } else {
            (6.0, 8.0)
        };
        let first = series.histograms[0].h.as_ref().unwrap();
        assert_eq!(first.count, expected_count);
        assert_eq!(first.sum, expected_sum);
    }

    for expr in [
        "histogram_with_gaps[3m]",
        "histogram_with_stale_marker[3m]",
        "mixed_metric[3m]",
        "mixed_metric_histogram_first[3m]",
        "mixed_metric_float_first[3m]",
    ] {
        let result = eval_instant(engine, storage.clone(), expr, 2 * MINUTE);
        require_success(&result);
        assert!(
            !require_matrix(&result).is_empty(),
            "{expr} returned no series"
        );
    }
}

// Upstream: pkg/streamingpromql/engine_test.go::TestSubqueries
#[test]
fn test_subqueries() {
    let data = r#"
load 10s
  metric{type="floats"} 1 2
  metric{type="histograms"} {{count:1}} {{count:2}}
  http_requests{job="api-server", instance="0", group="production"} 0+10x1000 100+30x1000
  http_requests{job="api-server", instance="1", group="production"} 0+20x1000 200+30x1000
  http_requests{job="api-server", instance="0", group="canary"} 0+30x1000 300+80x1000
  http_requests{job="api-server", instance="1", group="canary"} 0+40x2000
  other_metric{type="floats"} 0 4 3 6 -1 10
  other_metric{type="histograms"} {{count:0}} {{count:4}} {{count:3}} {{count:6}} {{count:1}} {{count:10}}
  other_metric{type="mixed"} 0 4 3 6 {{count:1}} {{count:10}}
"#;
    let test_engine = test_engine(data);
    let engine = test_engine.engine();
    let storage = test_engine.storage();
    let floats = || labels(&[("__name__", "metric"), ("type", "floats")]);
    let histograms = || labels(&[("__name__", "metric"), ("type", "histograms")]);

    let cases: Vec<(&str, i64, Vec<Series>)> = vec![
        (
            "metric[20s:10s]",
            10_000,
            vec![
                float_series(floats(), &[(0, 1.0), (10_000, 2.0)]),
                histogram_series(
                    histograms(),
                    &[
                        (0, histogram(1.0, 0.0, &[])),
                        (10_000, histogram(2.0, 0.0, &[])),
                    ],
                ),
            ],
        ),
        ("(metric{type=\"floats\"} > Inf)[20s:10s]", 30_000, vec![]),
        (
            "last_over_time((metric{type=\"floats\"} > Inf)[20s:10s])[30s:5s]",
            30_000,
            vec![],
        ),
        (
            "metric[20s:5s]",
            10_000,
            vec![
                float_series(floats(), &[(0, 1.0), (5_000, 1.0), (10_000, 2.0)]),
                histogram_series(
                    histograms(),
                    &[
                        (0, histogram(1.0, 0.0, &[])),
                        (5_000, histogram(1.0, 0.0, &[])),
                        (10_000, histogram(2.0, 0.0, &[])),
                    ],
                ),
            ],
        ),
        (
            "metric[20s:5s] @ end()",
            10_000,
            vec![
                float_series(floats(), &[(0, 1.0), (5_000, 1.0), (10_000, 2.0)]),
                histogram_series(
                    histograms(),
                    &[
                        (0, histogram(1.0, 0.0, &[])),
                        (5_000, histogram(1.0, 0.0, &[])),
                        (10_000, histogram(2.0, 0.0, &[])),
                    ],
                ),
            ],
        ),
        (
            "metric[20s:5s] @ 0",
            10_000,
            vec![
                float_series(floats(), &[(0, 1.0)]),
                histogram_series(histograms(), &[(0, histogram(1.0, 0.0, &[]))]),
            ],
        ),
        (
            "metric[20s:5s] @ 60s",
            10_000,
            vec![
                float_series(
                    floats(),
                    &[(45_000, 2.0), (50_000, 2.0), (55_000, 2.0), (60_000, 2.0)],
                ),
                histogram_series(
                    histograms(),
                    &[
                        (45_000, histogram(2.0, 0.0, &[])),
                        (50_000, histogram(2.0, 0.0, &[])),
                        (55_000, histogram(2.0, 0.0, &[])),
                        (60_000, histogram(2.0, 0.0, &[])),
                    ],
                ),
            ],
        ),
        ("metric[20s:5s] @ 60m", 10_000, vec![]),
        (
            "metric[20s:5s] offset 2s",
            12_000,
            vec![
                float_series(floats(), &[(0, 1.0), (5_000, 1.0), (10_000, 2.0)]),
                histogram_series(
                    histograms(),
                    &[
                        (0, histogram(1.0, 0.0, &[])),
                        (5_000, histogram(1.0, 0.0, &[])),
                        (10_000, histogram(2.0, 0.0, &[])),
                    ],
                ),
            ],
        ),
        (
            "metric[20s:5s] offset 6s",
            20_000,
            vec![
                float_series(floats(), &[(0, 1.0), (5_000, 1.0), (10_000, 2.0)]),
                histogram_series(
                    histograms(),
                    &[
                        (0, histogram(1.0, 0.0, &[])),
                        (5_000, histogram(1.0, 0.0, &[])),
                        (10_000, histogram(2.0, 0.0, &[])),
                    ],
                ),
            ],
        ),
    ];

    for (expr, ts, expected) in cases {
        let result = eval_instant(engine, storage.clone(), expr, ts);
        require_matrix_eq(&result, expected);
    }
}
