#![allow(clippy::unwrap_used)]
//! @ modifier and subquery tests from upstream engine_test.go.

mod engine_unit_support;

use std::sync::Arc;
use std::time::Duration;

use engine_unit_support::*;
use mimir_promql::engine::{Engine, EngineOpts, Queryable, StaticSeries, Value};
use mimir_promql::labels::Labels;

fn value_at(engine: &Engine, queryable: Arc<dyn Queryable>, query: &str, ts: i64) -> Value {
    instant(engine, queryable, query, ts)
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestAtModifier
fn test_at_modifier() {
    let eng = Engine::new(EngineOpts {
        enable_experimental_functions: true,
        ..EngineOpts::default()
    });
    let metric = Labels::from_strings(&["__name__", "metric_neg"]);
    let mut negative = Vec::new();
    for ts in (-1_000_000..=0).step_by(1000) {
        negative.push((
            ts,
            if ts == -1_000_000 {
                1000.0
            } else {
                -(ts as f64 / 1000.0) + 1.0
            },
        ));
    }
    let series = vec![Box::new(mimir_promql::engine::StorageSeries::from_points(
        metric.clone(),
        &negative,
        &[],
    )) as Box<dyn mimir_promql::engine::StorageSeriesTrait>];
    let queryable: Arc<dyn Queryable> = Arc::new(StaticSeries::new(series));
    let cases = [
        ("metric_neg @ 0", 100_000, vec![(100_000, 1.0)]),
        ("metric_neg @ -200", 100_000, vec![(100_000, 201.0)]),
        ("metric_neg[2s] @ 0", 100_000, vec![(-1000, 2.0), (0, 1.0)]),
        (
            "metric_neg[3s] @ -500",
            100_000,
            vec![(-502_000, 503.0), (-501_000, 502.0), (-500_000, 501.0)],
        ),
        (
            "metric_neg[50s:25s] @ 0",
            100_000,
            vec![(-25_000, 26.0), (0, 1.0)],
        ),
        (
            "metric_neg[50s1ms:25s] @ 0",
            100_000,
            vec![(-50_000, 51.0), (-25_000, 26.0), (0, 1.0)],
        ),
        (
            "metric_neg[50s:25s] @ -100",
            100_000,
            vec![(-125_000, 126.0), (-100_000, 101.0)],
        ),
        (
            "metric_neg[50s1ms:25s] @ -100",
            100_000,
            vec![(-150_000, 151.0), (-125_000, 126.0), (-100_000, 101.0)],
        ),
    ];
    for (query, ts, expected) in cases {
        let value = value_at(&eng, queryable.clone(), query, ts);
        match value {
            Value::Vector(vector) => {
                assert_eq!(1, vector.len(), "{query}");
                assert_eq!(metric, vector[0].metric, "{query}");
                assert_eq!(expected[0].1, vector[0].f, "{query}");
                assert_eq!(expected[0].0, vector[0].t, "{query}");
            }
            Value::Matrix(matrix) => {
                assert_eq!(1, matrix.len(), "{query}");
                assert_eq!(metric, matrix[0].metric, "{query}");
                let actual: Vec<(i64, f64)> = matrix[0]
                    .floats
                    .iter()
                    .map(|point| (point.t, point.f))
                    .collect();
                assert_eq!(expected, actual, "{query}");
            }
            other => panic!("{query}: unexpected {other:?}"),
        }
    }

    let _ = loaded(
        "load 10s
  metric{job=\"1\"} 0+1x1000
  metric{job=\"2\"} 0+2x1000
  metric_topk{instance=\"1\"} 0+1x1000
  metric_topk{instance=\"2\"} 0+2x1000
  metric_topk{instance=\"3\"} 1000-1x1000
",
    );
    let (mut loaded_series, _) = loaded(
        "load 10s
  metric{job=\"1\"} 0+1x1000
  metric{job=\"2\"} 0+2x1000
  metric_topk{instance=\"1\"} 0+1x1000
  metric_topk{instance=\"2\"} 0+2x1000
  metric_topk{instance=\"3\"} 1000-1x1000
",
    );
    loaded_series.push(LoadedSeries {
        metric: Labels::from_strings(&["__name__", "metric_timestamp"]),
        samples: vec![mimir_promql::engine::StorageSample {
            t: 3_600_000,
            st: 0,
            f: 1000.0,
            h: None,
            fh: None,
        }],
    });
    let queryable = build_queryable(&loaded_series);
    let range_cases = [
        (
            "metric{job=\"2\"} @ 50",
            -2000,
            2000,
            1000,
            vec![
                (-2000, 10.0),
                (-1000, 10.0),
                (0, 10.0),
                (1000, 10.0),
                (2000, 10.0),
            ],
        ),
        (
            "metric[20s] @ 300",
            10_000,
            10_000,
            0,
            vec![(290_000, 29.0), (300_000, 30.0)],
        ),
        (
            "metric[100s:25s] @ 300",
            100_000,
            100_000,
            0,
            vec![
                (225_000, 22.0),
                (250_000, 25.0),
                (275_000, 27.0),
                (300_000, 30.0),
            ],
        ),
        (
            "metric_topk and topk(1, sum_over_time(metric_topk[50s] @ 100))",
            50_000,
            80_000,
            10_000,
            vec![
                (50_000, 995.0),
                (60_000, 994.0),
                (70_000, 993.0),
                (80_000, 992.0),
            ],
        ),
        (
            "metric_topk and topk(1, sum_over_time(metric_topk[50s] @ end()))",
            70_000,
            100_000,
            10_000,
            vec![
                (70_000, 993.0),
                (80_000, 992.0),
                (90_000, 991.0),
                (100_000, 990.0),
            ],
        ),
        (
            "metric_topk and topk(1, sum_over_time(metric_topk[50s] @ start()))",
            100_000,
            130_000,
            10_000,
            vec![
                (100_000, 990.0),
                (110_000, 989.0),
                (120_000, 988.0),
                (130_000, 987.0),
            ],
        ),
        (
            "timestamp(metric_timestamp @ 3600)",
            0,
            420_000,
            60_000,
            vec![
                (0, 3600.0),
                (60_000, 3600.0),
                (120_000, 3600.0),
                (180_000, 3600.0),
                (240_000, 3600.0),
                (300_000, 3600.0),
                (360_000, 3600.0),
                (420_000, 3600.0),
            ],
        ),
    ];
    for (query, start, end, step, expected) in range_cases {
        let matrix = as_matrix(if step == 0 {
            instant(&eng, queryable.clone(), query, start)
        } else {
            range(&eng, queryable.clone(), query, start, end, step)
        });
        let target = matrix
            .iter()
            .find(|series| !series.floats.is_empty())
            .unwrap_or_else(|| panic!("{query}: no float series"));
        if query.starts_with("metric{") {
            assert_eq!(
                Labels::from_strings(&["__name__", "metric", "job", "2"]),
                target.metric,
                "{query}"
            );
        } else if query.starts_with("metric[") {
            assert_eq!(
                Labels::from_strings(&["__name__", "metric", "job", "1"]),
                target.metric,
                "{query}"
            );
        }
        let actual: Vec<(i64, f64)> = target
            .floats
            .iter()
            .map(|point| (point.t, point.f))
            .collect();
        assert_eq!(expected, actual, "{query}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestSubquerySelector
fn test_subquery_selector() {
    let eng = Engine::new(EngineOpts::default());
    let (_, queryable) = loaded(
        "load 10s
  metric 1 2
",
    );
    let cases = [
        ("metric[20s:10s]", 10_000, vec![(0, 1.0), (10_000, 2.0)]),
        (
            "metric[20s:5s]",
            10_000,
            vec![(0, 1.0), (5000, 1.0), (10_000, 2.0)],
        ),
        (
            "metric[20s:5s] offset 2s",
            12_000,
            vec![(0, 1.0), (5000, 1.0), (10_000, 2.0)],
        ),
        (
            "metric[20s:5s] offset 6s",
            20_000,
            vec![(0, 1.0), (5000, 1.0), (10_000, 2.0)],
        ),
        (
            "metric[20s:5s] offset 4s",
            35_000,
            vec![(15_000, 2.0), (20_000, 2.0), (25_000, 2.0), (30_000, 2.0)],
        ),
        (
            "metric[20s:5s] offset 5s",
            35_000,
            vec![(15_000, 2.0), (20_000, 2.0), (25_000, 2.0), (30_000, 2.0)],
        ),
        (
            "metric[20s:5s] offset 6s",
            35_000,
            vec![(10_000, 2.0), (15_000, 2.0), (20_000, 2.0), (25_000, 2.0)],
        ),
        (
            "metric[20s:5s] offset 7s",
            35_000,
            vec![(10_000, 2.0), (15_000, 2.0), (20_000, 2.0), (25_000, 2.0)],
        ),
    ];
    for (query, start, expected) in cases {
        let matrix = as_matrix(instant(&eng, queryable.clone(), query, start));
        assert_eq!(1, matrix.len(), "{query}");
        let actual: Vec<(i64, f64)> = matrix[0]
            .floats
            .iter()
            .map(|point| (point.t, point.f))
            .collect();
        assert_eq!(expected, actual, "{query}");
        assert_eq!(
            Labels::from_strings(&["__name__", "metric"]),
            matrix[0].metric,
            "{query}"
        );
    }

    let (_, queryable) = loaded(
        "load 10s
  http_requests{job=\"api-server\",instance=\"0\",group=\"production\"} 0+10x1000 100+30x1000
  http_requests{job=\"api-server\",instance=\"1\",group=\"production\"} 0+20x1000 200+30x1000
  http_requests{job=\"api-server\",instance=\"0\",group=\"canary\"} 0+30x1000 300+80x1000
  http_requests{job=\"api-server\",instance=\"1\",group=\"canary\"} 0+40x2000
",
    );
    let complex = [
        (
            "http_requests{group=~\"pro.*\",instance=\"0\"}[30s:10s]",
            10_020_000,
            vec![
                (10_000_000, 10000.0),
                (10_010_000, 100.0),
                (10_020_000, 130.0),
            ],
        ),
        (
            "http_requests{group=~\"pro.*\",instance=\"0\"}[30s1ms:10s]",
            10_020_000,
            vec![
                (9_990_000, 9990.0),
                (10_000_000, 10000.0),
                (10_010_000, 100.0),
                (10_020_000, 130.0),
            ],
        ),
        (
            "http_requests{group=~\"pro.*\",instance=\"0\"}[5m:]",
            10_100_000,
            vec![
                (9_840_000, 9840.0),
                (9_900_000, 9900.0),
                (9_960_000, 9960.0),
                (10_020_000, 130.0),
                (10_080_000, 310.0),
            ],
        ),
        (
            "http_requests{group=~\"pro.*\",instance=\"0\"}[5m:] offset 20m",
            10_100_000,
            vec![
                (8_640_000, 8640.0),
                (8_700_000, 8700.0),
                (8_760_000, 8760.0),
                (8_820_000, 8820.0),
                (8_880_000, 8880.0),
            ],
        ),
        (
            "sum(http_requests{group=~\"pro.*\"})[30s:10s]",
            120_000,
            vec![(100_000, 300.0), (110_000, 330.0), (120_000, 360.0)],
        ),
        (
            "sum(http_requests{group=~\"pro.*\"})[30s:10s]",
            121_000,
            vec![(100_000, 300.0), (110_000, 330.0), (120_000, 360.0)],
        ),
        (
            "sum(http_requests{group=~\"pro.*\"})[30s1ms:10s]",
            120_000,
            vec![
                (90_000, 270.0),
                (100_000, 300.0),
                (110_000, 330.0),
                (120_000, 360.0),
            ],
        ),
        (
            "sum(http_requests)[40s:10s]",
            120_000,
            vec![
                (90_000, 900.0),
                (100_000, 1000.0),
                (110_000, 1100.0),
                (120_000, 1200.0),
            ],
        ),
        (
            "sum(http_requests)[40s1ms:10s]",
            120_000,
            vec![
                (80_000, 800.0),
                (90_000, 900.0),
                (100_000, 1000.0),
                (110_000, 1100.0),
                (120_000, 1200.0),
            ],
        ),
        (
            "(sum(http_requests{group=~\"p.*\"})+sum(http_requests{group=~\"c.*\"}))[20s:5s]",
            120_000,
            vec![
                (105_000, 1000.0),
                (110_000, 1100.0),
                (115_000, 1100.0),
                (120_000, 1200.0),
            ],
        ),
        (
            "(sum(http_requests{group=~\"p.*\"})+sum(http_requests{group=~\"c.*\"}))[20s1ms:5s]",
            120_000,
            vec![
                (100_000, 1000.0),
                (105_000, 1000.0),
                (110_000, 1100.0),
                (115_000, 1100.0),
                (120_000, 1200.0),
            ],
        ),
    ];
    for (query, ts, expected) in complex {
        let matrix = as_matrix(instant(&eng, queryable.clone(), query, ts));
        let mut actual = Vec::new();
        for series in &matrix {
            actual = series
                .floats
                .iter()
                .map(|point| (point.t, point.f))
                .collect();
            if query.contains("rate(") || query.contains("sum(") {
                if !query.contains("rate(") {
                    break;
                }
            } else {
                break;
            }
        }
        if query.contains("rate(") {
            assert_eq!(4, matrix.len(), "{query}");
            let mut by_labels = matrix
                .iter()
                .map(|series| {
                    (
                        series.metric.get("group").to_string(),
                        series
                            .floats
                            .iter()
                            .map(|point| (point.t, point.f))
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>();
            by_labels.sort_by(|a, b| a.0.cmp(&b.0));
            let expected: Vec<(String, Vec<(i64, f64)>)> = vec![
                (
                    "canary".to_string(),
                    vec![(7_990_000, 3.0), (7_995_000, 3.0), (8_000_000, 3.0)],
                ),
                (
                    "canary".to_string(),
                    vec![(7_990_000, 4.0), (7_995_000, 4.0), (8_000_000, 4.0)],
                ),
                (
                    "production".to_string(),
                    vec![(7_990_000, 1.0), (7_995_000, 1.0), (8_000_000, 1.0)],
                ),
                (
                    "production".to_string(),
                    vec![(7_990_000, 2.0), (7_995_000, 2.0), (8_000_000, 2.0)],
                ),
            ];
            assert_eq!(expected, by_labels, "{query}");
        } else {
            assert_eq!(expected, actual, "{query}");
        }
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/engine_test.go::TestEvaluationWithDelayedNameRemovalDisabled
fn test_evaluation_with_delayed_name_removal_disabled() {
    let eng = Engine::new(EngineOpts {
        enable_at_modifier: true,
        max_samples: 10_000,
        timeout: Duration::from_secs(10),
        enable_delayed_name_removal: false,
        enable_experimental_functions: true,
        enable_binop_fill_modifiers: true,
        enable_unquoted_utf8_names: true,
        ..EngineOpts::default()
    });
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/delayed_name_removal.test"
    );
    engine_unit_support::run_file_with_engine(path, &eng).unwrap_or_else(|e| panic!("{e}"));
}
