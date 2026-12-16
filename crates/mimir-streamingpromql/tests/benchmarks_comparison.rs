//! Ported from github.com/grafana/mimir/pkg/streamingpromql/benchmarks/comparison_test.go.

use std::sync::Arc;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

const INTERVAL_MS: i64 = 10_000;
const NUM_INTERVALS: i64 = 10_000 + 6 + 1;

fn benchmark_storage(metric_sizes: &[usize]) -> MemoryStorage {
    let mut data = String::from("load 10s\n");
    for size in metric_sizes {
        let mut line = format!("a_{size} ");
        let mut histogram = format!("nh_{size} ");
        for i in 0..NUM_INTERVALS {
            if i > 0 {
                line.push(' ');
                histogram.push(' ');
            }
            line.push_str(&i.to_string());
            histogram.push_str(&format!(
                "{{{{schema:0 sum:{} count:{} buckets:[1 2 1]}}}}",
                i as f64 * 2.0,
                i as f64 + 4.0
            ));
        }
        data.push_str(&line);
        data.push('\n');
        data.push_str(&histogram);
        data.push('\n');
    }
    load(&data).expect("benchmark data")
}

/// The same series as the MQE storage, for the classic PromQL engine.
fn classic_queryable(storage: &MemoryStorage) -> Arc<dyn mimir_promql::engine::Queryable> {
    use mimir_promql::engine::{StorageSample as ClassicSample, StorageSeries, StorageSeriesTrait};
    let series: Vec<Box<dyn StorageSeriesTrait>> = storage
        .series
        .iter()
        .map(|s| {
            let samples = s
                .samples()
                .iter()
                .map(|sample| match sample {
                    mimir_streamingpromql::operators::selectors::StorageSample::Float(p) => {
                        ClassicSample {
                            t: p.t,
                            f: p.f,
                            ..Default::default()
                        }
                    }
                    mimir_streamingpromql::operators::selectors::StorageSample::Histogram(p) => {
                        ClassicSample {
                            t: p.t,
                            fh: p.h.as_ref().map(|h| (**h).clone()),
                            ..Default::default()
                        }
                    }
                })
                .collect();
            Box::new(StorageSeries::new(s.labels().clone(), samples)) as Box<dyn StorageSeriesTrait>
        })
        .collect();
    Arc::new(mimir_promql::engine::StaticSeries::new(series))
}

#[derive(Debug)]
enum Point {
    Float(f64),
    Histogram {
        count: f64,
        sum: f64,
        schema: i32,
        zero_count: f64,
        buckets: Vec<f64>,
    },
}

type Normalized = Vec<(String, Vec<(i64, Point)>)>;

fn point_from_histogram(h: &mimir_tsdb::chunkenc::FloatHistogram) -> Point {
    Point::Histogram {
        count: h.count,
        sum: h.sum,
        schema: h.schema,
        zero_count: h.zero_count,
        buckets: h.positive_buckets.clone(),
    }
}

fn normalize_mqe(result: &mimir_streamingpromql::result::QueryResult) -> Normalized {
    use mimir_streamingpromql::result::Value;
    let mut out: Normalized = match &result.value {
        Value::Vector(v) => v
            .iter()
            .map(|s| {
                let point =
                    s.h.as_ref()
                        .map_or(Point::Float(s.f), |h| point_from_histogram(h));
                (s.metric.to_string(), vec![(s.t, point)])
            })
            .collect(),
        Value::Matrix(m) => m
            .iter()
            .map(|s| {
                let mut points: Vec<_> =
                    s.floats.iter().map(|p| (p.t, Point::Float(p.f))).collect();
                points.extend(
                    s.histograms
                        .iter()
                        .filter_map(|p| p.h.as_ref().map(|h| (p.t, point_from_histogram(h)))),
                );
                points.sort_by_key(|(t, _)| *t);
                (s.metric.to_string(), points)
            })
            .collect(),
        Value::Scalar(s) => vec![(String::new(), vec![(s.t, Point::Float(s.v))])],
        Value::String(_) => panic!("unexpected string result"),
    };
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn normalize_classic(value: &mimir_promql::engine::Value) -> Normalized {
    use mimir_promql::engine::Value;
    let mut out: Normalized = match value {
        Value::Vector(v) => v
            .iter()
            .map(|s| {
                let point = s.h.as_ref().map_or(Point::Float(s.f), point_from_histogram);
                (s.metric.to_string(), vec![(s.t, point)])
            })
            .collect(),
        Value::Matrix(m) => m
            .iter()
            .map(|s| {
                let mut points: Vec<_> =
                    s.floats.iter().map(|p| (p.t, Point::Float(p.f))).collect();
                points.extend(
                    s.histograms
                        .iter()
                        .map(|p| (p.t, point_from_histogram(&p.h))),
                );
                points.sort_by_key(|(t, _)| *t);
                (s.metric.to_string(), points)
            })
            .collect(),
        Value::Scalar(s) => vec![(String::new(), vec![(s.t, Point::Float(s.v))])],
        Value::String(_) => panic!("unexpected string result"),
    };
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn close(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b || (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
}

fn assert_same(what: &str, mqe: &Normalized, classic: &Normalized) {
    assert_eq!(
        mqe.iter().map(|s| &s.0).collect::<Vec<_>>(),
        classic.iter().map(|s| &s.0).collect::<Vec<_>>(),
        "{what}: series"
    );
    for ((labels, want), (_, got)) in classic.iter().zip(mqe) {
        assert_eq!(
            want.len(),
            got.len(),
            "{what}: number of points of {labels}"
        );
        for ((wt, w), (gt, g)) in want.iter().zip(got) {
            assert_eq!(wt, gt, "{what}: timestamp in {labels}");
            match (w, g) {
                (Point::Float(w), Point::Float(g)) => assert!(
                    close(*w, *g),
                    "{what}: {labels} at {wt}: classic {w} mqe {g}"
                ),
                (
                    Point::Histogram {
                        count: wc,
                        sum: ws,
                        schema: wsch,
                        zero_count: wz,
                        buckets: wb,
                    },
                    Point::Histogram {
                        count: gc,
                        sum: gs,
                        schema: gsch,
                        zero_count: gz,
                        buckets: gb,
                    },
                ) => {
                    assert_eq!(wsch, gsch, "{what}: schema in {labels} at {wt}");
                    assert!(
                        close(*wc, *gc) && close(*ws, *gs) && close(*wz, *gz),
                        "{what}: {labels} at {wt}: classic {w:?} mqe {g:?}"
                    );
                    assert_eq!(wb.len(), gb.len(), "{what}: buckets in {labels} at {wt}");
                    assert!(
                        wb.iter().zip(gb).all(|(a, b)| close(*a, *b)),
                        "{what}: buckets in {labels} at {wt}: classic {w:?} mqe {g:?}"
                    );
                }
                (w, g) => panic!("{what}: {labels} at {wt}: classic {w:?} mqe {g:?}"),
            }
        }
    }
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

// Upstream: pkg/streamingpromql/benchmarks/comparison_test.go::TestBothEnginesReturnSameResultsForBenchmarkQueries
#[test]
fn test_both_engines_return_same_results_for_benchmark_queries() {
    let storage = benchmark_storage(&[1, 100]);
    let classic_storage = classic_queryable(&storage);
    let mqe = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let classic = mimir_promql::engine::Engine::new(mimir_promql::engine::EngineOpts {
        enable_experimental_functions: true,
        enable_delayed_name_removal: true,
        ..Default::default()
    });
    let storage: Arc<dyn Storage> = Arc::new(storage);
    let queries = [
        "a_1",
        "a_100",
        "nh_1",
        "nh_100",
        "rate(a_1[1m])",
        "rate(a_100[1m])",
        "rate(nh_1[1m])",
        "sum(a_100)",
        "sum by (__name__) (rate(a_100[5m]))",
        "avg(nh_100)",
        "increase(a_1[10m])",
        "irate(a_100[1m])",
        "histogram_count(nh_1)",
        "histogram_sum(rate(nh_100[2m]))",
        "rate(a_1[1m] smoothed)",
        "rate(a_1[2h] smoothed)",
        "delta(a_1[1m] smoothed)",
        "delta(a_1[2h] smoothed)",
        "rate(a_1[1m] anchored)",
        "rate(nh_1[1m] smoothed)",
        "delta(nh_1[1m] smoothed)",
        "histogram_count(sum(rate(nh_1[1h]))) / histogram_fraction(0, +Inf, sum(increase(nh_1[1h])))",
    ];
    let instant_ms = 15 * INTERVAL_MS;
    let (start_ms, end_ms) = (20 * INTERVAL_MS, 400 * INTERVAL_MS);
    let mut compared = 0;
    for expr in queries {
        for range in [false, true] {
            let what = format!("{expr} ({})", if range { "range" } else { "instant" });
            let mut mqe_query = if range {
                mqe.new_range_query(storage.clone(), expr, start_ms, end_ms, INTERVAL_MS * 6)
            } else {
                mqe.new_instant_query(storage.clone(), expr, instant_ms)
            }
            .unwrap_or_else(|e| panic!("{what}: mqe: {e}"));
            let mqe_result = mqe_query.exec();
            mqe_query.close();
            require_success(&mqe_result);

            let classic_query = if range {
                classic.new_range_query(
                    classic_storage.clone(),
                    None,
                    expr,
                    start_ms,
                    end_ms,
                    INTERVAL_MS * 6,
                )
            } else {
                classic.new_instant_query(classic_storage.clone(), None, expr, instant_ms)
            }
            .unwrap_or_else(|e| panic!("{what}: classic: {e}"));
            let mut classic_result = classic_query.exec();
            classic_query.close();
            if let Some(err) = &classic_result.error {
                panic!("{what}: classic: {err}");
            }
            let classic_value = classic_result.value.take().expect("classic value");

            let (mqe_points, classic_points) = (
                normalize_mqe(&mqe_result),
                normalize_classic(&classic_value),
            );
            assert!(
                !classic_points.is_empty(),
                "{what}: the benchmark query must return data"
            );
            assert_same(&what, &mqe_points, &classic_points);

            let (warnings, infos) = classic_result.warnings.as_strings(expr, 0, 0);
            assert_eq!(
                sorted(warnings),
                sorted(mqe_result.warnings.clone()),
                "{what}: warnings"
            );
            assert_eq!(
                sorted(infos),
                sorted(mqe_result.infos.clone()),
                "{what}: infos"
            );
            compared += 1;
        }
    }
    assert_eq!(queries.len() * 2, compared);
}

// Upstream: pkg/streamingpromql/benchmarks/comparison_test.go::TestBenchmarkSetup
#[test]
fn test_benchmark_setup() {
    let storage: Arc<dyn Storage> = Arc::new(benchmark_storage(&[1]));
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();

    let mut query = engine
        .new_range_query(
            storage.clone(),
            "a_1",
            0,
            (NUM_INTERVALS - 1) * INTERVAL_MS,
            INTERVAL_MS,
        )
        .unwrap();
    let result = query.exec();
    query.close();
    require_success(&result);
    let matrix = require_matrix(&result);
    assert_eq!(matrix.len(), 1);
    assert_eq!(matrix[0].metric, metric("a_1"));
    assert_eq!(matrix[0].histograms.len(), 0);
    assert_eq!(matrix[0].floats.len(), NUM_INTERVALS as usize);
    for (idx, point) in matrix[0].floats.iter().enumerate() {
        assert_eq!(point.t, idx as i64 * INTERVAL_MS);
        assert_eq!(point.f, idx as f64);
    }

    let mut query = engine
        .new_range_query(storage, "nh_1", 0, 15 * INTERVAL_MS, INTERVAL_MS)
        .unwrap();
    let result = query.exec();
    query.close();
    require_success(&result);
    let matrix = require_matrix(&result);
    assert_eq!(matrix.len(), 1);
    assert_eq!(matrix[0].metric, metric("nh_1"));
    assert_eq!(matrix[0].floats.len(), 0);
    assert_eq!(matrix[0].histograms.len(), 16);
    let first = matrix[0].histograms[0].h.as_ref().unwrap();
    assert_eq!(matrix[0].histograms[0].t, 0);
    assert_eq!(first.count, 4.0);
    assert_eq!(first.sum, 0.0);
    let _ = Arc::new(());
}
