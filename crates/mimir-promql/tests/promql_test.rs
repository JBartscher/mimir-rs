#![allow(clippy::unwrap_used)]
//! Ported from github.com/prometheus/prometheus/promql/promql_test.go

use std::sync::Arc;

use mimir_promql::engine::{Engine, EngineOpts, StaticSeries};
use mimir_promql::labels::Labels;

mod engine_test_support;

use engine_test_support::run_file;

const TEST_FILES: &[&str] = &[
    "aggregators.test",
    "at_modifier.test",
    "bitwise.test",
    "collision.test",
    "duration_expression.test",
    "extended_vectors.test",
    "fill-modifier.test",
    "functions.test",
    "histograms.test",
    "info.test",
    "limit.test",
    "literals.test",
    "name_label_dropping.test",
    "native_histograms.test",
    "operators.test",
    "range_queries.test",
    "selectors.test",
    "staleness.test",
    "start_timestamps.test",
    "subquery.test",
    "trig_functions.test",
    "type_and_unit.test",
    "unquoted_utf8_names.test",
];

#[test]
// Upstream: github.com/prometheus/prometheus/promql/promql_test.go::TestEvaluations
fn test_evaluations() {
    for file in TEST_FILES {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/testdata/");
        run_file(&format!("{path}{file}")).unwrap_or_else(|e| panic!("{file}: {e}"));
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/promql_test.go::TestConcurrentRangeQueries
fn test_concurrent_range_queries() {
    const INTERVAL_MS: i64 = 10_000;
    const NUM_INTERVALS: i64 = 8640 + 10000;
    let metric_count = 11;
    let mut series = Vec::new();
    for i in 0..metric_count {
        series.push(Box::new(mimir_promql::engine::StorageSeries::new(
            Labels::from_strings(&["__name__", "metric", "series", &i.to_string()]),
            (0..NUM_INTERVALS)
                .map(|step| mimir_promql::engine::StorageSample {
                    t: step * INTERVAL_MS,
                    st: 0,
                    f: step as f64 + i as f64 / metric_count as f64,
                    h: None,
                    fh: None,
                })
                .collect(),
        ))
            as Box<dyn mimir_promql::engine::StorageSeriesTrait>);
    }
    let queryable: Arc<dyn mimir_promql::engine::Queryable> = Arc::new(StaticSeries::new(series));
    let engine = Arc::new(Engine::new(EngineOpts {
        max_samples: 50_000_000,
        timeout: std::time::Duration::from_secs(100),
        enable_at_modifier: true,
        enable_experimental_functions: true,
        ..Default::default()
    }));
    let cases = [
        ("metric", 10),
        ("rate(metric[1m])", 10),
        ("sum by (series) (metric)", 10),
        ("max_over_time(metric[1m])", 10),
        ("sum(max_over_time(metric[1m]))", 10),
        ("metric + metric", 10),
        ("topk(3, metric)", 10),
        ("quantile(0.5, metric)", 10),
    ];
    let mut handles = Vec::new();
    for (expr, steps) in cases {
        let engine = engine.clone();
        let queryable = queryable.clone();
        handles.push(std::thread::spawn(move || {
            for _ in 0..4 {
                let start = (NUM_INTERVALS - steps) * INTERVAL_MS;
                let end = NUM_INTERVALS * INTERVAL_MS;
                let q = engine
                    .new_range_query(queryable.clone(), None, expr, start, end, INTERVAL_MS)
                    .unwrap_or_else(|e| panic!("{expr}: {e}"));
                let res = q.exec();
                assert!(res.error().is_none(), "{expr}: {:?}", res.error());
                assert!(res.value.is_some(), "{expr}: no value");
                q.close();
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap_or_else(|e| panic!("join: {e:?}"));
    }
}
