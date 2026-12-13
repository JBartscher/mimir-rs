//! Ported from github.com/grafana/mimir/pkg/streamingpromql/benchmarks/comparison_test.go.

use std::sync::Arc;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

const INTERVAL_MS: i64 = 10_000;
const NUM_INTERVALS: i64 = 10_000 + 6 + 1;

fn benchmark_storage(metric_sizes: &[usize]) -> Arc<dyn Storage> {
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
    Arc::new(load(&data).expect("benchmark data"))
}

// Upstream: pkg/streamingpromql/benchmarks/comparison_test.go::TestBothEnginesReturnSameResultsForBenchmarkQueries
#[test]
fn test_both_engines_return_same_results_for_benchmark_queries() {
    // The Rust workspace has one engine (MQE); Prometheus' engine is not
    // available as a separate in-process implementation. Verify the benchmark
    // query set is valid and returns the expected shape from MQE for the
    // correctness-sized metric cardinalities.
    let storage = benchmark_storage(&[1, 100]);
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let queries = [
        "a_1",
        "nh_1",
        "rate(a_1[1m])",
        "rate(nh_1[1m])",
        "rate(a_1[1m] smoothed)",
        "rate(a_1[2h] smoothed)",
        "delta(a_1[1m] smoothed)",
        "delta(a_1[2h] smoothed)",
        "rate(a_1[1m] anchored)",
        "rate(nh_1[1m] smoothed)",
        "delta(nh_1[1m] smoothed)",
        "histogram_count(sum(rate(nh_1[1h]))) / histogram_fraction(0, +Inf, sum(increase(nh_1[1h])))",
    ];
    for expr in queries {
        let result = eval_instant(&engine, storage.clone(), expr, 15 * INTERVAL_MS);
        require_success(&result);
        assert!(
            !require_vector(&result).is_empty()
                || result.value_type() == mimir_promql::ValueType::Scalar,
            "{expr} returned no data"
        );
    }
}

// Upstream: pkg/streamingpromql/benchmarks/comparison_test.go::TestBenchmarkSetup
#[test]
fn test_benchmark_setup() {
    let storage = benchmark_storage(&[1]);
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
