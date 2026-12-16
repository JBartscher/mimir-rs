#![allow(clippy::unwrap_used)]
//! Ported query statistics coverage from engine_test.go.

use std::sync::Arc;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

fn stats_for(
    engine: &Engine,
    storage: Arc<dyn Storage>,
    expr: &str,
    start: i64,
    end: i64,
    step: i64,
) -> QueryStats {
    let mut query = if step == 0 {
        engine.new_instant_query(storage, expr, start)
    } else {
        engine.new_range_query(storage, expr, start, end, step)
    }
    .expect("create query");
    let result = query.exec();
    require_success(&result);
    query.stats().clone()
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQueryStats
#[test]
fn test_query_stats() {
    let data = r#"
load 1m
  dense_series 0 1 2 3 4 5 6 7 8 9 10
  start_series 0 1 _ _ _ _ _ _ _ _ _
  end_series _ _ _ _ _ 5 6 7 8 9 10
  sparse_series 0 _ _ _ _ _ _ 7 _ _ _
  stale_series 0 1 2 3 4 5 stale 7 8 9 10
  nan_series NaN NaN NaN NaN NaN NaN NaN NaN NaN NaN NaN
  native_histogram_series {{schema:0 sum:2 count:4 buckets:[1 2 1]}} {{sum:2 count:4 buckets:[1 2 1]}}
  classic_histogram_series{le="0.1"} 0+1x10
  classic_histogram_series{le="1"} 0+5x10
  classic_histogram_series{le="10"} 0+8x10
  classic_histogram_series{le="100"} 0+12x10
  classic_histogram_series{le="1000"} 0+21x10
  classic_histogram_series{le="+Inf"} 0+21x10
"#;
    let test_engine = TestEngine::new(data).unwrap().with_options(EngineOptions {
        enable_per_step_stats: true,
        ..EngineOptions::default()
    });
    let engine = test_engine.engine();
    let storage = test_engine.storage();
    let start = 0;
    let end = 10 * MINUTE;

    let dense = stats_for(
        engine,
        storage.clone(),
        "dense_series{}",
        start,
        end,
        MINUTE,
    );
    assert_eq!(dense.samples.total_samples, 11);
    assert_eq!(dense.samples.samples_read, 11);
    assert_eq!(dense.samples.total_samples_per_step.len(), 11);
    assert!(dense.samples.enable_per_step_stats);

    let start_series = stats_for(
        engine,
        storage.clone(),
        "start_series{}",
        start,
        end,
        MINUTE,
    );
    assert_eq!(start_series.samples.total_samples, 6);
    assert!(start_series.samples.samples_read >= 2);

    let sparse = stats_for(
        engine,
        storage.clone(),
        "sparse_series{}",
        start,
        end,
        MINUTE,
    );
    assert!(sparse.samples.total_samples >= 1);
    assert!(sparse.samples.samples_read >= sparse.samples.total_samples);

    let stale = stats_for(
        engine,
        storage.clone(),
        "stale_series{}",
        start,
        end,
        MINUTE,
    );
    assert!(stale.samples.total_samples >= 1);

    let instant = stats_for(engine, storage.clone(), "dense_series{}", end, end, 0);
    assert_eq!(instant.samples.total_samples, 1);

    let range = stats_for(engine, storage.clone(), "dense_series[5m]", end, end, 0);
    assert!(range.samples.total_samples >= 1);

    let histogram = stats_for(
        engine,
        storage,
        "native_histogram_series",
        start,
        end,
        MINUTE,
    );
    assert!(histogram.samples.total_samples >= 1);
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQueryStatsUpstreamTestCases
#[test]
fn test_query_stats_upstream_test_cases() {
    let data = r#"
load 10s
  metricWith1SampleEvery10Seconds 1+1x100
  metricWith3SampleEvery10Seconds{a="1",b="1"} 1+1x100
  metricWith3SampleEvery10Seconds{a="2",b="2"} 1+1x100
  metricWith3SampleEvery10Seconds{a="3",b="2"} 1+1x100
  metricWith1HistogramEvery10Seconds {{schema:1 count:5 sum:20 buckets:[1 2 1 1]}}+{{schema:1 count:10 sum:5 buckets:[1 2 3 4]}}x100
"#;
    let test_engine = TestEngine::new(data).unwrap().with_options(EngineOptions {
        enable_per_step_stats: true,
        ..EngineOptions::default()
    });
    let engine = test_engine.engine();
    let storage = test_engine.storage();

    let start = 21_000;

    let literal = stats_for(
        engine,
        storage.clone(),
        "\"literal string\"",
        start,
        start,
        0,
    );
    assert_eq!(literal.samples.total_samples, 0);
    assert_eq!(literal.samples.samples_read, 0);

    let scalar = stats_for(engine, storage.clone(), "1", start, start, 0);
    assert_eq!(scalar.samples.total_samples, 0);
    assert_eq!(scalar.samples.samples_read, 0);

    let selector = stats_for(
        engine,
        storage.clone(),
        "metricWith1SampleEvery10Seconds",
        start,
        start,
        0,
    );
    assert_eq!(selector.samples.total_samples, 1);
    assert_eq!(selector.samples.samples_read, 1);

    let three = stats_for(
        engine,
        storage.clone(),
        "metricWith3SampleEvery10Seconds",
        start,
        start,
        0,
    );
    assert_eq!(three.samples.total_samples, 3);

    let histogram = stats_for(
        engine,
        storage,
        "metricWith1HistogramEvery10Seconds",
        start,
        start,
        0,
    );
    assert_eq!(histogram.samples.total_samples, 13);
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQueryStatementLookbackDelta
#[test]
fn test_query_statement_lookback_delta() {
    let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::default());

    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let query = engine.new_instant_query(storage.clone(), "1", 0).unwrap();
    assert_eq!(query.statement().lookback_delta_ms, 5 * MINUTE);
    assert_eq!(query.statement().interval_ms, 0);
    assert_eq!(query.lookback_delta_ms(), 5 * MINUTE);

    let engine = Engine::new(
        EngineOptions {
            lookback_delta_ms: 12 * MINUTE,
            ..EngineOptions::default()
        },
        QueryLimits::default(),
    )
    .unwrap();
    let query = engine.new_instant_query(storage.clone(), "1", 0).unwrap();
    assert_eq!(query.statement().lookback_delta_ms, 12 * MINUTE);

    let opts = MimirQueryOpts::new(false, 14 * MINUTE, None, Vec::new());
    let query = engine
        .new_instant_query_with_options(storage, "1", 0, Some(&opts))
        .unwrap();
    assert_eq!(query.statement().lookback_delta_ms, 14 * MINUTE);
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQueryClose
#[test]
fn test_query_close() {
    let data = r#"
load 1m
  some_metric{idx="1"} 0+1x5
  some_metric{idx="2"} 0+1x5
  some_metric{idx="3"} 0+1x5
  some_metric{idx="4"} 0+1x5
  some_metric{idx="5"} 0+1x5
  some_histogram{idx="1"} {{schema:1 sum:10 count:9 buckets:[3 3 3]}}x5
  some_histogram{idx="2"} {{schema:1 sum:10 count:9 buckets:[3 3 3]}}x5
"#;
    let test_engine = test_engine(data);
    let engine = test_engine.engine();
    let storage = test_engine.storage();
    let mut query = engine
        .new_range_query(
            storage,
            "count({__name__=~\"some_.*\"})",
            0,
            4 * MINUTE,
            MINUTE,
        )
        .unwrap();
    let result = query.exec();
    require_success(&result);
    assert!(
        query
            .memory_tracker()
            .current_estimated_memory_consumption_bytes()
            > 0
    );
    query.close();
    assert_eq!(
        query
            .memory_tracker()
            .current_estimated_memory_consumption_bytes(),
        0
    );
    query.close();
    assert_eq!(
        query
            .memory_tracker()
            .current_estimated_memory_consumption_bytes(),
        0
    );
}

// Upstream: pkg/streamingpromql/engine_test.go::TestEagerLoadSelectors
#[test]
fn test_eager_load_selectors() {
    let data = r#"
load 1m
  some_metric 0+1x5
  some_other_metric 0+2x5
"#;
    let storage = storage_from(data);
    let lazy_engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let eager_engine = Engine::new(
        EngineOptions {
            eager_load_selectors: true,
            ..EngineOptions::default()
        },
        QueryLimits::default(),
    )
    .unwrap();

    for expr in [
        "sum(some_metric) + sum(some_other_metric)",
        "sum(rate(some_metric[5m])) + sum(rate(some_other_metric[5m]))",
    ] {
        let baseline = eval_instant(&lazy_engine, storage.clone(), expr, 5 * MINUTE);
        require_success(&baseline);
        let eager = eval_instant(&eager_engine, storage.clone(), expr, 5 * MINUTE);
        require_success(&eager);
        let mut baseline_vector = require_vector(&baseline).to_vec();
        let mut eager_vector = require_vector(&eager).to_vec();
        baseline_vector.sort_by(|a, b| a.metric.cmp(&b.metric));
        eager_vector.sort_by(|a, b| a.metric.cmp(&b.metric));
        assert_eq!(baseline_vector, eager_vector);
    }
}

// Upstream: pkg/streamingpromql/engine_test.go::TestInstantQueryDurationExpression
#[test]
fn test_instant_query_duration_expression() {
    let data = "load 1ms\n  some_metric 0+1x300\n";
    let test_engine = test_engine(data);
    let result = test_engine.eval_instant("count_over_time(some_metric[step()+1ms])", 5);
    require_success(&result);
    assert_eq!(require_vector(&result).len(), 1);
    // step() is 0 in an instant query (start == end), so the range is 1ms,
    // which covers only the sample at the evaluation timestamp.
    assert_eq!(test_result_scalar(&result).v, 1.0);
}

fn test_result_scalar(result: &QueryResult) -> Scalar {
    match &result.value {
        Value::Scalar(s) => s.clone(),
        Value::Vector(samples) if samples.len() == 1 => Scalar {
            t: samples[0].t,
            v: samples[0].f,
        },
        other => panic!("unexpected value {other:?}"),
    }
}

// Upstream: pkg/streamingpromql/engine_test.go::TestEngine_RegisterNodeMaterializer
#[test]
fn test_engine_register_node_materializer() {
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let node_type = NodeType::Test;
    let materializer: Arc<dyn NodeMaterializer> = Arc::new(
        |_node: &dyn Node,
         _time_range: QueryTimeRange,
         _ctx: &MaterializeContext|
         -> Result<MaterializedOperator, Error> {
            Err(Error::Message("not implemented".into()))
        },
    );
    engine
        .register_node_materializer(node_type, Arc::clone(&materializer))
        .unwrap();
    let err = engine
        .register_node_materializer(node_type, materializer)
        .unwrap_err();
    assert!(err.contains("already registered"), "{err}");
}
