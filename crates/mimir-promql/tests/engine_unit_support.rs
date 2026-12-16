#![allow(clippy::unwrap_used)]
//! Helpers shared by the ported engine test files.

#![allow(dead_code, unused_imports)]

use std::sync::Arc;

use mimir_promql::engine::{
    Engine, EngineOpts, EvalSample, FPoint, HPoint, Labels, Matrix, Queryable, Scalar, Value,
    Vector,
};
use mimir_promql::ValueType;

#[path = "engine_test_support/mod.rs"]
mod engine_test_support;

pub use engine_test_support::{
    build_queryable, parse_commands, run_file, run_file_with_engine, Command, LoadedSeries,
};

pub fn loaded(input: &str) -> (Vec<LoadedSeries>, Arc<dyn Queryable>) {
    let mut series = Vec::new();
    for command in parse_commands(input).unwrap_or_else(|e| panic!("{e}")) {
        match command {
            Command::Load { series: loaded, .. } => series.extend(loaded),
            Command::Clear => series.clear(),
            Command::Eval(_) => {}
        }
    }
    let queryable = build_queryable(&series);
    (series, queryable)
}

pub fn engine() -> Engine {
    Engine::new(EngineOpts::default())
}

pub fn engine_with(opts: EngineOpts) -> Engine {
    Engine::new(opts)
}

pub fn instant(engine: &Engine, queryable: Arc<dyn Queryable>, query: &str, ts: i64) -> Value {
    let q = engine
        .new_instant_query(queryable, None, query, ts)
        .unwrap_or_else(|e| panic!("new instant query {query}: {e}"));
    let res = q.exec();
    assert!(res.error().is_none(), "{query}: {:?}", res.error());
    res.value.unwrap_or_else(|| panic!("{query}: no value"))
}

pub fn instant_err(engine: &Engine, queryable: Arc<dyn Queryable>, query: &str, ts: i64) -> String {
    let q = engine
        .new_instant_query(queryable, None, query, ts)
        .unwrap_or_else(|e| panic!("new instant query {query}: {e}"));
    q.exec().error().map(|e| e.to_string()).unwrap_or_default()
}

pub fn range(
    engine: &Engine,
    queryable: Arc<dyn Queryable>,
    query: &str,
    start: i64,
    end: i64,
    step: i64,
) -> Value {
    let q = engine
        .new_range_query(queryable, None, query, start, end, step)
        .unwrap_or_else(|e| panic!("new range query {query}: {e}"));
    let res = q.exec();
    assert!(res.error().is_none(), "{query}: {:?}", res.error());
    res.value.unwrap_or_else(|| panic!("{query}: no value"))
}

pub fn as_vector(value: Value) -> Vector {
    match value {
        Value::Vector(v) => v,
        other => panic!("expected vector, got {other:?}"),
    }
}

pub fn as_matrix(value: Value) -> Matrix {
    match value {
        Value::Matrix(m) => m,
        other => panic!("expected matrix, got {other:?}"),
    }
}

pub fn as_scalar(value: Value) -> Scalar {
    match value {
        Value::Scalar(s) => s,
        other => panic!("expected scalar, got {other:?}"),
    }
}

pub fn sample_float(t: i64, f: f64) -> EvalSample {
    EvalSample::float(Labels::empty(), t, f)
}

pub fn metric(name: &str) -> Labels {
    Labels::from_strings(&["__name__", name])
}

pub fn labelled(pairs: &[(&str, &str)]) -> Labels {
    let mut values = Vec::with_capacity(pairs.len() * 2);
    for (name, value) in pairs {
        values.push(*name);
        values.push(*value);
    }
    Labels::from_strings(&values)
}

pub fn float_series(metric: Labels, points: &[(i64, f64)]) -> mimir_promql::engine::Series {
    mimir_promql::engine::Series {
        metric,
        floats: points.iter().map(|&(t, f)| FPoint { t, f }).collect(),
        histograms: Vec::new(),
        drop_name: false,
    }
}

pub fn histogram_series(
    metric: Labels,
    points: &[(i64, mimir_tsdb::chunkenc::FloatHistogram)],
) -> mimir_promql::engine::Series {
    mimir_promql::engine::Series {
        metric,
        floats: Vec::new(),
        histograms: points
            .iter()
            .map(|(t, h)| HPoint {
                t: *t,
                h: h.clone(),
            })
            .collect(),
        drop_name: false,
    }
}

pub fn sorted(mut matrix: Matrix) -> Matrix {
    matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
    matrix
}

pub fn type_of(value: &Value) -> ValueType {
    value.value_type()
}

pub fn assert_vector_eq(expected: &[EvalSample], actual: &[EvalSample], context: &str) {
    assert_eq!(expected.len(), actual.len(), "{context}: length");
    for (i, (e, a)) in expected.iter().zip(actual).enumerate() {
        assert_eq!(e.metric, a.metric, "{context}: metric at {i}");
        assert_eq!(e.t, a.t, "{context}: timestamp at {i}");
        assert!(
            (e.f.is_nan() && a.f.is_nan()) || e.f == a.f,
            "{context}: value at {i}: expected {} got {}",
            e.f,
            a.f
        );
        assert_eq!(e.h, a.h, "{context}: histogram at {i}");
    }
}
