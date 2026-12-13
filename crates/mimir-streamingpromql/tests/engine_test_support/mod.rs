// Shared support for the ported root streamingpromql tests.
//
// Ported from github.com/grafana/mimir/pkg/streamingpromql/testutils and the
// helpers in engine_test.go.

use std::sync::Arc;

pub use mimir_streamingpromql::engine::{
    Engine, EngineOptions, IntoStorage, NodeMaterializer, NoopQueryTracker, QueryLimits,
    QueryPlanner, QueryTracker,
};
pub use mimir_streamingpromql::evaluator::{
    EvaluationObserver, EvaluationSummary, Evaluator, NodeCompletionInfo,
    NodeEvaluationRequest,
};
pub use mimir_streamingpromql::materialize::{
    materialize_node, MaterializeContext, MaterializedOperator,
};
pub use mimir_streamingpromql::operators::selectors::{
    MemorySeries, MemoryStorage, SelectHints, Storage, StorageQuerier, StorageSample,
    StorageSeries, StorageSeriesSet,
};
pub use mimir_streamingpromql::operators::{
    DeduplicateAndMerge, DropNameInstant, DropNameRange, NoOpInstant, NoOpRange,
    StringLiteral, Subquery, Time,
};
pub use mimir_streamingpromql::planning::{Node, NodeType, QueryParameters, QueryPlan};
pub use mimir_streamingpromql::query::Query;
pub use mimir_streamingpromql::result::{
    PromString, QueryResult, QueryStats, Sample, Scalar, Series, Value,
};
pub use mimir_streamingpromql::test_engine::{
    eval_instant, eval_range, load, loaded_storage, memory_storage_from_load, parse_series,
    TestEngine,
};
pub use mimir_streamingpromql::testutils::{
    assert_histograms_match, require_equal_fpoints, require_equal_hpoints,
    require_equal_results, trim_indent,
};
pub use mimir_streamingpromql::types::{
    Annotations, Error, FPoint, HPoint, InstantVectorOperator, InstantVectorSeriesData,
    Matchers, MimirQueryOpts, Operator, QueryTimeRange, RangeVectorOperator, ScalarData,
    ScalarOperator, SeriesMetadata, SeriesOperator, StringOperator,
};
pub use mimir_proto::client::streaming::{InflightMemoryConsumptionTracker, MemoryConsumptionTracker, QueryMetrics};
pub use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
pub use mimir_tsdb::labels::Labels;

pub const MINUTE: i64 = 60_000;
pub const SECOND: i64 = 1_000;

pub fn engine(storage: Arc<dyn Storage>) -> Engine {
    let _ = storage;
    Engine::new(EngineOptions::default(), QueryLimits::default()).expect("engine")
}

pub fn test_engine(data: &str) -> TestEngine {
    TestEngine::new(data).expect("load test data")
}

pub fn labels(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(pairs.iter().copied())
}

pub fn metric(name: &str) -> Labels {
    labels(&[("__name__", name)])
}

pub fn float_series(metric: Labels, points: &[(i64, f64)]) -> Series {
    Series {
        metric,
        floats: points.iter().map(|&(t, f)| FPoint::new(t, f)).collect(),
        histograms: Vec::new(),
    }
}

pub fn histogram_series(metric: Labels, points: &[(i64, Arc<FloatHistogram>)]) -> Series {
    Series {
        metric,
        floats: Vec::new(),
        histograms: points
            .iter()
            .map(|(t, h)| HPoint::new(*t, Some(Arc::clone(h))))
            .collect(),
    }
}

pub fn histogram(count: f64, sum: f64, buckets: &[f64]) -> Arc<FloatHistogram> {
    Arc::new(FloatHistogram {
        count,
        sum,
        positive_spans: if buckets.is_empty() {
            Vec::new()
        } else {
            vec![HistogramSpan {
                offset: 0,
                length: buckets.len() as u32,
            }]
        },
        positive_buckets: buckets.to_vec(),
        ..FloatHistogram::default()
    })
}

pub fn sample(metric: Labels, t: i64, f: f64) -> Sample {
    Sample { metric, t, f, h: None }
}

pub fn histogram_sample(metric: Labels, t: i64, h: Arc<FloatHistogram>) -> Sample {
    Sample { metric, t, f: 0.0, h: Some(h) }
}

pub fn require_success(result: &QueryResult) {
    assert!(result.error.is_none(), "unexpected query error: {:?}", result.error);
}

pub fn require_error(result: &QueryResult, expected: &str) {
    let error = result
        .error
        .as_deref()
        .unwrap_or_else(|| panic!("expected error containing {expected:?}, got success"));
    assert!(error.contains(expected), "expected {expected:?} in {error:?}");
}

pub fn require_vector(result: &QueryResult) -> &[Sample] {
    require_success(result);
    result
        .value
        .as_vector()
        .unwrap_or_else(|| panic!("expected vector, got {:?}", result.value))
}

pub fn require_matrix(result: &QueryResult) -> &[Series] {
    require_success(result);
    result
        .value
        .as_matrix()
        .unwrap_or_else(|| panic!("expected matrix, got {:?}", result.value))
}

pub fn require_scalar(result: &QueryResult) -> &Scalar {
    require_success(result);
    match &result.value {
        Value::Scalar(value) => value,
        other => panic!("expected scalar, got {other:?}"),
    }
}

pub fn require_string(result: &QueryResult) -> &PromString {
    require_success(result);
    match &result.value {
        Value::String(value) => value,
        other => panic!("expected string, got {other:?}"),
    }
}

pub fn assert_float_eq(expected: f64, actual: f64) {
    if expected.is_nan() {
        assert!(actual.is_nan(), "expected NaN, got {actual}");
    } else {
        assert!(
            (expected - actual).abs() <= 1e-12 * expected.abs().max(actual.abs()).max(1.0),
            "expected {expected}, got {actual}"
        );
    }
}

pub fn require_vector_eq(result: &QueryResult, mut expected: Vec<Sample>) {
    let mut actual = require_vector(result).to_vec();
    actual.sort_by(|a, b| a.metric.cmp(&b.metric));
    expected.sort_by(|a, b| a.metric.cmp(&b.metric));
    assert_eq!(expected.len(), actual.len(), "vector length: {actual:?}");
    for (expected, actual) in expected.iter().zip(&actual) {
        assert_eq!(&expected.metric, &actual.metric);
        assert_eq!(expected.t, actual.t);
        assert_eq!(expected.h.is_some(), actual.h.is_some());
        if let (Some(expected_h), Some(actual_h)) = (&expected.h, &actual.h) {
            assert_histograms_match(expected_h, actual_h);
        } else {
            assert_float_eq(expected.f, actual.f);
        }
    }
}

pub fn require_matrix_eq(result: &QueryResult, mut expected: Vec<Series>) {
    let mut actual = require_matrix(result).to_vec();
    actual.sort_by(|a, b| a.metric.cmp(&b.metric));
    expected.sort_by(|a, b| a.metric.cmp(&b.metric));
    assert_eq!(expected.len(), actual.len(), "matrix series count: {actual:?}");
    for (expected, actual) in expected.iter().zip(&actual) {
        assert_eq!(&expected.metric, &actual.metric);
        require_equal_fpoints(&expected.floats, &actual.floats);
        require_equal_hpoints(&expected.histograms, &actual.histograms);
    }
}

pub fn require_warnings(result: &QueryResult, expected: &[&str]) {
    require_success(result);
    let mut actual = result.warnings.clone();
    let mut expected = expected.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    actual.sort();
    expected.sort();
    assert_eq!(expected, actual);
}

pub fn require_infos(result: &QueryResult, expected: &[&str]) {
    require_success(result);
    let mut actual = result.infos.clone();
    let mut expected = expected.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    actual.sort();
    expected.sort();
    assert_eq!(expected, actual);
}

pub fn storage_from(data: &str) -> Arc<dyn Storage> {
    Arc::new(load(data).expect("load test data"))
}