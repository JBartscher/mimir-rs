//! Ported from github.com/grafana/mimir/pkg/streamingpromql/testutils.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use mimir_promql::ast;
use mimir_promql::Expr;
use mimir_tsdb::labels::Labels;

use crate::types::{FPoint, HPoint, InstantVectorSeriesData, SeriesMetadata};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpanStub {
    pub name: String,
}

#[derive(Clone, Debug)]
pub struct FixedInMemoryExporter {
    inner: Arc<Mutex<ExporterInner>>,
}

#[derive(Debug)]
struct ExporterInner {
    stubs: Vec<Option<SpanStub>>,
    idx: usize,
}

impl FixedInMemoryExporter {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ExporterInner {
                stubs: vec![None; capacity],
                idx: 0,
            })),
        }
    }

    pub fn export_spans(&self, spans: &[SpanStub]) -> Result<(), String> {
        let mut inner = self.inner.lock().map_err(|e| e.to_string())?;
        for span in spans {
            if inner.stubs.is_empty() {
                break;
            }
            let slot = inner.idx % inner.stubs.len();
            inner.stubs[slot] = Some(span.clone());
            inner.idx += 1;
        }
        Ok(())
    }

    pub fn shutdown(&self) {
        self.reset();
    }

    pub fn reset(&self) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.idx = 0;
            inner.stubs.fill(None);
        }
    }

    pub fn get_spans(&self) -> Vec<SpanStub> {
        let Ok(inner) = self.inner.lock() else {
            return Vec::new();
        };
        let len = inner.stubs.len();
        let start = inner.idx.saturating_sub(len);
        (start..inner.idx)
            .filter_map(|i| inner.stubs[i % len].clone())
            .collect()
    }
}

pub fn combinations(values: &[String], length: usize) -> Vec<Vec<String>> {
    if length > values.len() {
        panic!("Invalid length requested");
    }
    combine(values, length, 0)
}

fn combine(values: &[String], length: usize, start: usize) -> Vec<Vec<String>> {
    if length == 0 {
        return vec![Vec::new()];
    }
    let mut result = Vec::new();
    for i in start..=values.len() - length {
        for suffix in combine(values, length - 1, i + 1) {
            let mut combination = vec![values[i].clone()];
            combination.extend(suffix);
            result.push(combination);
        }
    }
    result
}

pub fn labels_to_series_metadata(labels: &[Labels]) -> Vec<SeriesMetadata> {
    labels
        .iter()
        .map(|labels| SeriesMetadata {
            labels: labels.clone(),
            drop_name: false,
        })
        .collect()
}

pub fn labels_to_series_metadata_with_drop_name(
    labels: &[Labels],
    drop_name: &[bool],
) -> Vec<SeriesMetadata> {
    let mut metadata = labels_to_series_metadata(labels);
    for (idx, series) in metadata.iter_mut().enumerate() {
        if let Some(drop) = drop_name.get(idx) {
            series.drop_name = *drop;
        }
    }
    metadata
}

pub fn trim_indent(input: &str) -> String {
    let mut lines: Vec<&str> = input.split('\n').collect();
    while lines.first().is_some_and(|line| line.trim().is_empty()) {
        lines.remove(0);
    }
    while lines.last().is_some_and(|line| line.trim().is_empty()) {
        lines.pop();
    }
    let indentation = lines
        .iter()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.len() - line.trim_start().len())
        .min()
        .unwrap_or(0);
    lines
        .into_iter()
        .map(|line| line.get(indentation..).unwrap_or(""))
        .collect::<Vec<_>>()
        .join(
            "
",
        )
}

pub fn require_equal_fpoints(expected: &[FPoint], actual: &[FPoint]) {
    assert_eq!(expected.len(), actual.len());
    for (idx, (expected, actual)) in expected.iter().zip(actual).enumerate() {
        assert_eq!(expected.t, actual.t, "timestamp mismatch at {idx}");
        assert!(
            in_epsilon_if_not_zero_or_inf(expected.f, actual.f),
            "value mismatch at {idx}: expected {}, got {}",
            expected.f,
            actual.f
        );
    }
}

pub fn require_equal_hpoints(expected: &[HPoint], actual: &[HPoint]) {
    assert_eq!(expected.len(), actual.len());
    for (idx, (expected, actual)) in expected.iter().zip(actual).enumerate() {
        assert_eq!(expected.t, actual.t, "timestamp mismatch at {idx}");
        match (&expected.h, &actual.h) {
            (None, None) => {}
            (Some(expected), Some(actual)) => assert_histograms_match(expected, actual),
            _ => panic!("histogram presence mismatch at {idx}"),
        }
    }
}

pub fn in_epsilon_if_not_zero_or_inf(expected: f64, actual: f64) -> bool {
    if expected == 0.0 || expected.is_infinite() {
        expected == actual
    } else if expected.is_nan() || actual.is_nan() {
        expected.is_nan() && actual.is_nan()
    } else {
        (expected - actual).abs() / expected.abs() <= 1e-10
    }
}

pub fn assert_histograms_match(
    expected: &mimir_tsdb::chunkenc::FloatHistogram,
    actual: &mimir_tsdb::chunkenc::FloatHistogram,
) {
    assert_eq!(expected.schema, actual.schema, "histogram schemas match");
    assert!(in_epsilon_if_not_zero_or_inf(expected.count, actual.count));
    assert!(in_epsilon_if_not_zero_or_inf(expected.sum, actual.sum));
    assert_eq!(expected.zero_threshold, actual.zero_threshold);
    assert!(in_epsilon_if_not_zero_or_inf(
        expected.zero_count,
        actual.zero_count
    ));
    assert_eq!(expected.positive_spans, actual.positive_spans);
    assert_eq!(expected.negative_spans, actual.negative_spans);
    assert_eq!(expected.custom_values, actual.custom_values);
    assert_float_buckets_match(&expected.positive_buckets, &actual.positive_buckets);
    assert_float_buckets_match(&expected.negative_buckets, &actual.negative_buckets);
}

fn assert_float_buckets_match(expected: &[f64], actual: &[f64]) {
    assert_eq!(expected.len(), actual.len(), "bucket lengths match");
    for (expected, actual) in expected.iter().zip(actual) {
        assert!(in_epsilon_if_not_zero_or_inf(*expected, *actual));
    }
}

pub fn sort_vector_by_labels(vector: &mut [crate::types::FPoint]) {
    vector.sort_by_key(|point| point.t);
}

pub fn require_equal_results(
    expected: &QueryResult,
    actual: &QueryResult,
    skip_annotation_comparison: bool,
) {
    assert_eq!(expected.error, actual.error, "expected result error");
    if expected.error.is_some() {
        return;
    }
    assert_eq!(expected.value_type(), actual.value_type());
    if !skip_annotation_comparison {
        assert_eq!(expected.warnings, actual.warnings);
        assert_eq!(expected.infos, actual.infos);
    }
    match (&expected.value, &actual.value) {
        (Value::Vector(expected), Value::Vector(actual)) => {
            assert_eq!(expected.len(), actual.len());
            let mut expected = expected.clone();
            let mut actual = actual.clone();
            expected.sort_by(|a, b| a.metric.cmp(&b.metric));
            actual.sort_by(|a, b| a.metric.cmp(&b.metric));
            for (expected, actual) in expected.iter().zip(&actual) {
                assert_eq!(expected.metric, actual.metric);
                assert_eq!(expected.t, actual.t);
                assert!(in_epsilon_if_not_zero_or_inf(expected.f, actual.f));
            }
        }
        (Value::Matrix(expected), Value::Matrix(actual)) => {
            assert_eq!(expected.len(), actual.len());
            for (expected, actual) in expected.iter().zip(actual) {
                assert_eq!(expected.metric, actual.metric);
                require_equal_fpoints(&expected.floats, &actual.floats);
                require_equal_hpoints(&expected.histograms, &actual.histograms);
            }
        }
        (Value::Scalar(expected_t, expected_v), Value::Scalar(actual_t, actual_v)) => {
            assert_eq!(expected_t, actual_t);
            assert!(in_epsilon_if_not_zero_or_inf(*expected_v, *actual_v));
        }
        (Value::String(expected), Value::String(actual)) => assert_eq!(expected, actual),
        _ => panic!("unexpected value type"),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueryResult {
    pub error: Option<String>,
    pub value: Value,
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
}

impl QueryResult {
    pub fn value_type(&self) -> &'static str {
        match self.value {
            Value::Vector(_) => "vector",
            Value::Matrix(_) => "matrix",
            Value::Scalar(_, _) => "scalar",
            Value::String(_) => "string",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Vector(Vec<VectorSample>),
    Matrix(Vec<MatrixSeries>),
    Scalar(i64, f64),
    String(String),
}

#[derive(Clone, Debug, PartialEq)]
pub struct VectorSample {
    pub metric: Labels,
    pub t: i64,
    pub f: f64,
    pub h: Option<Arc<mimir_tsdb::chunkenc::FloatHistogram>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MatrixSeries {
    pub metric: Labels,
    pub floats: Vec<FPoint>,
    pub histograms: Vec<HPoint>,
}

pub fn test_expr_string(expr: &Expr) -> String {
    ast::prettify(expr)
}

#[allow(dead_code)]
fn _unused(_: VecDeque<InstantVectorSeriesData>) {}
