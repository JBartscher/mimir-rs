#![allow(clippy::unwrap_used)]
//! Ported from github.com/prometheus/prometheus/promql/value_test.go

use mimir_promql::engine::value::{matrix_contains_same_label_set, vector_contains_same_label_set};
use mimir_promql::engine::{EvalSample, Series};
use mimir_promql::labels::Labels;

fn ls(value: &str) -> Labels {
    Labels::from_strings(&["lbl", value])
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/value_test.go::TestVector_ContainsSameLabelset
fn test_vector_contains_same_label_set() {
    let cases: &[(&str, Vec<Labels>, bool)] = &[
        ("empty vector", vec![], false),
        ("vector with one series", vec![ls("a")], false),
        (
            "vector with two different series",
            vec![ls("a"), ls("b")],
            false,
        ),
        ("vector with two equal series", vec![ls("a"), ls("a")], true),
        (
            "vector with three series, two equal",
            vec![ls("a"), ls("b"), ls("a")],
            true,
        ),
    ];
    for (name, metrics, expected) in cases {
        let vector: Vec<EvalSample> = metrics
            .iter()
            .map(|metric| EvalSample::float(metric.clone(), 0, 0.0))
            .collect();
        assert_eq!(*expected, vector_contains_same_label_set(&vector), "{name}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/value_test.go::TestMatrix_ContainsSameLabelset
fn test_matrix_contains_same_label_set() {
    let cases: &[(&str, Vec<Labels>, bool)] = &[
        ("empty matrix", vec![], false),
        ("matrix with one series", vec![ls("a")], false),
        (
            "matrix with two different series",
            vec![ls("a"), ls("b")],
            false,
        ),
        ("matrix with two equal series", vec![ls("a"), ls("a")], true),
        (
            "matrix with three series, two equal",
            vec![ls("a"), ls("b"), ls("a")],
            true,
        ),
    ];
    for (name, metrics, expected) in cases {
        let matrix: Vec<Series> = metrics
            .iter()
            .map(|metric| Series::new(metric.clone()))
            .collect();
        assert_eq!(*expected, matrix_contains_same_label_set(&matrix), "{name}");
    }
}
