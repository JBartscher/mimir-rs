#![allow(clippy::unwrap_used)]
//! Ports of upstream planning/core hints tests.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/core.

#[allow(dead_code, unused_imports)]
mod planning_test_helpers;

use mimir_proto::streamingpromqlpb::core::{
    BinaryExpressionHints, BinaryOperation, VectorMatching,
};
use mimir_streamingpromql::planning::core::{BinaryExpression, MatrixSelector, VectorSelector};
use mimir_streamingpromql::planning::Node;
use planning_test_helpers::*;

fn hints(include: &[&str], exclude: &[&str]) -> Option<BinaryExpressionHints> {
    Some(BinaryExpressionHints {
        include: include.iter().map(|s| (*s).to_string()).collect(),
        exclude: exclude.iter().map(|s| (*s).to_string()).collect(),
    })
}

// Upstream: pkg/streamingpromql/planning/core/binary_expression_test.go::TestBinaryExpression_MergeHints
#[test]
fn upstream_planning_core_test_binary_expression_merge_hints() {
    let cases: Vec<(
        Option<BinaryExpressionHints>,
        Option<BinaryExpressionHints>,
        bool,
    )> = vec![
        (None, None, false),
        (None, Some(BinaryExpressionHints::default()), true),
        (Some(BinaryExpressionHints::default()), None, true),
        (
            Some(BinaryExpressionHints::default()),
            Some(BinaryExpressionHints {
                include: vec!["foo".into()],
                exclude: Vec::new(),
            }),
            true,
        ),
        (
            Some(BinaryExpressionHints {
                include: vec!["foo".into()],
                exclude: Vec::new(),
            }),
            Some(BinaryExpressionHints::default()),
            true,
        ),
        (
            hints(&["first_1", "first_2"], &[]),
            hints(&["second_1", "second_2"], &[]),
            true,
        ),
        (
            hints(&["foo", "bar"], &[]),
            hints(&["foo", "bar"], &[]),
            false,
        ),
        (
            hints(&["foo", "bar"], &[]),
            hints(&["bar", "foo"], &[]),
            true,
        ),
        (
            hints(&["first", "foo"], &[]),
            hints(&["second", "foo"], &[]),
            true,
        ),
        (
            hints(&[], &["foo", "bar"]),
            hints(&[], &["foo", "bar"]),
            false,
        ),
        (hints(&[], &["foo"]), hints(&[], &["bar"]), true),
        (hints(&[], &["foo"]), hints(&["foo"], &[]), true),
        (hints(&[], &[]), hints(&[], &[]), false),
    ];

    for (first_hints, second_hints, expect_error) in cases {
        let mut first = binary(
            BinaryOperation::BINARY_ADD,
            Box::new(number_literal(1.0)),
            Box::new(number_literal(2.0)),
        );
        first.details.hints = first_hints.clone();
        let mut second = binary(
            BinaryOperation::BINARY_ADD,
            Box::new(number_literal(1.0)),
            Box::new(number_literal(2.0)),
        );
        second.details.hints = second_hints;

        let result = first.merge_hints(&second);
        if expect_error {
            assert_eq!(
                "cannot merge hints for binary expressions with different hints",
                result.unwrap_err()
            );
        } else {
            result.expect("merge should succeed");
            assert_eq!(first_hints, first.details.hints);
        }
    }

    let mut wrong = vector_selector(Vec::new());
    let mut binary = binary(
        BinaryOperation::BINARY_ADD,
        Box::new(number_literal(1.0)),
        Box::new(number_literal(2.0)),
    );
    assert!(binary
        .merge_hints(&mut wrong as &mut dyn mimir_streamingpromql::planning::Node)
        .is_err());
    let _: Option<VectorMatching> = None;
}

fn merge_skip(first_skip: bool, second_skip: bool, expected: bool) {
    let mut first = MatrixSelector::default();
    first.details.skip_histogram_buckets = first_skip;
    let mut second = MatrixSelector::default();
    second.details.skip_histogram_buckets = second_skip;
    first.merge_hints(&second).expect("merge should succeed");
    assert_eq!(expected, first.details.skip_histogram_buckets);
}

// Upstream: pkg/streamingpromql/planning/core/matrix_selector_test.go::TestMatrixSelector_MergeHints_SkipHistogramBuckets
#[test]
fn upstream_planning_core_test_matrix_selector_merge_hints_skip_histogram_buckets() {
    merge_skip(false, false, false);
    merge_skip(true, false, false);
    merge_skip(false, true, false);
    merge_skip(true, true, true);
}

fn merge_vector_skip(first_skip: bool, second_skip: bool, expected: bool) {
    let mut first = VectorSelector::default();
    first.details.skip_histogram_buckets = first_skip;
    let mut second = VectorSelector::default();
    second.details.skip_histogram_buckets = second_skip;
    first.merge_hints(&second).expect("merge should succeed");
    assert_eq!(expected, first.details.skip_histogram_buckets);
}

// Upstream: pkg/streamingpromql/planning/core/vector_selector_test.go::TestVectorSelector_MergeHints_SkipHistogramBuckets
#[test]
fn upstream_planning_core_test_vector_selector_merge_hints_skip_histogram_buckets() {
    merge_vector_skip(false, false, false);
    merge_vector_skip(true, false, false);
    merge_vector_skip(false, true, false);
    merge_vector_skip(true, true, true);
}

#[test]
fn binary_expression_import_is_used() {
    let _ = BinaryExpression::default();
}
