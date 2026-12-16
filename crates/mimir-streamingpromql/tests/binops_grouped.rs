#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/binops/grouped_vector_vector_binary_operation_test.go::TestGroupedVectorVectorBinaryOperation_OutputSeriesSorting
// Upstream: pkg/streamingpromql/operators/binops/grouped_vector_vector_binary_operation_test.go::TestGroupedVectorVectorBinaryOperation_CallsFinishedReadingOnInnerOperatorsAsSoonAsPossible
// Upstream: pkg/streamingpromql/operators/binops/grouped_vector_vector_binary_operation_test.go::TestGroupedVectorVectorBinaryOperation_ReleasesIntermediateStateIfClosedEarly
// Upstream: pkg/streamingpromql/operators/binops/grouped_vector_vector_binary_operation_test.go::TestGroupedVectorVectorBinaryOperation_HintsPassedToManySide
// Upstream: pkg/streamingpromql/operators/binops/grouped_vector_vector_binary_operation_test.go::TestGroupedVectorVectorBinaryOperation_PassesWithoutDerivedMatchersToManySide
// Upstream: pkg/streamingpromql/operators/binops/grouped_vector_vector_binary_operation_test.go::TestGroupedVectorVectorBinaryOperation_ManySideMatchersWhenHintsProduceNoMatchers
// Upstream: pkg/streamingpromql/operators/binops/grouped_vector_vector_binary_operation_test.go::TestGroupedVectorVectorBinaryOperation_MemoryConsumptionEstimateCoversOutputSeriesMapKeys

#[allow(dead_code, unused_imports)]
mod binops_common;

use std::sync::{Arc, Mutex};

use binops_common::{
    assert_metadata_labels, instant_range, labels, pooled_data, release_data, release_metadata,
    tracker, Observed, RecordingOperator,
};
use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::{VectorMatchCardinality, VectorMatching};
use mimir_streamingpromql::operators::binops::grouped::GroupedVectorVectorBinaryOperation;
use mimir_streamingpromql::operators::binops::Hints;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::Operator;
use mimir_streamingpromql::types::{
    InstantVectorOperator, InstantVectorSeriesData, SeriesOperator,
};
use mimir_tsdb::matcher::MatchType;

fn matcher(kind: MatchType, name: &str, value: &str) -> mimir_streamingpromql::types::Matcher {
    mimir_streamingpromql::types::Matcher {
        match_type: kind,
        name: name.to_string(),
        value: value.to_string(),
    }
}

fn recording(
    series: Vec<mimir_tsdb::labels::Labels>,
    data: Vec<InstantVectorSeriesData>,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
) -> (RecordingOperator, Arc<Mutex<Observed>>) {
    let op = RecordingOperator::new(TestOperator::new(series, data, tracker));
    let observed = op.observed_handle();
    (op, observed)
}

#[allow(clippy::too_many_arguments)]
fn grouped_with_op(
    left: Box<dyn InstantVectorOperator>,
    right: Box<dyn InstantVectorOperator>,
    card: VectorMatchCardinality,
    matching: &[&str],
    on: bool,
    include: &[&str],
    op: ItemType,
    hints: Option<Hints>,
    time_range: mimir_streamingpromql::types::QueryTimeRange,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
) -> GroupedVectorVectorBinaryOperation {
    GroupedVectorVectorBinaryOperation::new(
        left,
        right,
        VectorMatching {
            card,
            matching_labels: matching.iter().map(|s| (*s).to_string()).collect(),
            on,
            include: include.iter().map(|s| (*s).to_string()).collect(),
            fill_values: Default::default(),
        },
        op,
        false,
        tracker,
        PositionRange::default(),
        time_range,
        hints,
    )
    .expect("grouped operator")
}

#[allow(clippy::too_many_arguments)]
fn grouped(
    left: Box<dyn InstantVectorOperator>,
    right: Box<dyn InstantVectorOperator>,
    card: VectorMatchCardinality,
    matching: &[&str],
    on: bool,
    include: &[&str],
    hints: Option<Hints>,
    time_range: mimir_streamingpromql::types::QueryTimeRange,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
) -> GroupedVectorVectorBinaryOperation {
    grouped_with_op(
        left,
        right,
        card,
        matching,
        on,
        include,
        ItemType::Add,
        hints,
        time_range,
        tracker,
    )
}

#[test]
fn grouped_output_series_sorting() {
    struct Case {
        left: Vec<mimir_tsdb::labels::Labels>,
        right: Vec<mimir_tsdb::labels::Labels>,
        card: VectorMatchCardinality,
        expected: Vec<mimir_tsdb::labels::Labels>,
    }
    let metric = |name: &str, group: &str, idx: &str| {
        labels(&[("__name__", name), ("group", group), ("idx", idx)])
    };
    let cases = vec![
        Case {
            left: vec![],
            right: vec![],
            card: VectorMatchCardinality::ManyToOne,
            expected: vec![],
        },
        Case {
            left: vec![],
            right: vec![labels(&[("series", "a")])],
            card: VectorMatchCardinality::ManyToOne,
            expected: vec![],
        },
        Case {
            left: vec![labels(&[("series", "a")])],
            right: vec![],
            card: VectorMatchCardinality::ManyToOne,
            expected: vec![],
        },
        Case {
            left: vec![
                labels(&[("__name__", "left"), ("group", "a")]),
                labels(&[("__name__", "left"), ("group", "b")]),
            ],
            right: vec![
                labels(&[("__name__", "right"), ("group", "a")]),
                labels(&[("__name__", "right"), ("group", "b")]),
            ],
            card: VectorMatchCardinality::ManyToOne,
            expected: vec![labels(&[("group", "a")]), labels(&[("group", "b")])],
        },
        Case {
            left: vec![
                labels(&[("__name__", "left"), ("group", "a")]),
                labels(&[("__name__", "left"), ("group", "b")]),
            ],
            right: vec![
                labels(&[("__name__", "right"), ("group", "b")]),
                labels(&[("__name__", "right"), ("group", "a")]),
            ],
            card: VectorMatchCardinality::ManyToOne,
            expected: vec![labels(&[("group", "a")]), labels(&[("group", "b")])],
        },
        Case {
            left: vec![
                labels(&[("__name__", "left"), ("group", "a")]),
                labels(&[("__name__", "left"), ("group", "b")]),
            ],
            right: vec![
                labels(&[("__name__", "right"), ("group", "b")]),
                labels(&[("__name__", "right"), ("group", "a")]),
            ],
            card: VectorMatchCardinality::OneToMany,
            expected: vec![labels(&[("group", "b")]), labels(&[("group", "a")])],
        },
        Case {
            left: vec![
                metric("left", "a", "1"),
                metric("left", "a", "2"),
                metric("left", "a", "3"),
                metric("left", "b", "3"),
                metric("left", "b", "1"),
                metric("left", "b", "2"),
            ],
            right: vec![
                labels(&[("__name__", "right"), ("group", "b")]),
                labels(&[("__name__", "right"), ("group", "a")]),
            ],
            card: VectorMatchCardinality::ManyToOne,
            expected: vec![
                labels(&[("group", "a"), ("idx", "1")]),
                labels(&[("group", "a"), ("idx", "2")]),
                labels(&[("group", "a"), ("idx", "3")]),
                labels(&[("group", "b"), ("idx", "3")]),
                labels(&[("group", "b"), ("idx", "1")]),
                labels(&[("group", "b"), ("idx", "2")]),
            ],
        },
        Case {
            left: vec![
                metric("left", "a", "1"),
                metric("left", "a", "2"),
                metric("left", "a", "3"),
                metric("left", "b", "3"),
                metric("left", "b", "1"),
                metric("left", "b", "2"),
            ],
            right: vec![
                labels(&[("__name__", "right"), ("group", "b")]),
                labels(&[("__name__", "right"), ("group", "a")]),
            ],
            card: VectorMatchCardinality::OneToMany,
            expected: vec![labels(&[("group", "b")]), labels(&[("group", "a")])],
        },
        Case {
            left: vec![
                labels(&[("__name__", "left"), ("group", "a")]),
                labels(&[("__name__", "left"), ("group", "b")]),
            ],
            right: vec![
                labels(&[("__name__", "right"), ("group", "b"), ("idx", "1")]),
                labels(&[("__name__", "right"), ("group", "b"), ("idx", "2")]),
                labels(&[("__name__", "right"), ("group", "b"), ("idx", "3")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx", "3")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx", "1")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx", "2")]),
            ],
            card: VectorMatchCardinality::ManyToOne,
            expected: vec![labels(&[("group", "a")]), labels(&[("group", "b")])],
        },
        Case {
            left: vec![
                labels(&[("__name__", "left"), ("group", "a")]),
                labels(&[("__name__", "left"), ("group", "b")]),
            ],
            right: vec![
                labels(&[("__name__", "right"), ("group", "b"), ("idx", "1")]),
                labels(&[("__name__", "right"), ("group", "b"), ("idx", "2")]),
                labels(&[("__name__", "right"), ("group", "b"), ("idx", "3")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx", "3")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx", "1")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx", "2")]),
            ],
            card: VectorMatchCardinality::OneToMany,
            expected: vec![
                labels(&[("group", "b"), ("idx", "1")]),
                labels(&[("group", "b"), ("idx", "2")]),
                labels(&[("group", "b"), ("idx", "3")]),
                labels(&[("group", "a"), ("idx", "3")]),
                labels(&[("group", "a"), ("idx", "1")]),
                labels(&[("group", "a"), ("idx", "2")]),
            ],
        },
        Case {
            left: vec![
                labels(&[("__name__", "left"), ("group", "a"), ("idx_left", "1")]),
                labels(&[("__name__", "left"), ("group", "b"), ("idx_left", "3")]),
                labels(&[("__name__", "left"), ("group", "a"), ("idx_left", "2")]),
                labels(&[("__name__", "left"), ("group", "a"), ("idx_left", "3")]),
                labels(&[("__name__", "left"), ("group", "b"), ("idx_left", "1")]),
                labels(&[("__name__", "left"), ("group", "b"), ("idx_left", "2")]),
            ],
            right: vec![
                labels(&[("__name__", "right"), ("group", "b"), ("idx_right", "4")]),
                labels(&[("__name__", "right"), ("group", "b"), ("idx_right", "5")]),
                labels(&[("__name__", "right"), ("group", "b"), ("idx_right", "6")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx_right", "5")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx_right", "4")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx_right", "6")]),
            ],
            card: VectorMatchCardinality::ManyToOne,
            expected: vec![
                labels(&[("group", "a"), ("idx_left", "1")]),
                labels(&[("group", "b"), ("idx_left", "3")]),
                labels(&[("group", "a"), ("idx_left", "2")]),
                labels(&[("group", "a"), ("idx_left", "3")]),
                labels(&[("group", "b"), ("idx_left", "1")]),
                labels(&[("group", "b"), ("idx_left", "2")]),
            ],
        },
        Case {
            left: vec![
                labels(&[("__name__", "left"), ("group", "a"), ("idx_left", "1")]),
                labels(&[("__name__", "left"), ("group", "b"), ("idx_left", "3")]),
                labels(&[("__name__", "left"), ("group", "a"), ("idx_left", "2")]),
                labels(&[("__name__", "left"), ("group", "a"), ("idx_left", "3")]),
                labels(&[("__name__", "left"), ("group", "b"), ("idx_left", "1")]),
                labels(&[("__name__", "left"), ("group", "b"), ("idx_left", "2")]),
            ],
            right: vec![
                labels(&[("__name__", "right"), ("group", "b"), ("idx_right", "4")]),
                labels(&[("__name__", "right"), ("group", "b"), ("idx_right", "5")]),
                labels(&[("__name__", "right"), ("group", "b"), ("idx_right", "6")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx_right", "5")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx_right", "4")]),
                labels(&[("__name__", "right"), ("group", "a"), ("idx_right", "6")]),
            ],
            card: VectorMatchCardinality::OneToMany,
            expected: vec![
                labels(&[("group", "b"), ("idx_right", "4")]),
                labels(&[("group", "b"), ("idx_right", "5")]),
                labels(&[("group", "b"), ("idx_right", "6")]),
                labels(&[("group", "a"), ("idx_right", "5")]),
                labels(&[("group", "a"), ("idx_right", "4")]),
                labels(&[("group", "a"), ("idx_right", "6")]),
            ],
        },
    ];
    for case in cases {
        let tracker = tracker();
        let left = TestOperator::new(case.left, vec![], tracker.clone());
        let right = TestOperator::new(case.right, vec![], tracker.clone());
        let mut op = grouped(
            Box::new(left),
            Box::new(right),
            case.card,
            &["group"],
            true,
            &[],
            None,
            mimir_streamingpromql::types::QueryTimeRange::default(),
            tracker.clone(),
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_metadata_labels(&case.expected, &output);
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
    }
}

#[test]
fn grouped_calls_finished_reading_on_inner_operators_as_soon_as_possible() {
    struct Case {
        left: Vec<mimir_tsdb::labels::Labels>,
        right: Vec<mimir_tsdb::labels::Labels>,
        expected: Vec<mimir_tsdb::labels::Labels>,
        left_after: isize,
        right_after: isize,
    }
    let cases = vec![
        Case {
            left: vec![],
            right: vec![
                labels(&[("group", "1")]),
                labels(&[("group", "2")]),
                labels(&[("group", "3")]),
            ],
            expected: vec![],
            left_after: -1,
            right_after: -1,
        },
        Case {
            left: vec![
                labels(&[("group", "1")]),
                labels(&[("group", "2")]),
                labels(&[("group", "3")]),
            ],
            right: vec![],
            expected: vec![],
            left_after: -1,
            right_after: -1,
        },
        Case {
            left: vec![labels(&[("group", "1")]), labels(&[("group", "2")])],
            right: vec![labels(&[("group", "1")]), labels(&[("group", "2")])],
            expected: vec![labels(&[("group", "1")]), labels(&[("group", "2")])],
            left_after: 1,
            right_after: 1,
        },
        Case {
            left: vec![labels(&[("group", "1")]), labels(&[("group", "2")])],
            right: vec![labels(&[("group", "1")]), labels(&[("group", "3")])],
            expected: vec![labels(&[("group", "1")])],
            left_after: 0,
            right_after: 0,
        },
        Case {
            left: vec![labels(&[("group", "1")]), labels(&[("group", "2")])],
            right: vec![labels(&[("group", "1")])],
            expected: vec![labels(&[("group", "1")])],
            left_after: 0,
            right_after: 0,
        },
        Case {
            left: vec![labels(&[("group", "1")])],
            right: vec![labels(&[("group", "1")]), labels(&[("group", "3")])],
            expected: vec![labels(&[("group", "1")])],
            left_after: 0,
            right_after: 0,
        },
        Case {
            left: vec![labels(&[("group", "1")]), labels(&[("group", "2")])],
            right: vec![
                labels(&[("group", "3")]),
                labels(&[("group", "4")]),
                labels(&[("group", "5")]),
            ],
            expected: vec![],
            left_after: -1,
            right_after: -1,
        },
        Case {
            left: vec![
                labels(&[("group", "1")]),
                labels(&[("group", "3")]),
                labels(&[("group", "2")]),
            ],
            right: vec![
                labels(&[("group", "1")]),
                labels(&[("group", "2")]),
                labels(&[("group", "3")]),
            ],
            expected: vec![
                labels(&[("group", "1")]),
                labels(&[("group", "2")]),
                labels(&[("group", "3")]),
            ],
            left_after: 1,
            right_after: 2,
        },
    ];
    for case in cases {
        let tracker = tracker();
        let (left, left_observed) = recording(
            case.left.clone(),
            vec![InstantVectorSeriesData::default(); case.left.len()],
            tracker.clone(),
        );
        let (right, right_observed) = recording(
            case.right.clone(),
            vec![InstantVectorSeriesData::default(); case.right.len()],
            tracker.clone(),
        );
        let mut op = grouped(
            Box::new(left),
            Box::new(right),
            VectorMatchCardinality::OneToMany,
            &["group"],
            true,
            &[],
            None,
            instant_range(0),
            tracker.clone(),
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_metadata_labels(&case.expected, &output);
        assert_eq!(
            case.left_after == -1,
            left_observed
                .lock()
                .map(|o| o.finished_reading)
                .unwrap_or(false)
        );
        assert_eq!(
            case.right_after == -1,
            right_observed
                .lock()
                .map(|o| o.finished_reading)
                .unwrap_or(false)
        );
        assert!(!left_observed.lock().map(|o| o.closed).unwrap_or(false));
        assert!(!right_observed.lock().map(|o| o.closed).unwrap_or(false));
        for idx in 0..output.len() {
            release_data(op.next_series().expect("output"), &tracker);
            assert_eq!(
                case.left_after >= 0 && idx as isize >= case.left_after,
                left_observed
                    .lock()
                    .map(|o| o.finished_reading)
                    .unwrap_or(false)
            );
            assert_eq!(
                case.right_after >= 0 && idx as isize >= case.right_after,
                right_observed
                    .lock()
                    .map(|o| o.finished_reading)
                    .unwrap_or(false)
            );
        }
        assert!(op.next_series().is_err());
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
        assert!(left_observed
            .lock()
            .map(|o| o.finished_reading)
            .unwrap_or(false));
        assert!(right_observed
            .lock()
            .map(|o| o.finished_reading)
            .unwrap_or(false));
        assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
        op.close();
        assert!(left_observed.lock().map(|o| o.closed).unwrap_or(false));
        assert!(right_observed.lock().map(|o| o.closed).unwrap_or(false));
    }
}

#[test]
fn grouped_releases_intermediate_state_if_closed_early() {
    let cases = [
        (
            vec![
                labels(&[("group", "1"), ("__name__", "left_1")]),
                labels(&[("group", "1"), ("__name__", "left_2")]),
            ],
            vec![labels(&[("group", "1"), ("env", "prod")])],
            0,
            false,
            vec![
                labels(&[("group", "1"), ("__name__", "left_1"), ("env", "prod")]),
                labels(&[("group", "1"), ("__name__", "left_2"), ("env", "prod")]),
            ],
        ),
        (
            vec![labels(&[("group", "1"), ("__name__", "left_1")])],
            vec![
                labels(&[("group", "1"), ("env", "prod")]),
                labels(&[("group", "1"), ("env", "test")]),
            ],
            0,
            false,
            vec![
                labels(&[("group", "1"), ("__name__", "left_1"), ("env", "prod")]),
                labels(&[("group", "1"), ("__name__", "left_1"), ("env", "test")]),
            ],
        ),
        (
            vec![
                labels(&[("group", "1"), ("__name__", "left_1")]),
                labels(&[("group", "1"), ("__name__", "left_2")]),
            ],
            vec![labels(&[("group", "1"), ("env", "prod")])],
            1,
            false,
            vec![
                labels(&[("group", "1"), ("__name__", "left_1"), ("env", "prod")]),
                labels(&[("group", "1"), ("__name__", "left_2"), ("env", "prod")]),
            ],
        ),
        (
            vec![labels(&[("group", "1"), ("__name__", "left_1")])],
            vec![
                labels(&[("group", "1"), ("env", "prod")]),
                labels(&[("group", "1"), ("env", "test")]),
            ],
            1,
            false,
            vec![
                labels(&[("group", "1"), ("__name__", "left_1"), ("env", "prod")]),
                labels(&[("group", "1"), ("__name__", "left_1"), ("env", "test")]),
            ],
        ),
        (
            vec![
                labels(&[("group", "1"), ("__name__", "left_1")]),
                labels(&[("group", "1"), ("__name__", "left_2")]),
            ],
            vec![
                labels(&[("group", "1"), ("env", "prod")]),
                labels(&[("group", "1"), ("env", "test")]),
            ],
            2,
            true,
            vec![
                labels(&[("group", "1"), ("__name__", "left_1"), ("env", "prod")]),
                labels(&[("group", "1"), ("__name__", "left_1"), ("env", "test")]),
                labels(&[("group", "1"), ("__name__", "left_2"), ("env", "prod")]),
                labels(&[("group", "1"), ("__name__", "left_2"), ("env", "test")]),
            ],
        ),
    ];
    for (left_series, right_series, read_series, empty, expected) in cases {
        let tracker = tracker();
        let make_data = |idx: usize| {
            if empty {
                InstantVectorSeriesData::default()
            } else {
                pooled_data(&[(0, idx as f64)], &tracker)
            }
        };
        let left_data = (0..left_series.len()).map(make_data).collect();
        let right_data = (0..right_series.len()).map(make_data).collect();
        let left = TestOperator::new(left_series, left_data, tracker.clone());
        let right = TestOperator::new(right_series, right_data, tracker.clone());
        let mut op = grouped_with_op(
            Box::new(left),
            Box::new(right),
            VectorMatchCardinality::ManyToOne,
            &["group"],
            true,
            &["env"],
            ItemType::Lte,
            None,
            instant_range(0),
            tracker.clone(),
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_metadata_labels(&expected, &output);
        release_metadata(output, &tracker);
        for _ in 0..read_series {
            release_data(op.next_series().expect("output"), &tracker);
        }
        op.release_unread_data_for_test();
        assert!(op.finished_reading().is_ok());
        assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
        op.close();
    }
}

struct HintCase {
    card: VectorMatchCardinality,
    matching: Vec<&'static str>,
    on: bool,
    include: Vec<&'static str>,
    left: Vec<mimir_tsdb::labels::Labels>,
    right: Vec<mimir_tsdb::labels::Labels>,
    hints: Option<Hints>,
    outer: Vec<mimir_streamingpromql::types::Matcher>,
    expected_left: Vec<mimir_streamingpromql::types::Matcher>,
    expected_right: Vec<mimir_streamingpromql::types::Matcher>,
}

fn hint_cases() -> Vec<HintCase> {
    let env = |pairs: &[(&str, &str)]| {
        let mut all = vec![("env", "prod")];
        all.extend_from_slice(pairs);
        labels(&all)
    };
    vec![
        HintCase {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec!["env"],
            on: true,
            include: vec![],
            left: vec![
                env(&[("pod", "1")]),
                labels(&[("env", "staging"), ("pod", "1")]),
            ],
            right: vec![env(&[]), labels(&[("env", "staging")])],
            hints: Some(Hints {
                include: vec!["env".into()],
                exclude: vec![],
            }),
            outer: vec![],
            expected_left: vec![matcher(MatchType::RegexMatch, "env", "prod|staging")],
            expected_right: vec![],
        },
        HintCase {
            card: VectorMatchCardinality::OneToMany,
            matching: vec!["env"],
            on: true,
            include: vec![],
            left: vec![env(&[])],
            right: vec![env(&[("pod", "1")]), env(&[("pod", "2")])],
            hints: Some(Hints {
                include: vec!["env".into()],
                exclude: vec![],
            }),
            outer: vec![],
            expected_left: vec![],
            expected_right: vec![matcher(MatchType::RegexMatch, "env", "prod")],
        },
        HintCase {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec!["env"],
            on: true,
            include: vec![],
            left: vec![env(&[("pod", "1")])],
            right: vec![env(&[])],
            hints: None,
            outer: vec![],
            expected_left: vec![],
            expected_right: vec![],
        },
        HintCase {
            card: VectorMatchCardinality::OneToMany,
            matching: vec!["env"],
            on: true,
            include: vec![],
            left: vec![env(&[])],
            right: vec![env(&[("pod", "1")])],
            hints: None,
            outer: vec![],
            expected_left: vec![],
            expected_right: vec![],
        },
        HintCase {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec!["env"],
            on: true,
            include: vec!["region"],
            left: vec![env(&[("region", "us")]), env(&[("region", "eu")])],
            right: vec![env(&[])],
            hints: Some(Hints {
                include: vec!["env".into()],
                exclude: vec![],
            }),
            outer: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::Equal, "region", "us"),
            ],
            expected_left: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::Equal, "region", "us"),
            ],
            expected_right: vec![matcher(MatchType::RegexMatch, "env", "prod")],
        },
        HintCase {
            card: VectorMatchCardinality::OneToMany,
            matching: vec!["env"],
            on: true,
            include: vec!["region"],
            left: vec![env(&[])],
            right: vec![env(&[("region", "us")]), env(&[("region", "eu")])],
            hints: Some(Hints {
                include: vec!["env".into()],
                exclude: vec![],
            }),
            outer: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::Equal, "region", "us"),
            ],
            expected_left: vec![matcher(MatchType::RegexMatch, "env", "prod")],
            expected_right: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::Equal, "region", "us"),
            ],
        },
        HintCase {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec!["env"],
            on: true,
            include: vec!["region"],
            left: vec![env(&[("region", "us")])],
            right: vec![env(&[])],
            hints: None,
            outer: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::Equal, "region", "us"),
            ],
            expected_left: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::Equal, "region", "us"),
            ],
            expected_right: vec![matcher(MatchType::RegexMatch, "env", "prod")],
        },
        HintCase {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec![],
            on: true,
            include: vec![],
            left: vec![
                labels(&[("env", "prod"), ("service", "checkout")]),
                labels(&[("env", "prod"), ("service", "cart")]),
            ],
            right: vec![labels(&[("env", "prod")])],
            hints: None,
            outer: vec![
                matcher(MatchType::RegexMatch, "service", "cart|checkout"),
                matcher(MatchType::RegexMatch, "job", "asserts/latency"),
            ],
            expected_left: vec![
                matcher(MatchType::RegexMatch, "service", "cart|checkout"),
                matcher(MatchType::RegexMatch, "job", "asserts/latency"),
            ],
            expected_right: vec![],
        },
        HintCase {
            card: VectorMatchCardinality::OneToMany,
            matching: vec![],
            on: true,
            include: vec![],
            left: vec![labels(&[("env", "prod")])],
            right: vec![
                labels(&[("env", "prod"), ("service", "checkout")]),
                labels(&[("env", "prod"), ("service", "cart")]),
            ],
            hints: None,
            outer: vec![
                matcher(MatchType::RegexMatch, "service", "cart|checkout"),
                matcher(MatchType::RegexMatch, "job", "asserts/latency"),
            ],
            expected_left: vec![],
            expected_right: vec![
                matcher(MatchType::RegexMatch, "service", "cart|checkout"),
                matcher(MatchType::RegexMatch, "job", "asserts/latency"),
            ],
        },
        HintCase {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec!["env"],
            on: true,
            include: vec![],
            left: vec![
                labels(&[("env", "prod"), ("service", "checkout")]),
                labels(&[("env", "prod"), ("service", "cart")]),
            ],
            right: vec![labels(&[("env", "prod")])],
            hints: Some(Hints {
                include: vec!["env".into()],
                exclude: vec![],
            }),
            outer: vec![
                matcher(MatchType::Equal, "env", "prod"),
                matcher(MatchType::RegexMatch, "service", "cart|checkout"),
            ],
            expected_left: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::RegexMatch, "service", "cart|checkout"),
            ],
            expected_right: vec![matcher(MatchType::Equal, "env", "prod")],
        },
    ]
}

#[test]
fn grouped_hints_passed_to_many_side() {
    for case in hint_cases() {
        let tracker = tracker();
        let (left, left_observed) = recording(
            case.left.clone(),
            vec![InstantVectorSeriesData::default(); case.left.len()],
            tracker.clone(),
        );
        let (right, right_observed) = recording(
            case.right.clone(),
            vec![InstantVectorSeriesData::default(); case.right.len()],
            tracker.clone(),
        );
        let mut op = grouped(
            Box::new(left),
            Box::new(right),
            case.card,
            &case.matching,
            case.on,
            &case.include,
            case.hints,
            mimir_streamingpromql::types::QueryTimeRange::default(),
            tracker.clone(),
        );
        let _ = op
            .series_metadata(&case.outer, tracker.clone())
            .expect("metadata");
        assert_eq!(
            case.expected_left,
            left_observed
                .lock()
                .map(|o| o.matchers.clone())
                .unwrap_or_default()
        );
        assert_eq!(
            case.expected_right,
            right_observed
                .lock()
                .map(|o| o.matchers.clone())
                .unwrap_or_default()
        );
    }
}

#[test]
fn grouped_passes_without_derived_matchers_to_many_side() {
    struct Case {
        card: VectorMatchCardinality,
        matching: Vec<&'static str>,
        hints: Option<Hints>,
        include: Vec<&'static str>,
        left: Vec<mimir_tsdb::labels::Labels>,
        right: Vec<mimir_tsdb::labels::Labels>,
        expected_left: Vec<mimir_streamingpromql::types::Matcher>,
        expected_right: Vec<mimir_streamingpromql::types::Matcher>,
    }
    let exclude_hints = |labels: &[&str]| {
        Some(Hints {
            include: vec![],
            exclude: labels.iter().map(|s| (*s).to_string()).collect(),
        })
    };
    let include_hints = |labels: &[&str]| {
        Some(Hints {
            include: labels.iter().map(|s| (*s).to_string()).collect(),
            exclude: vec![],
        })
    };
    let cases = vec![
        Case {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec![],
            hints: exclude_hints(&[]),
            include: vec![],
            left: vec![
                labels(&[("env", "prod"), ("pod", "1")]),
                labels(&[("env", "staging"), ("pod", "2")]),
            ],
            right: vec![labels(&[("env", "prod")])],
            expected_left: vec![matcher(MatchType::RegexMatch, "env", "prod")],
            expected_right: vec![],
        },
        Case {
            card: VectorMatchCardinality::OneToMany,
            matching: vec![],
            hints: exclude_hints(&[]),
            include: vec![],
            left: vec![labels(&[("env", "prod")])],
            right: vec![
                labels(&[("env", "prod"), ("pod", "1")]),
                labels(&[("env", "staging"), ("pod", "2")]),
            ],
            expected_left: vec![],
            expected_right: vec![matcher(MatchType::RegexMatch, "env", "prod")],
        },
        Case {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec!["pod"],
            hints: exclude_hints(&["pod"]),
            include: vec![],
            left: vec![
                labels(&[("env", "prod"), ("pod", "1")]),
                labels(&[("env", "prod"), ("pod", "2")]),
            ],
            right: vec![labels(&[("env", "prod")])],
            expected_left: vec![matcher(MatchType::RegexMatch, "env", "prod")],
            expected_right: vec![],
        },
        Case {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec![],
            hints: exclude_hints(&[]),
            include: vec!["region"],
            left: vec![
                labels(&[("env", "prod"), ("region", "us")]),
                labels(&[("env", "prod"), ("region", "eu")]),
            ],
            right: vec![labels(&[("env", "prod")])],
            expected_left: vec![matcher(MatchType::RegexMatch, "env", "prod")],
            expected_right: vec![],
        },
        Case {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec!["pod", "container"],
            hints: exclude_hints(&["container", "pod"]),
            include: vec![],
            left: vec![
                labels(&[("env", "prod"), ("pod", "1"), ("container", "web")]),
                labels(&[("env", "prod"), ("pod", "2"), ("container", "api")]),
            ],
            right: vec![labels(&[("env", "prod")])],
            expected_left: vec![matcher(MatchType::RegexMatch, "env", "prod")],
            expected_right: vec![],
        },
        Case {
            card: VectorMatchCardinality::OneToMany,
            matching: vec![],
            hints: exclude_hints(&[]),
            include: vec![],
            left: vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "prod")]),
            ],
            right: vec![
                labels(&[("env", "prod"), ("pod", "1")]),
                labels(&[("env", "staging"), ("pod", "2")]),
            ],
            expected_left: vec![],
            expected_right: vec![
                matcher(MatchType::RegexMatch, "env", "prod"),
                matcher(MatchType::RegexMatch, "region", "|us-east"),
            ],
        },
        Case {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec![],
            hints: exclude_hints(&[]),
            include: vec!["region"],
            left: vec![
                labels(&[("env", "prod"), ("region", "us")]),
                labels(&[("env", "prod"), ("region", "eu")]),
            ],
            right: vec![labels(&[("env", "prod")])],
            expected_left: vec![matcher(MatchType::RegexMatch, "env", "prod")],
            expected_right: vec![],
        },
        Case {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec![],
            hints: None,
            include: vec![],
            left: vec![
                labels(&[("env", "prod"), ("pod", "1")]),
                labels(&[("env", "staging"), ("pod", "2")]),
            ],
            right: vec![labels(&[("env", "prod")])],
            expected_left: vec![],
            expected_right: vec![],
        },
        Case {
            card: VectorMatchCardinality::OneToMany,
            matching: vec![],
            hints: None,
            include: vec![],
            left: vec![labels(&[("env", "prod")])],
            right: vec![
                labels(&[("env", "prod"), ("pod", "1")]),
                labels(&[("env", "staging"), ("pod", "2")]),
            ],
            expected_left: vec![],
            expected_right: vec![],
        },
        Case {
            card: VectorMatchCardinality::ManyToOne,
            matching: vec!["env"],
            hints: include_hints(&["env"]),
            include: vec!["region"],
            left: vec![
                labels(&[("env", "prod"), ("region", "us")]),
                labels(&[("env", "prod"), ("region", "eu")]),
            ],
            right: vec![labels(&[("env", "prod")]), labels(&[("env", "staging")])],
            expected_left: vec![matcher(MatchType::RegexMatch, "env", "prod|staging")],
            expected_right: vec![],
        },
        Case {
            card: VectorMatchCardinality::OneToMany,
            matching: vec!["env"],
            hints: include_hints(&["env"]),
            include: vec!["region"],
            left: vec![labels(&[("env", "prod")]), labels(&[("env", "staging")])],
            right: vec![
                labels(&[("env", "prod"), ("region", "us")]),
                labels(&[("env", "prod"), ("region", "eu")]),
            ],
            expected_left: vec![],
            expected_right: vec![matcher(MatchType::RegexMatch, "env", "prod|staging")],
        },
    ];
    for case in cases {
        let tracker = tracker();
        let (left, left_observed) = recording(
            case.left.clone(),
            vec![InstantVectorSeriesData::default(); case.left.len()],
            tracker.clone(),
        );
        let (right, right_observed) = recording(
            case.right.clone(),
            vec![InstantVectorSeriesData::default(); case.right.len()],
            tracker.clone(),
        );
        let mut op = grouped(
            Box::new(left),
            Box::new(right),
            case.card,
            &case.matching,
            false,
            &case.include,
            case.hints,
            mimir_streamingpromql::types::QueryTimeRange::default(),
            tracker.clone(),
        );
        let _ = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_eq!(
            case.expected_left,
            left_observed
                .lock()
                .map(|o| o.matchers.clone())
                .unwrap_or_default()
        );
        assert_eq!(
            case.expected_right,
            right_observed
                .lock()
                .map(|o| o.matchers.clone())
                .unwrap_or_default()
        );
        let _ = op.finished_reading();
    }
}
#[test]
fn grouped_many_side_matchers_when_hints_produce_no_matchers() {
    let tracker = tracker();
    let (left, left_observed) = recording(
        vec![labels(&[("env", "prod"), ("pod", "1")])],
        vec![InstantVectorSeriesData::default()],
        tracker.clone(),
    );
    let (right, right_observed) = recording(
        vec![labels(&[("env", "prod"), ("cluster", "us-east")])],
        vec![InstantVectorSeriesData::default()],
        tracker.clone(),
    );
    let mut op = grouped(
        Box::new(left),
        Box::new(right),
        VectorMatchCardinality::ManyToOne,
        &["cluster", "env"],
        false,
        &[],
        Some(Hints {
            include: vec![],
            exclude: vec!["cluster".into(), "env".into()],
        }),
        mimir_streamingpromql::types::QueryTimeRange::default(),
        tracker.clone(),
    );
    let parent = vec![matcher(MatchType::RegexMatch, "cluster", "us-east")];
    let _ = op
        .series_metadata(&parent, tracker.clone())
        .expect("metadata");
    assert!(left_observed
        .lock()
        .map(|o| o.matchers.is_empty())
        .unwrap_or(false));
    assert_eq!(
        vec![matcher(MatchType::RegexMatch, "cluster", "us-east")],
        right_observed
            .lock()
            .map(|o| o.matchers.clone())
            .unwrap_or_default()
    );

    let _tracker2 = binops_common::tracker();
    let (left, left_observed) = recording(
        vec![labels(&[("env", "prod"), ("region", "us-east")])],
        vec![InstantVectorSeriesData::default()],
        tracker.clone(),
    );
    let (right, right_observed) = recording(
        vec![labels(&[("cluster", "us-east"), ("env", "prod")])],
        vec![InstantVectorSeriesData::default()],
        tracker.clone(),
    );
    let mut op = grouped(
        Box::new(left),
        Box::new(right),
        VectorMatchCardinality::ManyToOne,
        &["env"],
        false,
        &["region"],
        Some(Hints {
            include: vec![],
            exclude: vec!["cluster".into(), "env".into()],
        }),
        mimir_streamingpromql::types::QueryTimeRange::default(),
        tracker.clone(),
    );
    let parent = vec![
        matcher(MatchType::Equal, "cluster", "us-east"),
        matcher(MatchType::Equal, "region", "us-east"),
    ];
    let _ = op
        .series_metadata(&parent, tracker.clone())
        .expect("metadata");
    assert_eq!(
        vec![matcher(MatchType::Equal, "region", "us-east")],
        left_observed
            .lock()
            .map(|o| o.matchers.clone())
            .unwrap_or_default()
    );
    assert_eq!(
        vec![matcher(MatchType::Equal, "cluster", "us-east")],
        right_observed
            .lock()
            .map(|o| o.matchers.clone())
            .unwrap_or_default()
    );
}
