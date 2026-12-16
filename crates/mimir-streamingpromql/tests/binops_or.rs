#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/binops/or_binary_operation_test.go::TestOrBinaryOperationSorting
// Upstream: pkg/streamingpromql/operators/binops/or_binary_operation_test.go::TestOrBinaryOperation_CallsFinishedReadingOnInnerOperatorsAsSoonAsPossible
// Upstream: pkg/streamingpromql/operators/binops/or_binary_operation_test.go::TestOrBinaryOperation_ReleasesIntermediateStateIfClosedEarly

#[allow(dead_code, unused_imports)]
mod binops_common;

use binops_common::{
    assert_metadata_labels, instant_range, labels, release_metadata, tracker, Observed,
    RecordingOperator,
};

fn test_operator(
    series: Vec<mimir_tsdb::labels::Labels>,
    tracker: std::sync::Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
) -> mimir_streamingpromql::operators::test_operator::TestOperator {
    mimir_streamingpromql::operators::test_operator::TestOperator::new(series, Vec::new(), tracker)
}

fn test_operator_with_data(
    series: Vec<mimir_tsdb::labels::Labels>,
    data: Vec<mimir_streamingpromql::types::InstantVectorSeriesData>,
    tracker: std::sync::Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
) -> mimir_streamingpromql::operators::test_operator::TestOperator {
    mimir_streamingpromql::operators::test_operator::TestOperator::new(series, data, tracker)
}
use mimir_promql::posrange::PositionRange;
use mimir_streamingpromql::operators::binops::or::OrBinaryOperation;
use mimir_streamingpromql::operators::DeduplicateAndMerge;
use mimir_streamingpromql::types::Operator;
use mimir_streamingpromql::types::{
    InstantVectorOperator, InstantVectorSeriesData, SeriesOperator,
};

fn vm() -> mimir_promql::VectorMatching {
    mimir_promql::VectorMatching {
        card: mimir_promql::VectorMatchCardinality::OneToOne,
        matching_labels: vec!["group".into()],
        on: true,
        include: vec![],
        fill_values: Default::default(),
    }
}

#[test]
fn or_binary_operation_sorting() {
    let cases: Vec<(Vec<_>, Vec<_>, Vec<_>)> = vec![
        (vec![], vec![], vec![]),
        (
            vec![labels(&[("series", "1")]), labels(&[("series", "2")])],
            vec![],
            vec![labels(&[("series", "1")]), labels(&[("series", "2")])],
        ),
        (
            vec![],
            vec![labels(&[("series", "1")]), labels(&[("series", "2")])],
            vec![labels(&[("series", "1")]), labels(&[("series", "2")])],
        ),
        (
            vec![
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "3")]),
            ],
            vec![
                labels(&[("right", "2"), ("group", "2")]),
                labels(&[("right", "4"), ("group", "4")]),
            ],
            vec![
                labels(&[("right", "2"), ("group", "2")]),
                labels(&[("right", "4"), ("group", "4")]),
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "3")]),
            ],
        ),
        (
            vec![
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "2")]),
            ],
            vec![
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("right", "4"), ("group", "1")]),
            ],
            vec![
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("right", "4"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "2")]),
            ],
        ),
        (
            vec![
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "1")]),
                labels(&[("left", "5"), ("group", "2")]),
            ],
            vec![
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("right", "4"), ("group", "1")]),
            ],
            vec![
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "1")]),
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("right", "4"), ("group", "1")]),
                labels(&[("left", "5"), ("group", "2")]),
            ],
        ),
        (
            vec![labels(&[("left", "4"), ("group", "2")])],
            vec![
                labels(&[("right", "1"), ("group", "1")]),
                labels(&[("right", "2"), ("group", "2")]),
                labels(&[("right", "3"), ("group", "2")]),
            ],
            vec![
                labels(&[("right", "1"), ("group", "1")]),
                labels(&[("left", "4"), ("group", "2")]),
                labels(&[("right", "2"), ("group", "2")]),
                labels(&[("right", "3"), ("group", "2")]),
            ],
        ),
        (
            vec![labels(&[("left", "4"), ("group", "2")])],
            vec![
                labels(&[("right", "1"), ("group", "1")]),
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("right", "3"), ("group", "2")]),
            ],
            vec![
                labels(&[("right", "1"), ("group", "1")]),
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("left", "4"), ("group", "2")]),
                labels(&[("right", "3"), ("group", "2")]),
            ],
        ),
        (
            vec![
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "1")]),
                labels(&[("left", "5"), ("group", "2")]),
            ],
            vec![labels(&[("right", "2"), ("group", "1")])],
            vec![
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "1")]),
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("left", "5"), ("group", "2")]),
            ],
        ),
        (
            vec![
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "1")]),
                labels(&[("left", "5"), ("group", "2")]),
            ],
            vec![
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("right", "4"), ("group", "1")]),
            ],
            vec![
                labels(&[("left", "1"), ("group", "1")]),
                labels(&[("left", "3"), ("group", "1")]),
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("right", "4"), ("group", "1")]),
                labels(&[("left", "5"), ("group", "2")]),
            ],
        ),
        (
            vec![
                labels(&[("left", "1"), ("group", "3")]),
                labels(&[("left", "3"), ("group", "1")]),
                labels(&[("left", "5"), ("group", "2")]),
            ],
            vec![
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("right", "4"), ("group", "2")]),
                labels(&[("right", "6"), ("group", "3")]),
            ],
            vec![
                labels(&[("left", "1"), ("group", "3")]),
                labels(&[("left", "3"), ("group", "1")]),
                labels(&[("right", "2"), ("group", "1")]),
                labels(&[("left", "5"), ("group", "2")]),
                labels(&[("right", "4"), ("group", "2")]),
                labels(&[("right", "6"), ("group", "3")]),
            ],
        ),
        (
            vec![labels(&[("series", "1"), ("group", "1")])],
            vec![labels(&[("series", "1"), ("group", "1")])],
            vec![labels(&[("series", "1"), ("group", "1")])],
        ),
        (
            vec![
                labels(&[("series", "1"), ("group", "1")]),
                labels(&[("series", "2"), ("group", "2")]),
            ],
            vec![
                labels(&[("series", "1"), ("group", "1")]),
                labels(&[("series", "2"), ("group", "2")]),
            ],
            vec![
                labels(&[("series", "1"), ("group", "1")]),
                labels(&[("series", "2"), ("group", "2")]),
            ],
        ),
        (
            vec![
                labels(&[("series", "1"), ("group", "1")]),
                labels(&[("series", "2"), ("group", "2")]),
            ],
            vec![
                labels(&[("series", "2"), ("group", "2")]),
                labels(&[("series", "1"), ("group", "1")]),
            ],
            vec![
                labels(&[("series", "2"), ("group", "2")]),
                labels(&[("series", "1"), ("group", "1")]),
            ],
        ),
    ];
    for (left_series, right_series, expected) in cases {
        let tracker = tracker();
        let left = test_operator(left_series, tracker.clone());
        let right = test_operator(right_series, tracker.clone());
        let op = OrBinaryOperation::new(
            Box::new(left),
            Box::new(right),
            vm(),
            tracker.clone(),
            instant_range(0),
            PositionRange::default(),
        );
        let mut op = DeduplicateAndMerge::new(Box::new(op), tracker.clone());
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_metadata_labels(&expected, &output);
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
    }
}

struct Case {
    left: Vec<mimir_tsdb::labels::Labels>,
    right: Vec<mimir_tsdb::labels::Labels>,
    expected: Vec<mimir_tsdb::labels::Labels>,
    left_done_after: isize,
    right_done_after: isize,
}

fn finished_reading_cases() -> Vec<Case> {
    vec![
        Case {
            left: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            right: vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "2"), ("series", "right-3")]),
            ],
            expected: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
                labels(&[("group", "2"), ("series", "right-3")]),
            ],
            left_done_after: 4,
            right_done_after: 5,
        },
        Case {
            left: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            right: vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            expected: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            left_done_after: 5,
            right_done_after: 4,
        },
        Case {
            left: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            right: vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
            ],
            expected: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            left_done_after: 4,
            right_done_after: 3,
        },
        Case {
            left: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
            ],
            right: vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            expected: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            left_done_after: 1,
            right_done_after: 4,
        },
        Case {
            left: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "2"), ("series", "left-2")]),
                labels(&[("group", "1"), ("series", "left-3")]),
                labels(&[("group", "3"), ("series", "left-4")]),
            ],
            right: vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            expected: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "2"), ("series", "left-2")]),
                labels(&[("group", "1"), ("series", "left-3")]),
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "left-4")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            left_done_after: 5,
            right_done_after: 6,
        },
        Case {
            left: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "3"), ("series", "left-3")]),
            ],
            right: vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "2"), ("series", "right-2")]),
                labels(&[("group", "1"), ("series", "right-3")]),
                labels(&[("group", "3"), ("series", "right-4")]),
            ],
            expected: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "2"), ("series", "right-2")]),
                labels(&[("group", "1"), ("series", "right-3")]),
                labels(&[("group", "3"), ("series", "left-3")]),
                labels(&[("group", "3"), ("series", "right-4")]),
            ],
            left_done_after: 5,
            right_done_after: 6,
        },
        Case {
            left: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "2"), ("series", "left-2")]),
            ],
            right: vec![labels(&[("group", "3"), ("series", "right-1")])],
            expected: vec![
                labels(&[("group", "3"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "2"), ("series", "left-2")]),
            ],
            left_done_after: 2,
            right_done_after: 0,
        },
        Case {
            left: vec![],
            right: vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "2"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            expected: vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "2"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            left_done_after: -1,
            right_done_after: 2,
        },
        Case {
            left: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "2"), ("series", "left-2")]),
                labels(&[("group", "3"), ("series", "left-3")]),
            ],
            right: vec![],
            expected: vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "2"), ("series", "left-2")]),
                labels(&[("group", "3"), ("series", "left-3")]),
            ],
            left_done_after: 2,
            right_done_after: -1,
        },
        Case {
            left: vec![],
            right: vec![],
            expected: vec![],
            left_done_after: -1,
            right_done_after: -1,
        },
    ]
}

#[test]
fn or_calls_finished_reading_on_inner_operators_as_soon_as_possible() {
    for case in finished_reading_cases() {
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
        let mut op = OrBinaryOperation::new(
            Box::new(left),
            Box::new(right),
            vm(),
            tracker.clone(),
            instant_range(0),
            PositionRange::default(),
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_metadata_labels(&case.expected, &output);
        assert_eq!(
            case.left_done_after == -1,
            left_observed
                .lock()
                .map(|o| o.finished_reading)
                .unwrap_or(false)
        );
        assert_eq!(
            case.right_done_after == -1,
            right_observed
                .lock()
                .map(|o| o.finished_reading)
                .unwrap_or(false)
        );
        for idx in 0..output.len() {
            let data = op.next_series().expect("output series");
            let mut floats = data.floats;
            let mut histograms = data.histograms;
            mimir_streamingpromql::types::pool::put_fpoint_slice(&mut floats, &tracker);
            mimir_streamingpromql::types::pool::put_hpoint_slice(&mut histograms, &tracker);
            let actual_left = left_observed
                .lock()
                .map(|o| o.finished_reading)
                .unwrap_or(false);
            assert_eq!(idx as isize >= case.left_done_after, actual_left);
            let actual_right = right_observed
                .lock()
                .map(|o| o.finished_reading)
                .unwrap_or(false);
            assert_eq!(idx as isize >= case.right_done_after, actual_right);
        }
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
        op.close();
    }
}

fn recording(
    series: Vec<mimir_tsdb::labels::Labels>,
    data: Vec<InstantVectorSeriesData>,
    tracker: std::sync::Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
) -> (
    RecordingOperator,
    std::sync::Arc<std::sync::Mutex<Observed>>,
) {
    let op = RecordingOperator::new(
        mimir_streamingpromql::operators::test_operator::TestOperator::new(series, data, tracker),
    );
    let observed = op.observed_handle();
    (op, observed)
}

#[test]
fn or_releases_intermediate_state_if_closed_early() {
    for read_series in 0..3 {
        let tracker = tracker();
        let left = test_operator_with_data(
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
                labels(&[("group", "3"), ("series", "left-4")]),
            ],
            vec![InstantVectorSeriesData::default(); 4],
            tracker.clone(),
        );
        let right = test_operator_with_data(
            vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "2"), ("series", "right-3")]),
                labels(&[("group", "3"), ("series", "right-4")]),
            ],
            vec![InstantVectorSeriesData::default(); 4],
            tracker.clone(),
        );
        let mut op = OrBinaryOperation::new(
            Box::new(left),
            Box::new(right),
            vm(),
            tracker.clone(),
            instant_range(0),
            PositionRange::default(),
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        for _ in 0..read_series {
            let data = op.next_series().expect("output series");
            let mut floats = data.floats;
            let mut histograms = data.histograms;
            mimir_streamingpromql::types::pool::put_fpoint_slice(&mut floats, &tracker);
            mimir_streamingpromql::types::pool::put_hpoint_slice(&mut histograms, &tracker);
        }
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
        op.close();
        assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
    }
}
