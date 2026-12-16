#![allow(clippy::unwrap_used)]
#![allow(dead_code, clippy::too_many_arguments, clippy::type_complexity)]

// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_SeriesMerging
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_Sorting
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_CallsFinishedReadingOnInnerOperatorsAsSoonAsPossible
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillModifiers_OutputSeries
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillModifiers_SeriesUsed
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillLeft_FilledLabelsCollisionIsAnEngineBug
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillRight_FilledLabelsCollisionIsAnEngineBug
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillRight_GroupPresenceRespectsMemoryLimit
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillRight_ReusesGroupPresenceMemory
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillRight_ReleasesGroupPresenceIfStoppedEarly
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillRight_ReleasesGroupPresenceAfterError
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillLeft_NameRetainingSplitOutputSeries
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillLeft_NameRetainingSplitReadOrder
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_FillLeft_ReleasesSplitGroupDataIfStoppedEarly
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_PassesWithoutDerivedMatchersToRHS
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_DropsParentMatchersWhenHintsProduceNoMatchers
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_ReleasesIntermediateStateIfClosedEarly
// Upstream: pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation_test.go::TestOneToOneVectorVectorBinaryOperation_MemoryConsumptionEstimateCoversOutputSeriesMapKeys

#[allow(dead_code, unused_imports)]
mod binops_common;

use std::sync::Arc;

use binops_common::{
    instant_range, labels, metadata, range, release_data, release_metadata, tracker,
    RecordingOperator,
};
use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::{VectorMatchCardinality, VectorMatching};
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::binops::one_to_one::{
    merge_single_side_for_test, OneToOneVectorVectorBinaryOperation, OutputSeries, RightSide,
};
use mimir_streamingpromql::operators::binops::Hints;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::pool::{
    get_fpoint_slice, put_bool_slice, put_series_metadata_slice,
};
use mimir_streamingpromql::types::{
    FPoint, InstantVectorOperator, InstantVectorSeriesData, Operator, SeriesMetadata,
    SeriesOperator,
};
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;

fn one_to_one(
    left: Box<dyn InstantVectorOperator>,
    right: Box<dyn InstantVectorOperator>,
    matching: VectorMatching,
    op: ItemType,
    return_bool: bool,
    tracker: Arc<MemoryConsumptionTracker>,
    time_range: mimir_streamingpromql::types::QueryTimeRange,
    hints: Option<Hints>,
) -> OneToOneVectorVectorBinaryOperation {
    OneToOneVectorVectorBinaryOperation::new(
        left,
        right,
        matching,
        op,
        return_bool,
        tracker,
        PositionRange::default(),
        time_range,
        hints,
    )
    .expect("one-to-one operator")
}

fn vm(on: bool, matching: &[&str]) -> VectorMatching {
    VectorMatching {
        card: VectorMatchCardinality::OneToOne,
        matching_labels: matching.iter().map(|s| (*s).to_string()).collect(),
        on,
        include: Vec::new(),
        fill_values: Default::default(),
    }
}

fn filled(vm: &mut VectorMatching, lhs: Option<f64>, rhs: Option<f64>) {
    vm.fill_values.lhs = lhs;
    vm.fill_values.rhs = rhs;
}

fn sample_data(
    points: &[(i64, f64)],
    tracker: &MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    let mut floats = get_fpoint_slice(points.len(), tracker).expect("float points");
    floats.extend(points.iter().map(|(t, f)| FPoint::new(*t, *f)));
    InstantVectorSeriesData {
        floats,
        histograms: Vec::new(),
    }
}

fn labels_with(items: &[(&str, &str)]) -> Labels {
    labels(items)
}

fn find_series(
    series: &[OutputSeries],
    metadata: &[SeriesMetadata],
    want: &Labels,
) -> OutputSeries {
    metadata
        .iter()
        .zip(series.iter())
        .find(|(m, _)| &m.labels == want)
        .map(|(_, s)| s.clone())
        .expect("series")
}

fn histogram_point(
    t: i64,
    count: f64,
    sum: f64,
    tracker: &MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    let mut histograms =
        mimir_streamingpromql::types::pool::get_hpoint_slice(1, tracker).expect("histogram points");
    histograms.push(mimir_streamingpromql::types::HPoint::new(
        t,
        Some(Arc::new(FloatHistogram {
            count,
            sum,
            ..FloatHistogram::default()
        })),
    ));
    InstantVectorSeriesData {
        floats: Vec::new(),
        histograms,
    }
}

#[test]
fn one_to_one_series_merging() {
    let input_tracker = tracker();
    let histogram = |count: f64, sum: f64| histogram_point(0, count, sum, &input_tracker);
    let source_metadata = metadata(&[
        labels_with(&[("__name__", "right_side"), ("env", "test"), ("pod", "a")]),
        labels_with(&[("__name__", "right_side"), ("env", "test"), ("pod", "b")]),
        labels_with(&[("__name__", "right_side"), ("env", "test"), ("pod", "c")]),
        labels_with(&[("__name__", "right_side"), ("env", "test"), ("pod", "d")]),
    ]);
    let cases: Vec<(&str, Vec<InstantVectorSeriesData>, Vec<usize>, InstantVectorSeriesData, Option<String>)> = vec![
        ("no input series", vec![], vec![], InstantVectorSeriesData::default(), None),
        (
            "single float only input series",
            vec![sample_data(&[(1, 10.0), (2, 20.0), (3, 30.0)], &input_tracker)],
            vec![0],
            sample_data(&[(1, 10.0), (2, 20.0), (3, 30.0)], &input_tracker),
            None,
        ),
        (
            "single histogram only input series",
            vec![histogram(10.0, 100.0)],
            vec![0],
            histogram(10.0, 100.0),
            None,
        ),
        (
            "two float only input series with no overlap, series in time order",
            vec![
                sample_data(&[(1, 10.0), (2, 20.0), (3, 30.0)], &input_tracker),
                sample_data(&[(4, 40.0), (5, 50.0), (6, 60.0)], &input_tracker),
            ],
            vec![0, 1],
            sample_data(
                &[(1, 10.0), (2, 20.0), (3, 30.0), (4, 40.0), (5, 50.0), (6, 60.0)],
                &input_tracker,
            ),
            None,
        ),
        (
            "float only input series with conflict",
            vec![
                sample_data(&[(2, 20.0)], &input_tracker),
                sample_data(&[(2, 20.0), (3, 30.0), (5, 50.0)], &input_tracker),
            ],
            vec![3, 2],
            InstantVectorSeriesData::default(),
            Some("found duplicate series for the match group {env=\"test\"} on the right side of the operation at timestamp 1970-01-01T00:00:00.002Z: {__name__=\"right_side\", env=\"test\", pod=\"d\"} and {__name__=\"right_side\", env=\"test\", pod=\"c\"}".into()),
        ),
        (
            "histogram only input series with conflict",
            vec![histogram_point(2, 20.0, 200.0, &input_tracker), histogram_point(2, 20.0, 200.0, &input_tracker)],
            vec![3, 2],
            InstantVectorSeriesData::default(),
            Some("found duplicate series for the match group {env=\"test\"} on the right side of the operation at timestamp 1970-01-01T00:00:00.002Z: {__name__=\"right_side\", env=\"test\", pod=\"d\"} and {__name__=\"right_side\", env=\"test\", pod=\"c\"}".into()),
        ),
        (
            "mixed float and histogram input series, series in conflict on different types",
            vec![sample_data(&[(2, 20.0)], &input_tracker), histogram_point(2, 2.0, 2.0, &input_tracker)],
            vec![0, 1],
            InstantVectorSeriesData::default(),
            Some("found both float and histogram samples for the match group {env=\"test\"} on the right side of the operation at timestamp 1970-01-01T00:00:00.002Z".into()),
        ),
    ];
    for (name, input, source_indices, expected, expected_error) in cases {
        let tracker = input_tracker.clone();
        let matching = vm(true, &["env"]);
        let actual = merge_single_side_for_test(
            input,
            source_indices,
            &source_metadata,
            "right",
            &matching,
            ItemType::Add,
            false,
            &tracker,
        );
        if let Some(expected_error) = expected_error {
            assert_eq!(
                expected_error,
                actual.err().map(|e| e.to_string()).unwrap_or_default(),
                "{name}"
            );
        } else {
            let actual = actual.expect(name);
            assert_eq!(expected.floats, actual.floats, "{name}");
            assert_eq!(expected.histograms, actual.histograms, "{name}");
            release_data(actual, &tracker);
            release_data(expected, &tracker);
        }
    }
}

#[test]
fn one_to_one_sorting() {
    #[derive(Clone)]
    struct Spec {
        left: Vec<usize>,
        right: Option<Vec<usize>>,
        fill_missing_left: bool,
        fill_missing_right: bool,
        split: Option<(bool, bool, isize)>,
    }
    let normal = |left: &[usize], right: &[usize]| Spec {
        left: left.to_vec(),
        right: Some(right.to_vec()),
        fill_missing_left: false,
        fill_missing_right: false,
        split: None,
    };
    let fill_right = |left: &[usize]| Spec {
        left: left.to_vec(),
        right: None,
        fill_missing_left: false,
        fill_missing_right: true,
        split: None,
    };
    let fill_left = |right: &[usize]| Spec {
        left: vec![],
        right: Some(right.to_vec()),
        fill_missing_left: true,
        fill_missing_right: false,
        split: None,
    };
    let split =
        |left: &[usize], right: &[usize], carrier: bool, name_dropped: bool, latest: isize| Spec {
            left: left.to_vec(),
            right: Some(right.to_vec()),
            fill_missing_left: false,
            fill_missing_right: false,
            split: Some((carrier, name_dropped, latest)),
        };
    let cases: Vec<(Vec<Spec>, Vec<usize>, Vec<usize>)> = vec![
        (vec![], vec![], vec![]),
        (vec![normal(&[4], &[1])], vec![0], vec![0]),
        (
            vec![normal(&[1], &[1]), normal(&[2], &[2])],
            vec![0, 1],
            vec![0, 1],
        ),
        (
            vec![normal(&[2], &[2]), normal(&[1], &[1])],
            vec![1, 0],
            vec![1, 0],
        ),
        (
            vec![normal(&[1], &[2]), normal(&[2], &[1])],
            vec![0, 1],
            vec![1, 0],
        ),
        (
            vec![normal(&[1, 2], &[0, 3]), normal(&[0, 3], &[1, 2])],
            vec![0, 1],
            vec![1, 0],
        ),
        (
            vec![normal(&[1], &[1]), normal(&[2], &[2]), normal(&[3], &[3])],
            vec![0, 1, 2],
            vec![0, 1, 2],
        ),
        (
            vec![normal(&[2], &[2]), normal(&[3], &[3]), normal(&[1], &[1])],
            vec![2, 0, 1],
            vec![2, 0, 1],
        ),
        (
            vec![normal(&[1], &[2]), normal(&[3], &[3]), normal(&[2], &[1])],
            vec![0, 2, 1],
            vec![2, 0, 1],
        ),
        (
            vec![
                normal(&[4, 5, 10], &[2, 20]),
                normal(&[2, 4, 15], &[3, 5, 50]),
                normal(&[3, 1], &[1, 40]),
            ],
            vec![2, 0, 1],
            vec![0, 2, 1],
        ),
        (
            vec![
                normal(&[1], &[2]),
                normal(&[1], &[1]),
                normal(&[2], &[2]),
                normal(&[2], &[1]),
            ],
            vec![1, 0, 3, 2],
            vec![1, 3, 0, 2],
        ),
        (
            vec![normal(&[2], &[2]), fill_right(&[1])],
            vec![1, 0],
            vec![1, 0],
        ),
        (
            vec![normal(&[2], &[2]), fill_left(&[1])],
            vec![1, 0],
            vec![1, 0],
        ),
        (
            vec![normal(&[2], &[2]), fill_left(&[3]), fill_right(&[3])],
            vec![1, 0, 2],
            vec![2, 0, 1],
        ),
        (
            vec![fill_right(&[3]), fill_right(&[1]), normal(&[2], &[2])],
            vec![1, 2, 0],
            vec![1, 0, 2],
        ),
        (
            vec![fill_left(&[3]), fill_left(&[1]), normal(&[2], &[2])],
            vec![1, 0, 2],
            vec![1, 2, 0],
        ),
        (
            vec![
                split(&[], &[0], true, true, 1),
                split(&[0], &[0], false, false, 0),
                split(&[1], &[0], false, false, 0),
            ],
            vec![1, 2, 0],
            vec![1, 2, 0],
        ),
        (
            vec![
                split(&[0], &[0], true, false, 2),
                split(&[1], &[0], false, false, 0),
                split(&[2], &[0], false, false, 0),
            ],
            vec![1, 2, 0],
            vec![1, 2, 0],
        ),
    ];
    for (case_idx, (specs, expected_left, expected_right)) in cases.into_iter().enumerate() {
        let mut right_sides = Vec::new();
        let mut series = Vec::new();
        for (idx, spec) in specs.into_iter().enumerate() {
            let right_side = spec.right.map(|indices| {
                right_sides.push(RightSide {
                    right_series_indices: Some(indices),
                    ..Default::default()
                });
                right_sides.len() - 1
            });
            let fill = if let Some((carrier, name_dropped, latest)) = spec.split {
                Some(
                    mimir_streamingpromql::operators::binops::one_to_one::FillState {
                        split_holder: Some(0),
                        fill_left_carrier: carrier,
                        name_dropped,
                        group_latest_left_series_index: latest,
                        ..Default::default()
                    },
                )
            } else if spec.fill_missing_left || spec.fill_missing_right {
                Some(
                    mimir_streamingpromql::operators::binops::one_to_one::FillState {
                        fill_missing_left: spec.fill_missing_left,
                        fill_missing_right: spec.fill_missing_right,
                        ..Default::default()
                    },
                )
            } else {
                None
            };
            let _ = idx;
            series.push(OutputSeries {
                left_series_indices: spec.left,
                right_side,
                fill,
            });
        }
        let metadata: Vec<SeriesMetadata> = (0..series.len())
            .map(|idx| SeriesMetadata {
                labels: labels(&[("series", &idx.to_string())]),
                drop_name: false,
            })
            .collect();
        let order = |metadata: &[SeriesMetadata]| {
            metadata
                .iter()
                .map(|m| m.labels.get("series").parse::<usize>().unwrap_or(0))
                .collect::<Vec<_>>()
        };
        let mut left_metadata = metadata.clone();
        let mut left_series = series.clone();
        OneToOneVectorVectorBinaryOperation::sort_series_for_test(
            &mut left_metadata,
            &mut left_series,
            &right_sides,
            &[],
            false,
        );
        let mut right_metadata = metadata;
        let mut right_series = series;
        OneToOneVectorVectorBinaryOperation::sort_series_for_test(
            &mut right_metadata,
            &mut right_series,
            &right_sides,
            &[],
            true,
        );
        assert_eq!(expected_left, order(&left_metadata), "left case {case_idx}");
        assert_eq!(
            expected_right,
            order(&right_metadata),
            "right case {case_idx}"
        );
    }
}

#[test]
fn one_to_one_calls_finished_reading_on_inner_operators_as_soon_as_possible() {
    let cases: Vec<(Vec<Labels>, Vec<Labels>, Vec<Labels>, isize, isize)> = vec![
        (
            vec![],
            vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "2"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            vec![],
            -1,
            -1,
        ),
        (
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "2"), ("series", "left-2")]),
                labels(&[("group", "3"), ("series", "left-3")]),
            ],
            vec![],
            vec![],
            -1,
            -1,
        ),
        (
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "2"), ("series", "right-3")]),
            ],
            vec![labels(&[("group", "1")]), labels(&[("group", "2")])],
            1,
            1,
        ),
        (
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            vec![labels(&[("group", "1")])],
            0,
            0,
        ),
        (
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
            ],
            vec![labels(&[("group", "1")])],
            0,
            0,
        ),
        (
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
            ],
            vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "3"), ("series", "right-3")]),
            ],
            vec![labels(&[("group", "1")])],
            0,
            0,
        ),
        (
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "2"), ("series", "left-2")]),
            ],
            vec![
                labels(&[("group", "3"), ("series", "right-1")]),
                labels(&[("group", "4"), ("series", "right-2")]),
                labels(&[("group", "5"), ("series", "right-3")]),
            ],
            vec![],
            -1,
            -1,
        ),
        (
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "2"), ("series", "left-2")]),
            ],
            vec![
                labels(&[("group", "2"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
            ],
            vec![labels(&[("group", "1")]), labels(&[("group", "2")])],
            1,
            0,
        ),
        (
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "3"), ("series", "left-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            vec![
                labels(&[("group", "1"), ("series", "right-2")]),
                labels(&[("group", "2"), ("series", "right-1")]),
                labels(&[("group", "3"), ("series", "right-3")]),
                labels(&[("group", "3"), ("series", "right-4")]),
            ],
            vec![
                labels(&[("group", "1")]),
                labels(&[("group", "2")]),
                labels(&[("group", "3")]),
            ],
            1,
            2,
        ),
    ];
    for (left_series, right_series, expected, left_after, right_after) in cases {
        let tracker = tracker();
        let left = RecordingOperator::new(TestOperator::new(
            left_series.clone(),
            vec![InstantVectorSeriesData::default(); left_series.len()],
            tracker.clone(),
        ));
        let right = RecordingOperator::new(TestOperator::new(
            right_series.clone(),
            vec![InstantVectorSeriesData::default(); right_series.len()],
            tracker.clone(),
        ));
        let left_observed = left.observed_handle();
        let right_observed = right.observed_handle();
        let mut op = one_to_one(
            Box::new(left),
            Box::new(right),
            vm(true, &["group"]),
            ItemType::Add,
            false,
            tracker.clone(),
            instant_range(0),
            None,
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        let expected_metadata = metadata(&expected);
        let mut actual_labels = output.iter().map(|m| m.labels.clone()).collect::<Vec<_>>();
        let mut expected_labels = expected_metadata
            .iter()
            .map(|m| m.labels.clone())
            .collect::<Vec<_>>();
        actual_labels.sort();
        expected_labels.sort();
        assert_eq!(expected_labels, actual_labels);
        assert_eq!(
            left_after == -1,
            left_observed
                .lock()
                .map(|o| o.finished_reading)
                .unwrap_or(false)
        );
        assert_eq!(
            right_after == -1,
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
                left_after >= 0 && idx as isize >= left_after,
                left_observed
                    .lock()
                    .map(|o| o.finished_reading)
                    .unwrap_or(false)
            );
            assert_eq!(
                right_after >= 0 && idx as isize >= right_after,
                right_observed
                    .lock()
                    .map(|o| o.finished_reading)
                    .unwrap_or(false)
            );
        }
        release_metadata(output, &tracker);
        assert!(op.next_series().is_err());
        assert!(op.finished_reading().is_ok());
        assert!(left_observed
            .lock()
            .map(|o| o.finished_reading)
            .unwrap_or(false));
        assert!(right_observed
            .lock()
            .map(|o| o.finished_reading)
            .unwrap_or(false));
        op.close();
        assert!(left_observed.lock().map(|o| o.closed).unwrap_or(false));
        assert!(right_observed.lock().map(|o| o.closed).unwrap_or(false));
        assert_eq!(
            0,
            tracker.current_estimated_memory_consumption_bytes(),
            "{}",
            tracker.describe_current_memory_consumption()
        );
    }
}

#[test]
fn one_to_one_fill_modifiers_output_series() {
    let fill = Some(0.0);
    let with_fill = |lhs, rhs| {
        let mut matching = vm(false, &[]);
        filled(&mut matching, lhs, rhs);
        matching
    };
    let cases: Vec<(
        VectorMatching,
        ItemType,
        Vec<Labels>,
        Vec<Labels>,
        Vec<Labels>,
    )> = vec![
        (
            with_fill(fill, fill),
            ItemType::Add,
            vec![
                labels(&[("__name__", "left"), ("label", "a")]),
                labels(&[("__name__", "left"), ("label", "c")]),
            ],
            vec![
                labels(&[("__name__", "right"), ("label", "a")]),
                labels(&[("__name__", "right"), ("label", "d")]),
            ],
            vec![
                labels(&[("label", "a")]),
                labels(&[("label", "c")]),
                labels(&[("label", "d")]),
            ],
        ),
        (
            with_fill(None, fill),
            ItemType::Add,
            vec![
                labels(&[("__name__", "left"), ("label", "a")]),
                labels(&[("__name__", "left"), ("label", "c")]),
            ],
            vec![
                labels(&[("__name__", "right"), ("label", "a")]),
                labels(&[("__name__", "right"), ("label", "d")]),
            ],
            vec![labels(&[("label", "a")]), labels(&[("label", "c")])],
        ),
        (
            with_fill(fill, None),
            ItemType::Add,
            vec![
                labels(&[("__name__", "left"), ("label", "a")]),
                labels(&[("__name__", "left"), ("label", "c")]),
            ],
            vec![
                labels(&[("__name__", "right"), ("label", "a")]),
                labels(&[("__name__", "right"), ("label", "d")]),
            ],
            vec![labels(&[("label", "a")]), labels(&[("label", "d")])],
        ),
        (
            with_fill(fill, fill),
            ItemType::Add,
            vec![labels(&[("__name__", "left"), ("label", "a")])],
            vec![labels(&[("__name__", "right"), ("label", "b")])],
            vec![labels(&[("label", "a")]), labels(&[("label", "b")])],
        ),
        (
            with_fill(fill, fill),
            ItemType::Add,
            vec![labels(&[("__name__", "left"), ("label", "a")])],
            vec![labels(&[("__name__", "right"), ("label", "a")])],
            vec![labels(&[("label", "a")])],
        ),
        (
            with_fill(fill, fill),
            ItemType::Neq,
            vec![
                labels(&[("__name__", "left_metric"), ("label", "a")]),
                labels(&[("__name__", "left_metric"), ("label", "c")]),
            ],
            vec![
                labels(&[("__name__", "right_metric"), ("label", "a")]),
                labels(&[("__name__", "right_metric"), ("label", "d")]),
            ],
            vec![
                labels(&[("__name__", "left_metric"), ("label", "a")]),
                labels(&[("label", "a")]),
                labels(&[("__name__", "left_metric"), ("label", "c")]),
                labels(&[("label", "d")]),
            ],
        ),
        (
            {
                let mut matching = vm(true, &["job", "instance"]);
                filled(&mut matching, fill, fill);
                matching
            },
            ItemType::Add,
            vec![
                labels(&[("__name__", "left"), ("job", "foo"), ("instance", "a")]),
                labels(&[("__name__", "left"), ("job", "bar"), ("instance", "c")]),
            ],
            vec![
                labels(&[("__name__", "right"), ("job", "foo"), ("instance", "a")]),
                labels(&[("__name__", "right"), ("job", "foo"), ("instance", "d")]),
            ],
            vec![
                labels(&[("job", "foo"), ("instance", "a")]),
                labels(&[("job", "bar"), ("instance", "c")]),
                labels(&[("job", "foo"), ("instance", "d")]),
            ],
        ),
        (
            {
                let mut matching = vm(false, &["job"]);
                filled(&mut matching, fill, fill);
                matching
            },
            ItemType::Add,
            vec![
                labels(&[("__name__", "left"), ("job", "foo"), ("instance", "a")]),
                labels(&[("__name__", "left"), ("job", "bar"), ("instance", "c")]),
            ],
            vec![
                labels(&[("__name__", "right"), ("job", "foo"), ("instance", "a")]),
                labels(&[("__name__", "right"), ("job", "foo"), ("instance", "d")]),
            ],
            vec![
                labels(&[("instance", "a")]),
                labels(&[("instance", "c")]),
                labels(&[("instance", "d")]),
            ],
        ),
        (
            with_fill(fill, None),
            ItemType::Add,
            vec![],
            vec![
                labels(&[("__name__", "right"), ("label", "a")]),
                labels(&[("__name__", "right"), ("label", "b")]),
            ],
            vec![labels(&[("label", "a")]), labels(&[("label", "b")])],
        ),
        (
            with_fill(None, fill),
            ItemType::Add,
            vec![
                labels(&[("__name__", "left"), ("label", "a")]),
                labels(&[("__name__", "left"), ("label", "b")]),
            ],
            vec![],
            vec![labels(&[("label", "a")]), labels(&[("label", "b")])],
        ),
        (
            with_fill(fill, None),
            ItemType::Add,
            vec![labels(&[("__name__", "left"), ("label", "a")])],
            vec![],
            vec![],
        ),
    ];
    for (matching, op, left_series, right_series, expected) in cases {
        let tracker = tracker();
        let left = TestOperator::new(
            left_series.clone(),
            vec![InstantVectorSeriesData::default(); left_series.len()],
            tracker.clone(),
        );
        let right = TestOperator::new(
            right_series.clone(),
            vec![InstantVectorSeriesData::default(); right_series.len()],
            tracker.clone(),
        );
        let mut op = one_to_one(
            Box::new(left),
            Box::new(right),
            matching,
            op,
            false,
            tracker.clone(),
            instant_range(0),
            None,
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        let mut actual_labels = output.iter().map(|m| m.labels.clone()).collect::<Vec<_>>();
        let mut expected_labels = metadata(&expected)
            .iter()
            .map(|m| m.labels.clone())
            .collect::<Vec<_>>();
        actual_labels.sort();
        expected_labels.sort();
        assert_eq!(expected_labels, actual_labels);
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
        op.close();
    }
}

#[test]
fn one_to_one_fill_modifiers_series_used() {
    let fill = Some(0.0);
    let left_series = vec![
        labels(&[("__name__", "left"), ("label", "a")]),
        labels(&[("__name__", "left"), ("label", "b")]),
        labels(&[("__name__", "left"), ("label", "c")]),
    ];
    let right_series = vec![
        labels(&[("__name__", "right"), ("label", "a")]),
        labels(&[("__name__", "right"), ("label", "d")]),
        labels(&[("__name__", "right"), ("label", "e")]),
    ];
    for (lhs, rhs, expect_left_nil, expect_all_left, expect_all_right) in [
        (fill, None, false, false, true),
        (None, fill, true, true, true),
        (fill, fill, true, true, true),
        (None, None, false, false, false),
    ] {
        let tracker = tracker();
        let mut left = TestOperator::new(left_series.clone(), vec![], tracker.clone());
        let mut right = TestOperator::new(right_series.clone(), vec![], tracker.clone());
        let left_metadata = left
            .series_metadata(&[], tracker.clone())
            .expect("metadata");
        let right_metadata = right
            .series_metadata(&[], tracker.clone())
            .expect("metadata");
        let mut matching = vm(false, &[]);
        filled(&mut matching, lhs, rhs);
        let mut op = one_to_one(
            Box::new(left),
            Box::new(right),
            matching,
            ItemType::Add,
            false,
            tracker.clone(),
            instant_range(0),
            None,
        );
        op.set_metadata_for_test(left_metadata, right_metadata);
        let (mut output_metadata, _, left_used, last_left, right_used, last_right) = op
            .compute_output_series_for_test()
            .expect("compute output series");
        put_series_metadata_slice(&mut output_metadata, &tracker);
        assert_eq!(expect_left_nil, left_used.is_none());
        if let Some(mut left_used) = left_used {
            assert_eq!(expect_all_left, left_used.iter().all(|used| *used));
            put_bool_slice(&mut left_used, &tracker);
        }
        assert_eq!(right_series.len(), right_used.len());
        assert_eq!(expect_all_right, right_used.iter().all(|used| *used));
        if expect_left_nil {
            assert_eq!(left_series.len() as isize - 1, last_left);
        }
        if expect_all_right {
            assert_eq!(right_series.len() as isize - 1, last_right);
        }
        let mut right_used = right_used;
        put_bool_slice(&mut right_used, &tracker);
        assert!(op.finished_reading().is_ok());
        op.close();
        assert_eq!(
            0,
            tracker.current_estimated_memory_consumption_bytes(),
            "{}",
            tracker.describe_current_memory_consumption()
        );
    }
}

fn collision_setup(
    left_series: Vec<Labels>,
    right_series: Vec<Labels>,
    lhs: Option<f64>,
    rhs: Option<f64>,
) -> (
    OneToOneVectorVectorBinaryOperation,
    Arc<MemoryConsumptionTracker>,
    Vec<SeriesMetadata>,
    Vec<SeriesMetadata>,
) {
    let tracker = tracker();
    let mut left = TestOperator::new(left_series, vec![], tracker.clone());
    let mut right = TestOperator::new(right_series, vec![], tracker.clone());
    let left_metadata = left
        .series_metadata(&[], tracker.clone())
        .expect("metadata");
    let right_metadata = right
        .series_metadata(&[], tracker.clone())
        .expect("metadata");
    let mut matching = vm(true, &["__name__"]);
    filled(&mut matching, lhs, rhs);
    let op = one_to_one(
        Box::new(left),
        Box::new(right),
        matching,
        ItemType::Neq,
        false,
        tracker.clone(),
        instant_range(0),
        None,
    );
    (op, tracker, left_metadata, right_metadata)
}

#[test]
fn one_to_one_fill_left_filled_labels_collision_is_an_engine_bug() {
    let (mut op, tracker, left, right) = collision_setup(
        vec![],
        vec![
            labels(&[("__name__", "right_a")]),
            labels(&[("__name__", "right_b")]),
        ],
        Some(0.0),
        None,
    );
    op.set_metadata_for_test(left, right);
    assert_eq!(
        Some("unexpected output series collision during left-side fill for operator !=: this indicates a bug in the query engine".into()),
        op.compute_output_series_for_test()
            .err()
            .map(|e| e.to_string())
    );
    assert!(op.finished_reading().is_ok());
    op.close();
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes(),
        "{}",
        tracker.describe_current_memory_consumption()
    );
}

#[test]
fn one_to_one_fill_right_filled_labels_collision_is_an_engine_bug() {
    for left_series in [
        vec![
            labels(&[("__name__", "matched")]),
            labels(&[("__name__", "unmatched")]),
        ],
        vec![
            labels(&[("__name__", "unmatched")]),
            labels(&[("__name__", "matched")]),
        ],
    ] {
        let (mut op, tracker, left, right) = collision_setup(
            left_series,
            vec![labels(&[("__name__", "matched")])],
            None,
            Some(0.0),
        );
        op.set_metadata_for_test(left, right);
        assert_eq!(
            Some("unexpected output series collision during right-side fill for operator !=: this indicates a bug in the query engine".into()),
            op.compute_output_series_for_test()
                .err()
                .map(|e| e.to_string())
        );
        assert!(op.finished_reading().is_ok());
        op.close();
        assert_eq!(
            0,
            tracker.current_estimated_memory_consumption_bytes(),
            "{}",
            tracker.describe_current_memory_consumption()
        );
    }
}

#[test]
fn one_to_one_fill_right_group_presence_respects_memory_limit() {
    let tracker = Arc::new(MemoryConsumptionTracker::new(64 * 1024, None));
    let left_series = vec![
        labels(&[("__name__", "left_a"), ("group", "x")]),
        labels(&[("__name__", "left_b"), ("group", "x")]),
    ];
    let left = TestOperator::new(
        left_series.clone(),
        vec![InstantVectorSeriesData::default(); left_series.len()],
        tracker.clone(),
    );
    let right = TestOperator::new(vec![], vec![], tracker.clone());
    let mut matching = vm(false, &[]);
    filled(&mut matching, None, Some(0.0));
    let mut op = one_to_one(
        Box::new(left),
        Box::new(right),
        matching,
        ItemType::Neq,
        false,
        tracker.clone(),
        range(0, 10_999_000, 1_000),
        None,
    );
    let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
    release_metadata(output, &tracker);
    let err = op
        .next_series()
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(
        err.contains("maximum allowed estimated amount of memory"),
        "{err}"
    );
    assert!(op.finished_reading().is_ok());
    op.close();
}

#[test]
fn one_to_one_fill_right_reuses_group_presence_memory() {
    let tracker = Arc::new(MemoryConsumptionTracker::new(200 * 1024, None));
    let left_series = vec![
        labels(&[("__name__", "left_a"), ("group", "x")]),
        labels(&[("__name__", "left_c"), ("group", "y")]),
        labels(&[("__name__", "left_b"), ("group", "x")]),
        labels(&[("__name__", "left_d"), ("group", "y")]),
        labels(&[("__name__", "left_a"), ("group", "x")]),
    ];
    let left = TestOperator::new(
        left_series.clone(),
        vec![InstantVectorSeriesData::default(); left_series.len()],
        tracker.clone(),
    );
    let right = TestOperator::new(vec![], vec![], tracker.clone());
    let mut matching = vm(false, &[]);
    filled(&mut matching, None, Some(0.0));
    let mut op = one_to_one(
        Box::new(left),
        Box::new(right),
        matching,
        ItemType::Neq,
        false,
        tracker.clone(),
        range(0, 10_999_000, 1_000),
        None,
    );
    let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
    let mut first_two = output[..2]
        .iter()
        .map(|m| m.labels.clone())
        .collect::<Vec<_>>();
    let mut rest = output[2..]
        .iter()
        .map(|m| m.labels.clone())
        .collect::<Vec<_>>();
    first_two.sort();
    rest.sort();
    let mut expected_first = vec![left_series[1].clone(), left_series[3].clone()];
    let mut expected_rest = vec![left_series[0].clone(), left_series[2].clone()];
    expected_first.sort();
    expected_rest.sort();
    assert_eq!(expected_first, first_two);
    assert_eq!(expected_rest, rest);
    let count = output.len();
    release_metadata(output, &tracker);
    for _ in 0..count {
        release_data(op.next_series().expect("output"), &tracker);
    }
    assert!(op.finished_reading().is_ok());
    op.close();
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes(),
        "{}",
        tracker.describe_current_memory_consumption()
    );
}
