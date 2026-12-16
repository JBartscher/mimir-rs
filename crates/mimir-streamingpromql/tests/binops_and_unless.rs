#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/binops/and_unless_binary_operation_test.go::TestAndUnlessBinaryOperation_PassesHintMatchersToRHS
// Upstream: pkg/streamingpromql/operators/binops/and_unless_binary_operation_test.go::TestAndUnlessBinaryOperation_PassesExcludeHintMatchersToRHS
// Upstream: pkg/streamingpromql/operators/binops/and_unless_binary_operation_test.go::TestAndUnlessBinaryOperation_CallsFinishedReadingOnInnerOperatorsAsSoonAsPossible
// Upstream: pkg/streamingpromql/operators/binops/and_unless_binary_operation_test.go::TestAndUnlessBinaryOperation_ReleasesIntermediateStateIfClosedEarly

#[allow(dead_code, unused_imports)]
mod binops_common;

use std::sync::{Arc, Mutex};

use binops_common::{
    assert_metadata_labels, instant_range, labels, release_data, release_metadata, tracker,
    Observed, RecordingOperator,
};
use mimir_promql::posrange::PositionRange;
use mimir_streamingpromql::operators::binops::and_unless::AndUnlessBinaryOperation;
use mimir_streamingpromql::operators::binops::Hints;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::{
    InstantVectorOperator, InstantVectorSeriesData, Operator, SeriesMetadata, SeriesOperator,
};
use mimir_tsdb::matcher::MatchType;

fn matcher(name: &str, value: &str) -> mimir_streamingpromql::types::Matcher {
    mimir_streamingpromql::types::Matcher {
        match_type: MatchType::RegexMatch,
        name: name.to_string(),
        value: value.to_string(),
    }
}

fn on_matching(label: &str) -> mimir_promql::VectorMatching {
    mimir_promql::VectorMatching {
        card: mimir_promql::VectorMatchCardinality::OneToOne,
        matching_labels: vec![label.to_string()],
        on: true,
        include: vec![],
        fill_values: Default::default(),
    }
}

fn ignoring_matching(labels: &[&str]) -> mimir_promql::VectorMatching {
    mimir_promql::VectorMatching {
        card: mimir_promql::VectorMatchCardinality::OneToOne,
        matching_labels: labels.iter().map(|s| (*s).to_string()).collect(),
        on: false,
        include: vec![],
        fill_values: Default::default(),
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

struct HintCase {
    is_unless: bool,
    hints: Option<Hints>,
    matching: mimir_promql::VectorMatching,
    left: Vec<mimir_tsdb::labels::Labels>,
    right: Vec<mimir_tsdb::labels::Labels>,
    expected_matchers: Vec<mimir_streamingpromql::types::Matcher>,
    expected: Vec<mimir_tsdb::labels::Labels>,
}

#[test]
fn and_unless_passes_hint_matchers_to_rhs() {
    let cases = vec![
        HintCase {
            is_unless: false,
            hints: Some(Hints {
                include: vec!["env".into()],
                exclude: vec![],
            }),
            matching: on_matching("env"),
            left: vec![
                labels(&[("env", "prod"), ("series", "left-1")]),
                labels(&[("env", "prod"), ("series", "left-2")]),
            ],
            right: vec![
                labels(&[("env", "prod"), ("series", "right-1")]),
                labels(&[("env", "staging"), ("series", "right-2")]),
            ],
            expected_matchers: vec![matcher("env", "prod")],
            expected: vec![
                labels(&[("env", "prod"), ("series", "left-1")]),
                labels(&[("env", "prod"), ("series", "left-2")]),
            ],
        },
        HintCase {
            is_unless: true,
            hints: Some(Hints {
                include: vec!["env".into()],
                exclude: vec![],
            }),
            matching: on_matching("env"),
            left: vec![
                labels(&[("env", "prod"), ("series", "left-1")]),
                labels(&[("env", "staging"), ("series", "left-2")]),
            ],
            right: vec![
                labels(&[("env", "prod"), ("series", "right-1")]),
                labels(&[("env", "dev"), ("series", "right-2")]),
            ],
            expected_matchers: vec![matcher("env", "prod|staging")],
            expected: vec![
                labels(&[("env", "prod"), ("series", "left-1")]),
                labels(&[("env", "staging"), ("series", "left-2")]),
            ],
        },
        HintCase {
            is_unless: false,
            hints: None,
            matching: on_matching("env"),
            left: vec![labels(&[("env", "prod"), ("series", "left-1")])],
            right: vec![labels(&[("env", "prod"), ("series", "right-1")])],
            expected_matchers: vec![],
            expected: vec![labels(&[("env", "prod"), ("series", "left-1")])],
        },
        HintCase {
            is_unless: true,
            hints: None,
            matching: on_matching("env"),
            left: vec![
                labels(&[("env", "prod"), ("series", "left-1")]),
                labels(&[("env", "staging"), ("series", "left-2")]),
            ],
            right: vec![labels(&[("env", "prod"), ("series", "right-1")])],
            expected_matchers: vec![],
            expected: vec![
                labels(&[("env", "prod"), ("series", "left-1")]),
                labels(&[("env", "staging"), ("series", "left-2")]),
            ],
        },
    ];
    for case in cases {
        let tracker = tracker();
        let (left, _) = recording(case.left.clone(), vec![], tracker.clone());
        let (right, right_observed) = recording(
            case.right.clone(),
            vec![InstantVectorSeriesData::default(); case.right.len()],
            tracker.clone(),
        );
        let mut op = AndUnlessBinaryOperation::new(
            Box::new(left),
            Box::new(right),
            case.matching,
            tracker.clone(),
            case.is_unless,
            instant_range(0),
            PositionRange::default(),
            case.hints,
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_eq!(
            case.expected_matchers,
            right_observed
                .lock()
                .map(|o| o.matchers.clone())
                .unwrap_or_default()
        );
        assert_metadata_labels(&case.expected, &output);
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
    }
}

#[test]
fn and_unless_passes_exclude_hint_matchers_to_rhs() {
    let cases = vec![
        (
            false,
            ignoring_matching(&["foo"]),
            Hints {
                include: vec![],
                exclude: vec!["foo".into()],
            },
            vec![
                labels(&[("env", "prod"), ("foo", "bar"), ("region", "us-east")]),
                labels(&[("env", "prod"), ("foo", "baz"), ("region", "eu-west")]),
            ],
            vec![
                labels(&[("env", "prod"), ("foo", "x"), ("region", "us-east")]),
                labels(&[("env", "prod"), ("foo", "y"), ("region", "eu-west")]),
                labels(&[("env", "staging"), ("foo", "z"), ("region", "us-east")]),
            ],
            vec![matcher("env", "prod"), matcher("region", "eu-west|us-east")],
            vec![
                labels(&[("env", "prod"), ("foo", "bar"), ("region", "us-east")]),
                labels(&[("env", "prod"), ("foo", "baz"), ("region", "eu-west")]),
            ],
        ),
        (
            true,
            ignoring_matching(&["foo"]),
            Hints {
                include: vec![],
                exclude: vec!["foo".into()],
            },
            vec![
                labels(&[("env", "prod"), ("foo", "bar"), ("region", "us-east")]),
                labels(&[("env", "staging"), ("foo", "baz"), ("region", "eu-west")]),
            ],
            vec![
                labels(&[("env", "prod"), ("foo", "x"), ("region", "us-east")]),
                labels(&[("env", "dev"), ("foo", "y"), ("region", "us-east")]),
            ],
            vec![
                matcher("env", "prod|staging"),
                matcher("region", "eu-west|us-east"),
            ],
            vec![
                labels(&[("env", "prod"), ("foo", "bar"), ("region", "us-east")]),
                labels(&[("env", "staging"), ("foo", "baz"), ("region", "eu-west")]),
            ],
        ),
        (
            false,
            ignoring_matching(&[]),
            Hints::default(),
            vec![labels(&[("env", "prod"), ("region", "us-east")])],
            vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "staging"), ("region", "us-east")]),
            ],
            vec![matcher("env", "prod"), matcher("region", "us-east")],
            vec![labels(&[("env", "prod"), ("region", "us-east")])],
        ),
        (
            false,
            ignoring_matching(&[]),
            Hints::default(),
            vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "prod")]),
            ],
            vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "prod")]),
            ],
            vec![matcher("env", "prod"), matcher("region", "|us-east")],
            vec![
                labels(&[("env", "prod"), ("region", "us-east")]),
                labels(&[("env", "prod")]),
            ],
        ),
    ];
    for (is_unless, matching, hints, left_series, right_series, expected_matchers, expected) in
        cases
    {
        let tracker = tracker();
        let (left, _) = recording(left_series, vec![], tracker.clone());
        let (right, right_observed) = recording(
            right_series.clone(),
            vec![InstantVectorSeriesData::default(); right_series.len()],
            tracker.clone(),
        );
        let mut op = AndUnlessBinaryOperation::new(
            Box::new(left),
            Box::new(right),
            matching,
            tracker.clone(),
            is_unless,
            instant_range(0),
            PositionRange::default(),
            Some(hints),
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_eq!(
            expected_matchers,
            right_observed
                .lock()
                .map(|o| o.matchers.clone())
                .unwrap_or_default()
        );
        assert_metadata_labels(&expected, &output);
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
    }
}

#[test]
fn and_unless_calls_finished_reading_on_inner_operators_as_soon_as_possible() {
    let tracker = tracker();
    let (left, left_observed) = recording(
        vec![
            labels(&[("group", "1"), ("series", "left-1")]),
            labels(&[("group", "1"), ("series", "left-2")]),
            labels(&[("group", "2"), ("series", "left-3")]),
        ],
        vec![InstantVectorSeriesData::default(); 3],
        tracker.clone(),
    );
    let (right, right_observed) = recording(
        vec![
            labels(&[("group", "1"), ("series", "right-1")]),
            labels(&[("group", "1"), ("series", "right-2")]),
            labels(&[("group", "2"), ("series", "right-3")]),
        ],
        vec![InstantVectorSeriesData::default(); 3],
        tracker.clone(),
    );
    let mut op = AndUnlessBinaryOperation::new(
        Box::new(left),
        Box::new(right),
        on_matching("group"),
        tracker.clone(),
        false,
        instant_range(0),
        PositionRange::default(),
        None,
    );
    let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
    assert_eq!(3, output.len());
    assert!(!left_observed
        .lock()
        .map(|o| o.finished_reading)
        .unwrap_or(false));
    assert!(!right_observed
        .lock()
        .map(|o| o.finished_reading)
        .unwrap_or(false));
    for _ in 0..output.len() {
        release_data(op.next_series().expect("output"), &tracker);
    }
    assert!(left_observed
        .lock()
        .map(|o| o.finished_reading)
        .unwrap_or(false));
    assert!(right_observed
        .lock()
        .map(|o| o.finished_reading)
        .unwrap_or(false));
    assert!(op.next_series().is_err());
    release_metadata(output, &tracker);
    assert!(op.finished_reading().is_ok());
    op.close();
    assert!(left_observed.lock().map(|o| o.closed).unwrap_or(false));
    assert!(right_observed.lock().map(|o| o.closed).unwrap_or(false));
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}

#[test]
fn and_unless_releases_intermediate_state_if_closed_early() {
    for read_series in 0..3 {
        let tracker = tracker();
        let (left, _) = recording(
            vec![
                labels(&[("group", "1"), ("series", "left-1")]),
                labels(&[("group", "1"), ("series", "left-2")]),
                labels(&[("group", "2"), ("series", "left-3")]),
            ],
            vec![InstantVectorSeriesData::default(); 3],
            tracker.clone(),
        );
        let (right, _) = recording(
            vec![
                labels(&[("group", "1"), ("series", "right-1")]),
                labels(&[("group", "1"), ("series", "right-2")]),
            ],
            vec![InstantVectorSeriesData::default(); 2],
            tracker.clone(),
        );
        let mut op = AndUnlessBinaryOperation::new(
            Box::new(left),
            Box::new(right),
            on_matching("group"),
            tracker.clone(),
            false,
            instant_range(0),
            PositionRange::default(),
            None,
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        for _ in 0..read_series {
            release_data(op.next_series().expect("output"), &tracker);
        }
        release_metadata(output, &tracker);
        assert!(op.finished_reading().is_ok());
        op.close();
        assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
    }
}

#[test]
fn and_unless_metadata_type_is_used() {
    let _: Option<SeriesMetadata> = None;
}
