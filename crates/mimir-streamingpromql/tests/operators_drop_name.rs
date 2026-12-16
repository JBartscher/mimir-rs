#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/drop_name_test.go::TestDropName

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::drop_name::{DropNameInstant, DropNameRange};
use mimir_streamingpromql::operators::test_operator::{TestOperator, TestRangeOperator};
use mimir_streamingpromql::types::{
    FPoint, InstantVectorOperator, InstantVectorSeriesData, RangeVectorOperator, SeriesMetadata,
    SeriesOperator,
};

fn assert_data_eq(actual: &[InstantVectorSeriesData], expected: &[InstantVectorSeriesData]) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.floats, expected.floats);
        assert_eq!(actual.histograms, expected.histograms);
    }
}
use mimir_tsdb::labels::{Labels, METRIC_NAME};

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn input_series() -> Vec<Labels> {
    vec![
        Labels::from_pairs([(METRIC_NAME, "metric"), ("foo", "1")]),
        Labels::from_pairs([(METRIC_NAME, "metric"), ("foo", "2")]),
        Labels::from_pairs([(METRIC_NAME, "metric"), ("foo", "3")]),
    ]
}

fn input_data() -> Vec<InstantVectorSeriesData> {
    vec![
        InstantVectorSeriesData {
            floats: vec![FPoint::new(1, 1.0)],
            histograms: Vec::new(),
        },
        InstantVectorSeriesData {
            floats: vec![FPoint::new(1, 11.0)],
            histograms: Vec::new(),
        },
        InstantVectorSeriesData {
            floats: vec![FPoint::new(1, 21.0)],
            histograms: Vec::new(),
        },
    ]
}

fn expected_metadata() -> Vec<SeriesMetadata> {
    vec![
        SeriesMetadata {
            labels: Labels::from_pairs([("foo", "1")]),
            drop_name: false,
        },
        SeriesMetadata {
            labels: Labels::from_pairs([(METRIC_NAME, "metric"), ("foo", "2")]),
            drop_name: false,
        },
        SeriesMetadata {
            labels: Labels::from_pairs([("foo", "3")]),
            drop_name: false,
        },
    ]
}

#[test]
fn drop_name_instant_vector() {
    let tracker = tracker();
    let mut inner = TestOperator::new(input_series(), input_data(), Arc::clone(&tracker));
    inner.drop_name = vec![true, false, true];
    let mut operator = DropNameInstant::new(Box::new(inner), Arc::clone(&tracker));
    let metadata = operator
        .series_metadata(&[], tracker)
        .expect("metadata succeeds");
    assert_eq!(metadata, expected_metadata());

    let mut data = Vec::new();
    while let Ok(series) = operator.next_series() {
        data.push(series);
    }
    assert_data_eq(&data, &input_data());
}

#[test]
fn drop_name_range_vector() {
    let tracker = tracker();
    let inner = TestRangeOperator::new(
        input_series(),
        vec![true, false, true],
        input_data(),
        1,
        Arc::clone(&tracker),
    );
    let mut operator = DropNameRange::new(Box::new(inner), Arc::clone(&tracker));
    let metadata = operator
        .series_metadata(&[], tracker)
        .expect("metadata succeeds");
    assert_eq!(metadata, expected_metadata());

    let mut data = Vec::new();
    while operator.next_series().is_ok() {
        while let Ok(step) = operator.next_step_samples() {
            data.push(mimir_streamingpromql::types::InstantVectorSeriesData {
                floats: step
                    .floats
                    .as_ref()
                    .map(|view| view.copy_points_untracked().unwrap())
                    .unwrap_or_default(),
                histograms: step
                    .histograms
                    .as_ref()
                    .map(|view| view.copy_points_untracked().unwrap())
                    .unwrap_or_default(),
            });
        }
    }
    assert_data_eq(&data, &input_data());
}
