#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/operator_buffer_test.go::TestInstantVectorOperatorBuffer_BufferingSubsetOfInputSeries
// Upstream: pkg/streamingpromql/operators/operator_buffer_test.go::TestInstantVectorOperatorBuffer_BufferingAllInputSeries
// Upstream: pkg/streamingpromql/operators/operator_buffer_test.go::TestInstantVectorOperatorBuffer_FinishedReadingReleasesBufferedData

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::operator_buffer::InstantVectorOperatorBuffer;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::pool::{
    get_fpoint_slice, get_hpoint_slice, put_fpoint_slice, put_hpoint_slice,
};
use mimir_streamingpromql::types::{FPoint, InstantVectorSeriesData};

fn assert_data_eq(actual: &[InstantVectorSeriesData], expected: &[InstantVectorSeriesData]) {
    assert_eq!(actual.len(), expected.len());
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.floats, expected.floats);
        assert_eq!(actual.histograms, expected.histograms);
    }
}
use mimir_tsdb::labels::Labels;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn data(value: f64) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: vec![FPoint::new(0, value)],
        histograms: Vec::new(),
    }
}

fn tracked_data(value: f64, tracker: &MemoryConsumptionTracker) -> InstantVectorSeriesData {
    let mut floats = get_fpoint_slice(1, tracker).expect("float points");
    floats.push(FPoint::new(0, value));
    let histograms = get_hpoint_slice(0, tracker).expect("histogram points");
    InstantVectorSeriesData { floats, histograms }
}

fn release_results(results: Vec<InstantVectorSeriesData>, tracker: &MemoryConsumptionTracker) {
    for data in results {
        let mut floats = data.floats;
        let mut histograms = data.histograms;
        put_fpoint_slice(&mut floats, tracker);
        put_hpoint_slice(&mut histograms, tracker);
    }
}

fn series(count: usize) -> Vec<Labels> {
    (0..count)
        .map(|index| Labels::from_pairs([("series", index.to_string().as_str())]))
        .collect()
}

#[test]
fn buffers_subset_of_input_series() {
    let tracker = tracker();
    let expected: Vec<_> = (0..7).map(|index| data(index as f64)).collect();
    let inner_data = (0..7)
        .map(|index| tracked_data(index as f64, &tracker))
        .collect();
    let inner = TestOperator::new(series(7), inner_data, Arc::clone(&tracker));
    let mut buffer = InstantVectorOperatorBuffer::new(
        Box::new(inner),
        Some(vec![true, false, true, true, true]),
        4,
        Arc::clone(&tracker),
    );

    let first = buffer.get_series(&[0]).expect("first series");
    assert_data_eq(&first, &[expected[0].clone()]);
    release_results(first, &tracker);
    assert_eq!(buffer.buffered_series_count(), 0);

    let second = buffer.get_series(&[2]).expect("second series");
    assert_data_eq(&second, &[expected[2].clone()]);
    release_results(second, &tracker);
    assert_eq!(buffer.buffered_series_count(), 0);

    let fourth = buffer.get_series(&[4]).expect("fourth series");
    assert_data_eq(&fourth, &[expected[4].clone()]);
    release_results(fourth, &tracker);
    assert_eq!(buffer.buffered_series_count(), 1);
    let third = buffer.get_series(&[3]).expect("third series");
    assert_data_eq(&third, &[expected[3].clone()]);
    release_results(third, &tracker);
    assert_eq!(buffer.buffered_series_count(), 0);

    let last = buffer.get_series(&[5, 6]).expect("last series");
    assert_data_eq(&last, &[expected[5].clone(), expected[6].clone()]);
    release_results(last, &tracker);
    buffer.finished_reading();
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}

#[test]
fn buffers_all_input_series() {
    let tracker = tracker();
    let expected: Vec<_> = (0..5).map(|index| data(index as f64)).collect();
    let inner_data = (0..5)
        .map(|index| tracked_data(index as f64, &tracker))
        .collect();
    let inner = TestOperator::new(series(5), inner_data, Arc::clone(&tracker));
    let mut buffer =
        InstantVectorOperatorBuffer::new(Box::new(inner), None, 4, Arc::clone(&tracker));

    let fifth = buffer.get_series(&[4]).expect("fifth series");
    assert_data_eq(&fifth, &[expected[4].clone()]);
    release_results(fifth, &tracker);
    assert_eq!(buffer.buffered_series_count(), 4);
    let earlier = buffer.get_series(&[0, 1, 2, 3]).expect("earlier series");
    assert_data_eq(&earlier, &expected[..4]);
    release_results(earlier, &tracker);
    assert_eq!(buffer.buffered_series_count(), 0);
    buffer.finished_reading();
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}

#[test]
fn finished_reading_releases_buffered_data() {
    let tracker = tracker();
    let expected: Vec<_> = (0..2).map(|index| data(index as f64)).collect();
    let inner_data = (0..2)
        .map(|index| tracked_data(index as f64, &tracker))
        .collect();
    let inner = TestOperator::new(series(2), inner_data, Arc::clone(&tracker));
    let mut buffer =
        InstantVectorOperatorBuffer::new(Box::new(inner), None, 1, Arc::clone(&tracker));
    let second = buffer.get_series(&[1]).expect("second series");
    assert_data_eq(&second, &[expected[1].clone()]);
    release_results(second, &tracker);
    assert_eq!(buffer.buffered_series_count(), 1);
    buffer.finished_reading();
    assert_eq!(buffer.buffered_series_count(), 0);
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}
