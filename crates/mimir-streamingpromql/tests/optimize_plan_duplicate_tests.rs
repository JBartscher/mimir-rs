#![allow(clippy::unwrap_used)]
//! Ported from range_vector_operator_test.go.

#![allow(dead_code)]

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::test_operator::TestRangeOperator;
use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::range_vector_operator::RangeVectorDuplicationBuffer;
use mimir_streamingpromql::optimize::plan::model::{LabelMatcher, MatcherType};
use mimir_streamingpromql::types::data::{
    FPoint, HPoint, InstantVectorSeriesData, QueryTimeRange, RangeVectorStepData, SeriesMetadata,
};
use mimir_streamingpromql::types::pool::{
    get_fpoint_slice, get_hpoint_slice, put_fpoint_slice, put_hpoint_slice,
    put_series_metadata_slice,
};
use mimir_streamingpromql::types::ring::{
    FPointRingBuffer, FPointRingBufferView, HPointRingBuffer, HPointRingBufferView,
};
use mimir_tsdb::labels::Labels;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn regex(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(name, MatcherType::Regexp, value)
}

fn labels(idx: usize) -> Labels {
    Labels::from_strings(&["idx", &idx.to_string()])
}

fn metadata(series: &[Labels]) -> Vec<SeriesMetadata> {
    series
        .iter()
        .map(|labels| SeriesMetadata {
            labels: labels.clone(),
            drop_name: false,
        })
        .collect()
}

fn test_range_operator(
    series_count: usize,
    tracker: Arc<MemoryConsumptionTracker>,
) -> (TestRangeOperator, Vec<InstantVectorSeriesData>) {
    let series = (0..series_count).map(labels).collect::<Vec<_>>();
    let data = (0..series_count)
        .map(|idx| InstantVectorSeriesData {
            floats: vec![FPoint {
                t: 60_000,
                f: idx as f64,
            }],
            histograms: Vec::new(),
        })
        .collect::<Vec<_>>();
    (
        TestRangeOperator::new(
            series,
            vec![false; series_count],
            data.clone(),
            60_000,
            tracker,
        ),
        data,
    )
}

fn release_metadata(mut metadata: Vec<SeriesMetadata>, tracker: &MemoryConsumptionTracker) {
    put_series_metadata_slice(&mut metadata, tracker);
}

fn assert_no_memory(tracker: &MemoryConsumptionTracker) {
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes(),
        "{}",
        tracker.describe_current_memory_consumption()
    );
}

fn copied_floats(view: &Option<FPointRingBufferView>) -> Vec<FPoint> {
    view.as_ref()
        .map(|view| view.copy_points_untracked().unwrap())
        .unwrap_or_default()
}

fn copied_histograms(view: &Option<HPointRingBufferView>) -> Vec<HPoint> {
    view.as_ref()
        .map(|view| view.copy_points_untracked().unwrap())
        .unwrap_or_default()
}

fn assert_step_data(
    expected: &InstantVectorSeriesData,
    actual: &RangeVectorStepData,
    _tracker: &MemoryConsumptionTracker,
) {
    assert_eq!(expected.floats, copied_floats(&actual.floats));
    assert_eq!(expected.histograms, copied_histograms(&actual.histograms));
}

fn hpoint(t: i64, count: f64) -> HPoint {
    HPoint {
        t,
        h: Some(Arc::new(mimir_tsdb::chunkenc::FloatHistogram {
            count,
            ..Default::default()
        })),
    }
}

fn pooled_hpoints(values: &[(i64, f64)], tracker: &MemoryConsumptionTracker) -> Vec<HPoint> {
    let mut points = get_hpoint_slice(values.len(), tracker).unwrap();
    for (t, count) in values {
        points.push(hpoint(*t, *count));
    }
    points
}

fn pooled_fpoints(values: &[(i64, f64)], tracker: &MemoryConsumptionTracker) -> Vec<FPoint> {
    let mut points = get_fpoint_slice(values.len(), tracker).unwrap();
    for (t, f) in values {
        points.push(FPoint { t: *t, f: *f });
    }
    points
}

fn release_instant(mut data: InstantVectorSeriesData, tracker: &MemoryConsumptionTracker) {
    for point in &mut data.histograms {
        point.h = None;
    }
    put_fpoint_slice(&mut data.floats, tracker);
    put_hpoint_slice(&mut data.histograms, tracker);
}

struct OwnedFloatView {
    _buffer: Box<FPointRingBuffer>,
    view: FPointRingBufferView,
}

impl OwnedFloatView {
    fn new(points: Vec<FPoint>, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        let mut buffer = Box::new(FPointRingBuffer::new(Arc::new(
            MemoryConsumptionTracker::unlimited(),
        )));
        buffer.use_points(points, &tracker).unwrap();
        let view = buffer.view_all(None);
        Self {
            _buffer: buffer,
            view,
        }
    }

    fn view(&self) -> FPointRingBufferView {
        self.view.clone()
    }
}

struct OwnedHistogramView {
    _buffer: Box<HPointRingBuffer>,
    view: HPointRingBufferView,
}

impl OwnedHistogramView {
    fn new(points: Vec<HPoint>, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        let mut buffer = Box::new(HPointRingBuffer::new(Arc::new(
            MemoryConsumptionTracker::unlimited(),
        )));
        buffer.use_points(points, &tracker).unwrap();
        let view = buffer.view_all(None);
        Self {
            _buffer: buffer,
            view,
        }
    }

    fn view(&self) -> HPointRingBufferView {
        self.view.clone()
    }
}

fn step(
    floats: Option<FPointRingBufferView>,
    histograms: Option<HPointRingBufferView>,
    step_t: i64,
    range_start: i64,
    range_end: i64,
    anchored: bool,
    smoothed: bool,
) -> RangeVectorStepData {
    RangeVectorStepData {
        floats,
        histograms,
        mixed_in_extended_range: false,
        step_t,
        range_start,
        range_end,
        anchored,
        smoothed,
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Buffering_NoFiltering
#[test]
fn test_range_vector_operator_buffering_no_filtering() {
    let tracker = tracker();
    let (inner, expected) = test_range_operator(6, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    release_metadata(consumer2.series_metadata(&[]).unwrap(), &tracker);

    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[0], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());
    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    assert_eq!(2, buffer.buffer_size());

    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[0], &d, &tracker);
    assert_eq!(2, buffer.buffer_size());
    consumer2.next_series().unwrap();
    assert_eq!(1, buffer.buffer_size());
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[2], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[3], &d, &tracker);
    assert_eq!(2, buffer.buffer_size());

    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[2], &d, &tracker);
    assert_eq!(2, buffer.buffer_size());
    consumer2.next_series().unwrap();
    assert_eq!(1, buffer.buffer_size());
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[4], &d, &tracker);
    assert_eq!(2, buffer.buffer_size());
    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[3], &d, &tracker);
    assert_eq!(2, buffer.buffer_size());
    consumer1.finished_reading().unwrap();
    assert_eq!(0, buffer.buffer_size());
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[5], &d, &tracker);
    assert_eq!(0, buffer.buffer_size());
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Buffering_Filtering_AllConsumersOpen
#[test]
fn test_range_vector_operator_buffering_filtering_all_consumers_open() {
    let tracker = tracker();
    let (inner, expected) = test_range_operator(6, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "1|2|5")], 0);
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    release_metadata(consumer2.series_metadata(&[]).unwrap(), &tracker);

    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[0], &d, &tracker);
    assert_eq!(0, buffer.buffer_size());
    assert_eq!(0, buffer.buffer_capacity());
    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());

    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());
    consumer2.next_series().unwrap();
    assert_eq!(0, buffer.buffer_size());
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[2], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[5], &d, &tracker);
    assert_eq!(4, buffer.buffer_size());

    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[2], &d, &tracker);
    assert_eq!(4, buffer.buffer_size());
    consumer1.finished_reading().unwrap();
    assert_eq!(0, buffer.buffer_size());
    consumer2.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Buffering_Filtering_IteratingBeforeCallingSeriesMetadataOnAllConsumers
#[test]
fn test_range_vector_operator_buffering_filtering_iterating_before_calling_series_metadata_on_all_consumers(
) {
    let tracker = tracker();
    let (inner, expected) = test_range_operator(6, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "1|2|5")], 0);
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[0], &d, &tracker);
    assert_eq!(0, buffer.buffer_size());
    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());

    let metadata2 = consumer2.series_metadata(&[]).unwrap();
    assert_eq!(3, metadata2.len());
    release_metadata(metadata2, &tracker);
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[2], &d, &tracker);
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[5], &d, &tracker);
    assert_eq!(4, buffer.buffer_size());
    consumer1.next_series().unwrap();
    let d = consumer1.next_step_samples().unwrap();
    assert_step_data(&expected[2], &d, &tracker);
    assert_eq!(4, buffer.buffer_size());
    consumer1.finished_reading().unwrap();
    assert_eq!(0, buffer.buffer_size());
    consumer2.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}
// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Buffering_Filtering_DoesNotBufferForConsumerFinishedReading
#[test]
fn test_range_vector_operator_buffering_filtering_does_not_buffer_for_consumer_finished_reading() {
    let tracker = tracker();
    let (inner, expected) = test_range_operator(6, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "1|2|5")], 0);
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    release_metadata(consumer2.series_metadata(&[]).unwrap(), &tracker);

    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    assert_eq!(2, buffer.buffer_size());
    consumer1.finished_reading().unwrap();
    assert_eq!(0, buffer.buffer_size());
    consumer1.close();

    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[2], &d, &tracker);
    assert_eq!(0, buffer.buffer_size());
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[5], &d, &tracker);
    assert_eq!(0, buffer.buffer_size());
    consumer2.finished_reading().unwrap();
    consumer1.finished_reading().unwrap();
    consumer2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Buffering_Filtering_DoesNotBufferUnnecessarilyForLaggingConsumer
#[test]
fn test_range_vector_operator_buffering_filtering_does_not_buffer_unnecessarily_for_lagging_consumer(
) {
    let tracker = tracker();
    let (inner, expected) = test_range_operator(3, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let mut consumer1 = buffer.add_consumer();
    consumer1.set_filters(vec![regex("idx", "0")], 0);
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "1|2")], 1);
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    release_metadata(consumer2.series_metadata(&[]).unwrap(), &tracker);

    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[2], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());
    consumer1.finished_reading().unwrap();
    assert_eq!(0, buffer.buffer_size());
    consumer1.close();
    consumer2.finished_reading().unwrap();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Buffering_NonContiguousSeries
#[test]
fn test_range_vector_operator_buffering_non_contiguous_series() {
    let tracker = tracker();
    let (inner, expected) = test_range_operator(4, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "0")], 0);
    let mut consumer3 = buffer.add_consumer();
    consumer3.set_filters(vec![regex("idx", "1|3")], 1);
    for consumer in [&consumer1, &consumer2, &consumer3] {
        release_metadata(consumer.series_metadata(&[]).unwrap(), &tracker);
    }

    for idx in 0..4 {
        consumer1.next_series().unwrap();
        let d = consumer1.next_step_samples().unwrap();
        assert_step_data(&expected[idx], &d, &tracker);
        assert_eq!(
            [1, 2, 2, 3][idx],
            buffer.buffer_size(),
            "after series {idx}"
        );
    }
    consumer1.finished_reading().unwrap();
    consumer1.close();

    consumer3.next_series().unwrap();
    let d = consumer3.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    assert_eq!(3, buffer.buffer_size());
    consumer3.next_series().unwrap();
    let d = consumer3.next_step_samples().unwrap();
    assert_step_data(&expected[3], &d, &tracker);
    assert_eq!(3, buffer.buffer_size());
    consumer3.finished_reading().unwrap();
    consumer3.close();
    assert_eq!(1, buffer.buffer_size());

    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[0], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());
    consumer2.finished_reading().unwrap();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_Filtering_SingleConsumer
#[test]
fn test_range_vector_operator_filtering_single_consumer() {
    let tracker = tracker();
    let (inner, expected) = test_range_operator(6, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let mut consumer = buffer.add_consumer();
    consumer.set_filters(vec![regex("idx", "1|2|5")], 0);
    let metadata = consumer.series_metadata(&[]).unwrap();
    assert_eq!(3, metadata.len());
    release_metadata(metadata, &tracker);
    for idx in [1, 2, 5] {
        consumer.next_series().unwrap();
        let d = consumer.next_step_samples().unwrap();
        assert_step_data(&expected[idx], &d, &tracker);
        assert_eq!(0, buffer.buffer_size());
    }
    consumer.finished_reading().unwrap();
    consumer.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_FinishedReadingCalledWithBufferedData_NoFiltering
#[test]
fn test_range_vector_operator_finished_reading_called_with_buffered_data_no_filtering() {
    let tracker = tracker();
    let (inner, expected) = test_range_operator(3, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    release_metadata(consumer2.series_metadata(&[]).unwrap(), &tracker);
    for (idx, expected) in expected.iter().enumerate() {
        consumer1.next_series().unwrap();
        let d = consumer1.next_step_samples().unwrap();
        assert_step_data(expected, &d, &tracker);
        assert_eq!(idx + 1, buffer.buffer_size());
    }
    consumer1.finished_reading().unwrap();
    assert_eq!(3, buffer.buffer_size());
    consumer2.next_series().unwrap();
    let d = consumer2.next_step_samples().unwrap();
    assert_step_data(&expected[0], &d, &tracker);
    assert_eq!(3, buffer.buffer_size());
    consumer2.finished_reading().unwrap();
    consumer1.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/range_vector_operator_test.go::TestRangeVectorOperator_FinishedReadingCalledWithBufferedData_Filtering
#[test]
fn test_range_vector_operator_finished_reading_called_with_buffered_data_filtering() {
    let tracker = tracker();
    let (inner, expected) = test_range_operator(3, Arc::clone(&tracker));
    let buffer = RangeVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "0|2")], 0);
    let mut consumer3 = buffer.add_consumer();
    consumer3.set_filters(vec![regex("idx", "1")], 1);
    for consumer in [&consumer1, &consumer2, &consumer3] {
        release_metadata(consumer.series_metadata(&[]).unwrap(), &tracker);
    }
    for (idx, expected) in expected.iter().enumerate() {
        consumer1.next_series().unwrap();
        let d = consumer1.next_step_samples().unwrap();
        assert_step_data(expected, &d, &tracker);
        assert_eq!(idx + 1, buffer.buffer_size());
    }
    consumer2.finished_reading().unwrap();
    assert_eq!(1, buffer.buffer_size());
    consumer3.next_series().unwrap();
    let d = consumer3.next_step_samples().unwrap();
    assert_step_data(&expected[1], &d, &tracker);
    assert_eq!(1, buffer.buffer_size());
    consumer3.finished_reading().unwrap();
    assert_eq!(0, buffer.buffer_size());
    consumer1.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    consumer3.close();
    assert_no_memory(&tracker);
}
