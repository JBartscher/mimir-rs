#![allow(clippy::unwrap_used)]
//! Ported from instant_vector_operator_test.go and scalar_operator_test.go.

#![allow(dead_code)]

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::instant_vector_operator::InstantVectorDuplicationBuffer;
use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::scalar_operator::ScalarDuplicationBuffer;
use mimir_streamingpromql::optimize::plan::model::{LabelMatcher, MatcherType};
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::data::{
    FPoint, HPoint, InstantVectorSeriesData, QueryTimeRange, ScalarData, SeriesMetadata,
};
use mimir_streamingpromql::types::operator::{
    Error, InstantVectorOperator, Operator, PrepareParams, ScalarOperator, SeriesOperator,
};
use mimir_streamingpromql::types::pool::{
    get_fpoint_slice, get_hpoint_slice, get_series_metadata_slice, put_fpoint_slice,
    put_hpoint_slice, put_series_metadata_slice, LabelsMemoryAccounting,
};
use mimir_streamingpromql::types::stats::OperatorEvaluationStats;
use mimir_streamingpromql::types::Annotations;
use mimir_streamingpromql::testutils::labels_to_series_metadata;
use mimir_tsdb::labels::Labels;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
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

fn pooled_metadata(series: &[Labels], tracker: &MemoryConsumptionTracker) -> Vec<SeriesMetadata> {
    let mut metadata = get_series_metadata_slice(series.len(), tracker).unwrap();
    for labels in series {
        tracker
            .increase_memory_consumption_for_labels_compat(labels)
            .unwrap();
        metadata.push(SeriesMetadata {
            labels: labels.clone(),
            drop_name: false,
        });
    }
    metadata
}

fn test_operator(
    series_count: usize,
    tracker: Arc<MemoryConsumptionTracker>,
) -> (TestOperator, Vec<InstantVectorSeriesData>) {
    let series = (0..series_count)
        .map(|idx| Labels::from_strings(&["idx", &idx.to_string()]))
        .collect::<Vec<_>>();
    let mut data = Vec::new();
    let mut expected = Vec::new();
    for idx in 0..series_count {
        let mut floats = get_fpoint_slice(1, &tracker).unwrap();
        floats.push(FPoint {
            t: 0,
            f: idx as f64,
        });
        data.push(InstantVectorSeriesData {
            floats,
            histograms: Vec::new(),
        });
        expected.push(InstantVectorSeriesData {
            floats: vec![FPoint {
                t: 0,
                f: idx as f64,
            }],
            histograms: Vec::new(),
        });
    }
    (TestOperator::new(series, data, tracker), expected)
}

fn regex(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(name, MatcherType::Regexp, value)
}

fn release_instant(mut data: InstantVectorSeriesData, tracker: &MemoryConsumptionTracker) {
    for point in &mut data.histograms {
        point.h = None;
    }
    put_fpoint_slice(&mut data.floats, tracker);
    put_hpoint_slice(&mut data.histograms, tracker);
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

fn empty() -> InstantVectorSeriesData {
    InstantVectorSeriesData::default()
}

fn assert_instant_eq(expected: &InstantVectorSeriesData, actual: &InstantVectorSeriesData) {
    assert_eq!(expected.floats, actual.floats);
    assert_eq!(expected.histograms, actual.histograms);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_Buffering_NoFiltering
#[test]
fn test_instant_vector_operator_buffering_no_filtering() {
    let tracker = tracker();
    let (inner, expected) = test_operator(6, Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    let metadata1 = consumer1.series_metadata(&[]).unwrap();
    let metadata2 = consumer2.series_metadata(&[]).unwrap();
    let expected_metadata = labels_to_series_metadata(
        &(0..6)
            .map(|idx| Labels::from_strings(&["idx", &idx.to_string()]))
            .collect::<Vec<_>>(),
    );
    assert_eq!(expected_metadata, metadata1);
    assert_eq!(expected_metadata, metadata2);
    release_metadata(metadata1, &tracker);
    release_metadata(metadata2, &tracker);

    let d = consumer1.next_series().unwrap();
    assert_instant_eq(&expected[0], &d);
    assert_eq!(1, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer1.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(2, buffer.buffer_size());
    release_instant(d, &tracker);

    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[0], &d);
    assert_eq!(1, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(0, buffer.buffer_size());
    release_instant(d, &tracker);
    for (offset, expected) in expected[2..5].iter().enumerate() {
        let expected_idx = offset + 2;
        let d = consumer2.next_series().unwrap();
        assert_instant_eq(expected, &d);
        assert_eq!(expected_idx - 1, buffer.buffer_size());
        release_instant(d, &tracker);
    }

    let d = consumer1.next_series().unwrap();
    assert_instant_eq(&expected[2], &d);
    assert_eq!(2, buffer.buffer_size());
    release_instant(d, &tracker);
    consumer1.close();
    assert_eq!(0, buffer.buffer_size());

    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[5], &d);
    assert_eq!(0, buffer.buffer_size());
    release_instant(d, &tracker);

    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_Buffering_Filtering_AllConsumersOpen
#[test]
fn test_instant_vector_operator_buffering_filtering_all_consumers_open() {
    let tracker = tracker();
    let (inner, expected) = test_operator(6, Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "1|2|5")], 0);
    let metadata1 = consumer1.series_metadata(&[]).unwrap();
    let metadata2 = consumer2.series_metadata(&[]).unwrap();
    assert_eq!(6, metadata1.len());
    assert_eq!(3, metadata2.len());
    assert_eq!(1, metadata2[0].labels.get("idx").parse::<usize>().unwrap());
    release_metadata(metadata1, &tracker);
    release_metadata(metadata2, &tracker);

    let d = consumer1.next_series().unwrap();
    assert_instant_eq(&expected[0], &d);
    assert_eq!(0, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer1.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(1, buffer.buffer_size());
    release_instant(d, &tracker);

    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(0, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[2], &d);
    assert_eq!(1, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[5], &d);
    assert_eq!(4, buffer.buffer_size());
    release_instant(d, &tracker);

    let d = consumer1.next_series().unwrap();
    assert_instant_eq(&expected[2], &d);
    assert_eq!(3, buffer.buffer_size());
    release_instant(d, &tracker);
    consumer1.close();
    assert_eq!(0, buffer.buffer_size());
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}
// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_Buffering_Filtering_IteratingBeforeCallingSeriesMetadataOnAllConsumers
#[test]
fn test_instant_vector_operator_buffering_filtering_iterating_before_calling_series_metadata_on_all_consumers(
) {
    let tracker = tracker();
    let (inner, expected) = test_operator(6, Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "1|2|5")], 0);

    let metadata1 = consumer1.series_metadata(&[]).unwrap();
    assert_eq!(6, metadata1.len());
    release_metadata(metadata1, &tracker);
    let d = consumer1.next_series().unwrap();
    assert_instant_eq(&expected[0], &d);
    assert_eq!(0, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer1.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(1, buffer.buffer_size());
    release_instant(d, &tracker);

    let metadata2 = consumer2.series_metadata(&[]).unwrap();
    assert_eq!(3, metadata2.len());
    release_metadata(metadata2, &tracker);
    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(0, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[2], &d);
    assert_eq!(1, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[5], &d);
    assert_eq!(4, buffer.buffer_size());
    release_instant(d, &tracker);

    consumer1.close();
    assert_eq!(0, buffer.buffer_size());
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_Buffering_Filtering_DoesNotBufferForConsumerFinishedReading
#[test]
fn test_instant_vector_operator_buffering_filtering_does_not_buffer_for_consumer_finished_reading()
{
    let tracker = tracker();
    let (inner, expected) = test_operator(6, Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "1|2|5")], 0);
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    release_metadata(consumer2.series_metadata(&[]).unwrap(), &tracker);

    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(2, buffer.buffer_size());
    release_instant(d, &tracker);
    consumer1.finished_reading().unwrap();
    assert_eq!(0, buffer.buffer_size());
    consumer1.close();

    for idx in [2, 5] {
        let d = consumer2.next_series().unwrap();
        assert_instant_eq(&expected[idx], &d);
        assert_eq!(0, buffer.buffer_size());
        release_instant(d, &tracker);
    }
    consumer2.finished_reading().unwrap();
    consumer2.close();
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_Buffering_Filtering_DoesNotBufferUnnecessarilyForLaggingConsumer
#[test]
fn test_instant_vector_operator_buffering_filtering_does_not_buffer_unnecessarily_for_lagging_consumer(
) {
    let tracker = tracker();
    let (inner, expected) = test_operator(3, Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let mut consumer1 = buffer.add_consumer();
    consumer1.set_filters(vec![regex("idx", "0")], 0);
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(vec![regex("idx", "1|2")], 1);
    let metadata1 = consumer1.series_metadata(&[]).unwrap();
    let metadata2 = consumer2.series_metadata(&[]).unwrap();
    assert_eq!(1, metadata1.len());
    assert_eq!(2, metadata2.len());
    release_metadata(metadata1, &tracker);
    release_metadata(metadata2, &tracker);

    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(1, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[2], &d);
    assert_eq!(1, buffer.buffer_size());
    release_instant(d, &tracker);

    consumer1.finished_reading().unwrap();
    assert_eq!(0, buffer.buffer_size());
    consumer1.close();
    consumer2.finished_reading().unwrap();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_Buffering_NonContiguousSeries
#[test]
fn test_instant_vector_operator_buffering_non_contiguous_series() {
    let tracker = tracker();
    let (inner, expected) = test_operator(4, Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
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

    for (idx, expected) in expected.iter().enumerate().take(4) {
        let d = consumer1.next_series().unwrap();
        assert_instant_eq(expected, &d);
        assert_eq!(
            if idx >= 2 {
                2 + usize::from(idx == 3)
            } else {
                idx + 1
            },
            buffer.buffer_size()
        );
        release_instant(d, &tracker);
    }
    consumer1.finished_reading().unwrap();
    consumer1.close();

    let d = consumer3.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(3, buffer.buffer_size());
    release_instant(d, &tracker);
    let d = consumer3.next_series().unwrap();
    assert_instant_eq(&expected[3], &d);
    assert_eq!(1, buffer.buffer_size());
    release_instant(d, &tracker);
    consumer3.finished_reading().unwrap();
    consumer3.close();

    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[0], &d);
    assert_eq!(0, buffer.buffer_size());
    release_instant(d, &tracker);
    consumer2.finished_reading().unwrap();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_Filtering_SingleConsumer
#[test]
fn test_instant_vector_operator_filtering_single_consumer() {
    let tracker = tracker();
    let (inner, expected) = test_operator(6, Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let mut consumer = buffer.add_consumer();
    consumer.set_filters(vec![regex("idx", "1|2|5")], 0);
    let metadata = consumer.series_metadata(&[]).unwrap();
    assert_eq!(3, metadata.len());
    assert_eq!(1, metadata[0].labels.get("idx").parse::<usize>().unwrap());
    assert_eq!(2, metadata[1].labels.get("idx").parse::<usize>().unwrap());
    assert_eq!(5, metadata[2].labels.get("idx").parse::<usize>().unwrap());
    release_metadata(metadata, &tracker);
    for idx in [1, 2, 5] {
        let d = consumer.next_series().unwrap();
        assert_instant_eq(&expected[idx], &d);
        assert_eq!(0, buffer.buffer_size());
        release_instant(d, &tracker);
    }
    consumer.finished_reading().unwrap();
    consumer.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_FinishedReadingCalledWithBufferedData_NoFiltering
#[test]
fn test_instant_vector_operator_finished_reading_called_with_buffered_data_no_filtering() {
    let tracker = tracker();
    let (inner, expected) = test_operator(3, Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    release_metadata(consumer2.series_metadata(&[]).unwrap(), &tracker);
    for (idx, expected) in expected.iter().enumerate().take(3) {
        let d = consumer1.next_series().unwrap();
        assert_instant_eq(expected, &d);
        assert_eq!(idx + 1, buffer.buffer_size());
        release_instant(d, &tracker);
    }
    consumer1.finished_reading().unwrap();
    assert_eq!(3, buffer.buffer_size());
    let d = consumer2.next_series().unwrap();
    assert_instant_eq(&expected[0], &d);
    assert_eq!(2, buffer.buffer_size());
    release_instant(d, &tracker);
    consumer2.finished_reading().unwrap();
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_FinishedReadingCalledWithBufferedData_Filtering
#[test]
fn test_instant_vector_operator_finished_reading_called_with_buffered_data_filtering() {
    let tracker = tracker();
    let (inner, expected) = test_operator(3, Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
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
    for (idx, expected) in expected.iter().enumerate().take(3) {
        let d = consumer1.next_series().unwrap();
        assert_instant_eq(expected, &d);
        assert_eq!(idx + 1, buffer.buffer_size());
        release_instant(d, &tracker);
    }
    consumer2.finished_reading().unwrap();
    assert_eq!(1, buffer.buffer_size());
    let d = consumer3.next_series().unwrap();
    assert_instant_eq(&expected[1], &d);
    assert_eq!(0, buffer.buffer_size());
    release_instant(d, &tracker);
    consumer1.finished_reading().unwrap();
    consumer3.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    consumer3.close();
    assert_no_memory(&tracker);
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

struct FailingInstantOperator {
    series: Vec<SeriesMetadata>,
    return_error_at_series_idx: usize,
    series_read: usize,
}

impl Operator for FailingInstantOperator {
    fn expression_position(&self) -> mimir_promql::posrange::PositionRange {
        Default::default()
    }
    fn close(&mut self) {}
    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Err("not implemented".into())
    }
}

impl SeriesOperator for FailingInstantOperator {
    fn series_metadata(
        &mut self,
        _matchers: &[mimir_streamingpromql::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        Ok(std::mem::take(&mut self.series))
    }
}

impl InstantVectorOperator for FailingInstantOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.series_read >= self.return_error_at_series_idx {
            return Err("something went wrong reading data".into());
        }
        self.series_read += 1;
        Ok(InstantVectorSeriesData::default())
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_Cloning
#[test]
fn test_instant_vector_operator_cloning() {
    let tracker = tracker();
    let series = vec![Labels::from_strings(&["__name__", "test_series"])];
    let data = InstantVectorSeriesData {
        floats: pooled_fpoints(&[(0, 0.0), (1, 1.0)], &tracker),
        histograms: pooled_hpoints(&[(2, 2.0), (3, 3.0)], &tracker),
    };
    let inner = TestOperator::new(series, vec![data], Arc::clone(&tracker));
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    let metadata1 = consumer1.series_metadata(&[]).unwrap();
    let metadata2 = consumer2.series_metadata(&[]).unwrap();
    assert_eq!(metadata1, metadata2);
    assert_ne!(metadata1.as_ptr(), metadata2.as_ptr());
    release_metadata(metadata1, &tracker);
    release_metadata(metadata2, &tracker);

    let d1 = consumer1.next_series().unwrap();
    let d2 = consumer2.next_series().unwrap();
    assert_eq!(d1.floats, d2.floats);
    assert_eq!(d1.histograms, d2.histograms);
    assert_ne!(d1.floats.as_ptr(), d2.floats.as_ptr());
    assert_ne!(d1.histograms.as_ptr(), d2.histograms.as_ptr());
    assert!(!Arc::ptr_eq(
        d1.histograms[0].h.as_ref().unwrap(),
        d2.histograms[0].h.as_ref().unwrap()
    ));
    assert!(!Arc::ptr_eq(
        d1.histograms[1].h.as_ref().unwrap(),
        d2.histograms[1].h.as_ref().unwrap()
    ));
    release_instant(d1, &tracker);
    release_instant(d2, &tracker);
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_ClosingAfterFirstReadFails
#[test]
fn test_instant_vector_operator_closing_after_first_read_fails() {
    let tracker = tracker();
    let series = pooled_metadata(
        &[Labels::from_strings(&["__name__", "test_series"])],
        &tracker,
    );
    let inner = FailingInstantOperator {
        series,
        return_error_at_series_idx: 0,
        series_read: 0,
    };
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    let metadata = consumer1.series_metadata(&[]).unwrap();
    assert_eq!(1, metadata.len());
    release_metadata(metadata, &tracker);
    let error = consumer1.next_series().unwrap_err();
    assert_eq!("something went wrong reading data", error.to_string());
    consumer2.close();
    consumer1.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_ClosingAfterSubsequentReadFails
#[test]
fn test_instant_vector_operator_closing_after_subsequent_read_fails() {
    let tracker = tracker();
    let series = pooled_metadata(
        &[
            Labels::from_strings(&["__name__", "test_series_1"]),
            Labels::from_strings(&["__name__", "test_series_2"]),
        ],
        &tracker,
    );
    let inner = FailingInstantOperator {
        series,
        return_error_at_series_idx: 1,
        series_read: 0,
    };
    let buffer = InstantVectorDuplicationBuffer::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    release_metadata(consumer1.series_metadata(&[]).unwrap(), &tracker);
    assert!(consumer1.next_series().is_ok());
    assert!(consumer2.next_series().is_ok());
    let error = consumer1.next_series().unwrap_err();
    assert_eq!("something went wrong reading data", error.to_string());
    consumer2.close();
    consumer1.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/instant_vector_operator_test.go::TestInstantVectorOperator_Finalize
#[test]
fn test_instant_vector_operator_finalize() {
    let tracker = tracker();
    let time_range = QueryTimeRange::new_instant(0);
    let mut stats = OperatorEvaluationStats::new(time_range, 1, Default::default());
    for idx in 0..3 {
        stats
            .track_sample_for_instant_vector_selector(0, 1, &[idx == 2], 1)
            .unwrap();
    }
    let series = vec![
        Labels::from_strings(&["__name__", "metric", "env", "prod", "idx", "0"]),
        Labels::from_strings(&["__name__", "metric", "env", "prod", "idx", "1"]),
        Labels::from_strings(&["__name__", "metric", "env", "test", "idx", "2"]),
    ];
    let data = (1..=3)
        .map(|idx| InstantVectorSeriesData {
            floats: pooled_fpoints(&[(0, idx as f64)], &tracker),
            histograms: Vec::new(),
        })
        .collect();
    let mut inner = TestOperator::new(series, data, Arc::clone(&tracker));
    inner.evaluation_stats = Some(stats);
    let buffer =
        InstantVectorDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker), time_range);
    let mut consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer2.set_filters(
        vec![LabelMatcher::new("env", MatcherType::Equal, "test")],
        0,
    );
    consumer1
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    consumer2
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    let metadata = consumer1.series_metadata(&[]).unwrap();
    assert_eq!(3, metadata.len());
    release_metadata(metadata, &tracker);
    for idx in 0..3 {
        let data = consumer1.next_series().unwrap();
        assert_instant_eq(
            &InstantVectorSeriesData {
                floats: vec![FPoint {
                    t: 0,
                    f: (idx + 1) as f64,
                }],
                histograms: Vec::new(),
            },
            &data,
        );
        release_instant(data, &tracker);
    }
    let metadata = consumer2.series_metadata(&[]).unwrap();
    assert_eq!(1, metadata.len());
    release_metadata(metadata, &tracker);
    let data = consumer2.next_series().unwrap();
    assert_instant_eq(
        &InstantVectorSeriesData {
            floats: vec![FPoint { t: 0, f: 3.0 }],
            histograms: Vec::new(),
        },
        &data,
    );
    release_instant(data, &tracker);

    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    let mut stats1 = consumer1.finalize().unwrap().0;
    let samples1 = stats1.finalize_and_compute_prometheus_stats().0;
    assert!(!stats1.has_subsets());
    assert_eq!(3, samples1.total_samples);
    assert_eq!(vec![3], samples1.total_samples_per_step);
    assert_eq!(3, samples1.samples_read);
    assert_eq!(vec![3], samples1.samples_read_per_step);
    stats1.close();

    let mut stats2 = consumer2.finalize().unwrap().0;
    let samples2 = stats2.finalize_and_compute_prometheus_stats().0;
    assert!(!stats2.has_subsets());
    assert_eq!(1, samples2.total_samples);
    assert_eq!(vec![1], samples2.total_samples_per_step);
    assert_eq!(1, samples2.samples_read);
    assert_eq!(vec![1], samples2.samples_read_per_step);
    stats2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}
#[derive(Clone, Default)]
struct ScalarState {
    data: ScalarData,
    get_values_err: Option<String>,
    get_values_calls: usize,
    prepare_calls: usize,
    after_prepare_calls: usize,
    finished_reading_called: bool,
    closed: bool,
    stats: Option<OperatorEvaluationStats>,
    annotations: Annotations,
}

#[derive(Clone)]
struct TestScalarOperator {
    state: Arc<std::sync::Mutex<ScalarState>>,
}

impl TestScalarOperator {
    fn new(state: ScalarState) -> (Self, Arc<std::sync::Mutex<ScalarState>>) {
        let state = Arc::new(std::sync::Mutex::new(state));
        (
            Self {
                state: Arc::clone(&state),
            },
            state,
        )
    }
}

impl Operator for TestScalarOperator {
    fn expression_position(&self) -> mimir_promql::posrange::PositionRange {
        Default::default()
    }
    fn close(&mut self) {
        self.state.lock().unwrap().closed = true;
    }
    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.state.lock().unwrap().prepare_calls += 1;
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        self.state.lock().unwrap().after_prepare_calls += 1;
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        self.state.lock().unwrap().finished_reading_called = true;
        Ok(())
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let state = self.state.lock().unwrap();
        Ok((
            state.stats.clone().unwrap_or_else(|| {
                OperatorEvaluationStats::new(QueryTimeRange::new_instant(0), 0, Default::default())
            }),
            state.annotations.clone(),
        ))
    }
}

impl ScalarOperator for TestScalarOperator {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let mut state = self.state.lock().unwrap();
        state.get_values_calls += 1;
        if let Some(error) = &state.get_values_err {
            return Err(error.clone().into());
        }
        Ok(std::mem::take(&mut state.data))
    }
}

fn test_scalar_operator(
    tracker: Arc<MemoryConsumptionTracker>,
) -> (
    TestScalarOperator,
    Arc<std::sync::Mutex<ScalarState>>,
    ScalarData,
) {
    let samples = pooled_fpoints(&[(0, 1.0), (1, 2.0), (2, 3.0)], &tracker);
    let expected = ScalarData {
        samples: vec![
            FPoint { t: 0, f: 1.0 },
            FPoint { t: 1, f: 2.0 },
            FPoint { t: 2, f: 3.0 },
        ],
    };
    let (inner, state) = TestScalarOperator::new(ScalarState {
        data: ScalarData { samples },
        ..Default::default()
    });
    (inner, state, expected)
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/scalar_operator_test.go::TestScalarOperator_Buffering
#[test]
fn test_scalar_operator_buffering() {
    let tracker = tracker();
    let (inner, state, expected) = test_scalar_operator(Arc::clone(&tracker));
    let buffer = ScalarDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker));
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();

    let d1 = consumer1.get_values().unwrap();
    assert_eq!(expected.samples, d1.samples);
    assert_eq!(1, state.lock().unwrap().get_values_calls);
    assert!(buffer.values_loaded());
    release_scalar(d1, &tracker);

    let d2 = consumer2.get_values().unwrap();
    assert_eq!(expected.samples, d2.samples);
    assert_eq!(1, state.lock().unwrap().get_values_calls);
    assert!(!buffer.has_buffered_values());
    release_scalar(d2, &tracker);

    assert!(!state.lock().unwrap().finished_reading_called);
    assert!(!state.lock().unwrap().closed);
    consumer1.finished_reading().unwrap();
    assert!(!state.lock().unwrap().finished_reading_called);
    consumer2.finished_reading().unwrap();
    assert!(state.lock().unwrap().finished_reading_called);
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();

    consumer1.close();
    assert!(!state.lock().unwrap().closed);
    consumer2.close();
    assert!(state.lock().unwrap().closed);
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/scalar_operator_test.go::TestScalarOperator_Cloning
#[test]
fn test_scalar_operator_cloning() {
    let tracker = tracker();
    let (inner, _state, expected) = test_scalar_operator(Arc::clone(&tracker));
    let buffer = ScalarDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker));
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    let d1 = consumer1.get_values().unwrap();
    let d2 = consumer2.get_values().unwrap();
    assert_eq!(expected.samples, d1.samples);
    assert_eq!(expected.samples, d2.samples);
    assert_ne!(d1.samples.as_ptr(), d2.samples.as_ptr());
    release_scalar(d1, &tracker);
    release_scalar(d2, &tracker);
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/scalar_operator_test.go::TestScalarOperator_ClosingConsumerBeforeReading
#[test]
fn test_scalar_operator_closing_consumer_before_reading() {
    let tracker = tracker();
    let (inner, state, expected) = test_scalar_operator(Arc::clone(&tracker));
    let buffer = ScalarDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker));
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    consumer1.close();
    assert_eq!(0, state.lock().unwrap().get_values_calls);
    assert!(!state.lock().unwrap().closed);

    let d = consumer2.get_values().unwrap();
    assert_eq!(expected.samples, d.samples);
    assert_eq!(1, state.lock().unwrap().get_values_calls);
    release_scalar(d, &tracker);
    consumer2.finished_reading().unwrap();
    assert!(state.lock().unwrap().finished_reading_called);
    consumer2.close();
    assert!(state.lock().unwrap().closed);
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/scalar_operator_test.go::TestScalarOperator_ReadingFails
#[test]
fn test_scalar_operator_reading_fails() {
    let tracker = tracker();
    let (inner, _state) = TestScalarOperator::new(ScalarState {
        get_values_err: Some("something went wrong reading data".into()),
        ..Default::default()
    });
    let buffer = ScalarDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker));
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    let error = consumer1.get_values().unwrap_err();
    assert_eq!("something went wrong reading data", error.to_string());
    consumer2.close();
    consumer1.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/scalar_operator_test.go::TestScalarOperator_PrepareAndAfterPrepareAreIdempotent
#[test]
fn test_scalar_operator_prepare_and_after_prepare_are_idempotent() {
    let tracker = tracker();
    let (inner, state) = TestScalarOperator::new(ScalarState::default());
    let buffer = ScalarDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker));
    let mut consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer1
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    consumer2
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    assert_eq!(1, state.lock().unwrap().prepare_calls);
    consumer1.after_prepare().unwrap();
    consumer2.after_prepare().unwrap();
    assert_eq!(1, state.lock().unwrap().after_prepare_calls);
    consumer1.close();
    consumer2.close();
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/scalar_operator_test.go::TestScalarOperator_Finalize
#[test]
fn test_scalar_operator_finalize() {
    let tracker = tracker();
    let time_range = QueryTimeRange::new_instant(0);
    let mut inner_stats = OperatorEvaluationStats::new(time_range, 0, Default::default());
    inner_stats
        .track_sample_for_instant_vector_selector(0, 1, &[], 1)
        .unwrap();
    let inner = TestScalarOperator {
        state: Arc::new(std::sync::Mutex::new(ScalarState {
            stats: Some(inner_stats),
            ..Default::default()
        })),
    };
    let buffer = ScalarDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker));
    let mut consumer1 = buffer.add_consumer();
    let mut consumer2 = buffer.add_consumer();
    consumer1
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    consumer2
        .prepare(&PrepareParams::default(), Arc::clone(&tracker))
        .unwrap();
    release_scalar(consumer1.get_values().unwrap(), &tracker);
    release_scalar(consumer2.get_values().unwrap(), &tracker);
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();

    let mut stats1 = consumer1.finalize().unwrap().0;
    let samples1 = stats1.finalize_and_compute_prometheus_stats().0;
    assert_eq!(1, samples1.total_samples);
    assert_eq!(vec![1], samples1.total_samples_per_step);
    assert_eq!(1, samples1.samples_read);
    assert_eq!(vec![1], samples1.samples_read_per_step);
    stats1.close();
    let mut stats2 = consumer2.finalize().unwrap().0;
    let samples2 = stats2.finalize_and_compute_prometheus_stats().0;
    assert_eq!(1, samples2.total_samples);
    assert_eq!(1, samples2.samples_read);
    stats2.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/scalar_operator_test.go::TestScalarOperator_FinalizeErrorCases
#[test]
fn test_scalar_operator_finalize_error_cases() {
    let tracker = tracker();
    let (inner, _state) = TestScalarOperator::new(ScalarState::default());
    let buffer = ScalarDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker));
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    consumer1.finished_reading().unwrap();
    let error = consumer1.finalize().unwrap_err();
    assert_eq!(
        "ScalarDuplicationBuffer: cannot finalize when one or more consumers have not had FinishedReading called",
        error.to_string()
    );
    consumer1.close();
    consumer2.close();

    let mut inner_stats =
        OperatorEvaluationStats::new(QueryTimeRange::new_instant(0), 0, Default::default());
    inner_stats
        .track_sample_for_instant_vector_selector(0, 1, &[], 1)
        .unwrap();
    let (inner, _state) = TestScalarOperator::new(ScalarState {
        stats: Some(inner_stats),
        ..Default::default()
    });
    let buffer = ScalarDuplicationBuffer::new(Box::new(inner), Arc::clone(&tracker));
    let consumer1 = buffer.add_consumer();
    let consumer2 = buffer.add_consumer();
    consumer1.finished_reading().unwrap();
    consumer2.finished_reading().unwrap();
    let mut stats = consumer1.finalize().unwrap().0;
    stats.close();
    let error = consumer1.finalize().unwrap_err();
    assert_eq!(
        "ScalarDuplicationBuffer: cannot finalize the same consumer twice",
        error.to_string()
    );
    let mut stats = consumer2.finalize().unwrap().0;
    stats.close();
    consumer1.close();
    consumer2.close();
    assert_no_memory(&tracker);
}
fn release_scalar(mut data: ScalarData, tracker: &MemoryConsumptionTracker) {
    put_fpoint_slice(&mut data.samples, tracker);
}

// ---- upstream optimization pass test suite ----
