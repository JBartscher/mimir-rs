#![allow(clippy::unwrap_used)]
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::types::{
    FPoint, HPoint, InstantVectorSeriesData, InstantVectorSeriesDataIterator, NextSample,
    QueryTimeRange, SeriesMetadata,
};
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;

fn hist(count: f64) -> Option<Arc<FloatHistogram>> {
    Some(Arc::new(FloatHistogram {
        count,
        ..FloatHistogram::default()
    }))
}

#[test]
// Upstream: pkg/streamingpromql/types/data_test.go::TestInstantVectorSeriesData_Clone
fn test_instant_vector_series_data_clone() {
    let original = InstantVectorSeriesData {
        floats: vec![FPoint::new(0, 0.0), FPoint::new(1, 1.0)],
        histograms: vec![HPoint::new(2, hist(2.0)), HPoint::new(3, hist(3.0))],
    };
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let cloned = original.clone_with_tracker(&tracker).unwrap();
    assert_eq!(original.floats, cloned.floats);
    assert_eq!(original.histograms.len(), cloned.histograms.len());
    assert_ne!(
        Arc::as_ptr(original.histograms[0].h.as_ref().unwrap()),
        Arc::as_ptr(cloned.histograms[0].h.as_ref().unwrap())
    );
    assert_ne!(
        Arc::as_ptr(original.histograms[1].h.as_ref().unwrap()),
        Arc::as_ptr(cloned.histograms[1].h.as_ref().unwrap())
    );
}

#[test]
// Upstream: pkg/streamingpromql/types/data_test.go::TestInstantVectorSeriesDataIterator
fn test_instant_vector_series_data_iterator() {
    let mut iter = InstantVectorSeriesDataIterator::default();
    iter.reset(InstantVectorSeriesData {
        floats: vec![FPoint::new(1000, 1.1), FPoint::new(2000, 2.2)],
        histograms: vec![
            HPoint::new(1500, hist(1500.0)),
            HPoint::new(2500, hist(2500.0)),
            HPoint::new(3000, hist(3000.0)),
        ],
    });

    let expected = [
        (1000, Some(1.1), None),
        (1500, None, Some(0)),
        (2000, Some(2.2), None),
        (2500, None, Some(1)),
        (3000, None, Some(2)),
    ];
    for (t, f, h_index) in expected {
        match iter.next() {
            Some(NextSample::Float(actual_t, actual_f)) => {
                assert_eq!(t, actual_t);
                assert_eq!(f.unwrap(), actual_f);
                assert!(h_index.is_none());
            }
            Some(NextSample::Histogram(actual_t, h, actual_index)) => {
                assert_eq!(t, actual_t);
                assert!(f.is_none());
                assert_eq!(h_index.unwrap(), actual_index);
                assert_eq!(h.count, t as f64);
            }
            None => panic!("unexpected end of iterator"),
        }
    }
    assert!(iter.next().is_none());

    iter.reset(InstantVectorSeriesData::default());
    assert!(iter.next().is_none());
}

fn metadata(labels: &[(&str, &str)]) -> SeriesMetadata {
    SeriesMetadata {
        labels: Labels::from_pairs(labels.iter().copied()),
        drop_name: false,
    }
}

#[test]
// Upstream: pkg/streamingpromql/types/data_test.go::TestHasDuplicateSeries
fn test_has_duplicate_series() {
    assert!(!Vec::<SeriesMetadata>::new().has_duplicate_series());
    assert!(!vec![metadata(&[("__name__", "foo")])].has_duplicate_series());
    assert!(!vec![
        metadata(&[("__name__", "foo")]),
        metadata(&[("__name__", "bar")])
    ]
    .has_duplicate_series());
    assert!(!vec![
        metadata(&[("__name__", "foo"), ("bar", "1")]),
        metadata(&[("__name__", "foo"), ("bar", "2")])
    ]
    .has_duplicate_series());
    assert!(vec![
        metadata(&[("__name__", "foo"), ("bar", "1")]),
        metadata(&[("__name__", "foo"), ("bar", "1")])
    ]
    .has_duplicate_series());
    assert!(vec![
        metadata(&[("__name__", "foo")]),
        metadata(&[("__name__", "foo")]),
        metadata(&[("__name__", "foo")])
    ]
    .has_duplicate_series());
}

trait DuplicateExt {
    fn has_duplicate_series(&self) -> bool;
}
impl DuplicateExt for Vec<SeriesMetadata> {
    fn has_duplicate_series(&self) -> bool {
        mimir_streamingpromql::types::HasDuplicateSeries(self)
    }
}
impl DuplicateExt for [SeriesMetadata] {
    fn has_duplicate_series(&self) -> bool {
        mimir_streamingpromql::types::HasDuplicateSeries(self)
    }
}

#[test]
// Upstream: pkg/streamingpromql/types/data_test.go::TestQueryTimeRange
fn test_query_time_range() {
    let start = 1_577_934_245_678;
    let instant = QueryTimeRange::new_instant(start);
    assert!(instant.is_instant);
    assert_eq!(start, instant.start_t);
    assert_eq!(start, instant.end_t);
    assert_eq!(1, instant.interval_milliseconds);
    assert_eq!(1, instant.step_count);
    assert_eq!(0, instant.point_index(start));
    assert!(instant.to_string().contains("instant query at"));

    let range = QueryTimeRange::new_range(start, start + 3_600_000, 900_000);
    assert!(!range.is_instant);
    assert_eq!(start + 3_600_000, range.end_t);
    assert_eq!(900_000, range.interval_milliseconds);
    assert_eq!(5, range.step_count);
    for (idx, t) in [
        start,
        start + 900_000,
        start + 1_800_000,
        start + 2_700_000,
        start + 3_600_000,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(idx as i64, range.point_index(t));
    }
    assert!(range.to_string().contains("5 steps"));
}

#[test]
// Upstream: pkg/streamingpromql/types/data_test.go::TestQueryTimeRange_StepIndexing_RangeQuery
fn test_query_time_range_step_indexing_range_query() {
    let tr = QueryTimeRange::new_range(0, 600_000, 120_000);
    let cases = [
        (-60_000, 0, -1),
        (0, 1, 0),
        (180_000, 2, 1),
        (240_000, 3, 2),
        (600_000, 6, 5),
        (660_000, 6, 5),
    ];
    for (t, first, last) in cases {
        assert_eq!(first, tr.first_point_index_after(t));
        assert_eq!(last, tr.last_point_index_at_or_before(t));
    }
}

#[test]
// Upstream: pkg/streamingpromql/types/data_test.go::TestQueryTimeRange_StepIndexing_InstantQuery
fn test_query_time_range_step_indexing_instant_query() {
    let tr = QueryTimeRange::new_instant(0);
    assert_eq!(0, tr.first_point_index_after(-60_000));
    assert_eq!(-1, tr.last_point_index_at_or_before(-60_000));
    assert_eq!(1, tr.first_point_index_after(0));
    assert_eq!(0, tr.last_point_index_at_or_before(0));
    assert_eq!(1, tr.first_point_index_after(60_000));
    assert_eq!(0, tr.last_point_index_at_or_before(60_000));
}
