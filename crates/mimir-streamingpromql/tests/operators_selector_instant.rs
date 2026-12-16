#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/selectors/instant_vector_selector_test.go::TestInstantVectorSelector_NativeHistogramPointerHandling
// Upstream: pkg/streamingpromql/operators/selectors/instant_vector_selector_test.go::TestInstantVectorSelector_SliceSizing

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::selectors::{
    InstantVectorSelector, MemorySeries, MemoryStorage, Selector,
};
use mimir_streamingpromql::types::{
    InstantVectorOperator, Matcher, Operator, QueryTimeRange, SeriesOperator,
};
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::MatchType;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn metric_matcher() -> Matcher {
    Matcher::new(MatchType::Equal, "__name__", "my_metric")
}

fn histogram(sum: f64) -> Arc<FloatHistogram> {
    Arc::new(FloatHistogram {
        schema: 0,
        count: 1.0,
        sum,
        positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![1.0],
        ..FloatHistogram::default()
    })
}

fn native_series(points: &[(i64, f64)]) -> Arc<MemorySeries> {
    Arc::new(MemorySeries::from_histograms(
        Labels::from_pairs([("__name__", "my_metric")]),
        points
            .iter()
            .map(|(t, sum)| (*t, histogram(*sum)))
            .collect(),
    ))
}

fn select_histograms(
    points: &[(i64, f64)],
    step_count: usize,
    step_ms: i64,
) -> (Vec<f64>, Vec<f64>, Vec<Arc<FloatHistogram>>) {
    let storage =
        Arc::new(MemoryStorage::new(vec![native_series(points)]).with_time_range_filtering());
    let time_range =
        QueryTimeRange::new_range(0, step_ms * step_count.saturating_sub(1) as i64, step_ms);
    let mut selector = Selector::new(storage, time_range, vec![metric_matcher()], tracker());
    selector.lookback_delta_ms = 300_000;
    let mut operator = InstantVectorSelector::new(selector, tracker(), false, false, 0);
    operator
        .prepare(&Default::default(), tracker())
        .expect("prepare");
    operator
        .series_metadata(&Vec::new(), tracker())
        .expect("metadata");
    let data = operator.next_series().expect("series data");
    let sums = data
        .histograms
        .iter()
        .map(|point| point.h.as_ref().map(|h| h.sum).unwrap_or_default())
        .collect();
    let float_values = data.floats.iter().map(|point| point.f).collect();
    let histograms = data
        .histograms
        .iter()
        .filter_map(|point| point.h.clone())
        .collect();
    (sums, float_values, histograms)
}

#[test]
fn native_histogram_pointer_handling_different_histograms_at_each_point() {
    let (sums, _, histograms) =
        select_histograms(&[(0, 5.0), (60_000, 20.0), (120_000, 21.0)], 3, 60_000);
    assert_eq!(sums, vec![5.0, 20.0, 21.0]);
    assert_eq!(histograms.len(), 3);
    for pair in histograms.windows(2) {
        assert!(!Arc::ptr_eq(&pair[0], &pair[1]));
    }
}

#[test]
fn native_histogram_pointer_handling_lookback_reuses_values_not_pointers() {
    let (sums, _, histograms) = select_histograms(&[(0, 3.0), (60_000, 5.0)], 4, 60_000);
    assert_eq!(sums, vec![3.0, 5.0, 5.0, 5.0]);
    assert_eq!(histograms.len(), 4);
    for pair in histograms.windows(2) {
        assert!(!Arc::ptr_eq(&pair[0], &pair[1]));
        assert_ne!(
            pair[0].positive_buckets.as_ptr(),
            pair[1].positive_buckets.as_ptr()
        );
    }
}

#[test]
fn native_histogram_pointer_handling_float_in_between() {
    let storage = Arc::new(
        MemoryStorage::new(vec![Arc::new(MemorySeries {
            labels: Labels::from_pairs([("__name__", "my_metric")]),
            samples: vec![
                mimir_streamingpromql::operators::selectors::StorageSample::Histogram(
                    mimir_streamingpromql::types::HPoint::new(0, Some(histogram(3.0))),
                ),
                mimir_streamingpromql::operators::selectors::StorageSample::Float(
                    mimir_streamingpromql::types::FPoint::new(60_000, 2.0),
                ),
                mimir_streamingpromql::operators::selectors::StorageSample::Histogram(
                    mimir_streamingpromql::types::HPoint::new(120_000, Some(histogram(3.0))),
                ),
            ],
        })])
        .with_time_range_filtering(),
    );
    let mut selector = Selector::new(
        storage,
        QueryTimeRange::new_range(0, 120_000, 60_000),
        vec![metric_matcher()],
        tracker(),
    );
    selector.lookback_delta_ms = 300_000;
    let mut operator = InstantVectorSelector::new(selector, tracker(), false, false, 0);
    operator
        .prepare(&Default::default(), tracker())
        .expect("prepare");
    operator
        .series_metadata(&Vec::new(), tracker())
        .expect("metadata");
    let data = operator.next_series().expect("series data");
    assert_eq!(data.floats.len(), 1);
    assert_eq!(data.floats[0].f, 2.0);
    assert_eq!(data.histograms.len(), 2);
    assert_eq!(data.histograms[0].h.as_ref().map(|h| h.sum), Some(3.0));
    assert_eq!(data.histograms[1].h.as_ref().map(|h| h.sum), Some(3.0));
}

#[test]
fn instant_vector_selector_slice_sizing() {
    let histogram_series = Arc::new(MemorySeries::from_histograms(
        Labels::from_pairs([("__name__", "metric"), ("type", "histogram")]),
        vec![
            (240_000, histogram(1.0)),
            (300_000, histogram(2.0)),
            (360_000, histogram(3.0)),
            (420_000, histogram(4.0)),
        ],
    ));
    let float_series = Arc::new(MemorySeries::from_floats(
        Labels::from_pairs([("__name__", "metric"), ("type", "float")]),
        vec![
            (240_000, 1.0),
            (300_000, 2.0),
            (360_000, 3.0),
            (420_000, 4.0),
        ],
    ));
    for start_t in [0, 240_000] {
        let storage = Arc::new(
            MemoryStorage::new(vec![float_series.clone(), histogram_series.clone()])
                .with_time_range_filtering(),
        );
        let time_range = QueryTimeRange::new_range(start_t, 420_000, 60_000);
        let mut selector = Selector::new(
            storage,
            time_range,
            vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
            tracker(),
        );
        selector.lookback_delta_ms = 300_000;
        let mut operator = InstantVectorSelector::new(selector, tracker(), false, false, 0);
        operator
            .prepare(&Default::default(), tracker())
            .expect("prepare");
        let metadata = operator
            .series_metadata(&Vec::new(), tracker())
            .expect("metadata");
        assert_eq!(metadata.len(), 2);
        assert_eq!(metadata[0].labels.get("type"), "float");
        assert_eq!(metadata[1].labels.get("type"), "histogram");

        let float_data = operator.next_series().expect("float series");
        assert_eq!(float_data.floats.len(), 4);
        assert_eq!(float_data.floats.capacity(), 4);
        assert!(float_data.histograms.is_empty());

        let histogram_data = operator.next_series().expect("histogram series");
        assert_eq!(histogram_data.histograms.len(), 4);
        assert_eq!(histogram_data.histograms.capacity(), 4);
        assert!(histogram_data.floats.is_empty());
    }
}
