use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::types::{QueryTimeRange, SeriesMetadata};
use mimir_tsdb::labels::Labels;

pub fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

pub fn labels(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(pairs.iter().copied())
}

pub fn metadata_labels(series: &[SeriesMetadata]) -> Vec<Labels> {
    series.iter().map(|s| s.labels.clone()).collect()
}

pub fn assert_metadata_labels(expected: &[Labels], actual: &[SeriesMetadata]) {
    assert_eq!(expected, metadata_labels(actual));
}

pub fn instant_range(at_ms: i64) -> QueryTimeRange {
    QueryTimeRange::new_instant(at_ms)
}

pub fn range(start_ms: i64, end_ms: i64, step_ms: i64) -> QueryTimeRange {
    QueryTimeRange::new_range(start_ms, end_ms, step_ms)
}

pub fn release_metadata(mut metadata: Vec<SeriesMetadata>, tracker: &MemoryConsumptionTracker) {
    mimir_streamingpromql::types::pool::put_series_metadata_slice(&mut metadata, tracker);
}
