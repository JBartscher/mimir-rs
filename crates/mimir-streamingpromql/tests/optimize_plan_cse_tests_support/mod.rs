// Ported from instant_vector_operator_test.go and scalar_operator_test.go.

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
    Error, InstantVectorOperator, Operator, PrepareParams, ScalarOperator, SeriesOperator, EOS,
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

fn metadata(series: &[Labels], tracker: &MemoryConsumptionTracker) -> Vec<SeriesMetadata> {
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

fn release_instant(
    mut data: InstantVectorSeriesData,
    tracker: &MemoryConsumptionTracker,
) {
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

