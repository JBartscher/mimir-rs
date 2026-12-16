#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/concat_test.go

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::binops::operator_buffer::put_instant_vector_series_data;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::optimize::ast::sharding::concat::{create_mock_data, Concat};
use mimir_streamingpromql::types::{
    InstantVectorOperator, InstantVectorSeriesData, Operator, SeriesOperator,
};
use mimir_tsdb::labels::Labels;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn put_all(data: Vec<InstantVectorSeriesData>, tracker: &Arc<MemoryConsumptionTracker>) {
    for d in data {
        put_instant_vector_series_data(d, tracker);
    }
}

fn release_series_metadata(
    mut metadata: Vec<mimir_streamingpromql::types::SeriesMetadata>,
    tracker: &Arc<MemoryConsumptionTracker>,
) {
    mimir_streamingpromql::types::pool::put_series_metadata_slice(&mut metadata, tracker);
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/concat_test.go::TestConcat
#[test]
fn test_concat() {
    let tracker = tracker();
    let mut inner1 = TestOperator::new(
        vec![
            Labels::from_pairs([("operator", "1"), ("series", "1")]),
            Labels::from_pairs([("operator", "1"), ("series", "2")]),
        ],
        vec![
            create_mock_data(0, &tracker).unwrap(),
            create_mock_data(1, &tracker).unwrap(),
        ],
        Arc::clone(&tracker),
    );
    inner1.position = PositionRange::new(100, 200);
    let mut inner2 = TestOperator::new(
        vec![
            Labels::from_pairs([("operator", "2"), ("series", "1")]),
            Labels::from_pairs([("operator", "2"), ("series", "2")]),
        ],
        vec![
            create_mock_data(2, &tracker).unwrap(),
            create_mock_data(3, &tracker).unwrap(),
        ],
        Arc::clone(&tracker),
    );
    inner2.position = PositionRange::new(300, 400);

    let mut o = Concat::new(vec![Box::new(inner1), Box::new(inner2)], tracker.clone()).unwrap();
    assert_eq!(PositionRange::new(100, 200), o.expression_position());

    o.prepare(&Default::default(), Arc::clone(&tracker))
        .unwrap();

    let actual_series = o.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    let expected_labels = [
        Labels::from_pairs([("operator", "1"), ("series", "1")]),
        Labels::from_pairs([("operator", "1"), ("series", "2")]),
        Labels::from_pairs([("operator", "2"), ("series", "1")]),
        Labels::from_pairs([("operator", "2"), ("series", "2")]),
    ];
    assert_eq!(expected_labels.len(), actual_series.len());
    for (expected, actual) in expected_labels.iter().zip(&actual_series) {
        assert_eq!(expected, &actual.labels);
    }
    release_series_metadata(actual_series, &tracker);

    let mut actual_data = Vec::new();
    for _ in 0..4 {
        actual_data.push(o.next_series().unwrap());
    }
    put_all(actual_data, &tracker);
    assert!(o.next_series().err().is_some_and(|e| e.is_eos()));

    o.finished_reading().unwrap();
    o.close();
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes(),
        "expected all memory to be released, but still have:\n{}",
        tracker.describe_current_memory_consumption()
    );
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/concat_test.go::TestConcat_InnerOperatorsWithNoSeries
#[test]
fn test_concat_inner_operators_with_no_series() {
    let tracker = tracker();
    let inner1 = TestOperator::new(Vec::new(), Vec::new(), Arc::clone(&tracker));
    let inner2 = TestOperator::new(Vec::new(), Vec::new(), Arc::clone(&tracker));
    let mut inner3 = TestOperator::new(
        vec![
            Labels::from_pairs([("operator", "3"), ("series", "1")]),
            Labels::from_pairs([("operator", "3"), ("series", "2")]),
        ],
        vec![
            create_mock_data(0, &tracker).unwrap(),
            create_mock_data(1, &tracker).unwrap(),
        ],
        Arc::clone(&tracker),
    );
    inner3.position = PositionRange::new(100, 200);
    let inner4 = TestOperator::new(Vec::new(), Vec::new(), Arc::clone(&tracker));

    let mut o = Concat::new(
        vec![
            Box::new(inner1),
            Box::new(inner2),
            Box::new(inner3),
            Box::new(inner4),
        ],
        tracker.clone(),
    )
    .unwrap();
    o.prepare(&Default::default(), Arc::clone(&tracker))
        .unwrap();

    let actual_series = o.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    assert_eq!(2, actual_series.len());
    assert_eq!(
        Labels::from_pairs([("operator", "3"), ("series", "1")]),
        actual_series[0].labels
    );
    assert_eq!(
        Labels::from_pairs([("operator", "3"), ("series", "2")]),
        actual_series[1].labels
    );
    release_series_metadata(actual_series, &tracker);

    let mut actual_data = Vec::new();
    for _ in 0..2 {
        actual_data.push(o.next_series().unwrap());
    }
    put_all(actual_data, &tracker);
    assert!(o.next_series().err().is_some_and(|e| e.is_eos()));

    o.finished_reading().unwrap();
    o.close();
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes(),
        "expected all memory to be released, but still have:\n{}",
        tracker.describe_current_memory_consumption()
    );
}
