#![allow(clippy::unwrap_used)]
#![allow(dead_code, unused_imports)]

#[allow(dead_code, unused_imports)]
mod binops_common;

use std::sync::{Arc, Mutex};

use binops_common::{
    instant_range, labels, release_metadata, tracker, Observed, RecordingOperator,
};
use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::{VectorMatchCardinality, VectorMatching};
use mimir_streamingpromql::operators::binops::grouped::GroupedVectorVectorBinaryOperation;
use mimir_streamingpromql::operators::binops::Hints;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::Operator;
use mimir_streamingpromql::types::{
    InstantVectorOperator, InstantVectorSeriesData, SeriesOperator,
};
use mimir_tsdb::matcher::MatchType;

fn matcher(kind: MatchType, name: &str, value: &str) -> mimir_streamingpromql::types::Matcher {
    mimir_streamingpromql::types::Matcher {
        match_type: kind,
        name: name.to_string(),
        value: value.to_string(),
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

#[allow(clippy::too_many_arguments)]
fn grouped_with_op(
    left: Box<dyn InstantVectorOperator>,
    right: Box<dyn InstantVectorOperator>,
    card: VectorMatchCardinality,
    matching: &[&str],
    on: bool,
    include: &[&str],
    op: ItemType,
    hints: Option<Hints>,
    time_range: mimir_streamingpromql::types::QueryTimeRange,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
) -> GroupedVectorVectorBinaryOperation {
    GroupedVectorVectorBinaryOperation::new(
        left,
        right,
        VectorMatching {
            card,
            matching_labels: matching.iter().map(|s| (*s).to_string()).collect(),
            on,
            include: include.iter().map(|s| (*s).to_string()).collect(),
            fill_values: Default::default(),
        },
        op,
        false,
        tracker,
        PositionRange::default(),
        time_range,
        hints,
    )
    .expect("grouped operator")
}

#[allow(clippy::too_many_arguments)]
fn grouped(
    left: Box<dyn InstantVectorOperator>,
    right: Box<dyn InstantVectorOperator>,
    card: VectorMatchCardinality,
    matching: &[&str],
    on: bool,
    include: &[&str],
    hints: Option<Hints>,
    time_range: mimir_streamingpromql::types::QueryTimeRange,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
) -> GroupedVectorVectorBinaryOperation {
    grouped_with_op(
        left,
        right,
        card,
        matching,
        on,
        include,
        ItemType::Add,
        hints,
        time_range,
        tracker,
    )
}

#[test]
fn grouped_memory_consumption_estimate_covers_output_series_map_keys() {
    let tracker = tracker();
    let mut left_series = Vec::new();
    let mut right_series = Vec::new();
    for group in 0..2 {
        for i in 0..10 {
            left_series.push(labels(&[
                ("__name__", "left_metric"),
                ("group", &group.to_string()),
                ("left_id", &i.to_string()),
            ]));
        }
        for j in 0..5 {
            right_series.push(labels(&[
                ("__name__", "right_metric"),
                ("group", &group.to_string()),
                ("right_id", &j.to_string()),
            ]));
        }
    }
    let left = TestOperator::new(left_series, vec![], tracker.clone());
    let right = TestOperator::new(right_series, vec![], tracker.clone());
    let mut op = grouped(
        Box::new(left),
        Box::new(right),
        VectorMatchCardinality::ManyToOne,
        &["group"],
        true,
        &["right_id"],
        None,
        instant_range(0),
        tracker.clone(),
    );
    let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
    assert_eq!(2 * 10 * 5, output.len());
    let output_labels_bytes: u64 = output.iter().map(|series| series.labels.byte_size()).sum();
    assert!(
        tracker.peak_estimated_memory_consumption_bytes()
            - tracker.current_estimated_memory_consumption_bytes()
            >= output_labels_bytes
    );
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes_by_source(
            mimir_proto::client::streaming::MemoryConsumptionSource::BinaryOperationOutputSeries
        )
    );
    release_metadata(output, &tracker);
    assert!(op.finished_reading().is_ok());
    op.close();
    assert_eq!(0, tracker.current_estimated_memory_consumption_bytes());
}
