#![allow(clippy::unwrap_used)]
#![allow(dead_code, clippy::too_many_arguments, clippy::type_complexity)]

#[allow(dead_code, unused_imports)]
mod binops_common;

use std::sync::Arc;

use binops_common::{instant_range, labels, range, release_data, release_metadata, tracker};
use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::{VectorMatchCardinality, VectorMatching};
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::binops::one_to_one::{
    OneToOneVectorVectorBinaryOperation, OutputSeries,
};
use mimir_streamingpromql::operators::binops::Hints;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::pool::get_fpoint_slice;
use mimir_streamingpromql::types::{
    FPoint, InstantVectorOperator, InstantVectorSeriesData, Operator, SeriesMetadata,
    SeriesOperator,
};
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;

fn one_to_one(
    left: Box<dyn InstantVectorOperator>,
    right: Box<dyn InstantVectorOperator>,
    matching: VectorMatching,
    op: ItemType,
    return_bool: bool,
    tracker: Arc<MemoryConsumptionTracker>,
    time_range: mimir_streamingpromql::types::QueryTimeRange,
    hints: Option<Hints>,
) -> OneToOneVectorVectorBinaryOperation {
    OneToOneVectorVectorBinaryOperation::new(
        left,
        right,
        matching,
        op,
        return_bool,
        tracker,
        PositionRange::default(),
        time_range,
        hints,
    )
    .expect("one-to-one operator")
}

fn vm(on: bool, matching: &[&str]) -> VectorMatching {
    VectorMatching {
        card: VectorMatchCardinality::OneToOne,
        matching_labels: matching.iter().map(|s| (*s).to_string()).collect(),
        on,
        include: Vec::new(),
        fill_values: Default::default(),
    }
}

fn filled(vm: &mut VectorMatching, lhs: Option<f64>, rhs: Option<f64>) {
    vm.fill_values.lhs = lhs;
    vm.fill_values.rhs = rhs;
}

fn sample_data(
    points: &[(i64, f64)],
    tracker: &MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    let mut floats = get_fpoint_slice(points.len(), tracker).expect("float points");
    floats.extend(points.iter().map(|(t, f)| FPoint::new(*t, *f)));
    InstantVectorSeriesData {
        floats,
        histograms: Vec::new(),
    }
}

fn labels_with(items: &[(&str, &str)]) -> Labels {
    labels(items)
}

fn find_series(
    series: &[OutputSeries],
    metadata: &[SeriesMetadata],
    want: &Labels,
) -> OutputSeries {
    metadata
        .iter()
        .zip(series.iter())
        .find(|(m, _)| &m.labels == want)
        .map(|(_, s)| s.clone())
        .expect("series")
}

fn histogram_point(
    t: i64,
    count: f64,
    sum: f64,
    tracker: &MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    let mut histograms =
        mimir_streamingpromql::types::pool::get_hpoint_slice(1, tracker).expect("histogram points");
    histograms.push(mimir_streamingpromql::types::HPoint::new(
        t,
        Some(Arc::new(FloatHistogram {
            count,
            sum,
            ..FloatHistogram::default()
        })),
    ));
    InstantVectorSeriesData {
        floats: Vec::new(),
        histograms,
    }
}

#[test]
fn one_to_one_fill_right_releases_group_presence_if_stopped_early() {
    for series_to_read in 0..=2 {
        let tracker = tracker();
        let left_series = vec![
            labels(&[("__name__", "left_a"), ("group", "x")]),
            labels(&[("__name__", "left_b"), ("group", "x")]),
        ];
        let left = TestOperator::new(
            left_series.clone(),
            vec![InstantVectorSeriesData::default(); left_series.len()],
            tracker.clone(),
        );
        let right = TestOperator::new(vec![], vec![], tracker.clone());
        let mut matching = vm(false, &[]);
        filled(&mut matching, None, Some(0.0));
        let mut op = one_to_one(
            Box::new(left),
            Box::new(right),
            matching,
            ItemType::Neq,
            false,
            tracker.clone(),
            range(0, 60_000, 60_000),
            None,
        );
        let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
        assert_eq!(2, output.len());
        release_metadata(output, &tracker);
        for _ in 0..series_to_read {
            release_data(op.next_series().expect("output"), &tracker);
        }
        assert!(op.finished_reading().is_ok());
        op.close();
        assert_eq!(
            0,
            tracker.current_estimated_memory_consumption_bytes(),
            "{}",
            tracker.describe_current_memory_consumption()
        );
    }
}

#[test]
fn one_to_one_fill_right_releases_group_presence_after_error() {
    let tracker = tracker();
    let left_series = vec![
        labels(&[("__name__", "left_a"), ("group", "x")]),
        labels(&[("__name__", "left_b"), ("group", "x")]),
    ];
    let second_points = sample_data(&[(0, 1.0)], &tracker);
    let left = TestOperator::new(
        left_series,
        vec![sample_data(&[(0, 1.0)], &tracker), second_points.clone()],
        tracker.clone(),
    );
    let right = TestOperator::new(vec![], vec![], tracker.clone());
    let mut matching = vm(false, &[]);
    filled(&mut matching, None, Some(0.0));
    let mut op = one_to_one(
        Box::new(left),
        Box::new(right),
        matching,
        ItemType::Neq,
        false,
        tracker.clone(),
        instant_range(0),
        None,
    );
    let output = op.series_metadata(&[], tracker.clone()).expect("metadata");
    assert_eq!(2, output.len());
    release_metadata(output, &tracker);
    release_data(op.next_series().expect("first"), &tracker);
    let err = op
        .next_series()
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(err.contains("found duplicate series"), "{err}");
    assert!(op.finished_reading().is_ok());
    release_data(second_points, &tracker);
    op.close();
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes(),
        "{}",
        tracker.describe_current_memory_consumption()
    );
}
