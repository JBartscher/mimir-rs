#![allow(clippy::unwrap_used)]
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_streamingpromql::operators::aggregations::limitklimitratio::operator::Operator;
use mimir_streamingpromql::operators::aggregations::limitklimitratio::step_arguments::{
    validate_limitk_param, LimitArgument, LimitKArgument, LimitRatioArgument,
};
use mimir_streamingpromql::operators::scalars::ScalarConstant;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::{
    FPoint, InstantVectorOperator, InstantVectorSeriesData, Operator as _, QueryTimeRange,
    SeriesOperator,
};
use mimir_tsdb::labels::Labels;

fn tracker() -> Arc<mimir_proto::client::streaming::MemoryConsumptionTracker> {
    Arc::new(mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited())
}

#[test]
fn limitk_arguments_validate_and_truncate() {
    let time_range = QueryTimeRange::new_range(0, 2000, 1000);
    let tracker = tracker();
    let mut param = ScalarConstant::new(2.0, time_range, tracker.clone(), PositionRange::default());
    let (arg, zeros) = LimitKArgument::new(&mut param, 3, &tracker).expect("k args");
    assert_eq!(0, zeros);
    assert_eq!(vec![2, 2, 2], arg.k);
    assert_eq!(2, arg.k_max);
    assert!(validate_limitk_param(f64::NAN).is_err());
    assert!(validate_limitk_param(i64::MAX as f64).is_err());
    assert!(validate_limitk_param(i64::MIN as f64).is_err());
}

#[test]
fn limit_ratio_arguments_clamp_and_annotate() {
    let time_range = QueryTimeRange::new_range(0, 2000, 1000);
    let tracker = tracker();
    let mut param = ScalarConstant::new(2.0, time_range, tracker.clone(), PositionRange::default());
    let (arg, zeros) = LimitRatioArgument::new(&mut param, 3, &tracker).expect("ratio args");
    assert_eq!(0, zeros);
    assert_eq!(vec![1.0, 1.0, 1.0], arg.ratios);
    assert!(!arg.annotations().is_empty());
}

#[test]
fn limitk_and_ratio_filter_series_data() {
    let time_range = QueryTimeRange::new_range(0, 2000, 1000);
    let tracker = tracker();
    let input = vec![
        Labels::from_pairs([("group", "a"), ("idx", "1")]),
        Labels::from_pairs([("group", "a"), ("idx", "2")]),
        Labels::from_pairs([("group", "a"), ("idx", "3")]),
    ];
    let make_data = |value: f64| {
        let mut floats = mimir_streamingpromql::types::pool::get_fpoint_slice(3, &tracker)
            .expect("float points");
        for t in [0, 1000, 2000] {
            floats.push(FPoint::new(t, value));
        }
        InstantVectorSeriesData {
            floats,
            histograms: vec![],
        }
    };
    let data = vec![make_data(1.0), make_data(2.0), make_data(3.0)];
    let inner = TestOperator::new(input, data, tracker.clone());
    let param = ScalarConstant::new(2.0, time_range, tracker.clone(), PositionRange::default());
    let mut op = Operator::new_limitk(
        Box::new(inner),
        Box::new(param),
        time_range,
        vec!["group".into()],
        false,
        tracker.clone(),
        PositionRange::default(),
    );
    let metadata = op.series_metadata(&[], tracker.clone()).expect("metadata");
    assert_eq!(3, metadata.len());
    let mut non_empty = 0;
    for _ in 0..3 {
        let data = op.next_series().expect("series");
        if !data.floats.is_empty() {
            non_empty += 1;
            // k limits the number of series with a point at each step, not the
            // total number of points in a series.
            assert_eq!(3, data.floats.len());
        }
        let mut floats = data.floats;
        let mut histograms = data.histograms;
        mimir_streamingpromql::types::pool::put_fpoint_slice(&mut floats, &tracker);
        mimir_streamingpromql::types::pool::put_hpoint_slice(&mut histograms, &tracker);
    }
    assert_eq!(2, non_empty);
    assert!(op.next_series().is_err());
    let mut metadata = metadata;
    mimir_streamingpromql::types::pool::put_series_metadata_slice(&mut metadata, &tracker);
    assert!(op.finished_reading().is_ok());
    let _ = time_range;
}
