#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/selectors/range_vector_selector_test.go::TestStepRange
// Upstream: pkg/streamingpromql/operators/selectors/range_vector_selector_test.go::TestRangeVectorSelectorSyntheticPoints

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::selectors::{
    MemorySeries, MemoryStorage, RangeVectorSelector, Selector,
};
use mimir_streamingpromql::types::{
    FPoint, Matcher, Operator, QueryTimeRange, RangeVectorOperator, SeriesOperator,
};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::MatchType;

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn matcher() -> Matcher {
    Matcher::new(MatchType::Equal, "__name__", "metric")
}

fn series(instance: &str, points: Vec<(i64, f64)>) -> Arc<MemorySeries> {
    Arc::new(MemorySeries::from_floats(
        Labels::from_pairs([("__name__", "metric"), ("instance", instance)]),
        points,
    ))
}

#[test]
fn step_range() {
    let cases = [
        (60_000, 120_000, true, false, 4),
        (60_000, 120_000, false, true, 4),
        (60_000, 120_000, false, false, 4),
        (60_000, 30_000, true, false, 4),
        (60_000, 30_000, false, true, 4),
        (30_000, 30_000, true, false, 7),
        (30_000, 30_000, false, true, 7),
    ];
    let storage = Arc::new(
        MemoryStorage::new(vec![
            series("1", vec![(60_000, 10.0), (180_000, 30.0)]),
            series(
                "2",
                vec![
                    (0, 1.0),
                    (60_000, 2.0),
                    (120_000, 3.0),
                    (180_000, 4.0),
                    (240_000, 5.0),
                ],
            ),
        ])
        .with_time_range_filtering(),
    );

    for (step_ms, range_ms, anchored, smoothed, steps) in cases {
        let time_range = QueryTimeRange::new_range(0, 180_000, step_ms);
        let mut selector = Selector::new(storage.clone(), time_range, vec![matcher()], tracker());
        selector.lookback_delta_ms = 60_000;
        selector.range_ms = range_ms;
        selector.anchored = anchored;
        selector.smoothed = smoothed;
        selector.counter_aware = true;
        let mut operator = RangeVectorSelector::new(selector, tracker(), 0);
        operator
            .prepare(&Default::default(), tracker())
            .expect("prepare");
        let metadata = operator
            .series_metadata(&Vec::new(), tracker())
            .expect("metadata");
        assert_eq!(metadata.len(), 2);

        for _ in 0..metadata.len() {
            operator.next_series().expect("next series");
            let mut expected_start = -range_ms;
            let mut expected_end = 0;
            for _ in 0..steps {
                let step = operator.next_step_samples().expect("step data");
                assert_eq!(step.range_start, expected_start);
                assert_eq!(step.range_end, expected_end);
                expected_start += step_ms;
                expected_end += step_ms;
            }
            assert!(operator
                .next_step_samples()
                .err()
                .is_some_and(|error| error.is_eos()));
        }
    }
}

fn synthetic_points(
    data: Vec<(i64, f64)>,
    ts: i64,
    smoothed: bool,
    anchored: bool,
    counter_aware: bool,
) -> Vec<FPoint> {
    let storage = Arc::new(MemoryStorage::new(vec![series("1", data)]).with_time_range_filtering());
    let time_range = QueryTimeRange::new_range(ts, ts, 60_000);
    let mut selector = Selector::new(storage, time_range, vec![matcher()], tracker());
    selector.lookback_delta_ms = 60_000;
    selector.range_ms = 120_000;
    selector.anchored = anchored;
    selector.smoothed = smoothed;
    selector.counter_aware = counter_aware;
    let mut operator = RangeVectorSelector::new(selector, tracker(), 0);
    operator
        .prepare(&Default::default(), tracker())
        .expect("prepare");
    operator
        .series_metadata(&Vec::new(), tracker())
        .expect("metadata");
    if operator.next_series().is_err() {
        return Vec::new();
    }
    let step = operator.next_step_samples().expect("step data");
    let Some(view) = step.floats else {
        return Vec::new();
    };
    let (head, tail) = view.points();
    [head, tail].concat()
}

#[test]
fn synthetic_points_anchored() {
    assert!(synthetic_points(vec![(120_000, 2.0)], 60_000, false, true, false).is_empty());
    assert_eq!(
        synthetic_points(
            vec![
                (0, 5.0),
                (60_000, 1.0),
                (120_000, 10.0),
                (180_000, 2.0),
                (240_000, 30.0)
            ],
            180_000,
            false,
            true,
            false,
        ),
        vec![
            FPoint::new(60_000, 1.0),
            FPoint::new(120_000, 10.0),
            FPoint::new(180_000, 2.0)
        ]
    );
    assert_eq!(
        synthetic_points(
            vec![(0, 5.0), (120_000, 10.0), (240_000, 30.0)],
            180_000,
            false,
            true,
            false,
        ),
        vec![
            FPoint::new(60_000, 10.0),
            FPoint::new(120_000, 10.0),
            FPoint::new(180_000, 10.0)
        ]
    );
    assert_eq!(
        synthetic_points(
            vec![(0, 1.0), (60_000, 2.0), (120_000, 3.0), (180_000, 4.0)],
            122_000,
            false,
            true,
            false,
        ),
        vec![
            FPoint::new(2_000, 1.0),
            FPoint::new(60_000, 2.0),
            FPoint::new(120_000, 3.0),
            FPoint::new(122_000, 3.0),
        ]
    );
}

#[test]
fn synthetic_points_smoothed() {
    assert!(synthetic_points(vec![(180_000, 2.0)], 60_000, true, false, true).is_empty());
    assert_eq!(
        synthetic_points(
            vec![
                (0, 5.0),
                (60_000, 1.0),
                (120_000, 10.0),
                (180_000, 2.0),
                (240_000, 30.0)
            ],
            180_000,
            true,
            false,
            true,
        ),
        vec![
            FPoint::new(60_000, 1.0),
            FPoint::new(120_000, 10.0),
            FPoint::new(180_000, 2.0)
        ]
    );
    assert_eq!(
        synthetic_points(
            vec![(0, 5.0), (120_000, 10.0), (240_000, 30.0)],
            180_000,
            true,
            false,
            true,
        ),
        vec![
            FPoint::new(60_000, 10.0),
            FPoint::new(120_000, 10.0),
            FPoint::new(180_000, 20.0)
        ]
    );
    assert_eq!(
        synthetic_points(
            vec![(0, 1.0), (60_000, 2.0), (120_000, 3.0), (180_000, 4.0)],
            122_000,
            true,
            false,
            true,
        ),
        vec![
            FPoint::new(2_000, 1.0333333333333334),
            FPoint::new(60_000, 2.0),
            FPoint::new(120_000, 3.0),
            FPoint::new(122_000, 3.033333333333333),
        ]
    );
    assert_eq!(
        synthetic_points(vec![(60_000, 3.0)], 120_000, true, false, true,),
        vec![
            FPoint::new(0, 3.0),
            FPoint::new(60_000, 3.0),
            FPoint::new(120_000, 3.0)
        ]
    );
    assert_eq!(
        synthetic_points(
            vec![(0, 1.0), (60_000, 2.0), (120_000, 3.0), (180_000, 4.0)],
            256_000,
            true,
            false,
            true,
        ),
        vec![
            FPoint::new(136_000, 3.2666666666666666),
            FPoint::new(180_000, 4.0),
            FPoint::new(256_000, 4.0),
        ]
    );
}

#[test]
fn synthetic_points_smoothed_counter_aware() {
    assert_eq!(
        synthetic_points(
            vec![(0, 10.0), (60_000, 5.0), (120_000, 6.0), (180_000, 1.0)],
            122_000,
            true,
            false,
            true,
        ),
        vec![
            FPoint::new(2_000, 0.16666666666666666),
            FPoint::new(60_000, 5.0),
            FPoint::new(120_000, 6.0),
            FPoint::new(122_000, 0.03333333333333333),
        ]
    );
    assert_eq!(
        synthetic_points(
            vec![(0, 10.0), (60_000, 5.0), (120_000, 6.0), (180_000, 1.0)],
            122_000,
            true,
            false,
            false,
        ),
        vec![
            FPoint::new(2_000, 9.833333333333334),
            FPoint::new(60_000, 5.0),
            FPoint::new(120_000, 6.0),
            FPoint::new(122_000, 5.833333333333333),
        ]
    );
}
