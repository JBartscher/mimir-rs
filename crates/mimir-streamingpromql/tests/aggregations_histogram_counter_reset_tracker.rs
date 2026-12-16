#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/aggregations/histogram_counter_reset_tracker_test.go::TestCounterResets
// Upstream: pkg/streamingpromql/operators/aggregations/histogram_counter_reset_tracker_test.go::TestCounterResetsSeries

use mimir_streamingpromql::operators::aggregations::HistogramCounterResetTracker;
use mimir_tsdb::chunkenc::CounterResetHint;

#[test]
fn counter_resets() {
    let cases: Vec<(Vec<CounterResetHint>, bool)> = vec![
        (
            vec![
                CounterResetHint::NotCounterReset,
                CounterResetHint::NotCounterReset,
            ],
            false,
        ),
        (
            vec![
                CounterResetHint::UnknownCounterReset,
                CounterResetHint::UnknownCounterReset,
            ],
            false,
        ),
        (
            vec![
                CounterResetHint::CounterReset,
                CounterResetHint::CounterReset,
            ],
            false,
        ),
        (
            vec![CounterResetHint::GaugeType, CounterResetHint::GaugeType],
            false,
        ),
        (
            vec![
                CounterResetHint::NotCounterReset,
                CounterResetHint::UnknownCounterReset,
            ],
            false,
        ),
        (
            vec![
                CounterResetHint::NotCounterReset,
                CounterResetHint::GaugeType,
            ],
            false,
        ),
        (
            vec![
                CounterResetHint::NotCounterReset,
                CounterResetHint::CounterReset,
            ],
            true,
        ),
        (
            vec![CounterResetHint::CounterReset, CounterResetHint::GaugeType],
            false,
        ),
        (
            vec![
                CounterResetHint::CounterReset,
                CounterResetHint::UnknownCounterReset,
            ],
            false,
        ),
        (
            vec![
                CounterResetHint::GaugeType,
                CounterResetHint::UnknownCounterReset,
            ],
            false,
        ),
        (
            vec![
                CounterResetHint::NotCounterReset,
                CounterResetHint::UnknownCounterReset,
                CounterResetHint::CounterReset,
            ],
            true,
        ),
        (
            vec![
                CounterResetHint::NotCounterReset,
                CounterResetHint::GaugeType,
                CounterResetHint::CounterReset,
            ],
            true,
        ),
        (
            vec![
                CounterResetHint::NotCounterReset,
                CounterResetHint::UnknownCounterReset,
                CounterResetHint::GaugeType,
            ],
            false,
        ),
    ];
    for (mut hints, expected) in cases {
        for reverse in [false, true] {
            if reverse {
                hints.reverse();
            }
            let mut tracker = HistogramCounterResetTracker::new(1);
            tracker.init(0, hints[0]);
            if hints.len() > 2 {
                for hint in &hints[1..hints.len() - 1] {
                    let _ = tracker.check_counter_reset_conflicts(0, *hint);
                }
            }
            assert_eq!(
                expected,
                tracker.check_counter_reset_conflicts(0, hints[hints.len() - 1])
            );
        }
    }
}

#[test]
fn counter_resets_series() {
    let mut tracker = HistogramCounterResetTracker::new(2);
    tracker.init(0, CounterResetHint::UnknownCounterReset);
    tracker.init(1, CounterResetHint::NotCounterReset);
    assert!(!tracker.check_counter_reset_conflicts(0, CounterResetHint::NotCounterReset));
    assert!(tracker.check_counter_reset_conflicts(1, CounterResetHint::CounterReset));
    assert!(tracker.check_counter_reset_conflicts(0, CounterResetHint::CounterReset));
    assert!(!tracker.check_counter_reset_conflicts(1, CounterResetHint::NotCounterReset));
}
