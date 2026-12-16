#![allow(clippy::unwrap_used)]
//! Ported from github.com/prometheus/prometheus/promql/functions_internal_test.go

use mimir_promql::engine::functions::{
    histogram_rate, interpolate, interpolate_histograms, kahan_inc,
};
use mimir_promql::engine::{Annotations, FPoint, HPoint, Labels};
use mimir_promql::PositionRange;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_internal_test.go::TestHistogramRateCounterResetHint
fn test_histogram_rate_counter_reset_hint() {
    let points = [
        HPoint {
            t: 0,
            h: FloatHistogram {
                counter_reset_hint: CounterResetHint::CounterReset,
                count: 5.0,
                sum: 5.0,
                ..Default::default()
            },
        },
        HPoint {
            t: 1,
            h: FloatHistogram {
                counter_reset_hint: CounterResetHint::UnknownCounterReset,
                count: 10.0,
                sum: 10.0,
                ..Default::default()
            },
        },
    ];
    let labels = Labels::from_pairs([("__name__", "foo")]);

    let (fh, _) = histogram_rate(&points, &[], false, &labels, PositionRange::default());
    assert_eq!(CounterResetHint::GaugeType, fh.unwrap().counter_reset_hint);

    let (fh, _) = histogram_rate(&points, &[], true, &labels, PositionRange::default());
    assert_eq!(CounterResetHint::GaugeType, fh.unwrap().counter_reset_hint);
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_internal_test.go::TestKahanSumInc
fn test_kahan_sum_inc() {
    let test_cases = [
        ("+Inf + anything = +Inf", f64::INFINITY, 2.0, f64::INFINITY),
        (
            "-Inf + anything = -Inf",
            f64::NEG_INFINITY,
            2.0,
            f64::NEG_INFINITY,
        ),
        (
            "+Inf + -Inf = NaN",
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
        ),
        ("NaN + anything = NaN", f64::NAN, 2.0, f64::NAN),
        ("NaN + Inf = NaN", f64::NAN, f64::INFINITY, f64::NAN),
        ("NaN + -Inf = NaN", f64::NAN, f64::NEG_INFINITY, f64::NAN),
    ];

    fn run_test(a: f64, b: f64, expected: f64) {
        let (sum, c) = kahan_inc(b, a, 0.0);
        let result = sum + c;
        if expected.is_nan() {
            assert!(
                result.is_nan(),
                "expected result to be NaN, but got {result} (from {sum} + {c})"
            );
        } else {
            assert_eq!(
                expected, result,
                "expected result to be {expected}, but got {result} (from {sum} + {c})"
            );
        }
    }

    for (name, first, second, expected) in test_cases {
        run_test(first, second, expected);
        run_test(second, first, expected);
        let _ = name;
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_internal_test.go::TestInterpolate
fn test_interpolate() {
    let tests = [
        (
            FPoint { t: 1, f: 100.0 },
            FPoint { t: 2, f: 200.0 },
            1,
            false,
            100.0,
        ),
        (
            FPoint { t: 0, f: 100.0 },
            FPoint { t: 2, f: 200.0 },
            1,
            false,
            150.0,
        ),
        (
            FPoint { t: 0, f: 200.0 },
            FPoint { t: 2, f: 100.0 },
            1,
            false,
            150.0,
        ),
        (
            FPoint { t: 0, f: 200.0 },
            FPoint { t: 2, f: 0.0 },
            1,
            true,
            0.0,
        ),
        (
            FPoint { t: 0, f: 200.0 },
            FPoint { t: 2, f: 100.0 },
            1,
            true,
            50.0,
        ),
        (
            FPoint { t: 0, f: 500.0 },
            FPoint { t: 2, f: 100.0 },
            1,
            true,
            50.0,
        ),
        (
            FPoint { t: 0, f: 500.0 },
            FPoint { t: 10, f: 0.0 },
            1,
            true,
            0.0,
        ),
    ];
    for (p1, p2, t, is_counter, expected) in tests {
        assert_eq!(expected, interpolate(p1, p2, t, is_counter));
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/functions_internal_test.go::TestInterpolateHistograms
fn test_interpolate_histograms() {
    let h1 = FloatHistogram {
        count: 1.0,
        sum: 1.0,
        counter_reset_hint: CounterResetHint::UnknownCounterReset,
        ..Default::default()
    };
    let h2 = FloatHistogram {
        count: 3.0,
        sum: 3.0,
        counter_reset_hint: CounterResetHint::UnknownCounterReset,
        ..Default::default()
    };
    let h2_reset = FloatHistogram {
        count: 1.0,
        sum: 1.0,
        counter_reset_hint: CounterResetHint::CounterReset,
        ..Default::default()
    };
    let pos = PositionRange::default();

    let tests = [
        ("exact match t1", false, 0, 20, 0, false, 1.0),
        ("exact match t2", false, 0, 20, 20, false, 3.0),
        ("midpoint no reset", false, 0, 20, 10, false, 2.0),
        ("counter midpoint no reset", false, 0, 20, 10, true, 2.0),
        (
            "counter midpoint with reset: scale from zero",
            true,
            0,
            20,
            10,
            true,
            0.5,
        ),
        ("quarter point", false, 0, 20, 5, false, 1.5),
    ];

    for (name, use_reset, t1, t2, t, is_counter, want_count) in tests {
        let mut annos = Annotations::new();
        let h2 = if use_reset { &h2_reset } else { &h2 };
        let result =
            interpolate_histograms(&h1, t1, h2, t2, t, is_counter, &mut annos, pos).unwrap();
        assert_eq!(want_count, result.count, "{name}");
    }
}
