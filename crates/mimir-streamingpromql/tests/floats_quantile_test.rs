#![allow(clippy::unwrap_used)]
use mimir_streamingpromql::floats::quantile;

fn check(q: f64, values: &[f64], expected: f64) {
    let mut values = values.to_vec();
    let got = quantile(q, &mut values);
    if expected.is_nan() {
        assert!(got.is_nan(), "expected NaN, got {got}");
    } else {
        assert_eq!(expected, got);
    }
}

// Upstream: pkg/streamingpromql/floats/quantile_test.go::TestQuantile
#[test]
fn test_quantile() {
    check(0.5, &[], f64::NAN);
    check(f64::NAN, &[1.0, 2.0, 3.0], f64::NAN);
    check(-0.1, &[1.0, 2.0, 3.0], f64::NEG_INFINITY);
    check(1.1, &[1.0, 2.0, 3.0], f64::INFINITY);
    check(0.5, &[3.0, 1.0, 2.0], 2.0);
    check(0.5, &[4.0, 1.0, 2.0, 3.0], 2.5);
    check(0.25, &[1.0, 2.0, 3.0, 4.0], 1.75);
    check(0.75, &[1.0, 2.0, 3.0, 4.0], 3.25);
    check(0.0, &[10.0, 20.0, 30.0], 10.0);
    check(1.0, &[10.0, 20.0, 30.0], 30.0);
}
