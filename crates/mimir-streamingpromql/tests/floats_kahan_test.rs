#![allow(clippy::unwrap_used)]
use mimir_streamingpromql::floats::kahan_sum_inc;

fn test_case(first: f64, second: f64, expected: f64) {
    for (a, b) in [(first, second), (second, first)] {
        let (sum, c) = kahan_sum_inc(b, a, 0.0);
        let result = sum + c;
        if expected.is_nan() {
            assert!(
                result.is_nan(),
                "expected NaN, got {result} (from {sum} + {c})"
            );
        } else {
            assert_eq!(
                expected, result,
                "expected {expected}, got {result} (from {sum} + {c})"
            );
        }
    }
}

// Upstream: pkg/streamingpromql/floats/kahan_test.go::TestKahanSumInc
#[test]
fn test_kahan_sum_inc() {
    test_case(f64::INFINITY, 2.0, f64::INFINITY);
    test_case(f64::NEG_INFINITY, 2.0, f64::NEG_INFINITY);
    test_case(f64::INFINITY, f64::NEG_INFINITY, f64::NAN);
    test_case(f64::NAN, 2.0, f64::NAN);
    test_case(f64::NAN, f64::INFINITY, f64::NAN);
    test_case(f64::NAN, f64::NEG_INFINITY, f64::NAN);
}
