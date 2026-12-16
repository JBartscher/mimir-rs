#![allow(clippy::unwrap_used)]
use mimir_streamingpromql::sliceutil::backwards_index_func;

fn check(input: &[i32], expected: isize) {
    assert_eq!(expected, backwards_index_func(input, |value| *value == 5));
}

// Upstream: pkg/streamingpromql/sliceutil/slices_test.go::TestBackwardsIndexFunc
#[test]
fn test_backwards_index_func() {
    check(&[], -1);
    check(&[1, 2, 3], -1);
    check(&[5], 0);
    check(&[6], -1);
    check(&[1, 2, 5, 5, 4], 3);
    check(&[1, 2, 5, 5, 5], 4);
    check(&[5, 1, 2, 3], 0);
}
