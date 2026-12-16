#![allow(clippy::unwrap_used)]
include!("comparisons_runner_support/mod.rs");

// Upstream: pkg/streamingpromql/comparisons/comparisons_test.go::TestUpstreamTestCases
#[test]
fn test_upstream_test_cases() {
    run_upstream_test_cases();
}

// Upstream: pkg/streamingpromql/comparisons/comparisons_test.go::TestOurTestCases
#[test]
fn test_our_test_cases() {
    run_our_test_cases();
}
