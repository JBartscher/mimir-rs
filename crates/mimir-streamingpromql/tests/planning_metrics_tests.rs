#![allow(clippy::unwrap_used)]
//! Port of upstream planning metrics tests.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/metrics/planning_metrics_tracker_test.go

use mimir_streamingpromql::planning::metrics::new_metrics_tracker;

// Upstream: pkg/streamingpromql/planning/metrics/planning_metrics_tracker_test.go::TestNewStepInvariantExpressionMetricsTrackerNodes
#[test]
fn upstream_planning_metrics_test_new_step_invariant_expression_metrics_tracker_nodes() {
    let registry = prometheus::Registry::new();
    let tracker = new_metrics_tracker(&registry);

    assert_eq!(0.0, tracker.step_invariant_tracker.nodes());
    assert_eq!(0.0, tracker.step_invariant_tracker.steps());

    tracker
        .step_invariant_tracker
        .on_step_invariant_expression_added(10);
    assert_eq!(1.0, tracker.step_invariant_tracker.nodes());
    assert_eq!(9.0, tracker.step_invariant_tracker.steps());

    tracker
        .step_invariant_tracker
        .on_step_invariant_expression_added(5);
    assert_eq!(2.0, tracker.step_invariant_tracker.nodes());
    assert_eq!(13.0, tracker.step_invariant_tracker.steps());
}
