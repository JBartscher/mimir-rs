#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning_test.go.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_streamingpromql::engine::{Engine, EngineOptions, QueryLimits, QueryTracker};
use mimir_streamingpromql::expression::build_plan;
use mimir_streamingpromql::types::QueryTimeRange;

#[derive(Default)]
struct RecordingQueryTracker {
    entries: Mutex<Vec<(String, String, QueryTimeRange, bool)>>,
}

impl QueryTracker for RecordingQueryTracker {
    fn insert(&self, query: &str, stage: &str, time_range: QueryTimeRange) -> Result<u64, String> {
        let mut entries = self.entries.lock().unwrap();
        entries.push((query.to_string(), stage.to_string(), time_range, false));
        Ok(entries.len() as u64 - 1)
    }

    fn delete(&self, id: u64) {
        if let Some(entry) = self.entries.lock().unwrap().get_mut(id as usize) {
            entry.3 = true;
        }
    }
}

// Upstream: pkg/streamingpromql/planning_test.go::TestQueryPlanner_ActivityTracking
#[test]
fn test_query_planner_activity_tracking() {
    let tracker = Arc::new(RecordingQueryTracker::default());
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default())
        .unwrap()
        .with_active_query_tracker(tracker.clone());
    let time_range = QueryTimeRange::new_instant(1_000);
    engine
        .planner()
        .new_query_plan("test", time_range, 300_000, false, Vec::new())
        .unwrap();

    assert_eq!(
        vec![("test".to_string(), "planning".to_string(), time_range, true)],
        *tracker.entries.lock().unwrap()
    );
}

// Upstream: pkg/streamingpromql/planning_test.go::TestInfoQueriedTimeRange
#[test]
fn test_info_queried_time_range() {
    let lookback_delta = Duration::from_millis(300_000);
    let eval_time = 40 * 60_000;
    let time_range = QueryTimeRange::new_instant(eval_time);
    for (expr, expected_min_t, expected_max_t) in [
        (
            "info(last_over_time(metric[1m] @ 120))",
            120_000 - 300_000 + 1,
            120_000,
        ),
        (
            "info(metric @ 120 or other_metric @ 180)",
            120_000 - 300_000 + 1,
            eval_time,
        ),
    ] {
        let plan = build_plan(expr, time_range, 300_000, false, Vec::new()).unwrap();
        let queried = plan
            .root
            .as_deref()
            .unwrap()
            .queried_time_range(time_range, lookback_delta)
            .unwrap();
        assert_eq!(expected_min_t, queried.min_t, "{expr}");
        assert_eq!(expected_max_t, queried.max_t, "{expr}");
        assert!(queried.any_data_queried, "{expr}");
    }
}

// Upstream: pkg/streamingpromql/planning_test.go::TestPlanningAssignsNodeIds
#[test]
fn test_planning_assigns_node_ids() {
    let plan = build_plan(
        "foo + foo",
        QueryTimeRange::new_instant(1_000),
        300_000,
        false,
        Vec::new(),
    )
    .unwrap();
    let root = plan.root.as_deref().unwrap();
    assert_eq!(1, root.get_node_id());
    let lhs = root.child(0).unwrap();
    let rhs = root.child(1).unwrap();
    assert_eq!(2, lhs.get_node_id());
    assert_eq!(3, rhs.get_node_id());
    assert_eq!(0, lhs.child_count());
    assert_eq!(0, rhs.child_count());
}
