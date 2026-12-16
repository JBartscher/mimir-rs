#![allow(clippy::unwrap_used)]
//! Ports of upstream planning/core time range tests.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/core.

#[allow(dead_code, unused_imports)]
mod planning_test_helpers;

use std::time::Duration;

use mimir_streamingpromql::planning::core::{MatrixSelector, Subquery, VectorSelector};
use mimir_streamingpromql::planning::{Node, SplitNode};
use planning_test_helpers::*;

const HOUR_MS: i64 = 3_600_000;
const MINUTE_MS: i64 = 60_000;

// Upstream: pkg/streamingpromql/planning/core/vector_selector_test.go::TestVectorSelector_QueriedTimeRange
#[test]
fn upstream_planning_core_test_vector_selector_queried_time_range() {
    let start = HOUR_MS;
    let end = 2 * HOUR_MS;
    let query_range = range(start, end, MINUTE_MS);
    let lookback = 7 * MINUTE_MS;
    let offset = 3 * MINUTE_MS;
    let timestamp = 5 * HOUR_MS;
    let lb = Duration::from_millis(lookback as u64);

    let mut selector = vector_selector(Vec::new());
    assert_eq!(
        qtr(start - lookback + 1, end),
        selector
            .queried_time_range(query_range, lb)
            .expect("queried range")
    );

    selector.details.timestamp = ts(timestamp);
    assert_eq!(
        qtr(timestamp - lookback + 1, timestamp),
        selector
            .queried_time_range(query_range, lb)
            .expect("queried range")
    );

    let mut selector = vector_selector(Vec::new());
    selector.details.offset = dur(offset);
    assert_eq!(
        qtr(start - lookback - offset + 1, end - offset),
        selector
            .queried_time_range(query_range, lb)
            .expect("queried range")
    );

    selector.details.timestamp = ts(timestamp);
    assert_eq!(
        qtr(timestamp - lookback - offset + 1, timestamp - offset),
        selector
            .queried_time_range(query_range, lb)
            .expect("queried range")
    );
}

// Upstream: pkg/streamingpromql/planning/core/matrix_selector_test.go::TestMatrixSelector_QueriedTimeRange
#[test]
fn upstream_planning_core_test_matrix_selector_queried_time_range() {
    let start = HOUR_MS;
    let end = 2 * HOUR_MS;
    let query_range = range(start, end, MINUTE_MS);
    let range_ms = 7 * MINUTE_MS;
    let offset = 3 * MINUTE_MS;
    let timestamp = 5 * HOUR_MS;
    let lookback = 100 * MINUTE_MS;
    let lb = Duration::from_millis(lookback as u64);

    let mut selector = matrix_selector(Vec::new(), range_ms);
    assert_eq!(
        qtr(start - range_ms + 1, end),
        selector
            .queried_time_range(query_range, lb)
            .expect("queried range")
    );

    selector.details.timestamp = ts(timestamp);
    assert_eq!(
        qtr(timestamp - range_ms + 1, timestamp),
        selector
            .queried_time_range(query_range, lb)
            .expect("queried range")
    );

    let mut selector = matrix_selector(Vec::new(), range_ms);
    selector.details.offset = dur(offset);
    assert_eq!(
        qtr(start - range_ms - offset + 1, end - offset),
        selector
            .queried_time_range(query_range, lb)
            .expect("queried range")
    );

    selector.details.timestamp = ts(timestamp);
    assert_eq!(
        qtr(timestamp - range_ms - offset + 1, timestamp - offset),
        selector
            .queried_time_range(query_range, lb)
            .expect("queried range")
    );
}

// Upstream: pkg/streamingpromql/planning/core/matrix_selector_test.go::TestMatrixSelector_QueriedTimeRangeWithSubRange
#[test]
fn upstream_planning_core_test_matrix_selector_queried_time_range_with_sub_range() {
    let start = HOUR_MS;
    let end = 2 * HOUR_MS;
    let query_range = range(start, end, MINUTE_MS);
    let original_timestamp = 5 * HOUR_MS;
    let original_range = 7 * MINUTE_MS;
    let original_offset = 3 * MINUTE_MS;
    let range_ms = 11 * MINUTE_MS;
    let offset_ms = -2 * MINUTE_MS;
    let timestamp = 6 * HOUR_MS;
    let lookback = Duration::from_millis(100 * MINUTE_MS as u64);

    let mut selector = matrix_selector(Vec::new(), original_range);
    selector.details.offset = dur(original_offset);
    selector.details.timestamp = ts(original_timestamp);

    let params = range_params(range_ms, offset_ms, None);
    assert_eq!(
        qtr(start - range_ms - offset_ms + 1, end - offset_ms),
        selector
            .queried_time_range_with_sub_range(query_range, params, lookback)
            .expect("queried range")
    );

    let params = range_params(range_ms, offset_ms, Some(timestamp));
    assert_eq!(
        qtr(timestamp - range_ms - offset_ms + 1, timestamp - offset_ms),
        selector
            .queried_time_range_with_sub_range(query_range, params, lookback)
            .expect("queried range")
    );
}

fn subq() -> Subquery {
    let inner = Box::new(vector_selector(Vec::new()));
    let mut node = subquery(inner, 60_000, 5_000);
    node.details.range = dur(MINUTE_MS);
    node
}

// Upstream: pkg/streamingpromql/planning/core/subquery_test.go::TestSubquery_ChildrenTimeRange
#[test]
fn upstream_planning_core_test_subquery_children_time_range() {
    let cases = [
        (
            subq(),
            range(200_000, 220_000, 5_000),
            range(145_000, 220_000, 5_000),
        ),
        (
            subq(),
            range(201_000, 220_000, 5_000),
            range(145_000, 216_000, 5_000),
        ),
        (
            {
                let mut node = subq();
                node.details.offset = dur(MINUTE_MS);
                node
            },
            range(200_000, 220_000, 5_000),
            range(85_000, 160_000, 5_000),
        ),
        (
            {
                let mut node = subq();
                node.details.offset = dur(MINUTE_MS);
                node
            },
            range(201_000, 220_000, 5_000),
            range(85_000, 156_000, 5_000),
        ),
        (
            {
                let mut node = subq();
                node.details.timestamp = ts(123_456);
                node
            },
            range(201_000, 220_000, 5_000),
            range(65_000, 123_456, 5_000),
        ),
        (
            {
                let mut node = subq();
                node.details.timestamp = ts(123_456);
                node.details.offset = dur(MINUTE_MS);
                node
            },
            range(201_000, 220_000, 5_000),
            range(5_000, 63_456, 5_000),
        ),
        (subq(), instant(200_000), range(145_000, 200_000, 5_000)),
    ];

    for (node, input, expected) in cases {
        let actual = node.children_time_range(input);
        assert_eq!(expected, actual);
    }
}

// Upstream: pkg/streamingpromql/planning/core/subquery_test.go::TestSubquery_QueriedTimeRangeWithSubRange
#[test]
fn upstream_planning_core_test_subquery_queried_time_range_with_sub_range() {
    let base = 0;
    let original_timestamp = 10 * HOUR_MS;
    let lookback = Duration::from_millis(5 * MINUTE_MS as u64);
    let mut inner = vector_selector(Vec::new());
    inner.details.offset = dur(2 * MINUTE_MS);
    let mut node = subquery(Box::new(inner), HOUR_MS, 10 * MINUTE_MS);
    node.details.offset = dur(20 * MINUTE_MS);
    node.details.timestamp = ts(original_timestamp);

    let query_range = instant(2 * HOUR_MS + 5 * MINUTE_MS);
    let params = range_params(30 * MINUTE_MS, 5 * MINUTE_MS, None);
    assert_eq!(
        qtr(base + 93 * MINUTE_MS + 1, base + 118 * MINUTE_MS),
        node.queried_time_range_with_sub_range(query_range, params, lookback)
            .expect("queried range")
    );

    let params = range_params(30 * MINUTE_MS, -5 * MINUTE_MS, None);
    assert_eq!(
        qtr(base + 103 * MINUTE_MS + 1, base + 128 * MINUTE_MS),
        node.queried_time_range_with_sub_range(query_range, params, lookback)
            .expect("queried range")
    );

    let params = range_params(
        30 * MINUTE_MS,
        5 * MINUTE_MS,
        Some(3 * HOUR_MS + 5 * MINUTE_MS),
    );
    assert_eq!(
        qtr(base + 153 * MINUTE_MS + 1, base + 178 * MINUTE_MS),
        node.queried_time_range_with_sub_range(query_range, params, lookback)
            .expect("queried range")
    );
}

#[test]
fn imports_are_used() {
    let _ = MatrixSelector::default();
    let _ = VectorSelector::default();
}
