#![allow(clippy::unwrap_used)]
// Upstream: pkg/streamingpromql/operators/subquery_test.go::TestSubquery_CloseWithoutPrepare

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::subquery::Subquery;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::{Operator, QueryTimeRange};

#[test]
fn close_without_prepare_is_idempotent() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let inner = TestOperator::new(Vec::new(), Vec::new(), Arc::clone(&tracker));
    let mut subquery = Subquery::new(
        Box::new(inner),
        QueryTimeRange::new_instant(0),
        QueryTimeRange::new_range(0, 120_000, 60_000),
        None,
        0,
        60_000,
        PositionRange::new(0, 10),
        tracker,
    )
    .expect("subquery creation succeeds");

    subquery.close();
    subquery.close();
}
