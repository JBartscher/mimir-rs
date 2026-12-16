#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/sharding_test.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::SafeStats;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::optimize::ast::sharding::ShardedAvg;
use mimir_streamingpromql::types::QueryTimeRange;
use mimir_streamingpromql::types::{Operator, OperatorEvaluationStats};

// Upstream: pkg/streamingpromql/optimize/ast/sharding/sharding_test.go::TestQuerySharding_AvgStats
#[test]
fn test_query_sharding_avg_stats() {
    let time_range = QueryTimeRange::new_instant(0);
    let mut stats = OperatorEvaluationStats::new(time_range, 0, SafeStats::new());
    stats
        .track_sample_for_instant_vector_selector(0, 10, &[], 1)
        .unwrap();

    let mut inner = TestOperator::new(
        Vec::new(),
        Vec::new(),
        Arc::new(MemoryConsumptionTracker::unlimited()),
    );
    inner.evaluation_stats = Some(stats);
    let mut operator = ShardedAvg::new(Box::new(inner)).unwrap();
    let (mut stats, _) = operator.finalize().unwrap();
    let (samples, _) = stats.finalize_and_compute_prometheus_stats();

    assert_eq!(5, samples.total_samples);
    assert_eq!(5, samples.samples_read);
}
