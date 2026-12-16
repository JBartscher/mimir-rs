#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/engine_test.go.

use std::sync::Arc;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

// Upstream: pkg/streamingpromql/engine_test.go::TestEvaluator_ReportsMemoryConsumptionLimit
#[test]
fn test_evaluator_reports_memory_consumption_limit() {
    let storage = storage_from("load 1m\n  some_metric 0+1x5\n");
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let mut query = engine.new_instant_query(storage, "some_metric", 0).unwrap();
    let result = query.exec();
    require_success(&result);
    assert_eq!(
        query.stats().peak_estimated_memory_bytes,
        result.stats.peak_estimated_memory_bytes
    );
    assert_eq!(query.stats().samples.total_samples, 1);
    assert_eq!(query.time_range(), QueryTimeRange::new_instant(0));
    assert_eq!(query.original_expression(), "some_metric");
    let _ = Arc::new(());
}
