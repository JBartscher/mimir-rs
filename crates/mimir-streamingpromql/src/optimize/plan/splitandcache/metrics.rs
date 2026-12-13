//! Metrics emitted by the split-and-cache optimization pass and operators.
//!
//! The prometheus constructors are ported from
//! github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache/metrics.go.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

#[derive(Debug, Default)]
pub struct ResultsCacheMetrics {
    pub cache_requests: AtomicU64,
    pub cache_hits: AtomicU64,
    pub used_extents: AtomicU64,
    pub evaluated_extents: AtomicU64,
    pub cache_entries_written: AtomicU64,
    unconsumed_series_read: Mutex<Vec<u64>>,
}

impl ResultsCacheMetrics {
    pub fn record_cache_request(&self, count: u64) {
        self.cache_requests.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_cache_hits(&self, count: u64) {
        self.cache_hits.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_used_extent(&self) {
        self.used_extents.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_evaluated_extent(&self) {
        self.evaluated_extents.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_cache_entry_written(&self) {
        self.cache_entries_written.fetch_add(1, Ordering::Relaxed);
    }

    pub fn observe_unconsumed_series_read(&self, count: u64) {
        if let Ok(mut observations) = self.unconsumed_series_read.lock() {
            observations.push(count);
        }
    }

    pub fn unconsumed_series_observations(&self) -> Vec<u64> {
        self.unconsumed_series_read
            .lock()
            .map(|observations| observations.clone())
            .unwrap_or_default()
    }
}

pub const NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE: &str = "unaligned-time-range";
pub const NOT_CACHABLE_REASON_TOO_NEW: &str = "too-new";
pub const NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE: &str = "has-modifiers";

/// Go `NewQueryResultCacheSkippedCounter`.
pub fn new_query_result_cache_skipped_counter(
    registry: &prometheus::Registry,
) -> prometheus::Result<prometheus::CounterVec> {
    let counter = prometheus::CounterVec::new(
        prometheus::Opts::new(
            "cortex_frontend_query_result_cache_skipped_total",
            "Total number of times a query was not cacheable. This metric is tracked for each request when time-splitting is running inside MQE, and for each partial query otherwise.",
        ),
        &["reason"],
    )?;
    registry.register(Box::new(counter.clone()))?;
    for reason in [
        NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE,
        NOT_CACHABLE_REASON_TOO_NEW,
        NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE,
    ] {
        counter.with_label_values(&[reason]);
    }
    Ok(counter)
}

fn register_counter(
    registry: &prometheus::Registry,
    name: &str,
    help: &str,
) -> prometheus::Result<prometheus::Counter> {
    let counter = prometheus::Counter::new(name, help)?;
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

/// Go `NewQueryResultCacheAttemptedCounter`.
pub fn new_query_result_cache_attempted_counter(
    registry: &prometheus::Registry,
) -> prometheus::Result<prometheus::Counter> {
    register_counter(
        registry,
        "cortex_frontend_query_result_cache_attempted_total",
        "Total number of queries that were attempted to be fetched from cache. This metric is tracked for each request when time-splitting is running inside MQE, and for each partial query otherwise.",
    )
}

/// Go `NewSplitQueriesCounter`.
pub fn new_split_queries_counter(
    registry: &prometheus::Registry,
) -> prometheus::Result<prometheus::Counter> {
    register_counter(
        registry,
        "cortex_frontend_split_queries_total",
        "Total number of underlying query requests after the split by interval is applied.",
    )
}

/// Go `NewSplitRequestsCounter`.
pub fn new_split_requests_counter(
    registry: &prometheus::Registry,
) -> prometheus::Result<prometheus::Counter> {
    register_counter(
        registry,
        "cortex_frontend_split_requests_total",
        r#"Total number of query requests where splitting was applied. This metric is only tracked when time-splitting is running inside MQE. Use cortex_frontend_query_range_duration_seconds{method="split_by_interval_and_results_cache"} when not running inside MQE."#,
    )
}
