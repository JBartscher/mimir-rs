#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/stats/stats.go.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use mimir_querier::stats::{SafeStats, SelectorCardinality, StatsContext};

fn context_stats() -> Arc<SafeStats> {
    StatsContext::with_empty_stats().0
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_WallTime
#[test]
fn test_stats_wall_time() {
    let stats = context_stats();
    stats.add_wall_time(Duration::from_secs(1));
    stats.add_wall_time(Duration::from_secs(1));
    assert_eq!(stats.load_wall_time(), Duration::from_secs(2));
    assert_eq!(SafeStats::default().load_wall_time(), Duration::ZERO);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddFetchedSeries
#[test]
fn test_stats_add_fetched_series() {
    let stats = context_stats();
    stats.add_fetched_series(100);
    stats.add_fetched_series(50);
    assert_eq!(stats.load_fetched_series(), 150);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddFetchedChunkBytes
#[test]
fn test_stats_add_fetched_chunk_bytes() {
    let stats = context_stats();
    stats.add_fetched_chunk_bytes(4096);
    stats.add_fetched_chunk_bytes(4096);
    assert_eq!(stats.load_fetched_chunk_bytes(), 8192);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddFetchedChunks
#[test]
fn test_stats_add_fetched_chunks() {
    let stats = context_stats();
    stats.add_fetched_chunks(20);
    stats.add_fetched_chunks(22);
    assert_eq!(stats.load_fetched_chunks(), 42);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddShardedQueries
#[test]
fn test_stats_add_sharded_queries() {
    let stats = context_stats();
    stats.add_sharded_queries(20);
    stats.add_sharded_queries(22);
    assert_eq!(stats.load_sharded_queries(), 42);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddSplitQueries
#[test]
fn test_stats_add_split_queries() {
    let stats = context_stats();
    stats.add_split_queries(10);
    stats.add_split_queries(11);
    assert_eq!(stats.load_split_queries(), 21);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_QueueTime
#[test]
fn test_stats_queue_time() {
    let stats = context_stats();
    stats.add_queue_time(Duration::from_secs(1));
    stats.add_queue_time(Duration::from_secs(1));
    assert_eq!(stats.load_queue_time(), Duration::from_secs(2));
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_SamplesProcessed
#[test]
fn test_stats_samples_processed() {
    let stats = context_stats();
    stats.add_samples_processed(10);
    stats.add_samples_processed(20);
    assert_eq!(stats.load_samples_processed(), 30);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddRemoteExecutionRequests
#[test]
fn test_stats_add_remote_execution_requests() {
    let stats = context_stats();
    stats.add_remote_execution_requests(4096);
    stats.add_remote_execution_requests(4096);
    assert_eq!(stats.load_remote_execution_request_count(), 8192);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_EquivalentSamplesRead
#[test]
fn test_stats_equivalent_samples_read() {
    let stats = context_stats();
    stats.add_equivalent_samples_read(10);
    stats.add_equivalent_samples_read(20);
    assert_eq!(stats.load_equivalent_samples_read(), 30);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_PhysicalSamplesRead
#[test]
fn test_stats_physical_samples_read() {
    let stats = context_stats();
    stats.add_physical_samples_read(10);
    stats.add_physical_samples_read(20);
    assert_eq!(stats.load_physical_samples_read(), 30);
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_AddRetries
#[test]
fn test_stats_add_retries() {
    let stats = context_stats();
    stats.add_retries(2);
    stats.add_retries(3);
    assert_eq!(stats.load_retries(), 5);
}

fn cardinality(count: u64) -> SelectorCardinality {
    SelectorCardinality {
        series_count: count,
        ..Default::default()
    }
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_SelectorCardinalities
#[test]
fn test_stats_selector_cardinalities() {
    let stats = context_stats();
    let sc1 = SelectorCardinality {
        min_t: 100,
        max_t: 200,
        series_count: 10,
        ..Default::default()
    };
    let sc2 = SelectorCardinality {
        min_t: 300,
        max_t: 400,
        series_count: 20,
        ..Default::default()
    };
    stats.add_seen_selector_cardinality(sc1.clone());
    stats.add_seen_selector_cardinality(sc2.clone());
    assert_eq!(
        stats.load_seen_selector_cardinalities(),
        Some(vec![sc1.clone(), sc2.clone()])
    );
    stats.add_estimated_selector_cardinality(sc2.clone());
    stats.add_estimated_selector_cardinality(sc1.clone());
    assert_eq!(
        stats.load_estimated_selector_cardinalities(),
        Some(vec![sc2.clone(), sc1.clone()])
    );
    assert_eq!(
        stats.load_seen_selector_cardinalities(),
        Some(vec![sc1, sc2])
    );

    let stats = context_stats();
    stats.add_seen_selector_cardinality(cardinality(1));
    stats.add_estimated_selector_cardinality(cardinality(2));
    let mut seen = stats.load_seen_selector_cardinalities().unwrap();
    seen[0].series_count = 999;
    let mut estimated = stats.load_estimated_selector_cardinalities().unwrap();
    estimated[0].series_count = 999;
    assert_eq!(
        stats.load_seen_selector_cardinalities().unwrap()[0].series_count,
        1
    );
    assert_eq!(
        stats.load_estimated_selector_cardinalities().unwrap()[0].series_count,
        2
    );
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_Merge
#[test]
fn test_stats_merge() {
    let stats1 = SafeStats::default();
    stats1.add_wall_time(Duration::from_millis(1));
    stats1.add_fetched_series(50);
    stats1.add_fetched_chunk_bytes(42);
    stats1.add_fetched_chunks(10);
    stats1.add_sharded_queries(20);
    stats1.add_split_queries(10);
    stats1.add_queue_time(Duration::from_secs(5));
    stats1.add_samples_processed(10);
    stats1.add_remote_execution_requests(12);
    stats1.add_equivalent_samples_read(13);
    stats1.add_physical_samples_read(14);
    stats1.add_retries(2);
    let sc1 = cardinality(10);
    let esc1 = cardinality(100);
    stats1.add_seen_selector_cardinality(sc1.clone());
    stats1.add_estimated_selector_cardinality(esc1.clone());

    let stats2 = SafeStats::default();
    stats2.add_wall_time(Duration::from_secs(1));
    stats2.add_fetched_series(60);
    stats2.add_fetched_chunk_bytes(100);
    stats2.add_fetched_chunks(11);
    stats2.add_sharded_queries(21);
    stats2.add_split_queries(11);
    stats2.add_queue_time(Duration::from_secs(10));
    stats2.add_samples_processed(20);
    stats2.add_remote_execution_requests(14);
    stats2.add_equivalent_samples_read(15);
    stats2.add_physical_samples_read(16);
    stats2.add_retries(3);
    let sc2 = cardinality(20);
    let esc2 = cardinality(200);
    stats2.add_seen_selector_cardinality(sc2.clone());
    stats2.add_estimated_selector_cardinality(esc2.clone());

    stats1.merge(&stats2);
    assert_eq!(stats1.load_wall_time(), Duration::from_millis(1001));
    assert_eq!(stats1.load_fetched_series(), 110);
    assert_eq!(stats1.load_fetched_chunk_bytes(), 142);
    assert_eq!(stats1.load_fetched_chunks(), 21);
    assert_eq!(stats1.load_sharded_queries(), 41);
    assert_eq!(stats1.load_split_queries(), 21);
    assert_eq!(stats1.load_queue_time(), Duration::from_secs(15));
    assert_eq!(stats1.load_samples_processed(), 30);
    assert_eq!(stats1.load_remote_execution_request_count(), 26);
    assert_eq!(stats1.load_equivalent_samples_read(), 28);
    assert_eq!(stats1.load_physical_samples_read(), 30);
    assert_eq!(stats1.load_retries(), 5);
    assert_eq!(
        stats1.load_seen_selector_cardinalities(),
        Some(vec![sc1, sc2])
    );
    assert_eq!(
        stats1.load_estimated_selector_cardinalities(),
        Some(vec![esc1, esc2])
    );

    let empty = SafeStats::default();
    empty.merge(&SafeStats::default());
    assert_eq!(empty.load_wall_time(), Duration::ZERO);
    assert_eq!(empty.load_fetched_series(), 0);
    assert_eq!(empty.load_fetched_chunk_bytes(), 0);
    assert_eq!(empty.load_fetched_chunks(), 0);
    assert_eq!(empty.load_sharded_queries(), 0);
    assert_eq!(empty.load_split_queries(), 0);
    assert_eq!(empty.load_queue_time(), Duration::ZERO);
    assert_eq!(empty.load_samples_processed(), 0);
    assert_eq!(empty.load_remote_execution_request_count(), 0);
    assert_eq!(empty.load_equivalent_samples_read(), 0);
    assert_eq!(empty.load_physical_samples_read(), 0);
    assert_eq!(empty.load_retries(), 0);
    assert!(empty.load_seen_selector_cardinalities().is_none());
    assert!(empty.load_estimated_selector_cardinalities().is_none());
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_Copy
#[test]
fn test_stats_copy() {
    let stats = SafeStats::default();
    stats.add_wall_time(Duration::from_nanos(1));
    stats.add_fetched_series(2);
    stats.add_fetched_chunk_bytes(3);
    stats.add_fetched_chunks(4);
    stats.add_sharded_queries(5);
    stats.add_split_queries(6);
    stats.add_fetched_index_bytes(7);
    stats.add_estimated_series_count(8);
    stats.add_queue_time(Duration::from_nanos(9));
    stats.add_encode_time(Duration::from_nanos(10));
    stats.add_samples_processed(11);
    stats.add_spun_off_subqueries(12);
    stats.add_remote_execution_requests(13);
    stats.add_split_range_vectors(14);
    stats.add_equivalent_samples_read(15);
    stats.add_physical_samples_read(16);
    stats.add_retries(17);
    stats.add_seen_selector_cardinality(cardinality(18));
    stats.add_estimated_selector_cardinality(cardinality(19));
    let copy = stats.copy();
    assert_eq!(copy.load_wall_time(), Duration::from_nanos(1));
    assert_eq!(copy.load_fetched_series(), 2);
    assert_eq!(copy.load_fetched_chunk_bytes(), 3);
    assert_eq!(copy.load_fetched_chunks(), 4);
    assert_eq!(copy.load_sharded_queries(), 5);
    assert_eq!(copy.load_split_queries(), 6);
    assert_eq!(copy.load_fetched_index_bytes(), 7);
    assert_eq!(copy.load_estimated_series_count(), 8);
    assert_eq!(copy.load_queue_time(), Duration::from_nanos(9));
    assert_eq!(copy.load_encode_time(), Duration::from_nanos(10));
    assert_eq!(copy.load_samples_processed(), 11);
    assert_eq!(copy.load_spun_off_subqueries(), 12);
    assert_eq!(copy.load_remote_execution_request_count(), 13);
    assert_eq!(copy.load_split_range_vectors(), 14);
    assert_eq!(copy.load_equivalent_samples_read(), 15);
    assert_eq!(copy.load_physical_samples_read(), 16);
    assert_eq!(copy.load_retries(), 17);
    assert_eq!(
        copy.load_seen_selector_cardinalities(),
        Some(vec![cardinality(18)])
    );
    assert_eq!(
        copy.load_estimated_selector_cardinalities(),
        Some(vec![cardinality(19)])
    );
}

// Upstream: pkg/querier/stats/stats_test.go::TestStats_ConcurrentMerge
#[test]
fn test_stats_concurrent_merge() {
    const CHILDREN: usize = 10;
    let parent = Arc::new(SafeStats::default());
    let mut handles = Vec::new();
    for i in 0..CHILDREN {
        let parent = parent.clone();
        handles.push(thread::spawn(move || {
            let child = SafeStats::default();
            child.add_wall_time(Duration::from_millis(100));
            child.add_fetched_series(50);
            child.add_fetched_chunk_bytes(1000);
            child.add_fetched_chunks(25);
            child.add_sharded_queries(5);
            child.add_split_queries(10);
            child.add_queue_time(Duration::from_millis(200));
            child.add_samples_processed(100);
            child.add_remote_execution_requests(12);
            child.add_equivalent_samples_read(13);
            child.add_physical_samples_read(14);
            child.add_retries(2);
            child.add_seen_selector_cardinality(cardinality(i as u64));
            child.add_estimated_selector_cardinality(cardinality(i as u64));
            parent.merge(&child);
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(
        parent.load_wall_time(),
        Duration::from_millis((CHILDREN * 100) as u64)
    );
    assert_eq!(parent.load_fetched_series(), (CHILDREN * 50) as u64);
    assert_eq!(parent.load_fetched_chunk_bytes(), (CHILDREN * 1000) as u64);
    assert_eq!(parent.load_fetched_chunks(), (CHILDREN * 25) as u64);
    assert_eq!(parent.load_sharded_queries(), (CHILDREN * 5) as u32);
    assert_eq!(parent.load_split_queries(), (CHILDREN * 10) as u32);
    assert_eq!(
        parent.load_queue_time(),
        Duration::from_millis((CHILDREN * 200) as u64)
    );
    assert_eq!(parent.load_samples_processed(), (CHILDREN * 100) as u64);
    assert_eq!(
        parent.load_remote_execution_request_count(),
        (CHILDREN * 12) as u32
    );
    assert_eq!(
        parent.load_equivalent_samples_read(),
        (CHILDREN * 13) as u64
    );
    assert_eq!(parent.load_physical_samples_read(), (CHILDREN * 14) as u64);
    assert_eq!(parent.load_retries(), (CHILDREN * 2) as u32);
    assert_eq!(
        parent.load_seen_selector_cardinalities().unwrap().len(),
        CHILDREN
    );
    assert_eq!(
        parent
            .load_estimated_selector_cardinalities()
            .unwrap()
            .len(),
        CHILDREN
    );
}
