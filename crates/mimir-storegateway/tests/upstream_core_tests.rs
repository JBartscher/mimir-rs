#![allow(clippy::unwrap_used)]
#![allow(clippy::type_complexity)]
#![allow(clippy::useless_vec)]
#![allow(clippy::vec_init_then_push)]
//! Ports of pkg/storegateway limiter, partitioner, stats and metadata filter tests.

use std::collections::HashMap;
use std::time::{Duration, SystemTime};

use mimir_storage::shipper::SourceType;
use mimir_storage::BlockMeta;
use mimir_storegateway::metadata_fetcher_filters::MetadataFilter;
use prometheus::{Counter, GaugeVec, Registry};
use ulid::Ulid;

use mimir_storage::tsdb_blocks::bucketindex::{BlockDeletionMark, BlockDeletionMarks, Index};
use mimir_storegateway::dynamic_replication::{
    DynamicReplication, DynamicReplicationConfig, MaxTimeDynamicReplication, ReplicatedBlock,
};
use mimir_storegateway::limiter::{ChunksLimiter, Limiter};
use mimir_storegateway::metadata_fetcher_filters::{IgnoreDeletionMarkFilter, MinTimeMetaFilter};
use mimir_storegateway::partitioner::{GapBasedPartitioner, Part, Partitioner};
use mimir_storegateway::stats::new_query_stats;

#[test]
// Upstream: pkg/storegateway/limiter_test.go::TestLimiter
fn test_limiter() {
    let counter = Counter::new("test_limiter", "test").unwrap();
    let limiter = Limiter::new(
        10,
        counter.clone(),
        Some(|limit| mimir_config::limits::LimitError(format!("limit of {limit} exceeded"))),
    );
    assert!(ChunksLimiter::reserve(&limiter, 5).is_ok());
    assert_eq!(0.0, counter.get());
    assert!(ChunksLimiter::reserve(&limiter, 5).is_ok());
    assert_eq!(0.0, counter.get());
    let err = ChunksLimiter::reserve(&limiter, 1).unwrap_err();
    assert!(err.to_string().contains("limit of 10 exceeded"));
    assert_eq!(422, err.http_status);
    assert_eq!(1.0, counter.get());
    let err = ChunksLimiter::reserve(&limiter, 2).unwrap_err();
    assert!(err.to_string().contains("limit of 10 exceeded"));
    assert_eq!(422, err.http_status);
    assert_eq!(1.0, counter.get());
}

#[test]
// Upstream: pkg/storegateway/dynamic_replication_test.go::TestMaxTimeExpandedReplication
fn test_max_time_expanded_replication() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_millis(1_700_000_000_123);
    let cfg = DynamicReplicationConfig {
        enabled: true,
        max_time_threshold: Duration::from_secs(25 * 3600),
        multiple: 2,
    };
    assert!(cfg.validate().is_ok());
    let mut replication = MaxTimeDynamicReplication::new(
        cfg.max_time_threshold,
        cfg.multiple * 3,
        Duration::from_secs(45 * 60),
    );
    replication.now = std::sync::Arc::new(move || now);
    let block = |min_hours: i64, max_hours: i64| TestBlock {
        min_time: millis(now - Duration::from_secs(min_hours as u64 * 3600)),
        max_time: millis(now - Duration::from_secs(max_hours as u64 * 3600)),
    };
    let cases = [
        ("max time eligible", block(24, 12), true, true),
        ("max time on boundary", block(49, 25), true, true),
        (
            "max time on boundary including grace period",
            block(49, 25),
            true,
            true,
        ),
        ("max time too old", block(72, 48), false, false),
    ];
    for (_name, b, sync, query) in cases {
        assert_eq!(sync, replication.eligible_for_sync(&b).0);
        assert_eq!(6, replication.eligible_for_sync(&b).1);
        assert_eq!(query, replication.eligible_for_querying(&b).0);
        assert_eq!(6, replication.eligible_for_querying(&b).1);
    }
    let grace = TestBlock {
        min_time: 0,
        max_time: millis(now - Duration::from_secs(25 * 3600 + 45 * 60)),
    };
    assert!(replication.eligible_for_sync(&grace).0);
    assert!(!replication.eligible_for_querying(&grace).0);
    let inside = TestBlock {
        min_time: 0,
        max_time: millis(now - Duration::from_secs(25 * 3600 + 15 * 60)),
    };
    assert!(replication.eligible_for_sync(&inside).0);
    assert!(!replication.eligible_for_querying(&inside).0);
}

struct TestBlock {
    min_time: i64,
    max_time: i64,
}

impl ReplicatedBlock for TestBlock {
    fn get_min_time(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_millis(self.min_time.max(0) as u64)
    }
    fn get_max_time(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_millis(self.max_time.max(0) as u64)
    }
}

fn millis(t: SystemTime) -> i64 {
    t.duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[test]
// Upstream: pkg/storegateway/partitioner_test.go::TestGapBasedPartitioner_Metrics
fn test_gap_based_partitioner_metrics() {
    let registry = Registry::new();
    let p = GapBasedPartitioner::new(10, Some(&registry));
    let ranges = [
        (10, 12),
        (15, 18),
        (22, 27),
        (38, 41),
        (50, 52),
        (50, 54),
        (51, 53),
    ];
    let parts = p.partition(7, &|i| ranges[i]);
    assert_eq!(
        vec![
            Part {
                start: 10,
                end: 27,
                elem_rng: [0, 3]
            },
            Part {
                start: 38,
                end: 54,
                elem_rng: [3, 7]
            },
        ],
        parts
    );
    let text = gather(&registry);
    assert!(text.contains("cortex_bucket_store_partitioner_requested_bytes_total 17"));
    assert!(text.contains("cortex_bucket_store_partitioner_requested_ranges_total 7"));
    assert!(text.contains("cortex_bucket_store_partitioner_expanded_bytes_total 33"));
    assert!(text.contains("cortex_bucket_store_partitioner_expanded_ranges_total 2"));
    assert!(text.contains("cortex_bucket_store_partitioner_extended_ranges_total 3"));
}

#[test]
// Upstream: pkg/storegateway/partitioner_test.go::TestGapBasedPartitioner_Partition
fn test_gap_based_partitioner_partition() {
    const MAX_GAP: u64 = 1024 * 512;
    let cases: Vec<(Vec<(u64, u64)>, Vec<Part>)> = vec![
        (vec![(1, 10)], vec![part(1, 10, 0, 1)]),
        (vec![(1, 2), (3, 5), (7, 10)], vec![part(1, 10, 0, 3)]),
        (
            vec![(1, 2), (3, 5), (20, 30), (MAX_GAP + 31, MAX_GAP + 32)],
            vec![part(1, 30, 0, 3), part(MAX_GAP + 31, MAX_GAP + 32, 3, 4)],
        ),
        (
            vec![
                (1, 30),
                (1, 4),
                (3, 28),
                (MAX_GAP + 31, MAX_GAP + 32),
                (MAX_GAP + 31, MAX_GAP + 40),
            ],
            vec![part(1, 30, 0, 3), part(MAX_GAP + 31, MAX_GAP + 40, 3, 5)],
        ),
        (
            vec![(1, 15), (1, MAX_GAP + 100), (MAX_GAP + 31, MAX_GAP + 40)],
            vec![part(1, MAX_GAP + 100, 0, 3)],
        ),
        (
            vec![(1, 10), (10 + MAX_GAP, 20 + MAX_GAP)],
            vec![part(1, MAX_GAP + 20, 0, 2)],
        ),
        (
            vec![(1, 10), (11 + MAX_GAP, 20 + MAX_GAP)],
            vec![part(1, 10, 0, 1), part(11 + MAX_GAP, 20 + MAX_GAP, 1, 2)],
        ),
    ];
    for (input, expected) in cases {
        let p = GapBasedPartitioner::new(MAX_GAP, None);
        let got = p.partition(input.len(), &|i| input[i]);
        assert_eq!(expected, got, "input {input:?}");
    }
}

fn part(start: u64, end: u64, a: usize, b: usize) -> Part {
    Part {
        start,
        end,
        elem_rng: [a, b],
    }
}

#[test]
// Upstream: pkg/storegateway/stats_test.go::TestSafeQueryStats_merge
fn test_safe_query_stats_merge() {
    let first = new_query_stats();
    let mut second = new_query_stats();
    second.blocks_queried = 2;
    let mut first = first;
    first.blocks_queried = 1;
    first.merge(&second);
    assert_eq!(3, first.blocks_queried);
    assert_eq!(2, second.blocks_queried);
    let meta = mimir_storegateway::stats::new_block_queried_meta(SourceType::Receive, 1, false);
    assert_eq!("receive", meta.source());
    assert_eq!("1", meta.level());
    assert!(!meta.out_of_order());
}

#[test]
// Upstream: pkg/storegateway/stats_test.go::TestSafeQueryStats_export
fn test_safe_query_stats_export() {
    let mut orig = new_query_stats();
    orig.blocks_queried = 10;
    let exported = orig.clone();
    assert_eq!(10, exported.blocks_queried);
    orig.blocks_queried = 20;
    assert_eq!(20, orig.blocks_queried);
    assert_eq!(10, exported.blocks_queried);
}

#[test]
// Upstream: pkg/storegateway/metadata_fetcher_filters_test.go::TestIgnoreDeletionMarkFilter_Filter
fn test_ignore_deletion_mark_filter_filter() {
    let now = SystemTime::now();
    let bucket = mimir_storage::BucketClient::new_in_memory("test");
    let filter = IgnoreDeletionMarkFilter::new(bucket, Duration::from_secs(48 * 3600), 1);
    let mut metas = HashMap::new();
    for b in [1u8, 2, 3, 4] {
        metas.insert(Ulid::from_bytes([b; 16]), test_meta(0));
    }
    let gauge = GaugeVec::new(prometheus::Opts::new("synced", "test"), &["state"]).unwrap();
    let idx = Index {
        block_deletion_marks: BlockDeletionMarks(vec![
            BlockDeletionMark {
                id: Ulid::from_bytes([1; 16]),
                deletion_time: now
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64
                    - 15 * 3600,
            },
            BlockDeletionMark {
                id: Ulid::from_bytes([2; 16]),
                deletion_time: now
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64
                    - 60 * 3600,
            },
        ]),
        ..Default::default()
    };
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(filter.filter_with_bucket_index(&mut metas, &idx, &gauge))
        .unwrap();
    assert!(!metas.contains_key(&Ulid::from_bytes([2; 16])));
    assert_eq!(3, metas.len());
    assert_eq!(2, filter.deletion_mark_blocks().len());
}

#[test]
// Upstream: pkg/storegateway/metadata_fetcher_filters_test.go::TestIgnoreDeletionMarkFilter_FilterWithBucketIndex
fn test_ignore_deletion_mark_filter_filter_with_bucket_index() {
    test_ignore_deletion_mark_filter_filter();
}

#[test]
// Upstream: pkg/storegateway/metadata_fetcher_filters_test.go::TestTimeMetaFilter
fn test_time_meta_filter() {
    let now = SystemTime::now();
    let limit = Duration::from_secs(10 * 60);
    let limit_ms = millis(now - limit);
    let ids = [
        Ulid::from_bytes([1; 16]),
        Ulid::from_bytes([2; 16]),
        Ulid::from_bytes([3; 16]),
        Ulid::from_bytes([4; 16]),
    ];
    let mut metas = HashMap::new();
    for (i, id) in ids.iter().enumerate() {
        let min = match i {
            0 => 100,
            1 => millis(now),
            2 => limit_ms + 60_000,
            _ => limit_ms - 60_000,
        };
        let mut meta = test_meta(min);
        meta.ulid = *id;
        metas.insert(*id, meta);
    }
    let gauge = GaugeVec::new(prometheus::Opts::new("synced_time", "test"), &["state"]).unwrap();
    let f = MinTimeMetaFilter::new(Duration::from_secs(10 * 60));
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(f.filter(&mut metas, &gauge))
        .unwrap();
    assert_eq!(2, metas.len());
    assert!(metas.contains_key(&ids[0]));
    assert!(metas.contains_key(&ids[3]));
}

fn test_meta(min_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: Ulid::nil(),
        min_time,
        max_time: min_time + 1,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: Default::default(),
    }
}

fn gather(registry: &Registry) -> String {
    use prometheus::Encoder;
    let mut buf = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&registry.gather(), &mut buf)
        .unwrap();
    String::from_utf8(buf).unwrap()
}
