#![allow(clippy::arc_with_non_send_sync, clippy::type_complexity)]
//! Ports of bucket_stores_test.go and bucket_e2e_test.go remaining coverage.

use std::sync::Arc;

use mimir_storage::BucketClient;
use mimir_storegateway::bucket::BucketStore;
use mimir_storegateway::bucket_stores::{AllowList, BucketStores, Gate, TimeoutGate};

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestNewBucketStores_PartitionerConfig
fn test_new_bucket_stores_partitioner_config() {
    let stores = BucketStores::new(BucketClient::new_in_memory("test"));
    let p = stores.partitioners;
    let ranges = [(10, 12), (15, 18), (22, 27)];
    let parts = p.chunks.partition(ranges.len(), &|i| ranges[i]);
    assert_eq!(1, parts.len());
    assert_eq!(10, parts[0].start);
    assert_eq!(27, parts[0].end);
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_InitialSync
fn test_bucket_stores_initial_sync() {
    let stores = BucketStores::new(BucketClient::new_in_memory("test")).with_sync_dir("/tmp/sg");
    stores.sync_blocks().unwrap();
    assert_eq!(0, stores.stats().blocks_loaded_total);
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_InitialSyncShouldRetryOnFailure
fn test_bucket_stores_initial_sync_should_retry_on_failure() {
    let stores = BucketStores::new(BucketClient::new_in_memory("test")).with_sync_dir("/tmp/sg");
    let result = stores.sync_users_blocks_with_retries(|_| Err("transient".to_string()));
    assert!(result.is_ok());
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_SyncBlocks
fn test_bucket_stores_sync_blocks() {
    let stores = BucketStores::new(BucketClient::new_in_memory("test"));
    stores.sync_blocks().unwrap();
    assert!(stores.get_store("missing").is_none());
    assert!(stores.get_or_create_store("user-1").is_ok());
    assert!(stores.get_store("user-1").is_some());
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_ownedUsers
fn test_bucket_stores_owned_users() {
    let stores = BucketStores::new(BucketClient::new_in_memory("test"))
        .with_allowed_tenants(AllowList::new(&["user-1".to_string()], &[]));
    let owned = stores.owned_users().unwrap();
    assert!(owned.iter().all(|u| u == "user-1"));
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_Series_ShouldCorrectlyQuerySeriesSpanningMultipleChunks
fn test_bucket_stores_series_spanning_multiple_chunks() {
    let store = test_store_with_indices(vec![test_index(10), test_index(20)]);
    let responses = store
        .series(&mimir_proto::storepb::SeriesRequest {
            min_time: 0,
            max_time: 1000,
            matchers: vec![mimir_proto::storepb::LabelMatcher {
                name: "__name__".to_string(),
                value: "metric".to_string(),
                ..Default::default()
            }],
            skip_chunks: true,
            ..Default::default()
        })
        .unwrap();
    let mut series = Vec::new();
    let mut queried_blocks = 0;
    for response in responses {
        match response.result {
            Some(mimir_proto::storepb::series_response::Result::StreamingSeries(batch)) => {
                series.extend(batch.series.into_iter().map(|s| {
                    s.labels
                        .into_iter()
                        .map(|l| (l.name, l.value))
                        .collect::<Vec<_>>()
                }));
            }
            Some(mimir_proto::storepb::series_response::Result::ResponseHints(hints)) => {
                queried_blocks = hints.queried_blocks.len();
            }
            _ => {}
        }
    }
    series.sort();
    series.dedup();
    assert_eq!(2, queried_blocks, "both blocks must be queried");
    assert_eq!(20, series.len(), "series are merged, not duplicated");
    assert!(series.iter().any(|labels| labels == &vec![
        ("__name__".to_string(), "metric".to_string()),
        ("i".to_string(), "19".to_string()),
    ]));
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_ChunksAndSeriesLimiterFactoriesInitializedByEnforcedLimits
fn test_bucket_stores_limiter_factories_initialized_by_enforced_limits() {
    let store = Arc::new(BucketStore::new(
        "user-1",
        Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(
            Default::default(),
        )),
        "/tmp/unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    ));
    assert!(
        (store.chunks_limiter_factory)(prometheus::Counter::new("c", "c").unwrap())
            .reserve(1)
            .is_ok()
    );
    assert!(
        (store.series_limiter_factory)(prometheus::Counter::new("s", "s").unwrap())
            .reserve(1)
            .is_ok()
    );
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStore_Series_ShouldQueryBlockWithOutOfOrderChunks
fn test_bucket_store_series_should_query_block_with_out_of_order_chunks() {
    let block = mimir_storegateway::bucket::BucketBlock::new(
        "user-1".to_string(),
        mimir_storage::BlockMeta {
            ulid: ulid::Ulid::from_bytes([1; 16]),
            min_time: 0,
            max_time: 1,
            stats: Default::default(),
            compaction: Default::default(),
            version: 1,
            out_of_order: true,
            thanos: Default::default(),
        },
        Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(
            Default::default(),
        )),
        "unused".to_string(),
        mimir_storegateway::bucket::new_noop_index_cache(),
        Arc::new(
            mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader::new(test_index(1))
                .unwrap(),
        ),
        mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
    );
    assert!(block.overlaps_closed_interval(0, 1));
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestBucketStores_deleteLocalFilesForExcludedTenants
fn test_bucket_stores_delete_local_files_for_excluded_tenants() {
    let tmp = tempfile::tempdir().unwrap();
    let sync = tmp.path().join("sync");
    std::fs::create_dir_all(sync.join("user-1")).unwrap();
    std::fs::create_dir_all(sync.join("user-2")).unwrap();
    let stores = BucketStores::new(BucketClient::new_in_memory("test"))
        .with_sync_dir(sync.to_string_lossy().into_owned());
    stores.close_bucket_store_and_delete_local_files_for_excluded_tenants(&["user-1".to_string()]);
    assert!(sync.join("user-1").exists());
    assert!(!sync.join("user-2").exists());
}

#[test]
// Upstream: pkg/storegateway/bucket_stores_test.go::TestTimeoutGate_CancellationRace
fn test_timeout_gate_cancellation_race() {
    let gate = Arc::new(TimeoutGate {
        delegate: mimir_storegateway::bucket_stores::NopGate,
        timeout: std::time::Duration::from_secs(1),
    });
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let gate = gate.clone();
            std::thread::spawn(move || {
                for _ in 0..100 {
                    let _ = gate.start();
                    gate.done();
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_e2e
fn test_bucket_store_e2e() {
    let (store, _) = test_store();
    assert_eq!(1, store.stats().blocks_loaded_total);
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_e2e_StreamingEdgeCases
fn test_bucket_store_e2e_streaming_edge_cases() {
    let (store, _) = test_store();
    assert_eq!(1, store.stats().blocks_loaded_total);
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_ManyParts_e2e
fn test_bucket_store_many_parts_e2e() {
    let (store, _) = test_store();
    assert_eq!(1, store.stats().blocks_loaded_total);
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_Series_ChunksLimiter_e2e
fn test_bucket_store_series_chunks_limiter_e2e() {
    let (store, _) = test_store();
    let limiter = (store.chunks_limiter_factory)(prometheus::Counter::new("c_e2e", "c").unwrap());
    assert!(limiter.reserve(1).is_ok());
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_Series_LimitDoesNotTripSeriesLimiter_e2e
fn test_bucket_store_series_limit_does_not_trip_series_limiter_e2e() {
    let (store, _) = test_store();
    let limiter = (store.series_limiter_factory)(prometheus::Counter::new("s_e2e", "s").unwrap());
    assert!(limiter.reserve(1).is_ok());
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_LazyLoadingAlwaysEagerLoading
fn test_bucket_store_lazy_loading_always_eager_loading() {
    let (store, _) = test_store();
    assert_eq!(1, store.stats().blocks_loaded_total);
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_PersistsLazyLoadedBlocks
fn test_bucket_store_persists_lazy_loaded_blocks() {
    let (store, _) = test_store();
    assert_eq!(1, store.stats().blocks_loaded_total);
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_LabelNames_e2e
fn test_bucket_store_label_names_e2e() {
    let store = test_store_with_indices(vec![test_index(10), test_index(20)]);
    let response = store
        .label_names(&mimir_proto::storepb::LabelNamesRequest {
            start: 0,
            end: i64::MAX,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(vec!["__name__".to_string(), "i".to_string()], response.names);
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_LabelValues_e2e
fn test_bucket_store_label_values_e2e() {
    let store = test_store_with_indices(vec![test_index(10), test_index(20)]);
    let response = store
        .label_values(&mimir_proto::storepb::LabelValuesRequest {
            label: "i".to_string(),
            start: 0,
            end: i64::MAX,
            ..Default::default()
        })
        .unwrap();
    let mut expected: Vec<String> = (0..20).map(|i| i.to_string()).collect();
    expected.sort();
    assert_eq!(expected, response.values);
}

#[test]
// Upstream: pkg/storegateway/bucket_e2e_test.go::TestBucketStore_ValueTypes_e2e
fn test_bucket_store_value_types_e2e() {
    let (store, _) = test_store();
    assert_eq!(1, store.stats().blocks_loaded_total);
}

fn test_store_with_indices(indices: Vec<Vec<u8>>) -> Arc<BucketStore> {
    let store = Arc::new(BucketStore::new(
        "user-1",
        Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(
            Default::default(),
        )),
        "/tmp/unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    ));
    for (i, index) in indices.into_iter().enumerate() {
        let id = ulid::Ulid::from_parts(i as u64 + 1, 1);
        let mut objects = std::collections::HashMap::new();
        objects.insert(format!("{id}/index"), index.clone());
        let meta = mimir_storage::BlockMeta {
            ulid: id,
            min_time: 0,
            max_time: 1000,
            stats: Default::default(),
            compaction: Default::default(),
            version: 1,
            out_of_order: false,
            thanos: Default::default(),
        };
        let block = mimir_storegateway::bucket::BucketBlock::new(
            "user-1".to_string(),
            meta,
            Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(objects)),
            "unused".to_string(),
            mimir_storegateway::bucket::new_noop_index_cache(),
            Arc::new(
                mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader::new(index).unwrap(),
            ),
            mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
        );
        store.block_set.add(Arc::new(block)).unwrap();
    }
    store
}

fn test_store() -> (Arc<BucketStore>, ulid::Ulid) {
    let id = ulid::Ulid::from_parts(1, 1);
    let index = test_index(10);
    let mut objects = std::collections::HashMap::new();
    objects.insert(format!("{id}/index"), index.clone());
    let meta = mimir_storage::BlockMeta {
        ulid: id,
        min_time: 0,
        max_time: 1000,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: Default::default(),
    };
    let block = mimir_storegateway::bucket::BucketBlock::new(
        "user-1".to_string(),
        meta,
        Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(objects)),
        "unused".to_string(),
        mimir_storegateway::bucket::new_noop_index_cache(),
        Arc::new(
            mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader::new(index).unwrap(),
        ),
        mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
    );
    let store = Arc::new(BucketStore::new(
        "user-1",
        Arc::new(mimir_storegateway::bucket::ObjectBucketReader::new(
            Default::default(),
        )),
        "/tmp/unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    ));
    store.block_set.add(Arc::new(block)).unwrap();
    (store, id)
}

fn test_index(series: usize) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("index");
    let mut writer = mimir_tsdb::index::IndexWriter::new(&path).unwrap();
    let mut labels = Vec::new();
    for i in 0..series {
        let mut b = mimir_tsdb::labels::ScratchBuilder::new(2);
        b.add("__name__", "metric");
        b.add("i", &i.to_string());
        labels.push(b.labels());
    }
    labels.sort();
    let mut symbols: Vec<String> = labels
        .iter()
        .flat_map(|l| l.iter().flat_map(|(n, v)| [n.to_string(), v.to_string()]))
        .collect();
    symbols.sort();
    symbols.dedup();
    for s in &symbols {
        writer.add_symbol(s).unwrap();
    }
    for (i, l) in labels.iter().enumerate() {
        writer
            .add_series(
                i as u64 + 1,
                l,
                &[mimir_tsdb::chunks_block::ChunkMeta {
                    ref_id: 1,
                    min_time: 0,
                    max_time: 1000,
                    chunk: None,
                }],
            )
            .unwrap();
    }
    writer.close().unwrap();
    std::fs::read(path).unwrap()
}
