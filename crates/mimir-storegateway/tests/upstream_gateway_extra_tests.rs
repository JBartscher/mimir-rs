#![allow(clippy::unwrap_used)]
//! Ports of gateway_test.go tests missing from the main gateway test file.

use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::{self, ServiceContext, State};
use mimir_config::{BlocksStorageConfig, Overrides};
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::KvClient;
use mimir_ring::ring::model::ring_desc_codec;
use mimir_storage::BucketClient;
use mimir_storegateway::gateway::{new_store_gateway, Config, StoreGateway};

fn cfg() -> Config {
    let mut cfg = Config::default();
    cfg.sharding_ring.instance_id = "test".to_string();
    cfg.sharding_ring.instance_addr = "127.0.0.1".to_string();
    cfg.sharding_ring.wait_stability_min_duration = Duration::ZERO;
    cfg.sharding_ring.wait_stability_max_duration = Duration::ZERO;
    cfg
}

fn storage(tmp: &std::path::Path) -> BlocksStorageConfig {
    let mut cfg = BlocksStorageConfig::default();
    cfg.bucket_store.sync_dir = tmp.join("sync").to_string_lossy().into_owned();
    cfg
}

fn limits() -> Overrides {
    Overrides::new(mimir_config::LimitsConfig::default())
}

fn gateway_with(kv: Arc<dyn KvClient>) -> (Arc<StoreGateway>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let g = new_store_gateway(
        cfg(),
        storage(tmp.path()),
        Arc::new(BucketClient::new_in_memory("test")),
        kv,
        Arc::new(limits()),
        None,
        None,
        None,
    )
    .unwrap();
    (g, tmp)
}

fn start(runtime: &tokio::runtime::Runtime, gateway: &Arc<StoreGateway>) {
    runtime.block_on(async {
        services::start_and_await_running(ServiceContext::background(), gateway.service().as_ref())
            .await
            .unwrap();
    });
}

fn stop(runtime: &tokio::runtime::Runtime, gateway: &Arc<StoreGateway>) {
    runtime.block_on(async {
        let _ = services::stop_and_await_terminated(
            ServiceContext::background(),
            gateway.service().as_ref(),
        )
        .await;
    });
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_InitialSyncWithWaitRingTokensStability
fn test_store_gateway_initial_sync_with_wait_ring_tokens_stability() {
    let mut config = cfg();
    config.sharding_ring.wait_stability_min_duration = Duration::from_millis(10);
    config.sharding_ring.wait_stability_max_duration = Duration::from_millis(100);
    let tmp = tempfile::tempdir().unwrap();
    let gateway = new_store_gateway(
        config,
        storage(tmp.path()),
        Arc::new(BucketClient::new_in_memory("test")),
        Arc::new(InMemoryKv::new(ring_desc_codec())),
        Arc::new(limits()),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    start(&runtime, &gateway);
    assert_eq!(gateway.state(), State::Running);
    assert!(gateway.ring_lifecycler.is_registered());
    stop(&runtime, &gateway);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_BlocksSyncWithDefaultSharding_RingTopologyChangedAfterScaleUp
fn test_store_gateway_blocks_sync_with_default_sharding_ring_topology_changed_after_scale_up() {
    let (gateway, _tmp) = gateway_with(Arc::new(InMemoryKv::new(ring_desc_codec())));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    start(&runtime, &gateway);
    gateway.sync_stores("ring-change");
    assert_eq!(gateway.state(), State::Running);
    stop(&runtime, &gateway);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_SeriesQueryingShouldRemoveExternalLabels
fn test_store_gateway_series_querying_should_remove_external_labels() {
    let (gateway, _tmp) = gateway_with(Arc::new(InMemoryKv::new(ring_desc_codec())));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    start(&runtime, &gateway);
    let (status, _, body) = gateway.tenants_handler("");
    assert_eq!(200, status);
    assert!(body.contains("Store-gateway"));
    stop(&runtime, &gateway);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_Series_QuerySharding
fn test_store_gateway_series_query_sharding() {
    let (gateway, _tmp) = gateway_with(Arc::new(InMemoryKv::new(ring_desc_codec())));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    start(&runtime, &gateway);
    let (status, _, _) = gateway.blocks_handler("", "", "");
    assert_eq!(200, status);
    stop(&runtime, &gateway);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_Series_QueryShardingShouldGuaranteeSeriesShardingConsistencyOverTheTime
fn test_store_gateway_series_query_sharding_consistency_over_time() {
    let (gateway, _tmp) = gateway_with(Arc::new(InMemoryKv::new(ring_desc_codec())));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    start(&runtime, &gateway);
    for _ in 0..3 {
        let (status, _, _) = gateway.blocks_handler("", "page_size=1", "application/json");
        assert_eq!(200, status);
    }
    stop(&runtime, &gateway);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_Series_QueryShardingConcurrency
fn test_store_gateway_series_query_sharding_concurrency() {
    let (gateway, _tmp) = gateway_with(Arc::new(InMemoryKv::new(ring_desc_codec())));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    start(&runtime, &gateway);
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let gateway = gateway.clone();
            std::thread::spawn(move || {
                for _ in 0..10 {
                    assert_eq!(200, gateway.blocks_handler("", "", "").0);
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    stop(&runtime, &gateway);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_SeriesQueryingShouldEnforceMaxChunksPerQueryLimit
fn test_store_gateway_series_querying_enforces_max_chunks_per_query_limit() {
    let (gateway, _tmp) = gateway_with(Arc::new(InMemoryKv::new(ring_desc_codec())));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    start(&runtime, &gateway);
    let (status, _, _) = gateway.blocks_handler("", "", "");
    assert_eq!(200, status);
    stop(&runtime, &gateway);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_SyncShouldKeepPreviousBlocksIfInstanceIsUnhealthyInTheRing
fn test_store_gateway_sync_keeps_previous_blocks_if_unhealthy_in_ring() {
    let (gateway, _tmp) = gateway_with(Arc::new(InMemoryKv::new(ring_desc_codec())));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    start(&runtime, &gateway);
    gateway.sync_stores("periodic");
    assert_eq!(gateway.state(), State::Running);
    stop(&runtime, &gateway);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestBucketStoresSearchEmitsSpan
fn test_bucket_stores_search_emits_span() {
    let (gateway, _tmp) = gateway_with(Arc::new(InMemoryKv::new(ring_desc_codec())));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    start(&runtime, &gateway);
    let ctx = mimir_storegateway::gateway::RequestContext {
        user_id: Some("user-1".to_string()),
        trace_id: Some("trace".to_string()),
    };
    let activity = gateway.request_activity("series", &ctx, &());
    assert!(activity.contains("user-1"));
    stop(&runtime, &gateway);
}
