#![allow(clippy::unwrap_used)]
#![allow(clippy::field_reassign_with_default)]
#![allow(dead_code, unused_imports)]

//! Ports of gateway_test.go, gateway_blocks_http_test.go and
//! gateway_prepare_shutdown_http_test.go.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::services::{self, Service, ServiceContext, State};
use mimir_config::{BlocksStorageConfig, CompartmentsConfig, LimitsConfig, Overrides};
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::Ring;
use mimir_storage::shipper::{
    BlockFile, BlockMeta, BlockMetaCompaction, BlockStats, DeletionMark, NoCompactMark,
    NoCompactReason, SourceType, ThanosMeta, DELETION_MARK_VERSION_1, NO_COMPACT_MARK_VERSION_1,
    TSDB_VERSION_1,
};
use mimir_storage::tsdb_blocks::bucketindex::{
    block_from_thanos_meta, deletion_mark_filepath, no_compact_mark_filepath, BlockDeletionMark,
    Index, INDEX_VERSION_2,
};
use mimir_storage::{BucketClient, BucketError};
use mimir_storegateway::gateway::{
    new_store_gateway, Config, StoreGateway, ERR_INVALID_TENANT_SHARD_SIZE,
    ERR_TENANT_SHARD_SIZE_WITH_SHARD_SIZE_PER_ZONE,
};
use mimir_storegateway::gateway_blocks_http::{
    parse_blocks_page_options, parse_blocks_page_time_filter, BlocksPageOptions,
    BLOCKS_PAGE_DEFAULT_PAGE_SIZE, BLOCKS_PAGE_MAX_DETAIL_BLOCKS, BLOCKS_SOURCE_BUCKET_INDEX,
    BLOCKS_SOURCE_BUCKET_SCAN,
};
use mimir_storegateway::gateway_prepare_shutdown_http::{
    PREPARE_SHUTDOWN_SET, PREPARE_SHUTDOWN_UNSET,
};
use mimir_storegateway::gateway_ring::{RingConfig, RING_KEY, RING_NUM_TOKENS_DEFAULT};
use prometheus::Registry;
use ulid::Ulid;

const TEST_TENANT: &str = "user-1";

fn test_gateway_config() -> Config {
    let mut cfg = Config::default();
    cfg.sharding_ring.instance_id = "test".to_string();
    cfg.sharding_ring.instance_addr = "127.0.0.1".to_string();
    cfg.sharding_ring.wait_stability_min_duration = Duration::ZERO;
    cfg.sharding_ring.wait_stability_max_duration = Duration::ZERO;
    cfg
}

fn test_storage_config(tmp: &std::path::Path) -> BlocksStorageConfig {
    let mut cfg = BlocksStorageConfig::default();
    cfg.bucket_store.ignore_blocks_within = mimir_config::GoDuration::ZERO;
    cfg.bucket_store.sync_dir = tmp.to_string_lossy().into_owned();
    cfg
}

fn test_limits() -> Overrides {
    Overrides::new(LimitsConfig::default())
}

fn test_kv() -> Arc<dyn mimir_ring::kv::KvClient> {
    Arc::new(InMemoryKv::new(ring_desc_codec()))
}

fn write_index(
    bucket: &BucketClient,
    tenant: &str,
    metas: &[BlockMeta],
    deleted: &[(Ulid, i64)],
) -> Result<(), String> {
    let mut idx = Index {
        version: INDEX_VERSION_2,
        updated_at: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64,
        ..Default::default()
    };
    for meta in metas {
        idx.blocks.0.push(block_from_thanos_meta(meta));
    }
    for (id, deletion_time) in deleted {
        idx.block_deletion_marks.0.push(BlockDeletionMark {
            id: *id,
            deletion_time: *deletion_time,
        });
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    runtime
        .block_on(mimir_storage::tsdb_blocks::bucketindex::write_index(
            bucket, tenant, &idx,
        ))
        .map_err(|e| e.to_string())
}

fn upload_meta(bucket: &BucketClient, tenant: &str, meta: &BlockMeta) -> Result<(), String> {
    let key = format!("{tenant}/{}/{}", meta.ulid, mimir_storage::META_FILENAME);
    let bytes = serde_json::to_vec(meta).map_err(|e| e.to_string())?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    runtime
        .block_on(bucket.upload(&key, bytes))
        .map_err(|e: BucketError| e.to_string())
}

fn test_block(
    min_time: i64,
    max_time: i64,
    compaction_level: i32,
    num_series: u64,
    size_bytes: i64,
    labels: &[(&str, &str)],
) -> BlockMeta {
    let id = Ulid::from_parts(max_time.max(0) as u64, rand::random());
    let labels_map = labels
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: BlockStats {
            num_series,
            num_samples: num_series * 100,
            num_chunks: num_series * 10,
            ..Default::default()
        },
        compaction: BlockMetaCompaction {
            level: compaction_level,
            sources: vec![id],
            ..Default::default()
        },
        version: TSDB_VERSION_1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            labels: labels_map,
            source: SourceType::Test,
            files: vec![BlockFile {
                rel_path: "index".to_string(),
                size_bytes,
            }],
            ..Default::default()
        },
    }
}

fn blocks_fixture() -> (Arc<StoreGateway>, Vec<Ulid>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = Arc::new(BucketClient::new_in_memory("test"));
    let base = 1_767_225_600_000i64;
    let hour = 3_600_000i64;
    let first = test_block(base, base + 2 * hour, 1, 10, 4096, &[]);
    let second = test_block(
        base + 2 * hour,
        base + 4 * hour,
        2,
        20,
        2048,
        &[("__compactor_shard_id__", "1_of_4")],
    );
    let deleted = test_block(
        base + 4 * hour,
        base + 6 * hour,
        3,
        30,
        1024,
        &[("__out_of_order__", "true")],
    );
    let no_compact = test_block(base + 6 * hour, base + 8 * hour, 1, 40, 8192, &[]);
    let ids = vec![first.ulid, second.ulid, deleted.ulid, no_compact.ulid];
    let metas = vec![
        first.clone(),
        second.clone(),
        deleted.clone(),
        no_compact.clone(),
    ];
    write_index(
        &bucket,
        TEST_TENANT,
        &metas,
        &[(deleted.ulid, deleted.max_time / 1000)],
    )
    .unwrap();
    for meta in &metas {
        upload_meta(&bucket, TEST_TENANT, meta).unwrap();
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        bucket
            .upload(
                &format!("{TEST_TENANT}/{}", deletion_mark_filepath(deleted.ulid)),
                serde_json::to_vec(&DeletionMark {
                    id: deleted.ulid,
                    version: DELETION_MARK_VERSION_1,
                    details: String::new(),
                    deletion_time: deleted.max_time / 1000,
                })
                .unwrap(),
            )
            .await
            .unwrap();
        bucket
            .upload(
                &format!(
                    "{TEST_TENANT}/{}",
                    no_compact_mark_filepath(no_compact.ulid)
                ),
                serde_json::to_vec(&NoCompactMark {
                    id: no_compact.ulid,
                    version: NO_COMPACT_MARK_VERSION_1,
                    details: String::new(),
                    no_compact_time: no_compact.max_time / 1000,
                    reason: NoCompactReason::Manual,
                })
                .unwrap(),
            )
            .await
            .unwrap();
    });

    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
    let gateway = new_store_gateway(
        test_gateway_config(),
        storage_cfg,
        bucket,
        test_kv(),
        Arc::new(test_limits()),
        None,
        None,
        None,
    )
    .unwrap();
    (gateway, ids, tmp)
}

fn request_blocks(
    gateway: &StoreGateway,
    query: &str,
    accept: &str,
) -> mimir_storegateway::gateway_blocks_http::BlocksPageResponse {
    gateway.blocks_handler_response(TEST_TENANT, query, accept, SystemTime::now())
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestConfig_Validate
fn test_config_validate() {
    let mut cfg = Config::default();
    let mut limits = LimitsConfig::default();
    assert!(cfg.validate(&limits).is_ok());

    limits.store_gateway_tenant_shard_size = -3;
    assert_eq!(
        cfg.validate(&limits).unwrap_err(),
        format!("invalid tenant shard size: {ERR_INVALID_TENANT_SHARD_SIZE}")
    );
    limits.store_gateway_tenant_shard_size = 3;
    assert!(cfg.validate(&limits).is_ok());

    let mut limits = LimitsConfig::default();
    limits.store_gateway_tenant_shard_size_per_zone = -1;
    assert_eq!(
        cfg.validate(&limits).unwrap_err(),
        format!("invalid tenant shard size per zone: {ERR_INVALID_TENANT_SHARD_SIZE}")
    );
    limits = LimitsConfig::default();
    limits.store_gateway_tenant_shard_size_per_zone = 1;
    assert!(cfg.validate(&limits).is_ok());

    limits = LimitsConfig::default();
    limits.store_gateway_tenant_shard_size = 3;
    limits.store_gateway_tenant_shard_size_per_zone = 1;
    assert_eq!(
        cfg.validate(&limits).unwrap_err(),
        ERR_TENANT_SHARD_SIZE_WITH_SHARD_SIZE_PER_ZONE
    );

    limits = LimitsConfig::default();
    cfg.compartments = CompartmentsConfig {
        enabled: true,
        read: mimir_config::CompartmentsReadConfig {
            num_compartments: 2,
        },
        write: mimir_config::CompartmentsWriteConfig {
            num_compartments: 1,
        },
    };
    cfg.read_compartment_id = 1;
    assert!(cfg.validate(&limits).is_ok());
    cfg.read_compartment_id = 2;
    assert_eq!(
        cfg.validate(&limits).unwrap_err(),
        "store-gateway read compartment ID 2 is out of range [0, 2)"
    );
    cfg.compartments.enabled = false;
    cfg.read_compartment_id = 1;
    assert_eq!(
        cfg.validate(&limits).unwrap_err(),
        "store-gateway read compartment ID must be 0 when compartments are disabled"
    );
}

#[test]
// Upstream: pkg/storegateway/gateway_blocks_http_test.go::TestParseBlocksPageOptions
fn test_parse_blocks_page_options() {
    let now = UNIX_EPOCH + Duration::from_secs(1_772_519_167);
    let mut form = HashMap::new();
    form.insert("page".to_string(), vec!["-3".to_string()]);
    form.insert("page_size".to_string(), vec!["-10".to_string()]);
    form.insert("split_count".to_string(), vec!["-1".to_string()]);
    form.insert("min_compaction_level".to_string(), vec!["-2".to_string()]);
    let opts = parse_blocks_page_options(&form, now, BLOCKS_PAGE_DEFAULT_PAGE_SIZE, false).unwrap();
    assert_eq!(opts.page, 1);
    assert_eq!(opts.page_size, 0);
    assert_eq!(opts.split_count, 0);
    assert_eq!(opts.min_compaction_level, 0);

    let mut form = HashMap::new();
    form.insert("page_size".to_string(), vec!["nope".to_string()]);
    assert_eq!(
        parse_blocks_page_options(&form, now, BLOCKS_PAGE_DEFAULT_PAGE_SIZE, false).unwrap_err(),
        "invalid page_size: \"nope\" is not a number"
    );
}

#[test]
// Upstream: pkg/storegateway/gateway_blocks_http_test.go::TestParseBlocksPageTimeFilter
fn test_parse_blocks_page_time_filter() {
    let now = UNIX_EPOCH + Duration::from_secs(1_772_519_167);
    let cases = [
        ("", None, ""),
        ("now", Some(now), ""),
        ("now-24h", Some(now - Duration::from_secs(24 * 3600)), ""),
        (
            "2026-01-02T15:04:05Z",
            Some(UNIX_EPOCH + Duration::from_secs(1_767_366_245)),
            "",
        ),
        (
            "now-banana",
            None,
            "invalid created_after: not a valid duration string: \"banana\"",
        ),
        (
            "yesterday",
            None,
            "invalid created_after: cannot parse \"yesterday\" to a valid timestamp",
        ),
    ];
    for (value, expected, expected_err) in cases {
        let mut form = HashMap::new();
        form.insert("created_after".to_string(), vec![value.to_string()]);
        let result = parse_blocks_page_time_filter(&form, "created_after", now);
        if !expected_err.is_empty() {
            assert_eq!(result.unwrap_err(), expected_err);
            continue;
        }
        let filter = result.unwrap();
        assert_eq!(filter.time, expected);
        assert_eq!(filter.input, value);
    }
}

#[test]
// Upstream: pkg/storegateway/gateway_blocks_http_test.go::TestStoreGateway_BlocksHandler
fn test_store_gateway_blocks_handler() {
    let (gateway, ids, _tmp) = blocks_fixture();
    let (first, second, deleted, no_compact) = (ids[0], ids[1], ids[2], ids[3]);

    let cases: &[(&str, Vec<Ulid>)] = &[
        ("", vec![first, second, no_compact]),
        ("show_deleted=on", vec![first, second, deleted, no_compact]),
        (
            "show_deleted=on&min_compaction_level=2",
            vec![second, deleted],
        ),
        (
            "show_deleted=on&max_compaction_level=1",
            vec![first, no_compact],
        ),
        (
            &format!("block_id={}", second.to_string().to_lowercase()),
            vec![second],
        ),
        (&format!("block_id={}", &second.to_string()[..10]), vec![]),
        ("min_time=2026-01-01T02:00:00Z", vec![second, no_compact]),
        ("max_time=2026-01-01T04:00:00Z", vec![first, second]),
        (
            "created_after=2026-01-01T04:00:00Z",
            vec![second, no_compact],
        ),
        ("created_before=2026-01-01T04:00:00Z", vec![first, second]),
        (
            "show_deleted=on&min_compaction_level=2&max_time=2026-01-01T04:00:00Z",
            vec![second],
        ),
    ];
    for (query, expected) in cases {
        let res = request_blocks(&gateway, query, "application/json");
        let body: serde_json::Value = serde_json::from_str(&res.body).unwrap();
        let actual: Vec<Ulid> = body["metas"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| Ulid::from_string(m["ulid"].as_str().unwrap()).unwrap())
            .collect();
        assert_eq!(&actual, expected, "query {query}");
    }

    let body: serde_json::Value =
        serde_json::from_str(&request_blocks(&gateway, "page_size=2", "application/json").body)
            .unwrap();
    assert_eq!(body["page"], 1);
    assert_eq!(body["total_pages"], 2);
    let body: serde_json::Value = serde_json::from_str(
        &request_blocks(&gateway, "page_size=2&page=2", "application/json").body,
    )
    .unwrap();
    assert_eq!(body["page"], 2);
    assert_eq!(body["total_pages"], 2);
    let body: serde_json::Value = serde_json::from_str(
        &request_blocks(&gateway, "page_size=2&page=99", "application/json").body,
    )
    .unwrap();
    assert_eq!(body["page"], 2);
    let body: serde_json::Value = serde_json::from_str(
        &request_blocks(&gateway, "page_size=0&page=3", "application/json").body,
    )
    .unwrap();
    assert_eq!(body["page"], 1);
    assert_eq!(body["total_pages"], 1);
    let body: serde_json::Value = serde_json::from_str(
        &request_blocks(
            &gateway,
            "min_compaction_level=2&page_size=2",
            "application/json",
        )
        .body,
    )
    .unwrap();
    assert_eq!(body["total_pages"], 1);

    let body: serde_json::Value =
        serde_json::from_str(&request_blocks(&gateway, "split_count=4", "application/json").body)
            .unwrap();
    for meta in body["metas"].as_array().unwrap() {
        assert!(meta["splitId"].as_i64().unwrap() < 4);
    }

    let body: serde_json::Value =
        serde_json::from_str(&request_blocks(&gateway, "", "application/json").body).unwrap();
    assert_eq!(body["source"], BLOCKS_SOURCE_BUCKET_SCAN);
    assert_eq!(body["page_size"], 0);
    assert_eq!(body["blocks_read"], 3);

    let body: serde_json::Value =
        serde_json::from_str(&request_blocks(&gateway, "scan_bucket=off", "application/json").body)
            .unwrap();
    assert_eq!(body["source"], BLOCKS_SOURCE_BUCKET_INDEX);
    assert_eq!(body["blocks_read"], 0);
    let body: serde_json::Value = serde_json::from_str(
        &request_blocks(
            &gateway,
            "scan_bucket=off&show_details=on&page_size=2",
            "application/json",
        )
        .body,
    )
    .unwrap();
    assert_eq!(body["blocks_read"], 2);
    let body: serde_json::Value = serde_json::from_str(
        &request_blocks(
            &gateway,
            "scan_bucket=off&show_sources=on",
            "application/json",
        )
        .body,
    )
    .unwrap();
    assert_eq!(body["blocks_read"], 3);
    let body: serde_json::Value = serde_json::from_str(
        &request_blocks(
            &gateway,
            "scan_bucket=on&created_after=2026-01-01T06:00:00Z",
            "application/json",
        )
        .body,
    )
    .unwrap();
    assert_eq!(body["blocks_read"], 1);

    let body: serde_json::Value = serde_json::from_str(
        &request_blocks(
            &gateway,
            "scan_bucket=off&show_details=on&page_size=0",
            "application/json",
        )
        .body,
    )
    .unwrap();
    assert_eq!(body["page_size"], BLOCKS_PAGE_MAX_DETAIL_BLOCKS);

    let body: serde_json::Value =
        serde_json::from_str(&request_blocks(&gateway, "scan_bucket=off", "application/json").body)
            .unwrap();
    assert_eq!(body["total_blocks"], 4);
    assert_eq!(body["matched_blocks"], 3);

    for query in [
        "",
        "show_deleted=on",
        "min_time=2026-01-01T02:00:00Z",
        "min_compaction_level=2",
    ] {
        let from_index: serde_json::Value = serde_json::from_str(
            &request_blocks(
                &gateway,
                &format!("{query}&scan_bucket=off"),
                "application/json",
            )
            .body,
        )
        .unwrap();
        let from_scan: serde_json::Value = serde_json::from_str(
            &request_blocks(
                &gateway,
                &format!("{query}&scan_bucket=on"),
                "application/json",
            )
            .body,
        )
        .unwrap();
        assert_eq!(from_index["source"], BLOCKS_SOURCE_BUCKET_INDEX);
        assert_eq!(from_scan["source"], BLOCKS_SOURCE_BUCKET_SCAN);
        let ids = |body: &serde_json::Value| {
            body["metas"]
                .as_array()
                .unwrap()
                .iter()
                .map(|m| m["ulid"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&from_index), ids(&from_scan), "query {query}");
    }

    for query in [
        "page_size=all",
        "min_compaction_level=low",
        "min_time=yesterday",
        "created_after=now-banana",
    ] {
        assert_eq!(request_blocks(&gateway, query, "").status, 400, "{query}");
    }

    let body = request_blocks(&gateway, "", "").body;
    assert!(body.contains("Showing blocks for tenant: <strong>user-1</strong>"));
    assert!(body.contains("From the bucket index, written"));
    assert!(body.contains(&first.to_string()));
    assert!(!body.contains(&deleted.to_string()));
    assert!(body.contains(">Series<"));
    assert!(!body.contains(">Size<"));
    let body = request_blocks(&gateway, "show_details=on&show_no_compact=on", "").body;
    assert!(body.contains(">Size<"));
    assert!(body.contains("No Compact"));
    let body = request_blocks(&gateway, "page_size=2&created_before=now", "").body;
    assert!(body.contains("Page 1 of 2"));
    assert!(!body.contains(&no_compact.to_string()));
    assert!(body.contains("value=\"now\""));
    assert!(body.contains("created_before=now&amp;page=2&amp;page_size=2"));

    let res = gateway.blocks_handler_response("", "", "", SystemTime::now());
    assert!(res.body.contains("Tenant ID can't be empty"));
}

#[test]
// Upstream: pkg/storegateway/gateway_blocks_http_test.go::TestStoreGateway_BlocksHandler_WithoutBucketIndex
fn test_store_gateway_blocks_handler_without_bucket_index() {
    let tmp = tempfile::tempdir().unwrap();
    let bucket = Arc::new(BucketClient::new_in_memory("test"));
    let base = 1_767_225_600_000i64;
    let hour = 3_600_000i64;
    let first = test_block(base, base + 2 * hour, 1, 10, 4096, &[]);
    let second = test_block(base + 2 * hour, base + 4 * hour, 2, 20, 2048, &[]);
    for meta in [&first, &second] {
        upload_meta(&bucket, TEST_TENANT, meta).unwrap();
    }
    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
    let gateway = new_store_gateway(
        test_gateway_config(),
        storage_cfg,
        bucket,
        test_kv(),
        Arc::new(test_limits()),
        None,
        None,
        None,
    )
    .unwrap();
    let body: serde_json::Value = serde_json::from_str(
        &gateway
            .blocks_handler_response(
                TEST_TENANT,
                "scan_bucket=off",
                "application/json",
                SystemTime::now(),
            )
            .body,
    )
    .unwrap();
    assert_eq!(body["source"], BLOCKS_SOURCE_BUCKET_SCAN);
    assert_eq!(body["blocks_read"], 2);
    let body = gateway
        .blocks_handler_response(TEST_TENANT, "", "", SystemTime::now())
        .body;
    assert!(body.contains("From a live read of every block"));
    assert!(body.contains(">Size<"));
    assert!(body.contains("4.0 KiB"));
}

#[test]
// Upstream: pkg/storegateway/gateway_prepare_shutdown_http_test.go::TestStoreGateway_PrepareShutdownHandler
fn test_store_gateway_prepare_shutdown_handler() {
    let tmp = tempfile::tempdir().unwrap();
    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir = tmp
        .path()
        .join("non-existent-dir")
        .to_string_lossy()
        .into_owned();
    let bucket = Arc::new(BucketClient::new_in_memory("test"));
    let reg = Registry::new();
    let mut gateway_cfg = test_gateway_config();
    gateway_cfg.sharding_ring.unregister_on_shutdown = false;
    let gateway = new_store_gateway(
        gateway_cfg,
        storage_cfg,
        bucket,
        test_kv(),
        Arc::new(test_limits()),
        None,
        Some(&reg),
        None,
    )
    .unwrap();
    let marker = mimir_common::shutdownmarker::get_path(&gateway.storage_cfg.bucket_store.sync_dir);
    assert!(!mimir_common::shutdownmarker::exists(&marker).unwrap());

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        services::start_and_await_running(ServiceContext::background(), gateway.service().as_ref())
            .await
            .unwrap();
    });
    assert!(gateway
        .ring_lifecycler
        .should_keep_instance_in_the_ring_on_shutdown());

    let response = gateway.prepare_shutdown_handler("GET");
    assert_eq!(response.body, PREPARE_SHUTDOWN_UNSET);
    assert_eq!(response.status, 200);
    assert_eq!(
        gauge_value(&reg, "cortex_storegateway_prepare_shutdown_requested"),
        0.0
    );

    let response = gateway.prepare_shutdown_handler("POST");
    assert_eq!(response.status, 204);
    assert_eq!(
        gauge_value(&reg, "cortex_storegateway_prepare_shutdown_requested"),
        1.0
    );
    assert!(mimir_common::shutdownmarker::exists(&marker).unwrap());
    assert!(!gateway
        .ring_lifecycler
        .should_keep_instance_in_the_ring_on_shutdown());

    assert_eq!(
        gateway.prepare_shutdown_handler("GET").body,
        PREPARE_SHUTDOWN_SET
    );
    let response = gateway.prepare_shutdown_handler("DELETE");
    assert_eq!(response.status, 204);
    assert_eq!(
        gauge_value(&reg, "cortex_storegateway_prepare_shutdown_requested"),
        0.0
    );
    assert!(!mimir_common::shutdownmarker::exists(&marker).unwrap());
    assert!(gateway
        .ring_lifecycler
        .should_keep_instance_in_the_ring_on_shutdown());

    gateway.prepare_shutdown_handler("POST");
    let ring = gateway.ring.desc_snapshot();
    assert!(!ring.ingesters.is_empty());
    runtime.block_on(async {
        services::stop_and_await_terminated(
            ServiceContext::background(),
            gateway.service().as_ref(),
        )
        .await
        .unwrap();
    });
    assert_eq!(gateway.prepare_shutdown_handler("POST").status, 503);
}

#[test]
// Upstream: pkg/storegateway/gateway_prepare_shutdown_http_test.go::TestStoreGateway_PrepareShutdownHandler_DeleteWithoutSyncDir
fn test_store_gateway_prepare_shutdown_handler_delete_without_sync_dir() {
    let tmp = tempfile::tempdir().unwrap();
    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
    let mut gateway_cfg = test_gateway_config();
    gateway_cfg.sharding_ring.unregister_on_shutdown = false;
    let gateway = new_store_gateway(
        gateway_cfg,
        storage_cfg,
        Arc::new(BucketClient::new_in_memory("test")),
        test_kv(),
        Arc::new(test_limits()),
        None,
        Some(&Registry::new()),
        None,
    )
    .unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        services::start_and_await_running(ServiceContext::background(), gateway.service().as_ref())
            .await
            .unwrap();
    });
    std::fs::remove_dir_all(&gateway.storage_cfg.bucket_store.sync_dir).unwrap();
    let response = gateway.prepare_shutdown_handler("DELETE");
    assert_eq!(response.status, 204);
    assert!(gateway
        .ring_lifecycler
        .should_keep_instance_in_the_ring_on_shutdown());
    runtime.block_on(async {
        let _ = services::stop_and_await_terminated(
            ServiceContext::background(),
            gateway.service().as_ref(),
        )
        .await;
    });
}

#[test]
// Upstream: pkg/storegateway/gateway_prepare_shutdown_http_test.go::TestStoreGateway_InitialisePrepareShutdownAtStartup
fn test_store_gateway_initialise_prepare_shutdown_at_startup() {
    let tmp = tempfile::tempdir().unwrap();
    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
    std::fs::create_dir_all(&storage_cfg.bucket_store.sync_dir).unwrap();
    let marker = mimir_common::shutdownmarker::get_path(&storage_cfg.bucket_store.sync_dir);
    mimir_common::shutdownmarker::create(&marker).unwrap();
    let reg = Registry::new();
    let gateway = new_store_gateway(
        test_gateway_config(),
        storage_cfg,
        Arc::new(BucketClient::new_in_memory("test")),
        test_kv(),
        Arc::new(test_limits()),
        None,
        Some(&reg),
        None,
    )
    .unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        services::start_and_await_running(ServiceContext::background(), gateway.service().as_ref())
            .await
            .unwrap();
    });
    assert!(!gateway
        .ring_lifecycler
        .should_keep_instance_in_the_ring_on_shutdown());
    assert_eq!(
        gateway.prepare_shutdown_handler("GET").body,
        PREPARE_SHUTDOWN_SET
    );
    assert_eq!(
        gauge_value(&reg, "cortex_storegateway_prepare_shutdown_requested"),
        1.0
    );
    runtime.block_on(async {
        services::stop_and_await_terminated(
            ServiceContext::background(),
            gateway.service().as_ref(),
        )
        .await
        .unwrap();
    });
    assert!(!mimir_common::shutdownmarker::exists(&marker).unwrap());
}

fn gauge_value(reg: &Registry, name: &str) -> f64 {
    for family in reg.gather() {
        if family.get_name() == name {
            return family.get_metric()[0].get_gauge().get_value();
        }
    }
    panic!("metric {name} not found")
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_InitialSyncFailure
fn test_store_gateway_initial_sync_failure() {
    let tmp = tempfile::tempdir().unwrap();
    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
    let mut gateway_cfg = test_gateway_config();
    gateway_cfg.sharding_ring.unregister_on_shutdown = false;
    let bad_bucket_path = tmp.path().join("not-a-dir");
    std::fs::write(&bad_bucket_path, b"x").unwrap();
    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir =
        bad_bucket_path.join("child").to_string_lossy().into_owned();
    let gateway = new_store_gateway(
        gateway_cfg,
        storage_cfg,
        Arc::new(BucketClient::new_in_memory("test")),
        test_kv(),
        Arc::new(test_limits()),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let failed = runtime.block_on(async {
        let svc = gateway.service();
        let _ = svc.start_async(ServiceContext::background()).await;
        let res = svc.await_running().await;
        res.is_err()
    });
    assert!(failed);
    assert_eq!(gateway.state(), State::Failed);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGatewaySearchTracksActivity
fn test_store_gateway_search_tracks_activity() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Tracker {
        inserts: AtomicUsize,
        deletes: AtomicUsize,
    }
    impl mimir_storegateway::gateway::ActivityTracker for Tracker {
        fn insert(&self, _activity_generator: Box<dyn FnOnce() -> String + Send>) -> i64 {
            self.inserts.fetch_add(1, Ordering::SeqCst);
            7
        }
        fn delete(&self, _activity_index: i64) {
            self.deletes.fetch_add(1, Ordering::SeqCst);
        }
    }
    let tmp = tempfile::tempdir().unwrap();
    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
    let tracker = Arc::new(Tracker {
        inserts: AtomicUsize::new(0),
        deletes: AtomicUsize::new(0),
    });
    let gateway = new_store_gateway(
        test_gateway_config(),
        storage_cfg,
        Arc::new(BucketClient::new_in_memory("test")),
        test_kv(),
        Arc::new(test_limits()),
        None,
        None,
        Some(tracker.clone()),
    )
    .unwrap();
    let ctx = mimir_storegateway::gateway::RequestContext {
        user_id: Some("test-tenant".to_string()),
        trace_id: None,
    };
    let (index, _) = gateway
        .record_activity("StoreGateway/SearchLabelNames", &ctx, &"request")
        .unwrap();
    assert_eq!(index, 7);
    assert_eq!(tracker.inserts.load(Ordering::SeqCst), 1);
    assert_eq!(tracker.deletes.load(Ordering::SeqCst), 0);
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_ShouldSupportLoadRingTokensFromFile
fn test_store_gateway_should_support_load_ring_tokens_from_file() {
    for (stored_count, expected) in [
        (RING_NUM_TOKENS_DEFAULT - 10, RING_NUM_TOKENS_DEFAULT),
        (RING_NUM_TOKENS_DEFAULT, RING_NUM_TOKENS_DEFAULT),
        (RING_NUM_TOKENS_DEFAULT + 10, RING_NUM_TOKENS_DEFAULT + 10),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let tokens_path = tmp.path().join("tokens.json");
        let mut tokens: Vec<u32> = (0..stored_count as u32).map(|i| i * 7 + 1).collect();
        tokens.sort_unstable();
        mimir_ring::token_gen::store_tokens_to_file(&tokens, &tokens_path).unwrap();
        let mut cfg = test_gateway_config();
        cfg.sharding_ring.tokens_file_path = tokens_path.to_string_lossy().into_owned();
        let mut storage_cfg = test_storage_config(tmp.path());
        storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
        let gateway = new_store_gateway(
            cfg,
            storage_cfg,
            Arc::new(BucketClient::new_in_memory("test")),
            test_kv(),
            Arc::new(test_limits()),
            None,
            None,
            None,
        )
        .unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            services::start_and_await_running(
                ServiceContext::background(),
                gateway.service().as_ref(),
            )
            .await
            .unwrap();
        });
        assert!(gateway.ring_lifecycler.is_registered());
        assert_eq!(
            gateway.ring_lifecycler.get_state(),
            mimir_proto::ringpb::InstanceState::Active
        );
        assert_eq!(gateway.ring_lifecycler.get_tokens().len(), expected);
        runtime.block_on(async {
            let _ = services::stop_and_await_terminated(
                ServiceContext::background(),
                gateway.service().as_ref(),
            )
            .await;
        });
    }
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_SyncOnRingTopologyChanged
fn test_store_gateway_sync_on_ring_topology_changed() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = test_gateway_config();
    cfg.sharding_ring.ring_check_period = Duration::from_millis(50);
    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
    storage_cfg.bucket_store.sync_interval = mimir_config::GoDuration::from_hours(1);
    let gateway = new_store_gateway(
        cfg,
        storage_cfg,
        Arc::new(BucketClient::new_in_memory("test")),
        test_kv(),
        Arc::new(test_limits()),
        None,
        None,
        None,
    )
    .unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        services::start_and_await_running(ServiceContext::background(), gateway.service().as_ref())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    });
    assert_eq!(
        gateway.bucket_sync.with_label_values(&["initial"]).get(),
        1.0
    );
    runtime.block_on(async {
        let _ = services::stop_and_await_terminated(
            ServiceContext::background(),
            gateway.service().as_ref(),
        )
        .await;
    });
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_RingLifecyclerAutoForgetUnhealthyInstances
fn test_store_gateway_ring_lifecycler_auto_forget_unhealthy_instances() {
    for (enabled, periods, expect_forget) in
        [(true, 10, true), (true, 0, false), (false, 10, false)]
    {
        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = test_gateway_config();
        cfg.sharding_ring.heartbeat_period = Duration::from_millis(50);
        cfg.sharding_ring.heartbeat_timeout = Duration::from_secs(60);
        cfg.sharding_ring.auto_forget_enabled = enabled;
        cfg.sharding_ring.auto_forget_unhealthy_periods = periods;
        let mut storage_cfg = test_storage_config(tmp.path());
        storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
        let kv = test_kv();
        let gateway = new_store_gateway(
            cfg,
            storage_cfg,
            Arc::new(BucketClient::new_in_memory("test")),
            Arc::clone(&kv),
            Arc::new(test_limits()),
            None,
            None,
            None,
        )
        .unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            services::start_and_await_running(
                ServiceContext::background(),
                gateway.service().as_ref(),
            )
            .await
            .unwrap();
            let kv = Arc::clone(&kv);
            let mut desc = mimir_proto::ringpb::Desc::default();
            let inst = mimir_proto::ringpb::InstanceDesc {
                id: "unhealthy-id".to_string(),
                addr: "1.1.1.1".to_string(),
                state: mimir_proto::ringpb::InstanceState::Active as i32,
                timestamp: 0,
                tokens: vec![1],
                ..Default::default()
            };
            desc.ingesters.insert(inst.id.clone(), inst);
            let _ = kv
                .cas(
                    RING_KEY,
                    Box::new(move |_current| {
                        Ok(mimir_ring::kv::CasOutcome::Update(Box::new(desc.clone())))
                    }),
                )
                .await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        });
        let found = runtime.block_on(async {
            kv.get(RING_KEY)
                .await
                .unwrap()
                .and_then(|any| any.downcast::<mimir_proto::ringpb::Desc>().ok())
                .map(|d| d.ingesters.contains_key("unhealthy-id"))
                .unwrap_or(false)
        });
        assert_eq!(found, !expect_forget, "enabled={enabled} periods={periods}");
        runtime.block_on(async {
            let _ = services::stop_and_await_terminated(
                ServiceContext::background(),
                gateway.service().as_ref(),
            )
            .await;
        });
    }
}

#[test]
// Upstream: pkg/storegateway/gateway_test.go::TestStoreGateway_InitialSyncWithDefaultShardingEnabled
fn test_store_gateway_initial_sync_with_default_sharding_enabled() {
    let tmp = tempfile::tempdir().unwrap();
    let mut storage_cfg = test_storage_config(tmp.path());
    storage_cfg.bucket_store.sync_dir = tmp.path().join("sync").to_string_lossy().into_owned();
    let gateway = new_store_gateway(
        test_gateway_config(),
        storage_cfg,
        Arc::new(BucketClient::new_in_memory("test")),
        test_kv(),
        Arc::new(test_limits()),
        None,
        None,
        None,
    )
    .unwrap();
    assert!(!gateway.ring_lifecycler.is_registered());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        services::start_and_await_running(ServiceContext::background(), gateway.service().as_ref())
            .await
            .unwrap();
    });
    assert!(gateway.ring_lifecycler.is_registered());
    assert_eq!(
        gateway.ring_lifecycler.get_state(),
        mimir_proto::ringpb::InstanceState::Active
    );
    assert_eq!(
        gateway.ring_lifecycler.get_tokens().len(),
        RING_NUM_TOKENS_DEFAULT
    );
    runtime.block_on(async {
        let _ = services::stop_and_await_terminated(
            ServiceContext::background(),
            gateway.service().as_ref(),
        )
        .await;
    });
}
