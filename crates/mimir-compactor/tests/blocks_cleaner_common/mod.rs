#![allow(non_snake_case, dead_code, unused_imports)]

//! Upstream: pkg/compactor/blocks_cleaner_test.go (20 tests)

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_compactor::blocks_cleaner::{
    compute_split_and_merge_jobs, convert_bucket_index_to_metas_for_compaction_job_planning,
    estimate_compaction_jobs_from_bucket_index, estimate_compaction_jobs_from_bucket_index_sync,
    list_blocks_outside_retention_period, unix_millis, unix_secs, BlocksCleaner,
    BlocksCleanerConfig, StaticCleanerConfigProvider, DEBUG_METAS,
};
use mimir_storage::shipper::{
    is_block_dir, BlockMeta, DeletionMark, ThanosMeta, DELETION_MARK_FILENAME, META_FILENAME,
    NO_COMPACT_MARK_FILENAME,
};
use mimir_storage::tsdb_blocks::block::index::{ChunkData, ChunkEncoding, ChunkMeta, SeriesEntry};
use mimir_storage::tsdb_blocks::block::markers::{
    is_no_compact_mark_filename, no_compact_mark_filepath,
};
use mimir_storage::tsdb_blocks::bucketindex::{
    read_index, write_index, Block, BlockDeletionMark, BlockDeletionMarks, Blocks, Index,
    INDEX_COMPRESSED_FILENAME,
};
use mimir_storage::{BucketClient, TenantDeletionMark, TENANT_DELETION_MARK_PATH};
use prometheus::Registry;
use ulid::Ulid;

pub(crate) fn id(n: u8) -> Ulid {
    let mut bytes = [0u8; 16];
    bytes[15] = n;
    Ulid::from_bytes(bytes)
}

pub(crate) fn temp_bucket() -> (tempfile::TempDir, BucketClient, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().to_path_buf();
    let bucket = BucketClient::new_filesystem(&path)
        .expect("filesystem bucket")
        .with_serialized_uploads();
    (dir, bucket, path)
}

pub(crate) async fn put(bucket: &BucketClient, name: &str, data: impl Into<bytes::Bytes>) {
    bucket.upload(name, data).await.expect("upload");
}

pub(crate) async fn exists(bucket: &BucketClient, name: &str) -> bool {
    bucket.exists(name).await.expect("exists")
}

pub(crate) fn meta(id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            labels: BTreeMap::new(),
            downsample: Default::default(),
            source: Default::default(),
            segment_files: Vec::new(),
            files: Vec::new(),
        },
    }
}

pub(crate) async fn upload_meta(bucket: &BucketClient, user: &str, id: Ulid, meta: &BlockMeta) {
    let data = serde_json::to_vec(meta).expect("meta json");
    put(
        &bucket.for_user(user),
        &format!("{id}/{META_FILENAME}"),
        data,
    )
    .await;
}

pub(crate) async fn create_block(
    bucket: &BucketClient,
    user: &str,
    n: u8,
    min_time: i64,
    max_time: i64,
    labels: BTreeMap<String, String>,
) -> Ulid {
    let id = id(n);
    let mut m = meta(id, min_time, max_time);
    m.thanos.labels = labels;
    upload_meta(bucket, user, id, &m).await;
    put(
        &bucket.for_user(user),
        &format!("{id}/index"),
        bytes::Bytes::from_static(b"index"),
    )
    .await;
    put(
        &bucket.for_user(user),
        &format!("{id}/chunks/000001"),
        bytes::Bytes::from_static(b"chunk"),
    )
    .await;
    id
}

pub(crate) async fn create_deletion_mark(
    bucket: &BucketClient,
    user: &str,
    id: Ulid,
    deletion_time: SystemTime,
) {
    let mark = DeletionMark {
        id,
        version: 1,
        details: String::new(),
        deletion_time: deletion_time
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64,
    };
    let data = serde_json::to_vec(&mark).expect("mark json");
    put(
        &bucket.for_user(user),
        &format!("{id}/{DELETION_MARK_FILENAME}"),
        data.clone(),
    )
    .await;
    put(
        &bucket.for_user(user),
        &mimir_storage::tsdb_blocks::block::markers::deletion_mark_filepath(id),
        data,
    )
    .await;
}

pub(crate) fn has_metric(c: &BlocksCleaner, user: &str) -> bool {
    // A removed series can be re-created by get_metric_with_label_values, so inspect
    // the metric vec's current label values through a throwaway gather.
    let reg = prometheus::Registry::new();
    if reg
        .register(Box::new(c.metrics.tenant_blocks.clone()))
        .is_err()
    {
        return false;
    }
    reg.gather().iter().any(|family| {
        family.get_name() == "cortex_bucket_blocks_count"
            && family.get_metric().iter().any(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "user" && l.get_value() == user)
            })
    })
}

pub(crate) fn cleaner(
    bucket: BucketClient,
    provider: Arc<StaticCleanerConfigProvider>,
) -> BlocksCleaner {
    let cfg = BlocksCleanerConfig {
        delete_blocks_concurrency: 1,
        get_deletion_markers_concurrency: 1,
        update_blocks_concurrency: 1,
        cleanup_concurrency: 1,
        ..Default::default()
    };
    BlocksCleaner::new(cfg, bucket, Arc::new(|_| Ok(true)), provider, None)
}

pub(crate) fn cfg_provider() -> Arc<StaticCleanerConfigProvider> {
    Arc::new(StaticCleanerConfigProvider::default())
}
