#![allow(non_snake_case, dead_code, unused_imports)]

//! Upstream: pkg/compactor/block_upload_test.go (9 tests)

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::{to_bytes, Body};
use axum::http::StatusCode;
use mimir_compactor::block_upload::{
    hex_time_now_nano, BlockUploadSettings, BlockUploadState, StaticBlockUploadConfigProvider,
    ValidationFile, UPLOADING_META_FILENAME, VALIDATION_FILENAME,
};
use mimir_storage::shipper::{BlockFile, BlockMeta, ThanosMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::block::index::{
    write_block, ChunkData, ChunkEncoding, ChunkMeta, SeriesEntry,
};
use mimir_storage::BucketClient;
use ulid::Ulid;

pub(crate) fn id(s: &str) -> Ulid {
    Ulid::from_string(s).expect("ulid")
}

pub(crate) fn temp_bucket() -> (tempfile::TempDir, BucketClient) {
    let dir = tempfile::tempdir().expect("tempdir");
    let bucket = BucketClient::new_filesystem(dir.path()).expect("bucket");
    (dir, bucket)
}

pub(crate) fn provider() -> Arc<StaticBlockUploadConfigProvider> {
    let mut p = StaticBlockUploadConfigProvider::default();
    p.block_upload_enabled.insert("test".to_string(), true);
    p.block_upload_enabled.insert("tenant".to_string(), true);
    Arc::new(p)
}

pub(crate) fn state(
    bucket: BucketClient,
    cfg: Arc<StaticBlockUploadConfigProvider>,
) -> Arc<BlockUploadState> {
    Arc::new(BlockUploadState::new(
        bucket,
        cfg,
        BlockUploadSettings {
            block_ranges: vec![
                Duration::from_secs(2 * 3600),
                Duration::from_secs(12 * 3600),
                Duration::from_secs(24 * 3600),
            ],
            data_dir: tempfile::tempdir()
                .expect("tempdir")
                .keep()
                .to_string_lossy()
                .into_owned(),
            max_validation_concurrency: 1,
        },
    ))
}

pub(crate) fn meta(block_id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: block_id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            labels: BTreeMap::from([("__compactor_shard_id__".to_string(), "1_of_3".to_string())]),
            downsample: Default::default(),
            source: Default::default(),
            segment_files: Vec::new(),
            files: vec![
                BlockFile {
                    rel_path: META_FILENAME.to_string(),
                    size_bytes: 0,
                },
                BlockFile {
                    rel_path: "index".to_string(),
                    size_bytes: 1,
                },
                BlockFile {
                    rel_path: "chunks/000001".to_string(),
                    size_bytes: 1024,
                },
            ],
        },
    }
}

pub(crate) async fn call(
    state: Arc<BlockUploadState>,
    _method: &str,
    uri: &str,
    tenant: Option<&str>,
    body: impl Into<Body>,
) -> (StatusCode, String) {
    let block = uri
        .split("/api/v1/upload/block/")
        .nth(1)
        .and_then(|rest| rest.split('/').next())
        .unwrap_or("")
        .split('?')
        .next()
        .unwrap_or("")
        .to_string();
    let mut headers = axum::http::HeaderMap::new();
    if let Some(tenant) = tenant {
        headers.insert("X-Scope-OrgID", tenant.parse().expect("header"));
    }
    let body_bytes = to_bytes(body.into(), usize::MAX).await.expect("body");
    if uri.ends_with("/start") {
        let resp = mimir_compactor::block_upload::start_block_upload_handler(
            axum::extract::State(state),
            axum::extract::Path(block),
            headers,
            body_bytes,
        )
        .await;
        let status = resp.status();
        let body = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        return (status, String::from_utf8_lossy(&body).into_owned());
    }
    if uri.contains("/files") {
        let path = uri
            .split("path=")
            .nth(1)
            .map(|p| p.to_string())
            .unwrap_or_default();
        let path = percent_decode(&path);
        let resp = mimir_compactor::block_upload::upload_block_file_handler(
            axum::extract::State(state),
            axum::extract::Path(block),
            axum::extract::Query(mimir_compactor::block_upload::UploadFileQuery {
                path: Some(path),
            }),
            headers,
            Body::from(body_bytes),
        )
        .await;
        let status = resp.status();
        let body = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        return (status, String::from_utf8_lossy(&body).into_owned());
    }
    if uri.ends_with("/finish") {
        let resp = mimir_compactor::block_upload::finish_block_upload_handler(
            axum::extract::State(state),
            axum::extract::Path(block),
            headers,
        )
        .await;
        let status = resp.status();
        let body = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        return (status, String::from_utf8_lossy(&body).into_owned());
    }
    let resp = mimir_compactor::block_upload::get_block_upload_state_handler(
        axum::extract::State(state),
        axum::extract::Path(block),
        headers,
    )
    .await;
    let status = resp.status();
    let body = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
    (status, String::from_utf8_lossy(&body).into_owned())
}

pub(crate) fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub(crate) async fn bucket_download(bucket: BucketClient, block: &str, name: &str) -> Vec<u8> {
    bucket
        .download(&format!("{block}/{name}"))
        .await
        .expect("download")
        .to_vec()
}

pub(crate) async fn upload_valid_files(bucket: &BucketClient, block: Ulid, meta: &BlockMeta) {
    let user = bucket.for_user("test");
    user.upload(
        &format!("{block}/{UPLOADING_META_FILENAME}"),
        serde_json::to_vec(meta).unwrap(),
    )
    .await
    .unwrap();
    for file in &meta.thanos.files {
        if file.rel_path == META_FILENAME {
            continue;
        }
        user.upload(
            &format!("{block}/{}", file.rel_path),
            vec![0u8; file.size_bytes.max(0) as usize],
        )
        .await
        .unwrap();
    }
}
