#![allow(clippy::unwrap_used)]
//! Block file upload through the real axum router: bodies larger than axum's
//! default 2 MiB extractor limit must be accepted when meta.json authorizes
//! their size, and bodies beyond the authorized size must be rejected.

mod block_upload_common;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use block_upload_common::*;
use mimir_compactor::block_upload::{block_upload_routes, UPLOADING_META_FILENAME};
use mimir_storage::shipper::BlockFile;
use tower::ServiceExt;

const BLOCK: &str = "01G3FZ0JWJYJC0ZM6Y9778P6KD";
const THREE_MIB: usize = 3 * 1024 * 1024;

async fn router_with_started_upload(
    file_size: usize,
) -> (tempfile::TempDir, mimir_storage::BucketClient, axum::Router) {
    let (dir, bucket) = temp_bucket();
    let mut uploading = meta(id(BLOCK), 1_000, 2_000);
    uploading.thanos.files = vec![
        BlockFile {
            rel_path: "index".to_string(),
            size_bytes: file_size as i64,
        },
        BlockFile {
            rel_path: "chunks/000001".to_string(),
            size_bytes: file_size as i64,
        },
    ];
    bucket
        .for_user("test")
        .upload(
            &format!("{BLOCK}/{UPLOADING_META_FILENAME}"),
            serde_json::to_vec(&uploading).expect("meta json"),
        )
        .await
        .expect("seed uploading meta");
    let router = block_upload_routes().with_state(state(bucket.clone(), provider()));
    (dir, bucket, router)
}

fn upload_request(path: &str, content_length: Option<usize>, body: Body) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("/api/v1/upload/block/{BLOCK}/files?path={path}"))
        .header("X-Scope-OrgID", "test");
    if let Some(len) = content_length {
        builder = builder.header("content-length", len);
    }
    builder.body(body).expect("request")
}

async fn response_text(response: axum::response::Response) -> (StatusCode, String) {
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn router_accepts_file_larger_than_default_body_limit() {
    let (_dir, bucket, router) = router_with_started_upload(THREE_MIB).await;
    let payload: Vec<u8> = (0..THREE_MIB).map(|i| (i % 251) as u8).collect();

    let response = router
        .oneshot(upload_request(
            "chunks/000001",
            Some(THREE_MIB),
            Body::from(payload.clone()),
        ))
        .await
        .expect("router response");
    let (status, text) = response_text(response).await;
    assert_eq!(status, StatusCode::OK, "{text}");

    let stored = bucket_download(bucket.for_user("test"), BLOCK, "chunks/000001").await;
    assert_eq!(stored.len(), THREE_MIB);
    assert_eq!(stored, payload);
}

#[tokio::test]
async fn router_accepts_streamed_body_without_content_length() {
    let (_dir, bucket, router) = router_with_started_upload(THREE_MIB).await;
    let chunks: Vec<Result<Vec<u8>, std::io::Error>> = (0..3)
        .map(|n| Ok(vec![n as u8 + 1; THREE_MIB / 3]))
        .collect();
    let body = Body::from_stream(futures::stream::iter(chunks));

    let response = router
        .oneshot(upload_request("index", None, body))
        .await
        .expect("router response");
    let (status, text) = response_text(response).await;
    assert_eq!(status, StatusCode::OK, "{text}");

    let stored = bucket_download(bucket.for_user("test"), BLOCK, "index").await;
    assert_eq!(stored.len(), THREE_MIB);
    assert_eq!(stored[0], 1);
    assert_eq!(stored[THREE_MIB - 1], 3);
}

#[tokio::test]
async fn router_rejects_body_beyond_authorized_size_without_storing_it() {
    let (_dir, bucket, router) = router_with_started_upload(1024).await;
    let oversized = Body::from_stream(futures::stream::iter(
        (0..64).map(|_| Ok::<_, std::io::Error>(vec![7u8; 1024])),
    ));

    let response = router
        .oneshot(upload_request("chunks/000001", None, oversized))
        .await
        .expect("router response");
    let (status, text) = response_text(response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert!(text.contains("file size doesn't match meta.json"), "{text}");
    assert!(bucket
        .for_user("test")
        .download(&format!("{BLOCK}/chunks/000001"))
        .await
        .is_err());
}

#[tokio::test]
async fn router_rejects_truncated_body() {
    let (_dir, _bucket, router) = router_with_started_upload(THREE_MIB).await;
    let response = router
        .oneshot(upload_request(
            "chunks/000001",
            None,
            Body::from(vec![1u8; THREE_MIB - 1]),
        ))
        .await
        .expect("router response");
    let (status, text) = response_text(response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert!(text.contains("file size doesn't match meta.json"), "{text}");
}
