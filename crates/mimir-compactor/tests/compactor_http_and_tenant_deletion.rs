#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

//! Ports of planned_jobs_http_test.go and tenant_deletion_api_test.go.

use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::http::{HeaderMap, Request, StatusCode};
use mimir_compactor::http::{compactor_http_routes, CompactorHttpState};
use mimir_compactor::split_merge_grouper::StaticConfigProvider;
use mimir_storage::tsdb_blocks::block::markers::no_compact_mark_filepath;
use mimir_storage::tsdb_blocks::bucketindex::{write_index, Block, Blocks, Index};
use mimir_storage::BucketClient;
use tower::ServiceExt;
use ulid::Ulid;

fn id(n: u8) -> Ulid {
    let mut bytes = [0u8; 16];
    bytes[15] = n;
    Ulid::from_bytes(bytes)
}

fn index_with(blocks: Vec<Block>) -> Index {
    Index {
        version: 2,
        blocks: Blocks(blocks),
        updated_at: 1,
        ..Default::default()
    }
}

// Upstream: pkg/compactor/planned_jobs_http_test.go::TestPlannedJobsHandler
#[tokio::test]
async fn TestPlannedJobsHandler() {
    let bucket = BucketClient::new_in_memory("test");
    let user = "testuser";
    let two_hours = 2 * 3600 * 1000;
    let day = 24 * 3600 * 1000;
    let marked = id(9);
    let index = index_with(vec![
        Block {
            id: id(1),
            min_time: 0,
            max_time: two_hours,
            ..Default::default()
        },
        Block {
            id: id(2),
            min_time: 0,
            max_time: two_hours,
            ..Default::default()
        },
        Block {
            id: id(3),
            min_time: 0,
            max_time: two_hours,
            ..Default::default()
        },
        Block {
            id: id(4),
            min_time: day,
            max_time: 2 * day,
            compactor_shard_id: "1_of_3".into(),
            ..Default::default()
        },
        Block {
            id: id(5),
            min_time: day,
            max_time: 2 * day,
            compactor_shard_id: "1_of_3".into(),
            ..Default::default()
        },
        Block {
            id: id(6),
            min_time: day,
            max_time: 2 * day,
            compactor_shard_id: "2_of_3".into(),
            ..Default::default()
        },
        Block {
            id: id(7),
            min_time: day,
            max_time: 2 * day,
            compactor_shard_id: "2_of_3".into(),
            ..Default::default()
        },
        Block {
            id: id(8),
            min_time: day,
            max_time: 2 * day,
            compactor_shard_id: "3_of_3".into(),
            ..Default::default()
        },
        Block {
            id: marked,
            min_time: day,
            max_time: 2 * day,
            compactor_shard_id: "3_of_3".into(),
            ..Default::default()
        },
    ]);
    write_index(&bucket, user, &index).await.unwrap();
    bucket
        .for_user(user)
        .upload(&no_compact_mark_filepath(marked), "{}")
        .await
        .unwrap();

    let state = Arc::new(CompactorHttpState::new(
        bucket,
        Arc::new(StaticConfigProvider::default()),
        vec![
            std::time::Duration::from_secs(2 * 3600),
            std::time::Duration::from_secs(12 * 3600),
            std::time::Duration::from_secs(24 * 3600),
        ],
        false,
    ));
    let app = compactor_http_routes().with_state(state.clone());
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/compactor/tenants")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains(&format!("/{user}/planned_jobs")), "{body}");

    let mut headers = HeaderMap::new();
    headers.insert(
        axum::http::header::ACCEPT,
        "application/json".parse().unwrap(),
    );
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/compactor/tenants")
                .header(axum::http::header::ACCEPT, "application/json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("\"tenants\":["));

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/compactor/tenant/{user}/planned_jobs?split_groups=0&merge_shards=3"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("merge-1_of_3-86400000-172800000"), "{body}");
    assert!(body.contains("id=\"show-compactors\""));

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/compactor/tenant/{user}/planned_jobs?split_groups=0&merge_shards=3"
                ))
                .header(axum::http::header::ACCEPT, "application/json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("merge-1_of_3-86400000-172800000"), "{body}");
    assert!(body.contains("merge-1_of_3"), "{body}");
    assert!(body.contains("merge-2_of_3"), "{body}");
    assert!(!body.contains("merge-3_of_3"), "{body}");
    let _ = headers;
}
