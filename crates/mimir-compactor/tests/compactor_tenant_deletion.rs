#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

//! Ports of pkg/compactor/tenant_deletion_api_test.go.

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use mimir_compactor::tenant_deletion_api::{
    delete_tenant_handler, delete_tenant_status_handler, is_blocks_for_user_deleted,
    TenantDeletionState,
};
use mimir_storage::{BucketClient, TENANT_DELETION_MARK_PATH};

fn user_headers(user: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("X-Scope-OrgID", user.parse().unwrap());
    headers
}

// Upstream: pkg/compactor/tenant_deletion_api_test.go::TestDeleteTenant
#[tokio::test]
async fn TestDeleteTenant() {
    let bucket = BucketClient::new_in_memory("test");
    let state = Arc::new(TenantDeletionState::new(bucket.clone()));
    let response = delete_tenant_handler(State(state.clone()), HeaderMap::new()).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = delete_tenant_handler(State(state), user_headers("fake")).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(bucket
        .exists(&format!("fake/{TENANT_DELETION_MARK_PATH}"))
        .await
        .unwrap());
}

// Upstream: pkg/compactor/tenant_deletion_api_test.go::TestDeleteTenantStatus
#[tokio::test]
async fn TestDeleteTenantStatus() {
    for (name, objects, expected) in [
        ("empty", Vec::<(&str, &[u8])>::new(), true),
        (
            "no user objects",
            vec![(
                "different-user/01EQK4QKFHVSZYVJ908Y7HH9E0/meta.json",
                b"data",
            )],
            true,
        ),
        (
            "non-block files",
            vec![("user/deletion-mark.json", b"data")],
            true,
        ),
        (
            "block files",
            vec![("user/01EQK4QKFHVSZYVJ908Y7HH9E0/meta.json", b"data")],
            false,
        ),
    ] {
        let bucket = BucketClient::new_in_memory("test");
        for (path, data) in objects {
            bucket.upload(path, data.to_vec()).await.unwrap();
        }
        assert_eq!(
            is_blocks_for_user_deleted(&bucket, "user").await.unwrap(),
            expected,
            "{name}"
        );

        let state = Arc::new(TenantDeletionState::new(bucket));
        let response = delete_tenant_status_handler(State(state), user_headers("user")).await;
        assert_eq!(response.status(), StatusCode::OK, "{name}");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(
            body.contains(&format!("\"blocks_deleted\":{expected}")),
            "{name}: {body}"
        );
    }
}
