//! Tenant deletion HTTP API.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/tenant_deletion_api.go

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use mimir_storage::tsdb_blocks::bucketindex::BucketIndexStore;
use mimir_storage::bucket::{TenantConfigProvider, TENANT_DELETION_MARK_PATH};
use mimir_storage::{write_tenant_deletion_mark, BucketClient, BucketError, TenantDeletionMark};
use serde::{Deserialize, Serialize};
use tracing::{error, info};
use ulid::Ulid;

use crate::block_upload::{tenant_from_headers, validate_tenant_id};

#[derive(Clone)]
pub struct TenantDeletionState {
    pub bucket: BucketClient,
    pub multitenancy_enabled: bool,
    pub no_auth_tenant: String,
    /// Go: the `cfgProvider` passed to `WriteTenantDeletionMark` (per-tenant S3 SSE).
    pub tenant_config_provider: Option<Arc<dyn TenantConfigProvider>>,
}

fn request_tenant(state: &TenantDeletionState, headers: &HeaderMap) -> Option<String> {
    if !state.multitenancy_enabled {
        return Some(state.no_auth_tenant.clone());
    }
    let tenant = tenant_from_headers(headers)?;
    if validate_tenant_id(&tenant).is_err() {
        return None;
    }
    Some(tenant)
}

impl TenantDeletionState {
    pub fn new(bucket: BucketClient) -> Self {
        Self {
            bucket,
            multitenancy_enabled: true,
            no_auth_tenant: "anonymous".to_string(),
            tenant_config_provider: None,
        }
    }

    pub fn with_tenant_config_provider(mut self, provider: Arc<dyn TenantConfigProvider>) -> Self {
        self.tenant_config_provider = Some(provider);
        self
    }

    /// Go `mimir_tsdb.WriteTenantDeletionMark(ctx, bkt, userID, cfgProvider, mark)`.
    pub async fn write_tenant_deletion_mark(
        &self,
        user_id: &str,
        mark: &TenantDeletionMark,
    ) -> Result<(), BucketError> {
        let Some(provider) = &self.tenant_config_provider else {
            return write_tenant_deletion_mark(&self.bucket, user_id, mark).await;
        };
        let data = serde_json::to_vec(mark)?;
        self.bucket
            .for_user_with_config(user_id, Arc::clone(provider))
            .upload(TENANT_DELETION_MARK_PATH, data)
            .await
    }

    pub fn with_auth(
        mut self,
        multitenancy_enabled: bool,
        no_auth_tenant: impl Into<String>,
    ) -> Self {
        self.multitenancy_enabled = multitenancy_enabled;
        self.no_auth_tenant = no_auth_tenant.into();
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteTenantStatusResponse {
    #[serde(rename = "tenant_id")]
    pub tenant_id: String,
    #[serde(rename = "blocks_deleted")]
    pub blocks_deleted: bool,
}

pub async fn is_blocks_for_user_deleted(
    bucket: &BucketClient,
    user_id: &str,
) -> Result<bool, String> {
    let user_bucket = bucket.for_user(user_id);
    let entries = user_bucket.iter_dir("").await.map_err(|e| e.to_string())?;
    for entry in entries {
        let name = entry.trim_end_matches('/');
        if Ulid::from_string(name).is_ok() {
            return Ok(false);
        }
    }
    Ok(true)
}

pub async fn delete_tenant_handler(
    State(state): State<Arc<TenantDeletionState>>,
    headers: HeaderMap,
) -> Response {
    let Some(user_id) = request_tenant(&state, &headers) else {
        return (
            StatusCode::UNAUTHORIZED,
            "no org id
",
        )
            .into_response();
    };
    if let Err(err) = state
        .write_tenant_deletion_mark(&user_id, &TenantDeletionMark::now())
        .await
    {
        error!(user = %user_id, "failed to write tenant deletion mark: {err}");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "{err}
"
            ),
        )
            .into_response();
    }
    info!(user = %user_id, "tenant deletion mark in blocks storage created");
    StatusCode::OK.into_response()
}

pub async fn delete_tenant_status_handler(
    State(state): State<Arc<TenantDeletionState>>,
    headers: HeaderMap,
) -> Response {
    let Some(user_id) = request_tenant(&state, &headers) else {
        return (
            StatusCode::BAD_REQUEST,
            "no org id
",
        )
            .into_response();
    };
    match is_blocks_for_user_deleted(&state.bucket, &user_id).await {
        Ok(blocks_deleted) => Json(DeleteTenantStatusResponse {
            tenant_id: user_id,
            blocks_deleted,
        })
        .into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!(
                "{err}
"
            ),
        )
            .into_response(),
    }
}

pub fn tenant_deletion_routes() -> axum::Router<Arc<TenantDeletionState>> {
    use axum::routing::{get, post};
    axum::Router::new()
        .route("/compactor/delete_tenant", post(delete_tenant_handler))
        .route(
            "/compactor/delete_tenant_status",
            get(delete_tenant_status_handler),
        )
}

// Keep the bucket-index store import exercised: tenant status walks the same tenant prefix.
#[allow(dead_code)]
fn _assert_store(_: &dyn BucketIndexStore) {}
