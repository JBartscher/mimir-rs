//! Alertmanager API v2 HTTP routes.
//!
//! The URL surface and JSON models mirror api/v2/openapi.yaml. Concrete
//! integration is provided by implementing Engine.

pub mod engine;
pub mod models;

use axum::{
    extract::{Path, RawQuery, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use models::*;
use serde::Deserialize;
use std::sync::Arc;

pub use models::{
    AlertGroup, AlertStatus, GettableAlert, GettableSilence, PostableAlert, PostableSilence,
    Receiver, ReceiverReference, Silence, SilenceStatus,
};

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("internal error: {0}")]
    Internal(String),
}
/// go-swagger responders: 400/500 carry the message as a JSON string
/// (`json.Encoder`, so newline-terminated); 404 has no body.
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (code, payload) = match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            Self::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
            Self::NotFound(_) => return StatusCode::NOT_FOUND.into_response(),
        };
        let mut body = serde_json::to_string(&payload).unwrap_or_else(|_| "\"\"".into());
        body.push('\n');
        (
            code,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response()
    }
}

/// Go `url.ParseQuery` as used by `r.URL.Query()`: pairs containing `;`
/// or an invalid escape are dropped.
pub fn query_pairs(raw: Option<&str>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for part in raw.unwrap_or("").split('&') {
        if part.is_empty() || part.contains(';') {
            continue;
        }
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        let (Some(k), Some(v)) = (go_query_unescape(k), go_query_unescape(v)) else {
            continue;
        };
        out.push((k, v));
    }
    out
}

fn go_query_unescape(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hex = b.get(i + 1..i + 3)?;
                let hex = std::str::from_utf8(hex).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

fn values(pairs: &[(String, String)], key: &str) -> Vec<String> {
    pairs
        .iter()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .collect()
}

/// go-swagger bool binding: last value wins, empty keeps the default and
/// `swag.ConvertBool` maps every other string to true or false.
fn bool_param(pairs: &[(String, String)], key: &str, default: bool) -> bool {
    match values(pairs, key).last().map(String::as_str) {
        None | Some("") => default,
        Some(v) => matches!(
            v.to_lowercase().as_str(),
            "true" | "1" | "yes" | "ok" | "y" | "on" | "selected" | "checked" | "t" | "enabled"
        ),
    }
}

fn string_param(pairs: &[(String, String)], key: &str) -> Option<String> {
    values(pairs, key).pop().filter(|v| !v.is_empty())
}
pub type Result<T> = std::result::Result<T, ApiError>;

#[derive(Debug, Clone, Deserialize)]
pub struct AlertQuery {
    #[serde(default = "yes")]
    pub active: bool,
    #[serde(default = "yes")]
    pub silenced: bool,
    #[serde(default = "yes")]
    pub inhibited: bool,
    #[serde(default = "yes")]
    pub unprocessed: bool,
    #[serde(default)]
    pub muted: bool,
    #[serde(default, rename = "filter")]
    pub filters: Vec<String>,
    #[serde(default)]
    pub receiver: Option<String>,
    #[serde(default, rename = "receiver_matchers")]
    pub receiver_matchers: Vec<String>,
}
fn yes() -> bool {
    true
}
impl Default for AlertQuery {
    fn default() -> Self {
        Self {
            active: true,
            silenced: true,
            inhibited: true,
            unprocessed: true,
            muted: false,
            filters: vec![],
            receiver: None,
            receiver_matchers: vec![],
        }
    }
}
#[derive(Debug, Clone, Deserialize)]
pub struct SilenceQuery {
    #[serde(default = "yes")]
    pub active: bool,
    #[serde(default = "yes")]
    pub expired: bool,
    #[serde(default = "yes")]
    pub pending: bool,
    #[serde(default, rename = "filter")]
    pub filters: Vec<String>,
}
impl Default for SilenceQuery {
    fn default() -> Self {
        Self {
            active: true,
            expired: true,
            pending: true,
            filters: vec![],
        }
    }
}
impl AlertQuery {
    /// Bind `GET /api/v2/alerts` parameters.
    pub fn from_query(raw: Option<&str>) -> Self {
        Self::bind(raw, false)
    }
    /// Bind `GET /api/v2/alerts/groups` parameters (`muted` defaults to true).
    pub fn from_groups_query(raw: Option<&str>) -> Self {
        Self::bind(raw, true)
    }
    fn bind(raw: Option<&str>, muted_default: bool) -> Self {
        let pairs = query_pairs(raw);
        Self {
            active: bool_param(&pairs, "active", true),
            silenced: bool_param(&pairs, "silenced", true),
            inhibited: bool_param(&pairs, "inhibited", true),
            unprocessed: bool_param(&pairs, "unprocessed", true),
            muted: bool_param(&pairs, "muted", muted_default),
            filters: values(&pairs, "filter"),
            receiver: string_param(&pairs, "receiver"),
            receiver_matchers: values(&pairs, "receiver_matchers"),
        }
    }
}
impl SilenceQuery {
    pub fn from_query(raw: Option<&str>) -> Self {
        let pairs = query_pairs(raw);
        Self {
            active: bool_param(&pairs, "active", true),
            expired: bool_param(&pairs, "expired", true),
            pending: bool_param(&pairs, "pending", true),
            filters: values(&pairs, "filter"),
        }
    }
}
pub type AlertFilter = AlertQuery;
pub type SilenceFilter = SilenceQuery;

/// Complete backend required by the v2 API.
#[async_trait::async_trait]
pub trait Engine: Send + Sync {
    async fn alerts(&self, filter: AlertQuery) -> Result<Vec<GettableAlert>>;
    async fn post_alerts(&self, alerts: Vec<PostableAlert>) -> Result<()>;
    async fn alert_groups(&self, filter: AlertQuery) -> Result<Vec<AlertGroup>>;
    async fn silences(&self, filter: SilenceQuery) -> Result<Vec<GettableSilence>>;
    async fn silence(&self, id: String) -> Result<GettableSilence>;
    async fn set_silence(&self, silence: PostableSilence) -> Result<String>;
    async fn delete_silence(&self, id: String) -> Result<()>;
    async fn receivers(&self, receiver_matchers: Vec<String>) -> Result<Vec<Receiver>>;
    async fn status(&self) -> Result<AlertmanagerStatus>;
}

pub fn router<E: Engine + 'static>(engine: Arc<E>) -> Router {
    Router::new()
        .route("/", get(|| async { StatusCode::OK }))
        .route(
            "/api/v2/alerts",
            get(get_alerts::<E>).post(post_alerts::<E>),
        )
        .route("/api/v2/alerts/groups", get(get_alert_groups::<E>))
        .route(
            "/api/v2/silences",
            get(get_silences::<E>).post(post_silences::<E>),
        )
        .route(
            "/api/v2/silence/:id",
            get(get_silence::<E>).delete(delete_silence::<E>),
        )
        .route("/api/v2/receivers", get(get_receivers::<E>))
        .route("/api/v2/status", get(get_status::<E>))
        .with_state(engine)
}
async fn get_alerts<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
) -> Result<Json<Vec<GettableAlert>>> {
    Ok(Json(e.alerts(AlertQuery::from_query(q.as_deref())).await?))
}
async fn post_alerts<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Json(a): Json<Vec<PostableAlert>>,
) -> Result<StatusCode> {
    e.post_alerts(a).await?;
    Ok(StatusCode::OK)
}
async fn get_alert_groups<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
) -> Result<Json<Vec<AlertGroup>>> {
    Ok(Json(
        e.alert_groups(AlertQuery::from_groups_query(q.as_deref()))
            .await?,
    ))
}
async fn get_silences<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
) -> Result<Json<Vec<GettableSilence>>> {
    Ok(Json(e.silences(SilenceQuery::from_query(q.as_deref())).await?))
}
async fn get_silence<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Path(id): Path<String>,
) -> Result<Json<GettableSilence>> {
    Ok(Json(e.silence(id).await?))
}
async fn post_silences<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Json(s): Json<PostableSilence>,
) -> Result<Json<SilenceID>> {
    Ok(Json(SilenceID {
        silence_id: e.set_silence(s).await?,
    }))
}
async fn delete_silence<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Path(id): Path<String>,
) -> Result<StatusCode> {
    e.delete_silence(id).await?;
    Ok(StatusCode::OK)
}
async fn get_receivers<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
) -> Result<Json<Vec<Receiver>>> {
    let pairs = query_pairs(q.as_deref());
    Ok(Json(e.receivers(values(&pairs, "receiver_matchers")).await?))
}
async fn get_status<E: Engine + 'static>(
    State(e): State<Arc<E>>,
) -> Result<Json<AlertmanagerStatus>> {
    Ok(Json(e.status().await?))
}

#[derive(Debug, Default, Deserialize)]
pub struct ReceiverQuery {
    #[serde(default, rename = "receiver_matchers")]
    pub receiver_matchers: Vec<String>,
}

pub fn to_gettable(
    alert: &crate::provider::Alert,
    silenced_by: Vec<String>,
    inhibited_by: Vec<String>,
    receivers: Vec<String>,
    muted_by: Vec<String>,
) -> GettableAlert {
    let state = if !silenced_by.is_empty() || !inhibited_by.is_empty() || !muted_by.is_empty() {
        "suppressed"
    } else {
        "active"
    };
    GettableAlert {
        labels: alert.labels.clone(),
        annotations: alert.annotations.clone(),
        starts_at: alert.starts_at,
        ends_at: alert.ends_at,
        generator_url: alert.generator_url.clone(),
        fingerprint: alert.fingerprint().to_string(),
        status: AlertStatus {
            state: state.into(),
            silenced_by,
            inhibited_by,
            muted_by,
        },
        receivers: receivers
            .into_iter()
            .map(|name| ReceiverReference { name })
            .collect(),
        updated_at: alert.updated_at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    #[derive(Default)]
    struct E;
    #[async_trait::async_trait]
    impl Engine for E {
        async fn alerts(&self, _: AlertQuery) -> Result<Vec<GettableAlert>> {
            Ok(vec![])
        }
        async fn post_alerts(&self, _: Vec<PostableAlert>) -> Result<()> {
            Ok(())
        }
        async fn alert_groups(&self, _: AlertQuery) -> Result<Vec<AlertGroup>> {
            Ok(vec![])
        }
        async fn silences(&self, _: SilenceQuery) -> Result<Vec<GettableSilence>> {
            Ok(vec![])
        }
        async fn silence(&self, _: String) -> Result<GettableSilence> {
            Err(ApiError::NotFound("silence".into()))
        }
        async fn set_silence(&self, _: PostableSilence) -> Result<String> {
            Ok("id".into())
        }
        async fn delete_silence(&self, _: String) -> Result<()> {
            Ok(())
        }
        async fn receivers(&self, _: Vec<String>) -> Result<Vec<Receiver>> {
            Ok(vec![Receiver {
                name: "r".into(),
                labels: Default::default(),
            }])
        }
        async fn status(&self) -> Result<AlertmanagerStatus> {
            Ok(AlertmanagerStatus {
                cluster: ClusterStatus {
                    name: String::new(),
                    status: "disabled".into(),
                    peers: vec![],
                },
                version_info: VersionInfo {
                    version: "0.34.1".into(),
                    revision: String::new(),
                    branch: String::new(),
                    build_user: String::new(),
                    build_date: String::new(),
                    go_version: String::new(),
                },
                config: Config {
                    original: String::new(),
                },
                uptime: Utc::now(),
            })
        }
    }
    #[tokio::test]
    async fn router_serves_receivers_and_status() {
        use tower::ServiceExt;
        let app = router(Arc::new(E));
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v2/receivers")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v2/status")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let _ = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0);
    }
}
