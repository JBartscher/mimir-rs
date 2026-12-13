//! Compactor HTTP endpoints: ring, tenant list, planned jobs.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/compactor/compactor_http.go
//! - github.com/grafana/mimir/pkg/compactor/planned_jobs_http.go

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::Request;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use mimir_storage::tsdb_blocks::bucketindex::{read_index, Index};
use mimir_storage::{list_users, BucketClient};
use serde::{Deserialize, Serialize};
use tracing::error;
use ulid::Ulid;

use crate::blocks_cleaner::estimate_compaction_jobs_from_bucket_index;
use crate::split_merge_grouper::CompactorConfigProvider;

#[async_trait::async_trait]
pub trait CompactorRingStatus: Send + Sync {
    fn render(&self) -> String;

    /// Serves `GET`/`POST /compactor/ring` with the real request (headers, query, form), like Go
    /// `MultitenantCompactor.RingHandler`. The default only renders `render()` for GET.
    async fn serve(&self, req: Request) -> Response {
        if req.method() == Method::GET {
            Html(self.render()).into_response()
        } else {
            StatusCode::METHOD_NOT_ALLOWED.into_response()
        }
    }
}

/// Go `writeMessage` with the compactor `status.gohtml` template.
pub fn ring_status_message_page(message: &str) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        format!(
            "<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Compactor Ring</title>\n</head>\n<body>\n<h1>Compactor Ring</h1>\n<p>{}</p>\n</body>\n</html>",
            go_html_escape(message)
        ),
    )
        .into_response()
}

/// Go `html/template` escaping of text content.
fn go_html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            '+' => out.push_str("&#43;"),
            '\0' => out.push('\u{FFFD}'),
            c => out.push(c),
        }
    }
    out
}

#[derive(Clone)]
pub struct CompactorHttpState {
    pub bucket: BucketClient,
    pub cfg_provider: Arc<dyn CompactorConfigProvider + Send + Sync>,
    pub block_ranges: Vec<i64>,
    pub scheduler_enabled: bool,
    pub ready: bool,
    pub ring: Option<Arc<dyn CompactorRingStatus>>,
}

impl CompactorHttpState {
    pub fn new(
        bucket: BucketClient,
        cfg_provider: Arc<dyn CompactorConfigProvider + Send + Sync>,
        block_ranges: Vec<Duration>,
        scheduler_enabled: bool,
    ) -> Self {
        Self {
            bucket,
            cfg_provider,
            block_ranges: block_ranges
                .into_iter()
                .map(|d| d.as_millis() as i64)
                .collect(),
            scheduler_enabled,
            ready: true,
            ring: None,
        }
    }
}

pub async fn ring_handler(State(state): State<Arc<CompactorHttpState>>, req: Request) -> Response {
    if !state.ready {
        return ring_status_message_page("Compactor is not running yet.");
    }
    match &state.ring {
        None => ring_status_message_page("Compactor is not using a ring."),
        Some(ring) => ring.serve(req).await,
    }
}

#[derive(Serialize)]
pub struct TenantsPageContents {
    #[serde(rename = "now")]
    pub now: String,
    #[serde(rename = "tenants", skip_serializing_if = "Vec::is_empty")]
    pub tenants: Vec<String>,
}

pub async fn tenants_handler(
    State(state): State<Arc<CompactorHttpState>>,
    headers: HeaderMap,
) -> Response {
    match list_users(&state.bucket).await {
        Ok(mut tenants) => {
            tenants.sort();
            let contents = TenantsPageContents {
                now: format_rfc3339_nano(SystemTime::now()),
                tenants,
            };
            if accepts_json(&headers) {
                Json(contents).into_response()
            } else {
                let mut body = String::from(
                    "<!DOCTYPE html><html><head><title>Compactor: bucket tenants</title></head><body><h1>Compactor: bucket tenants</h1>",
                );
                body.push_str(&format!(
                    "<p>Current time: {}</p>",
                    html_escape(&contents.now)
                ));
                body.push_str("<table border=\"1\"><tbody>");
                for tenant in &contents.tenants {
                    body.push_str(&format!(
                        "<tr><td><a href=\"tenant/{t}/planned_jobs\">{t}</a></td></tr>",
                        t = html_escape(tenant)
                    ));
                }
                body.push_str("</tbody></table></body></html>");
                Html(body).into_response()
            }
        }
        Err(err) => (StatusCode::OK, format!("Can't read tenants: {err}")).into_response(),
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct PlannedJobsQuery {
    #[serde(default)]
    pub show_blocks: Option<String>,
    #[serde(default)]
    pub show_compactors: Option<String>,
    #[serde(default)]
    pub split_groups: Option<String>,
    #[serde(default)]
    pub merge_shards: Option<String>,
    #[serde(default)]
    pub ooo_merge_shards: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlannedCompactionJob {
    #[serde(rename = "key")]
    pub key: String,
    #[serde(rename = "min_time")]
    pub min_time: String,
    #[serde(rename = "max_time")]
    pub max_time: String,
    #[serde(rename = "blocks", serialize_with = "serialize_ulids")]
    pub blocks: Vec<Ulid>,
    #[serde(rename = "compactor", skip_serializing_if = "String::is_empty")]
    pub compactor: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlannerJobsContent {
    #[serde(rename = "now")]
    pub now: String,
    #[serde(rename = "bucket_index_updated")]
    pub bucket_index_updated: String,
    #[serde(rename = "tenant")]
    pub tenant: String,
    #[serde(rename = "jobs")]
    pub planned_jobs: Vec<PlannedCompactionJob>,
    #[serde(rename = "split_jobs_count")]
    pub split_jobs_count: usize,
    #[serde(rename = "merge_jobs_count")]
    pub merge_jobs_count: usize,
    #[serde(rename = "tenant_split_groups")]
    pub tenant_split_groups: i64,
    #[serde(rename = "tenant_merge_shards")]
    pub tenant_merge_shards: i64,
}

#[axum::debug_handler]
pub async fn planned_jobs_handler(
    State(state): State<Arc<CompactorHttpState>>,
    AxumPath(tenant): AxumPath<String>,
    Query(query): Query<PlannedJobsQuery>,
    headers: HeaderMap,
) -> Response {
    if tenant.is_empty() {
        return (StatusCode::OK, "Tenant ID can't be empty").into_response();
    }
    let show_blocks = query.show_blocks.as_deref() == Some("on");
    let show_compactors =
        !state.scheduler_enabled && query.show_compactors.as_deref() == Some("on");

    let tenant_split_groups = state.cfg_provider.compactor_split_groups(&tenant);
    let tenant_merge_shards = state.cfg_provider.compactor_split_and_merge_shards(&tenant);
    let tenant_ooo_merge_shards = state
        .cfg_provider
        .compactor_ooo_split_and_merge_shards(&tenant);

    let split_groups = parse_non_negative(query.split_groups.as_deref(), tenant_split_groups);
    let merge_shards = parse_non_negative(query.merge_shards.as_deref(), tenant_merge_shards);
    let ooo_merge_shards =
        parse_non_negative(query.ooo_merge_shards.as_deref(), tenant_ooo_merge_shards);

    let idx = match read_index(&state.bucket, &tenant).await {
        Ok(idx) => idx,
        Err(err) => {
            error!(user = %tenant, "failed to read bucket index for tenant while listing compaction jobs: {err}");
            return (StatusCode::OK, "Failed to read bucket index for tenant").into_response();
        }
    };

    let adapter = Arc::new(PlannedJobsConfigProvider {
        split_groups,
        merge_shards,
        ooo_merge_shards,
    });
    let jobs = match estimate_compaction_jobs_from_bucket_index(
        &state.bucket.for_user(&tenant),
        &tenant,
        &idx,
        &state.block_ranges,
        adapter,
    )
    .await
    {
        Ok(jobs) => jobs,
        Err(err) => {
            error!(user = %tenant, "failed to compute compaction jobs from bucket index for tenant while listing compaction jobs: {err}");
            return (
                StatusCode::OK,
                "Failed to compute compaction jobs from bucket index",
            )
                .into_response();
        }
    };

    let mut planned = Vec::with_capacity(jobs.len());
    let mut split_jobs = 0;
    let mut merge_jobs = 0;
    for job in &jobs {
        if job.use_splitting() {
            split_jobs += 1;
        } else {
            merge_jobs += 1;
        }
        planned.push(PlannedCompactionJob {
            key: job.key().to_string(),
            min_time: format_rfc3339(system_time_from_millis(job.min_time())),
            max_time: format_rfc3339(system_time_from_millis(job.max_time())),
            blocks: job.ids(),
            compactor: String::new(),
        });
    }
    let content = PlannerJobsContent {
        now: format_rfc3339(SystemTime::now()),
        bucket_index_updated: format_rfc3339(system_time_from_millis(idx.updated_at * 1000)),
        tenant: tenant.clone(),
        planned_jobs: planned,
        split_jobs_count: split_jobs,
        merge_jobs_count: merge_jobs,
        tenant_split_groups,
        tenant_merge_shards,
    };

    if accepts_json(&headers) {
        return Json(content).into_response();
    }
    Html(render_planned_jobs_html(
        &content,
        show_blocks,
        show_compactors,
        state.scheduler_enabled,
        split_groups,
        merge_shards,
    ))
    .into_response()
}

struct PlannedJobsConfigProvider {
    split_groups: i64,
    merge_shards: i64,
    ooo_merge_shards: i64,
}

impl CompactorConfigProvider for PlannedJobsConfigProvider {
    fn compactor_split_and_merge_shards(&self, _user_id: &str) -> i64 {
        self.merge_shards
    }

    fn compactor_ooo_split_and_merge_shards(&self, _user_id: &str) -> i64 {
        self.ooo_merge_shards
    }

    fn compactor_split_groups(&self, _user_id: &str) -> i64 {
        self.split_groups
    }
}

fn parse_non_negative(value: Option<&str>, default: i64) -> i64 {
    let Some(value) = value.filter(|v| !v.is_empty()) else {
        return default;
    };
    match value.parse::<i64>() {
        Ok(v) if v >= 0 => v,
        _ => 0,
    }
}

fn render_planned_jobs_html(
    content: &PlannerJobsContent,
    show_blocks: bool,
    show_compactors: bool,
    scheduler_enabled: bool,
    split_groups: i64,
    merge_shards: i64,
) -> String {
    let mut body = String::from(
        "<!DOCTYPE html><html><head><title>Compactor: compaction jobs based on bucket-index</title></head><body><h1>Compaction jobs based on bucket-index</h1>",
    );
    body.push_str(&format!(
        "<p>This page shows compaction jobs computed from the bucket index. This is not an up-to-date view of compaction jobs. {}</p>",
        if scheduler_enabled {
            "Jobs are planned by the compaction scheduler, so this list does not reflect the jobs the scheduler has queued, leased or completed."
        } else {
            "Compactors owning the job are computed using the current <a href=\"/compactor/ring\">compactor ring</a>, and ignore <code>-compactor.enabled-tenants</code> and <code>-compactor.disabled-tenants</code> configuration."
        }
    ));
    body.push_str(&format!(
        "<ul><li>Current time: {}</li><li>Tenant: <strong>{}</strong></li><li>Bucket index last updated: {}</li><li>Tenant Split groups: {}</li><li>Tenant Merge shards: {}</li></ul>",
        html_escape(&content.now),
        html_escape(&content.tenant),
        html_escape(&content.bucket_index_updated),
        content.tenant_split_groups,
        content.tenant_merge_shards,
    ));
    body.push_str("<form>");
    body.push_str(&format!(
        r#"<input type="checkbox" id="show-blocks" name="show_blocks"{}">"#,
        if show_blocks { " checked" } else { "" }
    ));
    if !scheduler_enabled {
        body.push_str(&format!(
            r#"<input type="checkbox" id="show-compactors" name="show_compactors"{}">"#,
            if show_compactors { " checked" } else { "" }
        ));
    }
    body.push_str(&format!(
        "<input id=\"split-groups\" name=\"split_groups\" value=\"{split_groups}\"><input id=\"merge-shards\" name=\"merge_shards\" value=\"{merge_shards}\"></form>"
    ));
    body.push_str(&format!(
        "<p>Total jobs:</p><ul><li>Split jobs: {}</li><li>Merge jobs: {}</li></ul>",
        content.split_jobs_count, content.merge_jobs_count
    ));
    body.push_str("<table border=\"1\"><thead><tr><th>Job Number</th><th>Start Time</th><th>End Time</th><th>Number of Blocks</th><th>Job Key</th>");
    if show_compactors {
        body.push_str("<th title=\"Compactor that owns this job based on ring\">Compactor</th>");
    }
    if show_blocks {
        body.push_str("<th>Blocks</th>");
    }
    body.push_str("</tr></thead><tbody>");
    for (i, job) in content.planned_jobs.iter().enumerate() {
        body.push_str(&format!(
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td>",
            i + 1,
            html_escape(&job.min_time),
            html_escape(&job.max_time),
            job.blocks.len(),
            html_escape(&job.key),
        ));
        if show_compactors {
            body.push_str(&format!("<td>{}</td>", html_escape(&job.compactor)));
        }
        if show_blocks {
            let blocks = job
                .blocks
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("<br>");
            body.push_str(&format!("<td>{blocks}</td>"));
        }
        body.push_str("</tr>");
    }
    body.push_str("</tbody></table></body></html>");
    body
}

fn serialize_ulids<S: serde::Serializer>(ids: &[Ulid], serializer: S) -> Result<S::Ok, S::Error> {
    use serde::Serialize;
    ids.iter()
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .serialize(serializer)
}

fn accepts_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("application/json"))
}

fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Go `time.Time` JSON encoding (`RFC3339Nano`, trailing zeros trimmed) in the local zone.
pub fn format_rfc3339_nano(t: SystemTime) -> String {
    let dt: chrono::DateTime<chrono::Local> = t.into();
    format_rfc3339_nano_in(&dt)
}

pub fn format_rfc3339_nano_in<Tz: chrono::TimeZone>(dt: &chrono::DateTime<Tz>) -> String
where
    Tz::Offset: std::fmt::Display,
{
    let full = dt.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    // "YYYY-MM-DDTHH:MM:SS.nnnnnnnnn<zone>"
    let Some(dot) = full.find('.') else {
        return full;
    };
    let frac_end = dot + 10;
    if full.len() < frac_end {
        return full;
    }
    let frac = full[dot + 1..frac_end].trim_end_matches('0');
    let zone = &full[frac_end..];
    if frac.is_empty() {
        format!("{}{zone}", &full[..dot])
    } else {
        format!("{}.{frac}{zone}", &full[..dot])
    }
}

pub fn format_rfc3339(t: SystemTime) -> String {
    let secs = t
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_else(|e| -(e.duration().as_secs() as i64));
    chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0)
        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_string())
}

fn system_time_from_millis(ms: i64) -> SystemTime {
    if ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(ms.unsigned_abs())
    }
}

pub fn compactor_http_routes() -> axum::Router<Arc<CompactorHttpState>> {
    use axum::routing::get;
    axum::Router::new()
        .route("/compactor/ring", get(ring_handler).post(ring_handler))
        .route("/compactor/tenants", get(tenants_handler))
        .route(
            "/compactor/tenant/:tenant/planned_jobs",
            get(planned_jobs_handler),
        )
}

#[allow(dead_code)]
fn _assert_index(_: &Index, _: &BTreeMap<String, String>) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::split_merge_grouper::StaticConfigProvider;

    #[test]
    fn formats_rfc3339() {
        assert_eq!(format_rfc3339(UNIX_EPOCH), "1970-01-01T00:00:00Z");
    }

    #[test]
    fn parses_override_values() {
        assert_eq!(parse_non_negative(Some("3"), 1), 3);
        assert_eq!(parse_non_negative(Some("-1"), 1), 0);
        assert_eq!(parse_non_negative(Some("nope"), 1), 0);
        assert_eq!(parse_non_negative(None, 1), 1);
    }

    #[test]
    fn planned_jobs_use_static_provider() {
        let p = StaticConfigProvider::default();
        assert_eq!(p.compactor_split_groups("u"), 0);
    }
}
