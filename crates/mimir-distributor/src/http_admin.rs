//! Distributor admin HTTP endpoints.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/http_admin.go,
//! ingester_stats.gohtml and ha_tracker_nop.go.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::SystemTime;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::get;
use axum::Router;

use crate::distributor::Distributor;
use crate::query::{QueryContext, UserIDStats};

pub const ALL_USER_STATS_PATH: &str = "/distributor/all_user_stats";
pub const HA_TRACKER_PATH: &str = "/distributor/ha_tracker";

/// Go `Distributor.AllUserStatsHandler`.
pub async fn all_user_stats_handler(distributor: &Distributor, headers: &HeaderMap) -> Response {
    match distributor.all_user_stats(&QueryContext::new("1")).await {
        Ok(stats) => render_all_user_stats(
            stats,
            headers,
            distributor.ingesters_ring.replication_factor(),
            SystemTime::now(),
        ),
        Err(err) => go_http_error(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    }
}

/// Sorts by series (descending) then user ID and renders JSON when the first
/// `Accept` header contains "json", the `ingester_stats.gohtml` page otherwise.
pub fn render_all_user_stats(
    mut stats: Vec<UserIDStats>,
    headers: &HeaderMap,
    replication_factor: usize,
    now: SystemTime,
) -> Response {
    stats.sort_by(|a, b| {
        b.stats
            .num_series
            .cmp(&a.stats.num_series)
            .then_with(|| a.user_id.cmp(&b.user_id))
    });
    let first_accept = headers
        .get_all(axum::http::header::ACCEPT)
        .iter()
        .next()
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned());
    if first_accept.is_some_and(|accept| accept.contains("json")) {
        let mut body = String::from("[");
        for (i, s) in stats.iter().enumerate() {
            if i > 0 {
                body.push(',');
            }
            let _ = write!(
                body,
                "{{\"userID\":{},\"ingestionRate\":{},\"numSeries\":{},\"APIIngestionRate\":{},\"RuleIngestionRate\":{}}}",
                go_json_string(&s.user_id),
                go_json_float(s.stats.ingestion_rate),
                s.stats.num_series,
                go_json_float(s.stats.api_ingestion_rate),
                go_json_float(s.stats.rule_ingestion_rate),
            );
        }
        body.push_str("]\n");
        return with_content_type(Response::new(Body::from(body)), "text/plain; charset=utf-8");
    }
    let mut rows = String::new();
    for s in &stats {
        let _ = write!(
            rows,
            "\n            <tr>\n                <td>{}</td>\n                <td align='right'>{}</td>\n                <td align='right'>{:.2}</td>\n                <td align='right'>{:.2}</td>\n                <td align='right'>{:.2}</td>\n            </tr>\n        ",
            html_escape(&s.user_id),
            s.stats.num_series,
            s.stats.ingestion_rate,
            s.stats.api_ingestion_rate,
            s.stats.rule_ingestion_rate,
        );
    }
    let body = format!(
        "<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Ingester Stats</title>\n</head>\n<body>\n<h1>Ingester Stats</h1>\n<p>Current time: {}</p>\n<p><b>NB stats do not account for replication factor, which is currently set to {}</b></p>\n<form action=\"\" method=\"POST\">\n    <input type=\"hidden\" name=\"csrf_token\" value=\"$__CSRF_TOKEN_PLACEHOLDER__\">\n    <table border=\"1\">\n        <thead>\n        <tr>\n            <th>User</th>\n            <th># Series</th>\n            <th>Total Ingest Rate</th>\n            <th>API Ingest Rate</th>\n            <th>Rule Ingest Rate</th>\n        </tr>\n        </thead>\n        <tbody>\n        {}\n        </tbody>\n    </table>\n</form>\n</body>\n</html>",
        html_escape(&go_time_string(now)),
        replication_factor,
        rows,
    );
    with_content_type(Response::new(Body::from(body)), "text/html; charset=utf-8")
}

/// The HA tracker handler when `-distributor.ha-tracker.enable-ha-tracker` is
/// false: Go's `nopHaTracker` serves `http.NotFoundHandler`.
pub async fn ha_tracker_disabled_handler() -> Response {
    go_http_error(StatusCode::NOT_FOUND, "404 page not found")
}

pub fn router(distributor: Arc<Distributor>) -> Router {
    Router::new()
        .route(
            ALL_USER_STATS_PATH,
            get(
                |State(distributor): State<Arc<Distributor>>, headers: HeaderMap| async move {
                    all_user_stats_handler(&distributor, &headers).await
                },
            ),
        )
        .with_state(distributor)
}

fn go_http_error(status: StatusCode, message: &str) -> Response {
    crate::push::go_http_error(status.as_u16(), message).map(Body::from)
}

fn with_content_type(mut response: Response, content_type: &'static str) -> Response {
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static(content_type),
    );
    response
}

/// Go `encoding/json` float64 encoding.
fn go_json_float(f: f64) -> String {
    let abs = f.abs();
    if abs != 0.0 && !(1e-6..1e21).contains(&abs) {
        let s = format!("{f:e}");
        match s.split_once('e') {
            Some((mantissa, exp)) if !exp.starts_with('-') => format!("{mantissa}e+{exp}"),
            _ => s,
        }
    } else {
        format!("{f}")
    }
}

/// Go `encoding/json` string encoding with HTML escaping.
fn go_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Go `html/template` text escaping.
fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '\'' => out.push_str("&#39;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '+' => out.push_str("&#43;"),
            '\0' => out.push('\u{FFFD}'),
            c => out.push(c),
        }
    }
    out
}

/// Go `time.Time.String` in UTC, without the monotonic clock reading.
fn go_time_string(t: SystemTime) -> String {
    let dt: chrono::DateTime<chrono::Utc> = t.into();
    let nanos = chrono::Timelike::nanosecond(&dt) % 1_000_000_000;
    let mut frac = format!("{nanos:09}");
    while frac.ends_with('0') {
        frac.pop();
    }
    let frac = if frac.is_empty() {
        String::new()
    } else {
        format!(".{frac}")
    };
    format!("{}{frac} +0000 UTC", dt.format("%Y-%m-%d %H:%M:%S"))
}
