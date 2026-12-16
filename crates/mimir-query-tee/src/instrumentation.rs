//! Ported from github.com/grafana/mimir/pkg/util/instrumentation/instrumentation.go

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use mimir_common::logging::{LogLevel, Logger};
use prometheus::Registry;

use crate::logging::log;

pub struct InstrumentationServer {
    port: i64,
    registry: Arc<Registry>,
    logger: Arc<dyn Logger>,
    addr: Option<SocketAddr>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl InstrumentationServer {
    pub fn new(port: i64, registry: Arc<Registry>, logger: Arc<dyn Logger>) -> Self {
        Self {
            port,
            registry,
            logger,
            addr: None,
            shutdown: None,
        }
    }

    pub async fn start(&mut self) -> Result<(), String> {
        let port = u16::try_from(self.port)
            .map_err(|_| format!("invalid instrumentation server port {}", self.port))?;
        let listener = crate::server::bind_tcp("", port)
            .await
            .map_err(|e| format!("failed to bind instrumentation server on :{port}: {e}"))?;
        self.addr = listener.local_addr().ok();
        let registry = self.registry.clone();
        let app = Router::new()
            .route(
                "/metrics",
                get(|State(registry): State<Arc<Registry>>| async move {
                    let body = gather_metrics(&registry);
                    (
                        [(
                            header::CONTENT_TYPE,
                            "text/plain; version=0.0.4; charset=utf-8",
                        )],
                        body,
                    )
                }),
            )
            .fallback(|request: Request<Body>| async move {
                let path = request.uri().path().to_string();
                if path.starts_with("/debug/pprof") {
                    pprof_response(&path)
                } else {
                    (
                        StatusCode::NOT_FOUND,
                        [
                            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
                            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                        ],
                        "404 page not found\n",
                    )
                        .into_response()
                }
            })
            .with_state(registry);
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.shutdown = Some(tx);
        let logger = self.logger.clone();
        tokio::spawn(async move {
            let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                let _ = rx.await;
            });
            if let Err(err) = server.await {
                log(
                    logger.as_ref(),
                    LogLevel::Error,
                    &[
                        ("msg", "metrics server terminated"),
                        ("err", &err.to_string()),
                    ],
                );
            }
        });
        Ok(())
    }

    pub fn addr(&self) -> Option<SocketAddr> {
        self.addr
    }

    pub async fn stop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
    }
}

fn pprof_response(path: &str) -> Response {
    match path {
        "/debug/pprof/cmdline" => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            redacted_cmdline(std::env::args()),
        )
            .into_response(),
        "/debug/pprof/symbol" => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            "num_symbols: 1\n".to_string(),
        )
            .into_response(),
        _ => (
            StatusCode::NOT_IMPLEMENTED,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            format!("{path}: pprof profiles are not implemented in the Rust port\n"),
        )
            .into_response(),
    }
}

/// Go `pprof.Cmdline` joins `os.Args` with NUL. `-backend.endpoints` may embed basic-auth
/// passwords, which must not leak on the metrics listener, so URL passwords are replaced with
/// `xxxxx` (Go `url.URL.Redacted`).
pub fn redacted_cmdline(args: impl IntoIterator<Item = String>) -> String {
    let mut out = Vec::new();
    let mut next_is_endpoints = false;
    for arg in args {
        if next_is_endpoints {
            next_is_endpoints = false;
            out.push(redact_endpoints_list(&arg));
            continue;
        }
        if arg == "-backend.endpoints" || arg == "--backend.endpoints" {
            next_is_endpoints = true;
            out.push(arg);
            continue;
        }
        if let Some(val) = arg.strip_prefix("-backend.endpoints=") {
            out.push(format!("-backend.endpoints={}", redact_endpoints_list(val)));
            continue;
        }
        if let Some(val) = arg.strip_prefix("--backend.endpoints=") {
            out.push(format!(
                "--backend.endpoints={}",
                redact_endpoints_list(val)
            ));
            continue;
        }
        out.push(redact_url_passwords(&arg));
    }
    out.join("\0")
}

fn redact_endpoints_list(list: &str) -> String {
    list.split(',')
        .map(redact_single_endpoint)
        .collect::<Vec<_>>()
        .join(",")
}

fn redact_single_endpoint(entry: &str) -> String {
    let trimmed = entry.trim();
    if let Ok(mut parsed) = url::Url::parse(trimmed) {
        if parsed.password().is_some() {
            let _ = parsed.set_password(Some("xxxxx"));
            return parsed.into();
        }
        return entry.to_string();
    }
    redact_url_passwords(entry)
}

/// Replaces the password of every `scheme://user:password@host` occurrence in `s`.
pub fn redact_url_passwords(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find("://") {
        let (head, tail) = rest.split_at(i + 3);
        out.push_str(head);
        let authority_end = tail
            .find(|c: char| matches!(c, '/' | '?' | '#' | ',') || c.is_whitespace())
            .unwrap_or(tail.len());
        let authority = &tail[..authority_end];
        match authority.rfind('@') {
            Some(at) => {
                let userinfo = &authority[..at];
                match userinfo.find(':') {
                    Some(colon) => {
                        out.push_str(&userinfo[..colon]);
                        out.push_str(":xxxxx");
                    }
                    None => out.push_str(userinfo),
                }
                out.push_str(&authority[at..]);
            }
            None => out.push_str(authority),
        }
        rest = &tail[authority_end..];
    }
    out.push_str(rest);
    out
}

pub fn gather_metrics(registry: &Registry) -> String {
    use prometheus::Encoder;
    let encoder = prometheus::TextEncoder::new();
    let metric_families = registry.gather();
    let mut buffer = Vec::new();
    if encoder.encode(&metric_families, &mut buffer).is_err() {
        return String::new();
    }
    String::from_utf8(buffer).unwrap_or_default()
}

#[allow(dead_code)]
fn _duration_reference(_: Duration) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_backend_url_passwords() {
        let cases = [
            ("query-tee", "query-tee"),
            (
                "-backend.endpoints=http://alice:s3cret@a:8080/prometheus,https://bob:hunter2@b",
                "-backend.endpoints=http://alice:xxxxx@a:8080/prometheus,https://bob:xxxxx@b",
            ),
            ("http://user-only@a/x", "http://user-only@a/x"),
            (
                "http://a:9090/path?x=http://c:d@e",
                "http://a:9090/path?x=http://c:xxxxx@e",
            ),
            ("http://u:p%40ss@h:1", "http://u:xxxxx@h:1"),
            ("http://u:pa@ss@h", "http://u:xxxxx@h"),
            ("http://u:semi;colon@h:80/p", "http://u:xxxxx@h:80/p"),
        ];
        for (input, want) in cases {
            assert_eq!(redact_url_passwords(input), want, "{input}");
        }
        let body = redacted_cmdline(
            [
                "query-tee",
                "-backend.endpoints",
                "http://u:top;secret@h:8080/p,https://b:p;w@h2",
            ]
            .map(String::from),
        );
        assert_eq!(
            body,
            "query-tee\0-backend.endpoints\0http://u:xxxxx@h:8080/p,https://b:xxxxx@h2/"
        );
        assert!(!body.contains("top;secret"));
        assert!(!body.contains("p;w"));
        let eq_body = redacted_cmdline(
            ["query-tee", "--backend.endpoints=http://u:a;b;c@h:8080/x"].map(String::from),
        );
        assert_eq!(
            eq_body,
            "query-tee\0--backend.endpoints=http://u:xxxxx@h:8080/x"
        );
        assert!(!eq_body.contains("a;b;c"));
    }
}
