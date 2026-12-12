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
        "/debug/pprof/cmdline" => {
            let args: Vec<String> = std::env::args().collect();
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                args.join("\0"),
            )
                .into_response()
        }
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
