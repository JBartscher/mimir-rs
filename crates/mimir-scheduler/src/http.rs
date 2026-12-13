//! HTTP handler for the query-scheduler ring page.
//!
//! Ported from github.com/grafana/mimir/pkg/scheduler/scheduler.go (RingHandler).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Response, StatusCode};
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ring::ring::Ring;

use crate::scheduler::Scheduler;

const RING_DISABLED_PAGE: &str = r#"
		<!DOCTYPE html>
		<html>
			<head>
				<meta charset="UTF-8">
				<title>Query-scheduler Status</title>
			</head>
			<body>
				<h1>Query-scheduler Status</h1>
				<p>Query-scheduler hash ring is disabled.</p>
			</body>
		</html>"#;

#[derive(Clone)]
pub struct SchedulerRingHttp {
    handler: Arc<RingPageHandler>,
}

impl SchedulerRingHttp {
    pub fn new(ring: Arc<Ring>, heartbeat_timeout: Duration) -> Self {
        Self {
            handler: Arc::new(RingPageHandler::new(
                ring,
                heartbeat_timeout,
                StatusPageConfig::default(),
            )),
        }
    }

    pub fn handler(&self) -> Arc<RingPageHandler> {
        self.handler.clone()
    }
}

pub fn ring_handler(
    scheduler: &Scheduler,
    headers: &HeaderMap,
    raw_query: Option<&str>,
) -> Response<Body> {
    match scheduler.ring_http() {
        Some(ring) => futures::executor::block_on(ring.handler().handle_get(headers, raw_query)),
        None => html_response(RING_DISABLED_PAGE),
    }
}

pub async fn ring_handler_async(
    scheduler: &Scheduler,
    headers: &HeaderMap,
    raw_query: Option<&str>,
) -> Response<Body> {
    match scheduler.ring_http() {
        Some(ring) => ring.handler().handle_get(headers, raw_query).await,
        None => html_response(RING_DISABLED_PAGE),
    }
}

pub async fn ring_handler_post(
    scheduler: &Scheduler,
    request: axum::extract::Request,
) -> Response<Body> {
    match scheduler.ring_http() {
        Some(ring) => ring.handler().handle_post(request).await,
        None => html_response(RING_DISABLED_PAGE),
    }
}

fn html_response(body: &str) -> Response<Body> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/html")
        .body(Body::from(body.to_string()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}
