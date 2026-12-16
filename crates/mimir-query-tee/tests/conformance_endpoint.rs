#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/tools/querytee/proxy_endpoint.go (ServeHTTP / executeBackendRequests)

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{metrics_with_registry, MockBackend, MockComparator, MockLogger};
use http::Request;
use mimir_query_tee::backend::{BackendResponse, ProxyBackend};
use mimir_query_tee::config::{ResponsesComparator, Route};
use mimir_query_tee::{CodecQueryDecoder, ComparisonResult, ProxyEndpoint};
use reqwest::Url;

struct SlowBackend {
    inner: MockBackend,
    delay: Duration,
}

impl ProxyBackend for SlowBackend {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn endpoint(&self) -> &Url {
        self.inner.endpoint()
    }
    fn preferred(&self) -> bool {
        self.inner.preferred()
    }
    fn request_proportion(&self) -> f64 {
        self.inner.request_proportion()
    }
    fn set_request_proportion(&self, proportion: f64) {
        self.inner.set_request_proportion(proportion)
    }
    fn has_configured_proportion(&self) -> bool {
        self.inner.has_configured_proportion()
    }
    fn min_data_queried_age(&self) -> Duration {
        self.inner.min_data_queried_age()
    }
    fn should_handle_query(&self, t: Option<chrono::DateTime<chrono::Utc>>) -> bool {
        self.inner.should_handle_query(t)
    }
    fn should_handle_tenants(&self, tenants: &[String]) -> bool {
        self.inner.should_handle_tenants(tenants)
    }
    fn forward_request(
        &self,
        req: Request<Bytes>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResponse> + Send + '_>> {
        let delay = self.delay;
        let fut = self.inner.forward_request(req);
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            let mut response = fut.await;
            response.elapsed = delay;
            response
        })
    }
}

fn slow(name: &str, preferred: bool, delay_ms: u64, status: u16) -> Arc<dyn ProxyBackend> {
    Arc::new(SlowBackend {
        inner: MockBackend::new(name, preferred).with_response(status, "application/json", "{}"),
        delay: Duration::from_millis(delay_ms),
    })
}

fn endpoint(
    backends: Vec<Arc<dyn ProxyBackend>>,
    comparator: Option<Arc<dyn ResponsesComparator>>,
    logger: Arc<MockLogger>,
) -> (ProxyEndpoint, Arc<mimir_query_tee::ProxyMetrics>) {
    let (metrics, _) = metrics_with_registry();
    (
        ProxyEndpoint::new(
            backends,
            Route {
                route_name: "test".to_string(),
                ..Default::default()
            },
            metrics.clone(),
            logger,
            comparator,
            Duration::ZERO,
            1.0,
            false,
            Arc::new(CodecQueryDecoder::default()),
        ),
        metrics,
    )
}

fn get(uri: &str) -> Request<Bytes> {
    Request::builder()
        .method("GET")
        .uri(uri)
        .body(Bytes::new())
        .unwrap_or_else(|e| panic!("request: {e}"))
}

async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// Go: waitBackendResponseForDownstream returns as soon as the preferred backend answers; comparison runs afterwards.
#[tokio::test]
async fn serve_does_not_wait_for_slow_secondary_and_still_compares() {
    let comparator = MockComparator::new(ComparisonResult::Success, None);
    let logger = MockLogger::new();
    let (endpoint, metrics) = endpoint(
        vec![slow("pref", true, 0, 200), slow("sec", false, 600, 200)],
        Some(comparator.clone() as Arc<dyn ResponsesComparator>),
        logger.clone(),
    );
    let start = Instant::now();
    let response = endpoint.serve(get("/api/v1/query?query=up")).await;
    assert!(
        start.elapsed() < Duration::from_millis(400),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(response.status.as_u16(), 200);
    assert_eq!(
        metrics
            .responses_compared_total
            .with_label_values(&["test", "sec", "success"])
            .get(),
        0.0
    );
    eventually("comparison", || {
        metrics
            .responses_compared_total
            .with_label_values(&["test", "sec", "success"])
            .get()
            == 1.0
    })
    .await;
    assert_eq!(
        comparator.calls.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert!(logger.has("Backend response", "status", "200"));
    assert!(logger.has("Backend response", "path", "/api/v1/query"));
    assert!(logger.has("Backend response", "route_name", "test"));
}

// Go: no preferred backend => first successful response wins without waiting for the others.
#[tokio::test]
async fn serve_without_preferred_returns_first_successful() {
    let (endpoint, _) = endpoint(
        vec![
            slow("a", false, 600, 200),
            slow("b", false, 0, 500),
            slow("c", false, 50, 200),
        ],
        None,
        MockLogger::new(),
    );
    let start = Instant::now();
    let response = endpoint.serve(get("/api/v1/query")).await;
    assert!(
        start.elapsed() < Duration::from_millis(400),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(response.status.as_u16(), 200);
}

// Go: child requests run under context.WithoutCancel, so a client disconnect does not abort comparison.
#[tokio::test]
async fn client_disconnect_does_not_cancel_backend_requests_or_comparison() {
    let comparator = MockComparator::new(ComparisonResult::Success, None);
    let (endpoint, metrics) = endpoint(
        vec![slow("pref", true, 200, 200), slow("sec", false, 300, 200)],
        Some(comparator.clone() as Arc<dyn ResponsesComparator>),
        MockLogger::new(),
    );
    let result = tokio::time::timeout(
        Duration::from_millis(50),
        endpoint.serve(get("/api/v1/query")),
    )
    .await;
    assert!(result.is_err());
    eventually("comparison after disconnect", || {
        metrics
            .responses_compared_total
            .with_label_values(&["test", "sec", "success"])
            .get()
            == 1.0
    })
    .await;
}
