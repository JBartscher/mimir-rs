#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/retry_test.go.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mimir_frontend::querymiddleware::retry::{
    do_with_retries_result, new_retry_middleware, RecordingRetryObserver, RetryObserver,
};
use mimir_frontend::querymiddleware::roundtrip::{
    APIError, APIErrorType, Context, MetricsQueryHandler, MetricsQueryMiddleware,
    MetricsQueryRequest, MiddlewareError, Response,
};

fn handler(
    calls: Arc<AtomicUsize>,
    results: Vec<Result<Response, MiddlewareError>>,
) -> Arc<dyn MetricsQueryHandler> {
    Arc::new(move |_ctx: &Context, _req: &MetricsQueryRequest| {
        let idx = calls.fetch_add(1, Ordering::SeqCst);
        results.get(idx).cloned().unwrap_or_else(|| {
            results
                .last()
                .cloned()
                .unwrap_or_else(|| Ok(empty_response()))
        })
    })
}

fn empty_response() -> Response {
    mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response()
}

type RetryCase = (
    &'static str,
    Vec<Result<Response, MiddlewareError>>,
    usize,
    bool,
);

fn http_error(status: u16) -> MiddlewareError {
    MiddlewareError::from_api(APIError::new(
        match status {
            400 => APIErrorType::BadData,
            404 => APIErrorType::NotFound,
            500 => APIErrorType::Internal,
            503 => APIErrorType::Unavailable,
            _ => APIErrorType::Internal,
        },
        format!("http {status}"),
    ))
}

fn run_middleware(
    middleware: &Arc<dyn MetricsQueryMiddleware>,
    handler: Arc<dyn MetricsQueryHandler>,
) -> Result<Response, MiddlewareError> {
    middleware.wrap(handler).do_req(
        &Context::background(),
        &MetricsQueryRequest::Range(Default::default()),
    )
}

// Upstream: pkg/frontend/querymiddleware/retry_test.go::TestRetry
#[test]
fn test_retry() {
    let ok = || Ok(empty_response());
    let cases: Vec<RetryCase> = vec![
        (
            "retry failures",
            vec![
                Err(MiddlewareError::from("fail")),
                Err(MiddlewareError::from("fail")),
                Err(MiddlewareError::from("fail")),
                Err(MiddlewareError::from("fail")),
                ok(),
            ],
            4,
            true,
        ),
        ("don't retry 400s", vec![Err(http_error(400))], 0, false),
        (
            "don't retry bad-data",
            vec![Err(MiddlewareError::from_api(APIError::new(
                APIErrorType::BadData,
                "invalid expression type",
            )))],
            0,
            false,
        ),
        ("retry 500s", vec![Err(http_error(500))], 5, false),
        (
            "last error",
            vec![
                Err(http_error(500)),
                Err(http_error(500)),
                Err(http_error(500)),
                Err(http_error(500)),
                Err(http_error(400)),
            ],
            4,
            false,
        ),
    ];

    for (name, results, expected_retries, expect_ok) in cases {
        let calls = Arc::new(AtomicUsize::new(0));
        let metrics = Arc::new(RecordingRetryObserver::default());
        let middleware = new_retry_middleware(5, metrics.clone());
        let result = run_middleware(&middleware, handler(calls.clone(), results));
        assert_eq!(
            metrics.retries.load(Ordering::SeqCst),
            expected_retries,
            "{name}"
        );
        assert_eq!(result.is_ok(), expect_ok, "{name}");
    }
}

// Upstream: pkg/frontend/querymiddleware/retry_test.go::Test_RetryMiddlewareCancel
#[test]
fn test_retry_middleware_cancel() {
    let calls = Arc::new(AtomicUsize::new(0));
    let metrics = Arc::new(RecordingRetryObserver::default());
    let middleware = new_retry_middleware(5, metrics);
    let results = vec![Err(MiddlewareError::from_api(APIError::new(
        APIErrorType::Canceled,
        "context canceled",
    )))];
    let result = run_middleware(&middleware, handler(calls.clone(), results));
    assert!(result.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

// Upstream: pkg/frontend/querymiddleware/retry_test.go::Test_RetryRoundTripper
#[test]
fn test_retry_round_tripper() {
    let ok = || Ok(empty_response());
    let cases: Vec<RetryCase> = vec![
        (
            "retry failures",
            vec![
                Err(MiddlewareError::from("fail")),
                Err(MiddlewareError::from("fail")),
                Err(MiddlewareError::from("fail")),
                Err(MiddlewareError::from("fail")),
                ok(),
            ],
            4,
            true,
        ),
        ("don't retry 400s", vec![Err(http_error(400))], 0, false),
        ("retry 500s", vec![Err(http_error(500))], 5, false),
        (
            "last error",
            vec![
                Err(http_error(500)),
                Err(http_error(500)),
                Err(http_error(500)),
                Err(http_error(500)),
                Err(http_error(400)),
            ],
            4,
            false,
        ),
    ];
    for (name, results, expected_retries, expect_ok) in cases {
        let metrics = Arc::new(RecordingRetryObserver::default());
        let mut idx = 0;
        let result = do_with_retries_result(5, metrics.clone(), || {
            let result = results.get(idx).cloned().unwrap_or_else(|| {
                results
                    .last()
                    .cloned()
                    .unwrap_or_else(|| Ok(empty_response()))
            });
            idx += 1;
            result
        });
        assert_eq!(
            metrics.retries.load(Ordering::SeqCst),
            expected_retries,
            "{name}"
        );
        assert_eq!(result.is_ok(), expect_ok, "{name}");
    }
}

// Upstream: pkg/frontend/querymiddleware/retry_test.go::TestRetry
#[test]
fn test_retry_observer_trait() {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observer = RecordingRetryObserver::default();
    let observed_clone = observed.clone();
    let callback = move |value: f64| observed_clone.lock().push(value);
    let observer_fn = callback;
    observer_fn.observe(3.0);
    observer.observe(2.0);
    assert_eq!(*observed.lock(), vec![3.0]);
    assert_eq!(observer.retries.load(Ordering::SeqCst), 2);
}

use mimir_frontend::querymiddleware::{
    limits::MockLimits,
    request_metrics::QueryMiddlewareMetrics,
    roundtrip::{Cancellation, Config},
    tripperware::TripperwareBuilder,
};
use parking_lot::Mutex;

#[test]
fn typed_unavailable_and_timeout_do_not_retry() {
    for typ in [
        APIErrorType::Unavailable,
        APIErrorType::Timeout,
        APIErrorType::None,
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let middleware = new_retry_middleware(2, Arc::new(|_| {}));
        let result = run_middleware(
            &middleware,
            handler(
                calls.clone(),
                vec![
                    Err(APIError::new(typ, "typed").into()),
                    Ok(empty_response()),
                ],
            ),
        );
        assert_eq!(result.unwrap_err().api_error.unwrap().error_type, typ);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

fn builder() -> TripperwareBuilder {
    TripperwareBuilder::new(
        Config {
            max_retries: 2,
            use_mqe_for_splitting_and_caching_results: true,
            ..Default::default()
        },
        Arc::new(MockLimits::default()),
        Default::default(),
    )
}

fn request(path: &str) -> http::Request<Vec<u8>> {
    http::Request::builder()
        .uri(path)
        .header("X-Scope-OrgID", "t")
        .body(vec![])
        .unwrap()
}

#[test]
fn cancellation_from_http_stops_first_or_next_attempt() {
    for path in ["/api/v1/query?query=up", "/api/v1/labels"] {
        for pre_cancel in [true, false] {
            let mut req = request(path);
            let token = Cancellation::new();
            req.extensions_mut().insert(token.clone());
            if pre_cancel {
                token.cancel("context canceled");
            }
            let calls = Arc::new(AtomicUsize::new(0));
            let recorded = calls.clone();
            let transport = builder().build()(Arc::new(move |r: &http::Request<Vec<u8>>| {
                recorded.fetch_add(1, Ordering::SeqCst);
                r.extensions()
                    .get::<Cancellation>()
                    .unwrap()
                    .cancel("context canceled");
                Err(MiddlewareError::from("socket failure"))
            }));
            let err = transport.round_trip(&req).unwrap_err();
            assert_eq!(
                err.api_error.unwrap().error_type,
                APIErrorType::Canceled,
                "{path}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), usize::from(!pre_cancel));
        }
    }
}

#[test]
fn retries_only_the_configured_metadata_paths() {
    for (path, retries) in [
        ("/api/v1/labels", true),
        ("/api/v1/label/job/values", true),
        ("/api/v1/series?match%5B%5D=up", true),
        ("/api/v1/cardinality/label_names", true),
        ("/api/v1/cardinality/active_series", true),
        ("/api/v1/cardinality/active_native_histogram_metrics", false),
        ("/other", false),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let recorded = calls.clone();
        let transport = builder().build()(Arc::new(move |_: &http::Request<Vec<u8>>| {
            if recorded.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(MiddlewareError::from("socket failure"));
            }
            Ok(http::Response::builder()
                .header("Content-Type", "application/json")
                .body(br#"{"status":"success","data":[]}"#.to_vec())
                .unwrap())
        }));
        let mut req = request(path);
        let stats = mimir_proto::statspb::SafeStats::new();
        req.extensions_mut().insert(stats.clone());
        let result = transport.round_trip(&req);
        assert_eq!(stats.load_retries(), u32::from(retries), "{path}");
        assert_eq!(result.is_ok(), retries, "{path}: {result:?}");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            if retries { 2 } else { 1 },
            "{path}"
        );
    }
}

#[test]
fn successful_first_instant_attempt_observes_zero_in_registered_histogram() {
    let registry = prometheus::Registry::new();
    let transport = builder()
        .with_request_metrics(Arc::new(QueryMiddlewareMetrics::new(&registry)))
        .build()(Arc::new(|_: &http::Request<Vec<u8>>| {
        Ok(http::Response::builder()
            .header("Content-Type", "application/json")
            .body(br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec())
            .unwrap())
    }));
    transport
        .round_trip(&request("/api/v1/query?query=up"))
        .unwrap();
    let family = registry
        .gather()
        .into_iter()
        .find(|family| family.get_name() == "cortex_query_frontend_retries")
        .unwrap();
    let hist = family.get_metric()[0].get_histogram();
    assert_eq!(hist.get_sample_count(), 1);
    assert_eq!(hist.get_bucket()[0].get_cumulative_count(), 1);
}
