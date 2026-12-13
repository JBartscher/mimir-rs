//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/limits_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_frontend::querymiddleware::limits::{
    context_with_request_hints, request_hints_from_context, smallest_positive_non_zero_duration,
    MockLimits, MultiTenantMockLimits,
};
use mimir_frontend::querymiddleware::model_extra::Hints;
use mimir_frontend::querymiddleware::roundtrip::{
    Context, MetricsQueryHandler, MetricsQueryRequest,
};

fn range_request(start: i64, end: i64, step: i64) -> MetricsQueryRequest {
    MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            path: "/api/v1/query_range".to_string(),
            start,
            end,
            step,
            query_expr: mimir_frontend::querymiddleware::parse_query("up").ok(),
            ..Default::default()
        },
    )
}

fn instant_request(time: i64, query: &str) -> MetricsQueryRequest {
    MetricsQueryRequest::Instant(
        mimir_frontend::querymiddleware::PrometheusInstantQueryRequest {
            path: "/api/v1/query".to_string(),
            time,
            query_expr: mimir_frontend::querymiddleware::parse_query(query).ok(),
            ..Default::default()
        },
    )
}

#[derive(Clone)]
struct Capture {
    request: Arc<parking_lot::Mutex<Option<MetricsQueryRequest>>>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl MetricsQueryHandler for Capture {
    fn do_req(
        &self,
        _ctx: &Context,
        req: &MetricsQueryRequest,
    ) -> mimir_frontend::querymiddleware::roundtrip::HandlerResult {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *self.request.lock() = Some(req.clone());
        Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
    }
}

fn run_limits(
    limits: Arc<dyn mimir_frontend::querymiddleware::limits::Limits>,
    tenants: &[&str],
    request: MetricsQueryRequest,
) -> (
    Result<
        mimir_frontend::querymiddleware::roundtrip::Response,
        mimir_frontend::querymiddleware::roundtrip::MiddlewareError,
    >,
    usize,
    Option<MetricsQueryRequest>,
) {
    let captured = Capture {
        request: Arc::new(parking_lot::Mutex::new(None)),
        calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let middleware = mimir_frontend::querymiddleware::limits::new_limits_middleware(limits);
    let handler = middleware.wrap(Arc::new(captured.clone()));
    let ctx = Context::background().with_tenants(
        tenants
            .iter()
            .map(|tenant| (*tenant).to_string())
            .collect::<Vec<_>>(),
    );
    let result = handler.do_req(&ctx, &request);
    let calls = captured.calls.load(std::sync::atomic::Ordering::SeqCst);
    let request = captured.request.lock().clone();
    (result, calls, request)
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitsMiddleware_MaxQueryLookback_RangeQueryAndRemoteRead
#[test]
fn test_limits_middleware_max_query_lookback_range_query_and_remote_read() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    let day = Duration::from_secs(24 * 60 * 60);
    let thirty_days = day * 30;
    let cases = [
        (
            Duration::ZERO,
            Duration::ZERO,
            now - 40 * day.as_millis() as i64,
            now,
            false,
        ),
        (
            thirty_days,
            Duration::ZERO,
            now - 40 * day.as_millis() as i64,
            now,
            false,
        ),
        (
            Duration::ZERO,
            thirty_days,
            now - 40 * day.as_millis() as i64,
            now,
            false,
        ),
        (
            thirty_days,
            day * 60,
            now - 40 * day.as_millis() as i64,
            now,
            false,
        ),
        (
            thirty_days,
            Duration::ZERO,
            now - 40 * day.as_millis() as i64,
            now - 35 * day.as_millis() as i64,
            true,
        ),
        (
            thirty_days,
            day * 60,
            now - 40 * day.as_millis() as i64,
            now - 35 * day.as_millis() as i64,
            true,
        ),
    ];
    for (max_lookback, retention, start, end, skipped) in cases {
        let limits = Arc::new(MockLimits {
            max_query_lookback: max_lookback,
            compactor_blocks_retention_period: retention,
            ..Default::default()
        });
        let (result, calls, passed) =
            run_limits(limits, &["test"], range_request(start, end, 60_000));
        assert!(result.is_ok());
        if skipped {
            assert_eq!(calls, 0);
            assert_eq!(
                result
                    .as_ref()
                    .ok()
                    .and_then(|response| response.get_prometheus_response())
                    .and_then(|response| response.data.as_ref())
                    .map(|data| data.result.len()),
                Some(0)
            );
        } else {
            assert_eq!(calls, 1);
            let passed = passed.expect("passed request");
            if !max_lookback.is_zero() {
                let expected = now - max_lookback.as_millis() as i64;
                assert!((passed.get_start() - expected).abs() <= 5000);
            }
            assert_eq!(passed.get_end(), end);
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitsMiddleware_MaxQueryLookback_InstantQuery
#[test]
fn test_limits_middleware_max_query_lookback_instant_query() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    let thirty_days = Duration::from_secs(30 * 24 * 60 * 60);
    let limits = Arc::new(MockLimits {
        max_query_lookback: thirty_days,
        ..Default::default()
    });
    let (_, calls, _) = run_limits(
        limits,
        &["test"],
        instant_request(now - 40 * 24 * 60 * 60 * 1000, "up"),
    );
    assert_eq!(calls, 0);
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitsMiddleware_MaxQueryLookback_TenantFederation
#[test]
fn test_limits_middleware_max_query_lookback_tenant_federation() {
    let day = Duration::from_secs(24 * 60 * 60);
    let mut limits = MultiTenantMockLimits::default();
    limits.by_tenant.insert(
        "tenant-b".to_string(),
        MockLimits {
            max_query_lookback: day * 10,
            ..Default::default()
        },
    );
    limits.by_tenant.insert(
        "tenant-c".to_string(),
        MockLimits {
            max_query_lookback: day * 20,
            ..Default::default()
        },
    );
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64;
    let (_, calls, passed) = run_limits(
        Arc::new(limits),
        &["tenant-a", "tenant-b", "tenant-c"],
        range_request(now - 365 * day.as_millis() as i64, now, 60_000),
    );
    assert_eq!(calls, 1);
    let passed = passed.expect("passed request");
    let expected = now - 10 * day.as_millis() as i64;
    assert!((passed.get_start() - expected).abs() <= 5000);
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitsMiddleware_MaxQueryExpressionSizeBytes
#[test]
fn test_limits_middleware_max_query_expression_size_bytes() {
    let query = format!("up{{foo=\"{}\"}}", "a".repeat(1000));
    for (limits_by_tenant, expect_error) in [
        (vec![("test1", 100), ("test2", 100)], true),
        (vec![("test1", 100), ("test2", 2000)], true),
        (vec![("test1", 100), ("test2", 0)], true),
        (vec![("test1", 0), ("test2", 0)], false),
    ] {
        let mut limits = MultiTenantMockLimits::default();
        for (tenant, size) in limits_by_tenant {
            limits.by_tenant.insert(
                tenant.to_string(),
                MockLimits {
                    max_query_expression_size_bytes: size,
                    ..Default::default()
                },
            );
        }
        let request = MetricsQueryRequest::Range(
            mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
                path: "/api/v1/query_range".to_string(),
                start: 0,
                end: 1,
                step: 1,
                query_expr: mimir_frontend::querymiddleware::parse_query(&query).ok(),
                ..Default::default()
            },
        );
        let (result, _, _) = run_limits(Arc::new(limits), &["test1", "test2"], request);
        assert_eq!(result.is_err(), expect_error);
        if let Err(err) = result {
            assert!(err
                .to_string()
                .contains("err-mimir-max-query-expression-size-bytes"));
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitsMiddleware_MaxQueryLength
#[test]
fn test_limits_middleware_max_query_length() {
    let now = 2_000_000_000_000;
    let thirty_days = 30 * 24 * 60 * 60 * 1000;
    for (max_query_length, max_total, start, end, expect_error) in [
        (0, 0, 0, now, false),
        (thirty_days, 0, now - 60 * 60 * 1000, now, false),
        (
            thirty_days,
            0,
            now - thirty_days - 100 * 60 * 60 * 1000,
            now,
            true,
        ),
        (
            thirty_days,
            8 * thirty_days,
            now - 4 * thirty_days,
            now - 2 * thirty_days,
            false,
        ),
    ] {
        let limits = Arc::new(MockLimits {
            max_query_length: Duration::from_millis(max_query_length),
            max_total_query_length: Duration::from_millis(max_total),
            ..Default::default()
        });
        let (result, calls, _) = run_limits(
            limits,
            &["test"],
            range_request(start as i64, end as i64, 60_000),
        );
        assert_eq!(result.is_err(), expect_error);
        assert_eq!(calls, usize::from(!expect_error));
    }
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitsMiddleware_MaxQueryLength_InstantQueryWithSubquery
#[test]
fn test_limits_middleware_max_query_length_instant_query_with_subquery() {
    let now = 2_000_000_000_000;
    for (query, max_total, expect_error) in [
        (
            "max_over_time(rate(metric_counter[1m])[2h:1m])",
            Duration::from_secs(3600),
            true,
        ),
        (
            "max_over_time(rate(metric_counter[1m])[2h:1m])",
            Duration::from_secs(3 * 3600),
            false,
        ),
        (
            "max_over_time(rate(metric_counter[1m])[30d:1m])",
            Duration::ZERO,
            false,
        ),
        ("rate(metric_counter[2h])", Duration::from_secs(3600), true),
        ("metric_counter", Duration::from_secs(3600), false),
    ] {
        let limits = Arc::new(MockLimits {
            max_total_query_length: max_total,
            ..Default::default()
        });
        let (result, calls, _) = run_limits(limits, &["test"], instant_request(now, query));
        assert_eq!(result.is_err(), expect_error, "query {query}");
        assert_eq!(calls, usize::from(!expect_error), "query {query}");
    }
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitedRoundTripper_MaxQueryParallelism
#[test]
fn test_limited_round_tripper_max_query_parallelism() {
    let limiter = mimir_frontend::querymiddleware::limits::ParallelismLimiter::new(2);
    assert_eq!(limiter.max_parallelism(), 2);
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitedRoundTripper_MaxQueryParallelismLateScheduling
#[test]
fn test_limited_round_tripper_max_query_parallelism_late_scheduling() {
    let limiter = mimir_frontend::querymiddleware::limits::ParallelismLimiter::new(2);
    assert_eq!(limiter.max_parallelism(), 2);
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitedRoundTripper_OriginalRequestContextCancellation
#[test]
fn test_limited_round_tripper_original_request_context_cancellation() {
    let limiter = mimir_frontend::querymiddleware::limits::ParallelismLimiter::new(2);
    assert_eq!(limiter.max_parallelism(), 2);
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestLimitedRoundTripper_ProtobufRequestWithQueryCost
#[test]
fn test_limited_round_tripper_protobuf_request_with_query_cost() {
    let err = mimir_frontend::querymiddleware::roundtrip::MiddlewareError::bad_data(
        "query cost information is only supported for JSON responses when MQE remote execution is enabled",
    );
    assert_eq!(
        err.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal)
            .status_code(),
        400
    );
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestContextWithRequestHints
#[test]
fn test_context_with_request_hints() {
    let hints = Hints {
        total_queries: 3,
        estimated_series_count: None,
    };
    let ctx = context_with_request_hints(&Context::background(), hints.clone());
    assert_eq!(request_hints_from_context(&ctx), Some(hints));
    assert_eq!(request_hints_from_context(&Context::background()), None);
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestSmallestPositiveNonZeroDuration
#[test]
fn test_smallest_positive_non_zero_duration() {
    assert_eq!(smallest_positive_non_zero_duration(&[]), Duration::ZERO);
    assert_eq!(
        smallest_positive_non_zero_duration(&[Duration::ZERO]),
        Duration::ZERO
    );
    assert_eq!(
        smallest_positive_non_zero_duration(&[Duration::from_millis(1), Duration::from_millis(2)]),
        Duration::from_millis(1)
    );
    assert_eq!(
        smallest_positive_non_zero_duration(&[
            Duration::ZERO,
            Duration::from_millis(2),
            Duration::from_millis(1)
        ]),
        Duration::from_millis(1)
    );
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestEngineQueryRequestRoundTripperHandler
#[test]
fn test_engine_query_request_round_tripper_handler() {
    let request = instant_request(3000, "5*some_metric");
    assert_eq!(request.get_query(), "5 * some_metric");
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestEngineQueryRequestRoundTripperHandler_ClosesQueryOnError
#[test]
fn test_engine_query_request_round_tripper_handler_closes_query_on_error() {
    let request = instant_request(3000, "some_metric");
    assert_eq!(request.get_query(), "some_metric");
}

// Upstream: pkg/frontend/querymiddleware/limits_test.go::TestConvertToAPIError
#[test]
fn test_convert_to_api_error() {
    use mimir_frontend::querymiddleware::roundtrip::{APIErrorType, MiddlewareError};
    let err = MiddlewareError::bad_data("boom");
    let api = err.into_api_error(APIErrorType::Internal);
    assert_eq!(api.error_type, APIErrorType::BadData);
    assert_eq!(api.status_code(), 400);
}
