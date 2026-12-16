#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/step_align_test.go.

use std::sync::Arc;

use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::roundtrip::{
    Context, MetricsQueryHandler, MetricsQueryRequest,
};
use mimir_frontend::querymiddleware::step_align::{
    aligned_start_end, is_request_step_aligned, new_step_align_middleware,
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

#[derive(Clone)]
struct Capture {
    request: Arc<parking_lot::Mutex<Option<MetricsQueryRequest>>>,
}

impl MetricsQueryHandler for Capture {
    fn do_req(
        &self,
        _ctx: &Context,
        req: &MetricsQueryRequest,
    ) -> mimir_frontend::querymiddleware::roundtrip::HandlerResult {
        *self.request.lock() = Some(req.clone());
        Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
    }
}

fn run_step_align(
    limits: Arc<MockLimits>,
    tenants: &[&str],
    request: MetricsQueryRequest,
) -> MetricsQueryRequest {
    let captured = Capture {
        request: Arc::new(parking_lot::Mutex::new(None)),
    };
    let middleware = new_step_align_middleware(limits);
    let handler = middleware.wrap(Arc::new(captured.clone()));
    let ctx = Context::background().with_tenants(
        tenants
            .iter()
            .map(|tenant| (*tenant).to_string())
            .collect::<Vec<_>>(),
    );
    let result = handler.do_req(&ctx, &request);
    assert!(result.is_ok());
    let request = captured.request.lock().clone();
    request.expect("downstream request")
}

// Upstream: pkg/frontend/querymiddleware/step_align_test.go::TestStepAlignMiddleware_SingleUser
#[test]
fn test_step_align_middleware_single_user() {
    let limits = Arc::new(MockLimits {
        align_queries_with_step: true,
        ..Default::default()
    });

    let aligned = run_step_align(limits.clone(), &["123"], range_request(0, 100, 10));
    assert_eq!(aligned.get_start(), 0);
    assert_eq!(aligned.get_end(), 100);

    let adjusted = run_step_align(limits, &["123"], range_request(2, 102, 10));
    assert_eq!(adjusted.get_start(), 0);
    assert_eq!(adjusted.get_end(), 100);
}

// Upstream: pkg/frontend/querymiddleware/step_align_test.go::TestStepAlignMiddleware_MultipleUsers
#[test]
fn test_step_align_middleware_multiple_users() {
    let limits = MockLimits {
        align_queries_with_step: true,
        ..Default::default()
    };
    let adjusted = run_step_align(Arc::new(limits), &["123", "456"], range_request(2, 102, 10));
    assert_eq!(adjusted.get_start(), 0);
    assert_eq!(adjusted.get_end(), 100);

    let limits = MockLimits {
        align_queries_with_step: false,
        ..Default::default()
    };
    let unadjusted = run_step_align(Arc::new(limits), &["123", "456"], range_request(2, 102, 10));
    assert_eq!(unadjusted.get_start(), 2);
    assert_eq!(unadjusted.get_end(), 102);
}

// Upstream: pkg/frontend/querymiddleware/step_align_test.go::TestIsRequestStepAligned
#[test]
fn test_is_request_step_aligned() {
    assert!(is_request_step_aligned(&range_request(10, 20, 10)));
    assert!(!is_request_step_aligned(&range_request(11, 20, 10)));
    assert!(!is_request_step_aligned(&range_request(10, 19, 10)));
    assert!(is_request_step_aligned(&range_request(10, 11, 0)));
    assert_eq!(aligned_start_end(2, 102, 10), (0, 100));
}
