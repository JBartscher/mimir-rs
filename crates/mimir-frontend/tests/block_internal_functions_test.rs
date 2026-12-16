#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/block_internal_functions_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::block_internal_functions::*;
use mimir_frontend::querymiddleware::results_cache::Response;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};

fn request(query: Option<&str>) -> mimir_frontend::PrometheusInstantQueryRequest {
    let expr = query.and_then(|query| mimir_promql::parse_expr(query).0);
    mimir_frontend::PrometheusInstantQueryRequest::new(
        "/".to_string(),
        vec![],
        1234,
        Duration::from_secs(300),
        expr,
        Default::default(),
        None,
        String::new(),
        vec![],
    )
}

#[test]
// Upstream: pkg/frontend/querymiddleware/block_internal_functions_test.go::TestBlockInternalFunctionsMiddleware
fn test_block_internal_functions_middleware() {
    let mut blocked = FunctionNamesSet::default();
    blocked.add("sin");
    let inner_response = Response::Prometheus(PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "vector".to_string(),
            result: vec![SampleStream {
                labels: vec![LabelAdapter {
                    name: "source".to_string(),
                    value: "inner_response".to_string(),
                }],
                samples: vec![],
                histograms: vec![],
            }],
        }),
        ..Default::default()
    });
    let expected = inner_response.clone();
    let middleware = BlockInternalFunctionsMiddleware::new(blocked, move |_| Ok(expected.clone()));

    let response = middleware.do_request(request(Some("abs(foo)")));
    assert_eq!(response.ok(), Some(inner_response));

    let err = middleware
        .do_request(request(Some("sin(foo)")))
        .err()
        .unwrap_or_else(|| ApiError::new("", "missing error"));
    assert_eq!(
        err,
        ApiError::new(
            "bad_data",
            "expression contains internal function 'sin' not permitted in queries"
        )
    );
}

#[test]
// Upstream: pkg/frontend/querymiddleware/block_internal_functions_test.go::TestBlockInternalFunctionsMiddleware_ShouldNotPanicOnNilQueryExpression
fn test_block_internal_functions_middleware_should_not_panic_on_nil_query_expression() {
    let mut blocked = FunctionNamesSet::default();
    blocked.add("sin");
    let middleware = BlockInternalFunctionsMiddleware::new(blocked, |_| Ok(Response::default()));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        middleware.do_request(request(None))
    }));
    assert!(result.is_ok());
    let err = result
        .ok()
        .and_then(Result::err)
        .unwrap_or_else(|| ApiError::new("", "missing error"));
    assert_eq!(err.message, ERR_REQUEST_NO_QUERY);
}
