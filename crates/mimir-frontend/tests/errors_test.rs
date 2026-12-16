#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/errors_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::errors::{
    new_max_query_expression_size_bytes_error, new_max_total_query_length_error,
    new_query_blocked_error, new_query_limited_error,
};

// Upstream: pkg/frontend/querymiddleware/errors_test.go::TestQueryMiddleware_Errors
#[test]
fn test_query_middleware_errors() {
    let cases = [
        (
            "err-mimir-max-total-query-length has a correct message",
            new_max_total_query_length_error(Duration::from_secs(3600), Duration::from_secs(60)),
            "the total query time range exceeds the limit (query length: 1h0m0s, limit: 1m0s) (err-mimir-max-total-query-length). To adjust the related per-tenant limit, configure -query-frontend.max-total-query-length, or contact your service administrator.",
        ),
        (
            "err-mimir-max-query-expression-size-bytes has a correct message",
            new_max_query_expression_size_bytes_error(10, 20),
            "the raw query size in bytes exceeds the limit (query size: 10, limit: 20) (err-mimir-max-query-expression-size-bytes). To adjust the related per-tenant limit, configure -query-frontend.max-query-expression-size-bytes, or contact your service administrator.",
        ),
        (
            "err-mimir-query-blocked has a correct message",
            new_query_blocked_error(""),
            "the request has been blocked by the cluster administrator (err-mimir-query-blocked)",
        ),
        (
            "err-mimir-query-blocked has a correct message with reason",
            new_query_blocked_error("because the query appears to be misconfigured"),
            "the request has been blocked by the cluster administrator because the query appears to be misconfigured (err-mimir-query-blocked)",
        ),
        (
            "err-mimir-query-limited has a correct message",
            new_query_limited_error(Duration::from_secs(60), "tenant-a", ""),
            "the query has been limited by the cluster administrator, and is being run more frequently than the allowed frequency 1m0s against tenant tenant-a (err-mimir-query-limited)",
        ),
        (
            "err-mimir-query-limited has a correct message with reason",
            new_query_limited_error(
                Duration::from_secs(60),
                "tenant-a",
                "the query is expensive and should not run more than once a minute",
            ),
            "the query has been limited by the cluster administrator, and is being run more frequently than the allowed frequency 1m0s against tenant tenant-a the query is expensive and should not run more than once a minute (err-mimir-query-limited)",
        ),
    ];
    for (name, err, expected) in cases {
        assert_eq!(err.to_string(), expected, "case: {name}");
    }
}

#[test]
fn frontend_error_http_grpc_500_is_internal() {
    use mimir_frontend::querymiddleware::engine::frontend_error_to_api_error;
    use mimir_frontend::querymiddleware::roundtrip::APIErrorType;
    use mimir_frontend::v2::frontend::FrontendError;
    let err = frontend_error_to_api_error(
        FrontendError::HttpGrpc {
            code: 500,
            message: "boom".into(),
        },
        APIErrorType::Exec,
    );
    assert_eq!(err.error_type, APIErrorType::Internal);
    assert_eq!(err.status_code(), 500);
}
