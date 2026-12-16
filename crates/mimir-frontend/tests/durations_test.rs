#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/durations_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::durations::{inspect_duration_exprs, rewrite_durations};
use mimir_frontend::querymiddleware::roundtrip::Context;
use mimir_frontend::querymiddleware::{PrometheusInstantQueryRequest, PrometheusRangeQueryRequest};

fn range_request(query: &str) -> PrometheusRangeQueryRequest {
    PrometheusRangeQueryRequest::new(
        String::new(),
        vec![],
        2_000,
        3_000,
        60_000,
        Duration::ZERO,
        mimir_promql::parse_expr(query).0,
        Default::default(),
        None,
        String::new(),
        vec![],
    )
}

fn instant_request(query: &str) -> PrometheusInstantQueryRequest {
    PrometheusInstantQueryRequest::new(
        String::new(),
        vec![],
        1_000,
        Duration::ZERO,
        mimir_promql::parse_expr(query).0,
        Default::default(),
        None,
        String::new(),
        vec![],
    )
}

fn rewritten(req: &mimir_frontend::querymiddleware::roundtrip::MetricsQueryRequest) -> String {
    rewrite_durations(req, &Context::background())
        .expect("rewrite durations")
        .get_query()
}

// Upstream: pkg/frontend/querymiddleware/durations_test.go::TestDurationMiddleware
#[test]
fn test_duration_middleware() {
    let cases = [
        (
            "no duration expression stays the same",
            "rate(http_requests_total[5m])",
            "rate(http_requests_total[5m])",
            "rate(http_requests_total[5m])",
        ),
        (
            "valid duration expression should be rewritten",
            "rate(http_requests_total[5m + 10s] offset (2*2))",
            "rate(http_requests_total[5m10s] offset 4s)",
            "rate(http_requests_total[5m10s] offset 4s)",
        ),
        (
            "valid duration expression with start() should be rewritten",
            "http_requests_total @ start()",
            "http_requests_total @ 1.000",
            "http_requests_total @ 2.000",
        ),
        (
            "valid duration expression with end() should be rewritten",
            "http_requests_total @ end()",
            "http_requests_total @ 1.000",
            "http_requests_total @ 3.000",
        ),
        (
            "valid duration expression with step() should be rewritten",
            "rate(http_requests_total[5m + step()])",
            "rate(http_requests_total[5m])",
            "rate(http_requests_total[6m])",
        ),
        (
            "valid duration expression with range() should be rewritten",
            "rate(http_requests_total[range() + 30s])",
            "rate(http_requests_total[30s])",
            "rate(http_requests_total[31s])",
        ),
    ];
    for (name, query, expected_instant, expected_range) in cases {
        let instant = mimir_frontend::querymiddleware::roundtrip::MetricsQueryRequest::Instant(
            instant_request(query),
        );
        assert_eq!(
            rewritten(&instant),
            expected_instant,
            "instant case: {name}"
        );

        let range = mimir_frontend::querymiddleware::roundtrip::MetricsQueryRequest::Range(
            range_request(query),
        );
        assert_eq!(rewritten(&range), expected_range, "range case: {name}");
    }
}

// Upstream: pkg/frontend/querymiddleware/durations_test.go::TestDurationVisitorRejectInvalid
#[test]
fn test_duration_visitor_reject_invalid() {
    use mimir_promql::{DurationExpr, Expr, ItemType, NumberLiteral, VectorSelector};

    let start_op = Expr::VectorSelector(Box::new(VectorSelector {
        original_offset_expr: Some(Box::new(Expr::Duration(Box::new(DurationExpr {
            op: ItemType::Start,
            lhs: None,
            rhs: None,
            wrapped: false,
            start_pos: Default::default(),
            end_pos: Default::default(),
        })))),
        ..vector_selector()
    }));
    let err = inspect_duration_exprs(&start_op).expect_err("start op should be rejected");
    assert_eq!(
        err,
        "unexpected duration expression operator Start in query-frontend"
    );

    let vector_in_duration = Expr::VectorSelector(Box::new(VectorSelector {
        original_offset_expr: Some(Box::new(Expr::Duration(Box::new(DurationExpr {
            op: ItemType::Add,
            lhs: Some(Box::new(Expr::VectorSelector(Box::new(vector_selector())))),
            rhs: Some(Box::new(Expr::NumberLiteral(NumberLiteral {
                val: 5.0,
                duration: false,
                pos_range: Default::default(),
            }))),
            wrapped: false,
            start_pos: Default::default(),
            end_pos: Default::default(),
        })))),
        ..vector_selector()
    }));
    let err = inspect_duration_exprs(&vector_in_duration).expect_err("vector in duration");
    assert!(err.contains("unexpected duration expression type"), "{err}");
}

// Upstream: pkg/frontend/querymiddleware/durations_test.go::TestDurationsMiddleware_ShouldNotPanicOnNilQueryExpression
#[test]
fn test_durations_middleware_should_not_panic_on_nil_query_expression() {
    let req = PrometheusInstantQueryRequest::new(
        String::new(),
        vec![],
        1_000,
        Duration::ZERO,
        None,
        Default::default(),
        None,
        String::new(),
        vec![],
    );
    let req = mimir_frontend::querymiddleware::roundtrip::MetricsQueryRequest::Instant(req);
    let rewritten = rewrite_durations(&req, &Context::background()).expect("no panic");
    assert_eq!(rewritten.get_query(), "");
}

fn vector_selector() -> mimir_promql::VectorSelector {
    mimir_promql::VectorSelector {
        unquoted_utf8_names: false,
        name: String::new(),
        original_offset_ns: 0,
        original_offset_expr: None,
        offset_ns: 0,
        timestamp: None,
        skip_histogram_buckets: false,
        start_or_end: mimir_promql::ItemType::Eof,
        label_matchers: Vec::new(),
        bypass_empty_matcher_check: false,
        anchored: false,
        smoothed: false,
        pos_range: Default::default(),
    }
}
