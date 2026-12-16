#![allow(clippy::unwrap_used)]
//! Tests ported from codec_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::model_extra::{
    PrometheusInstantQueryRequest, PrometheusRangeQueryRequest,
};
use mimir_frontend::querymiddleware::roundtrip::MetricsQueryRequest;

fn parse(query: &str) -> mimir_promql::Expr {
    let (expr, result) = mimir_promql::parse_expr(query);
    result.unwrap_or_else(|err| panic!("parse {query}: {err}"));
    expr.unwrap_or_else(|| panic!("no expression for {query}"))
}

fn range_request(
    path: &str,
    start: i64,
    end: i64,
    step: i64,
    lookback: Duration,
    query: &str,
) -> MetricsQueryRequest {
    MetricsQueryRequest::Range(PrometheusRangeQueryRequest::new(
        path.to_string(),
        Vec::new(),
        start,
        end,
        step,
        lookback,
        Some(parse(query)),
        Default::default(),
        None,
        String::new(),
        Vec::new(),
    ))
}

fn instant_request(path: &str, time: i64, lookback: Duration, query: &str) -> MetricsQueryRequest {
    MetricsQueryRequest::Instant(PrometheusInstantQueryRequest::new(
        path.to_string(),
        Vec::new(),
        time,
        lookback,
        Some(parse(query)),
        Default::default(),
        None,
        String::new(),
        Vec::new(),
    ))
}

fn time_ms(year: i32, month: u32, day: u32, hour: u32, offset_hours: i32) -> i64 {
    use chrono::{FixedOffset, TimeZone};
    let offset = FixedOffset::east_opt(offset_hours * 3600)
        .unwrap_or_else(|| panic!("offset {offset_hours}"));
    offset
        .with_ymd_and_hms(year, month, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("time"))
        .timestamp_millis()
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestMetricsQuery_MinMaxTime
#[test]
fn test_metrics_query_min_max_time() {
    let start = time_ms(2024, 2, 21, 0, -8);
    let end = time_ms(2024, 2, 22, 0, -8);
    let at = end - 10 * 60_000;
    let lookback = Duration::from_secs(5 * 60);
    let range = range_request(
        "/api/v1/query_range",
        start,
        end,
        60_000,
        lookback,
        "go_goroutines{}",
    );
    let instant = instant_request("/api/v1/query", end, lookback, "go_goroutines{}");
    let cases: Vec<(&str, MetricsQueryRequest, i64, i64)> = vec![
        (
            "range query: without range vector, without offset",
            range.clone(),
            start - 300_000 + 1,
            end,
        ),
        (
            "instant query: without range vector, without offset",
            instant.clone(),
            end - 300_000 + 1,
            end,
        ),
        (
            "range query: with range vector, without offset",
            range
                .with_query("rate(go_goroutines{}[10m])")
                .unwrap_or_else(|err| panic!("query: {err}")),
            start - 600_000 + 1,
            end,
        ),
        (
            "instant query: with range vector, without offset",
            instant
                .with_query("rate(go_goroutines{}[10m])")
                .unwrap_or_else(|err| panic!("query: {err}")),
            end - 600_000 + 1,
            end,
        ),
        (
            "range query: without range vector, with offset",
            range
                .with_query("go_goroutines{} offset 1h")
                .unwrap_or_else(|err| panic!("query: {err}")),
            start - 3_600_000 - 300_000 + 1,
            end - 3_600_000,
        ),
        (
            "instant query: without range vector, with offset",
            instant
                .with_query("go_goroutines{} offset 1h")
                .unwrap_or_else(|err| panic!("query: {err}")),
            end - 3_600_000 - 300_000 + 1,
            end - 3_600_000,
        ),
        (
            "range query: with range vector, with offset",
            range
                .with_query("rate(go_goroutines{}[10m] offset 1h)")
                .unwrap_or_else(|err| panic!("query: {err}")),
            start - 600_000 - 3_600_000 + 1,
            end - 3_600_000,
        ),
        (
            "instant query: with range vector, with offset",
            instant
                .with_query("rate(go_goroutines{}[10m] offset 1h)")
                .unwrap_or_else(|err| panic!("query: {err}")),
            end - 600_000 - 3_600_000 + 1,
            end - 3_600_000,
        ),
        (
            "range query: with @ modifier",
            range
                .with_query(&format!("go_goroutines{{}} @ {}", at / 1000))
                .unwrap_or_else(|err| panic!("query: {err}")),
            at - 300_000 + 1,
            at,
        ),
        (
            "instant query: with @ modifier",
            instant
                .with_query(&format!("go_goroutines{{}} @ {}", at / 1000))
                .unwrap_or_else(|err| panic!("query: {err}")),
            at - 300_000 + 1,
            at,
        ),
        (
            "range query: with range vector, with @ modifier",
            range
                .with_query(&format!("go_goroutines{{}}[10m] @ {}", at / 1000))
                .unwrap_or_else(|err| panic!("query: {err}")),
            at - 600_000 + 1,
            at,
        ),
        (
            "instant query: with range vector, with @ modifier",
            instant
                .with_query(&format!("go_goroutines{{}}[10m] @ {}", at / 1000))
                .unwrap_or_else(|err| panic!("query: {err}")),
            at - 600_000 + 1,
            at,
        ),
    ];
    for (name, req, expected_min, expected_max) in cases {
        assert_eq!(req.get_min_t(), expected_min, "{name}");
        assert_eq!(req.get_max_t(), expected_max, "{name}");
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestMetricsQuery_WithQuery_WithExpr_TransformConsistency
#[test]
fn test_metrics_query_with_query_with_expr_transform_consistency() {
    let start = time_ms(2024, 2, 21, 0, -8);
    let end = time_ms(2024, 2, 22, 0, -8);
    let range = range_request(
        "/api/v1/query_range",
        start,
        end,
        60_000,
        Duration::ZERO,
        "go_goroutines{}",
    );
    let instant = instant_request("/api/v1/query", end, Duration::ZERO, "go_goroutines{}");
    for (name, req, query, expected_min, expected_max) in [
        (
            "range query: transform with query changes minT and maxT",
            range.clone(),
            "rate(go_goroutines{}[5m] offset 1h)",
            start - 300_000 - 3_600_000 + 1,
            end - 3_600_000,
        ),
        (
            "instant query: transform with query changes minT and maxT",
            instant.clone(),
            "rate(go_goroutines{}[5m] offset 1h)",
            end - 300_000 - 3_600_000 + 1,
            end - 3_600_000,
        ),
    ] {
        let with_query = req
            .with_query(query)
            .unwrap_or_else(|err| panic!("with query {name}: {err}"));
        assert_eq!(with_query.get_min_t(), expected_min, "{name} WithQuery");
        assert_eq!(with_query.get_max_t(), expected_max, "{name} WithQuery");
        let with_expr = req
            .with_expr(parse(query))
            .unwrap_or_else(|err| panic!("with expr {name}: {err}"));
        assert_eq!(with_expr.get_min_t(), expected_min, "{name} WithExpr");
        assert_eq!(with_expr.get_max_t(), expected_max, "{name} WithExpr");
    }
    for (name, req, query) in [
        (
            "range query: transform with malformed query returns error",
            range,
            "go_goroutines{}[",
        ),
        (
            "instant query: transform with malformed query returns error",
            instant,
            "go_goroutines{} offset",
        ),
    ] {
        assert!(req.with_query(query).is_err(), "{name}");
        assert!(mimir_promql::parse_expr(query).1.is_err(), "{name}");
    }
}
