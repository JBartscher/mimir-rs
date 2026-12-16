#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/model_extra_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::roundtrip::MetricsQueryRequest;
use mimir_frontend::querymiddleware::{PrometheusInstantQueryRequest, PrometheusRangeQueryRequest};
use mimir_proto::queryrangepb::{decode_cached_http_response, encode_cached_http_response};
use mimir_proto::queryrangepb::{CachedHTTPHeader, PrometheusHeader};

fn parsed(query: &str) -> Option<mimir_promql::Expr> {
    mimir_promql::parse_expr(query).0
}

fn range_request(
    start: i64,
    end: i64,
    lookback: Duration,
    query: &str,
) -> PrometheusRangeQueryRequest {
    PrometheusRangeQueryRequest::new(
        "/query".to_string(),
        vec![],
        start,
        end,
        1000,
        lookback,
        parsed(query),
        Default::default(),
        None,
        String::new(),
        vec![],
    )
}

fn instant_request(time: i64, lookback: Duration, query: &str) -> PrometheusInstantQueryRequest {
    PrometheusInstantQueryRequest::new(
        "/query".to_string(),
        vec![],
        time,
        lookback,
        parsed(query),
        Default::default(),
        None,
        String::new(),
        vec![],
    )
}

// Upstream: pkg/frontend/querymiddleware/model_extra_test.go::TestEncodeAndDecodeCachedHTTPResponse
#[test]
fn test_encode_and_decode_cached_http_response() {
    for headers in [
        vec![
            CachedHTTPHeader {
                name: "first".to_string(),
                value: "1".to_string(),
            },
            CachedHTTPHeader {
                name: "second".to_string(),
                value: "2".to_string(),
            },
        ],
        vec![
            CachedHTTPHeader {
                name: "first".to_string(),
                value: "1a".to_string(),
            },
            CachedHTTPHeader {
                name: "first".to_string(),
                value: "1b".to_string(),
            },
            CachedHTTPHeader {
                name: "second".to_string(),
                value: "2a".to_string(),
            },
            CachedHTTPHeader {
                name: "second".to_string(),
                value: "2b".to_string(),
            },
        ],
    ] {
        let response = mimir_proto::queryrangepb::RawHttpResponse {
            status_code: 200,
            headers,
            body: b"hello world".to_vec(),
        };
        let encoded = encode_cached_http_response("test-cache-key", &response);
        assert_eq!(encoded.cache_key, "test-cache-key");
        let decoded = decode_cached_http_response(&encoded);
        assert_eq!(decoded, response);
        assert_eq!(decoded.status_code, 200);
        assert_eq!(decoded.body, b"hello world");
    }
}

fn validate_cloned_headers(cloned: &[PrometheusHeader], original: &[PrometheusHeader]) {
    assert_eq!(cloned.len(), original.len());
    for (cloned, original) in cloned.iter().zip(original) {
        assert_eq!(cloned.name, original.name);
        assert_eq!(cloned.values, original.values);
    }
}

// Upstream: pkg/frontend/querymiddleware/model_extra_test.go::TestMetricQueryRequestCloneHeaders
#[test]
fn test_metric_query_request_clone_headers() {
    let original_headers = vec![
        PrometheusHeader {
            name: "Content-Type".to_string(),
            values: vec!["application/x-www-form-urlencoded".to_string()],
        },
        PrometheusHeader {
            name: "X-Test-Header".to_string(),
            values: vec!["test-value".to_string()],
        },
    ];
    let new_headers = original_headers.clone();

    for as_range_query in [true, false] {
        if as_range_query {
            let original = PrometheusRangeQueryRequest::new(
                "/api/v1/query_range".to_string(),
                original_headers.clone(),
                0,
                1,
                1,
                Duration::ZERO,
                parsed("up"),
                Default::default(),
                None,
                String::new(),
                vec![],
            );
            let wrapped = MetricsQueryRequest::Range(original);
            let cloned = wrapped.with_id_placeholder();
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
            let cloned = wrapped
                .with_headers(new_headers.clone())
                .expect("with headers");
            validate_cloned_headers(&cloned.get_headers(), &new_headers);
            let cloned = wrapped.with_start_end(100, 200).expect("with start/end");
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
            let cloned = wrapped.with_query("count").expect("with query");
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
            let cloned = wrapped
                .with_total_queries_hint(10)
                .expect("with total queries");
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
            let cloned = wrapped
                .with_estimated_series_count_hint(10)
                .expect("with estimate");
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
        } else {
            let original = PrometheusInstantQueryRequest::new(
                "/api/v1/query".to_string(),
                original_headers.clone(),
                0,
                Duration::ZERO,
                parsed("up"),
                Default::default(),
                None,
                String::new(),
                vec![],
            );
            let wrapped = MetricsQueryRequest::Instant(original);
            let cloned = wrapped.with_id_placeholder();
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
            let cloned = wrapped
                .with_headers(new_headers.clone())
                .expect("with headers");
            validate_cloned_headers(&cloned.get_headers(), &new_headers);
            let cloned = wrapped.with_start_end(100, 200).expect("with start/end");
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
            let cloned = wrapped.with_query("count").expect("with query");
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
            let cloned = wrapped
                .with_total_queries_hint(10)
                .expect("with total queries");
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
            let cloned = wrapped
                .with_estimated_series_count_hint(10)
                .expect("with estimate");
            validate_cloned_headers(&cloned.get_headers(), &original_headers);
        }
    }
}

trait WithIdPlaceholder {
    fn with_id_placeholder(&self) -> MetricsQueryRequest;
}

impl WithIdPlaceholder for MetricsQueryRequest {
    fn with_id_placeholder(&self) -> MetricsQueryRequest {
        match self {
            MetricsQueryRequest::Range(req) => MetricsQueryRequest::Range(req.with_id(1234)),
            MetricsQueryRequest::Instant(req) => MetricsQueryRequest::Instant(req.with_id(1234)),
            MetricsQueryRequest::RemoteRead(_) => self.clone(),
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/model_extra_test.go::TestPrometheusRangeQueryRequest_MinTMaxT
#[test]
fn test_prometheus_range_query_request_min_t_max_t() {
    let now = chrono::Utc::now().timestamp_millis();
    let start = now;
    let end = now + 17 * 60_000;
    let lookback = Duration::from_secs(60);

    type Transform = Box<dyn Fn(MetricsQueryRequest) -> MetricsQueryRequest>;
    let cases: Vec<(&str, &str, i64, i64, Transform)> = vec![
        (
            "instant vector selector, not modified",
            "some_metric{}",
            start - lookback.as_millis() as i64 + 1,
            end,
            Box::new(|req| req),
        ),
        (
            "range vector selector, not modified",
            "some_metric{}[10m]",
            start - 10 * 60_000 + 1,
            end,
            Box::new(|req| req),
        ),
        (
            "instant vector query, WithStartEnd",
            "some_metric{}",
            start - 3_600_000 - lookback.as_millis() as i64 + 1,
            end + 5 * 60_000,
            Box::new(move |req| {
                req.with_start_end(start - 3_600_000, end + 5 * 60_000)
                    .expect("with start/end")
            }),
        ),
        (
            "range vector query, WithStartEnd",
            "some_metric{}[10m]",
            start - 3_600_000 - 10 * 60_000 + 1,
            end + 5 * 60_000,
            Box::new(move |req| {
                req.with_start_end(start - 3_600_000, end + 5 * 60_000)
                    .expect("with start/end")
            }),
        ),
        (
            "instant vector query, WithQuery",
            "some_metric{}",
            start - lookback.as_millis() as i64 + 1,
            end,
            Box::new(|req| req.with_query("other_metric{}").expect("with query")),
        ),
        (
            "range vector query, WithQuery",
            "some_metric{}[10m]",
            start - 20 * 60_000 + 1,
            end,
            Box::new(|req| req.with_query("some_metric{}[20m]").expect("with query")),
        ),
        (
            "instant vector query, WithExpr",
            "some_metric{}",
            start - lookback.as_millis() as i64 + 1,
            end,
            Box::new(|req| {
                req.with_expr(parsed("other_metric{}").expect("expr"))
                    .expect("with expr")
            }),
        ),
        (
            "range vector query, WithExpr",
            "some_metric{}[10m]",
            start - 20 * 60_000 + 1,
            end,
            Box::new(|req| {
                req.with_expr(parsed("some_metric{}[20m]").expect("expr"))
                    .expect("with expr")
            }),
        ),
    ];

    for (name, query, expected_min_t, expected_max_t, with_fn) in cases {
        let req = MetricsQueryRequest::Range(range_request(start, end, lookback, query));
        let new_req = with_fn(req);
        assert_eq!(new_req.get_min_t(), expected_min_t, "min_t for {name}");
        assert_eq!(new_req.get_max_t(), expected_max_t, "max_t for {name}");
    }
}

// Upstream: pkg/frontend/querymiddleware/model_extra_test.go::TestPrometheusInstantQueryRequest_MinTMaxT
#[test]
fn test_prometheus_instant_query_request_min_t_max_t() {
    let now = chrono::Utc::now().timestamp_millis();
    let lookback = Duration::from_secs(60);

    type Transform = Box<dyn Fn(MetricsQueryRequest) -> MetricsQueryRequest>;
    let cases: Vec<(&str, &str, i64, i64, Transform)> = vec![
        (
            "instant vector selector, not modified",
            "some_metric{}",
            now - lookback.as_millis() as i64 + 1,
            now,
            Box::new(|req| req),
        ),
        (
            "range vector selector, not modified",
            "some_metric{}[10m]",
            now - 10 * 60_000 + 1,
            now,
            Box::new(|req| req),
        ),
        (
            "instant vector selector, WithStartEnd",
            "some_metric{}",
            now - 3_600_000 - lookback.as_millis() as i64 + 1,
            now - 3_600_000,
            Box::new(move |req| {
                req.with_start_end(now - 3_600_000, 42)
                    .expect("with start/end")
            }),
        ),
        (
            "range vector selector, WithStartEnd",
            "some_metric{}[10m]",
            now - 3_600_000 - 10 * 60_000 + 1,
            now - 3_600_000,
            Box::new(move |req| {
                req.with_start_end(now - 3_600_000, 42)
                    .expect("with start/end")
            }),
        ),
        (
            "instant vector selector, WithQuery",
            "some_metric{}",
            now - lookback.as_millis() as i64 + 1,
            now,
            Box::new(|req| req.with_query("other_metric{}").expect("with query")),
        ),
        (
            "range vector selector, WithQuery",
            "some_metric{}[10m]",
            now - 20 * 60_000 + 1,
            now,
            Box::new(|req| req.with_query("some_metric{}[20m]").expect("with query")),
        ),
        (
            "instant vector selector, WithExpr",
            "some_metric{}",
            now - lookback.as_millis() as i64 + 1,
            now,
            Box::new(|req| {
                req.with_expr(parsed("other_metric{}").expect("expr"))
                    .expect("with expr")
            }),
        ),
        (
            "range vector selector, WithExpr",
            "some_metric{}[10m]",
            now - 20 * 60_000 + 1,
            now,
            Box::new(|req| {
                req.with_expr(parsed("some_metric{}[20m]").expect("expr"))
                    .expect("with expr")
            }),
        ),
    ];

    for (name, query, expected_min_t, expected_max_t, with_fn) in cases {
        let req = MetricsQueryRequest::Instant(instant_request(now, lookback, query));
        let new_req = with_fn(req);
        assert_eq!(new_req.get_min_t(), expected_min_t, "min_t for {name}");
        assert_eq!(new_req.get_max_t(), expected_max_t, "max_t for {name}");
    }
}
