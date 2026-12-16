#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/shard_active_native_histogram_metrics_test.go.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::roundtrip::{
    Cancellation, Context, MiddlewareError, RoundTripper,
};
use mimir_frontend::querymiddleware::shard_active_native_histogram_metrics::{
    ActiveMetricWithBucketCount, ActiveNativeHistogramMetricsResponse,
    ShardActiveNativeHistogramMetricsMiddleware,
};
use mimir_frontend::querymiddleware::shard_by_series_base::TOTAL_SHARDS_CONTROL_HEADER;

fn ctx() -> Context {
    Context::background().with_tenant("test")
}

fn response(status: u16, body: Vec<u8>) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
    Ok(http::Response::builder()
        .status(status)
        .body(body)
        .unwrap_or_else(|_| http::Response::new(Vec::new())))
}

fn metric(
    name: &str,
    series: u64,
    buckets: u64,
    min: u64,
    max: u64,
) -> ActiveMetricWithBucketCount {
    ActiveMetricWithBucketCount {
        metric: name.to_string(),
        series_count: series,
        bucket_count: buckets,
        avg_bucket_count: 0.0,
        min_bucket_count: min,
        max_bucket_count: max,
    }
}

fn json_response(data: Vec<ActiveMetricWithBucketCount>) -> Vec<u8> {
    serde_json::to_vec(&ActiveNativeHistogramMetricsResponse {
        data: Some(data),
        ..Default::default()
    })
    .unwrap_or_default()
}

fn request(selector: &str, shard_count: usize) -> http::Request<Vec<u8>> {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("selector", selector)
        .finish();
    http::Request::builder()
        .method("POST")
        .uri(format!(
            "/api/v1/cardinality/active_native_histogram_metrics?{query}"
        ))
        .header(TOTAL_SHARDS_CONTROL_HEADER, shard_count.to_string())
        .body(Vec::new())
        .unwrap_or_else(|_| http::Request::new(Vec::new()))
}

#[test]
fn empty_merge_is_null_and_decode_errors_use_negotiated_encoding() {
    for (shard_body, expected_status) in [(r#"{"data":[]}"#, 200), (r#"{"error":"broken"}"#, 500)] {
        let upstream: Arc<dyn RoundTripper> = Arc::new(move |_: &http::Request<Vec<u8>>| {
            response(200, shard_body.as_bytes().to_vec())
        });
        let middleware =
            ShardActiveNativeHistogramMetricsMiddleware::new(upstream, 2, limits(2, 4));
        let mut req = request("up", 2);
        req.headers_mut()
            .insert("Accept-Encoding", "snappy".parse().unwrap());
        let resp = middleware.round_trip(&ctx(), &req).unwrap();
        assert_eq!(resp.status(), expected_status);
        assert_eq!(resp.headers()["Content-Encoding"], "snappy");
        let bytes = snap::raw::Decoder::new()
            .decompress_vec(resp.body())
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json.get("data"), Some(&serde_json::Value::Null));
        if expected_status == 500 {
            assert_eq!(json["status"], "error");
            assert_eq!(
                json["error"],
                "error merging partial responses: error in partial response: broken"
            );
        }
    }
}

fn shard_index(req: &http::Request<Vec<u8>>) -> usize {
    let query = req.uri().query().unwrap_or_default();
    let values: BTreeMap<String, String> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    values
        .get("selector")
        .and_then(|selector| selector.split("__query_shard__=\"").nth(1))
        .and_then(|rest| rest.split('"').next())
        .and_then(|value| value.split("_of_").next())
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1)
        - 1
}

fn limits(total_shards: usize, max_sharded_queries: usize) -> Arc<MockLimits> {
    Arc::new(MockLimits {
        total_shards,
        max_sharded_queries,
        ..Default::default()
    })
}

// Upstream: pkg/frontend/querymiddleware/shard_active_native_histogram_metrics_test.go::Test_shardActiveNativeHistogramMetricsMiddleware_RoundTrip
#[test]
fn test_shard_active_native_histogram_metrics_middleware_round_trip() {
    let shard_responses = vec![
        vec![
            metric("metric_1", 1, 5, 5, 5),
            metric("metric_2", 1, 10, 10, 10),
        ],
        vec![metric("metric_1", 1, 10, 10, 10)],
        vec![metric("metric_3", 10, 100, 10, 10)],
        vec![],
    ];
    let calls = Arc::new(AtomicUsize::new(0));
    let upstream: Arc<dyn RoundTripper> = Arc::new({
        let calls = calls.clone();
        let shard_responses = shard_responses.clone();
        move |req: &http::Request<Vec<u8>>| {
            calls.fetch_add(1, Ordering::SeqCst);
            let shard = shard_index(req);
            response(200, json_response(shard_responses[shard].clone()))
        }
    });
    let middleware = ShardActiveNativeHistogramMetricsMiddleware::new(upstream, 0, limits(4, 128));
    let response = middleware
        .round_trip(&ctx(), &request(r#"{__name__=~".+"}"#, 4))
        .expect("round trip");
    assert_eq!(response.status(), 200);
    let decoded: ActiveNativeHistogramMetricsResponse =
        serde_json::from_slice(response.body()).expect("json");
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    let mut expected = vec![
        metric("metric_1", 2, 15, 5, 10),
        metric("metric_2", 1, 10, 10, 10),
        metric("metric_3", 10, 100, 10, 10),
    ];
    for item in &mut expected {
        item.update_average();
    }
    assert_eq!(decoded.data, Some(expected));
}

// Upstream: pkg/frontend/querymiddleware/shard_active_native_histogram_metrics_test.go::Test_shardActiveNativeHistogramMetricsMiddleware_RoundTrip
#[test]
fn test_shard_active_native_histogram_metrics_middleware_errors() {
    let cases = [
        (
            500u16,
            r#"{"data":"unexpected"}"#,
            "received unexpected response from upstream",
        ),
        (
            413,
            "",
            "shard count too low: try increasing the requested shard count",
        ),
    ];
    for (status, body, expected) in cases {
        let body = body.to_string();
        let upstream: Arc<dyn RoundTripper> = Arc::new(move |_req: &http::Request<Vec<u8>>| {
            response(status, body.clone().into_bytes())
        });
        let middleware =
            ShardActiveNativeHistogramMetricsMiddleware::new(upstream, 0, limits(4, 128));
        let err = middleware
            .round_trip(&ctx(), &request(r#"{__name__=~".+"}"#, 4))
            .expect_err("should fail");
        assert!(err.to_string().contains(expected), "{err}");
        assert_eq!(
            err.api_error.expect("API error").error_type.status_code(),
            status
        );
    }

    let upstream: Arc<dyn RoundTripper> =
        Arc::new(|_req: &http::Request<Vec<u8>>| Err(MiddlewareError::from("upstream error")));
    let middleware = ShardActiveNativeHistogramMetricsMiddleware::new(upstream, 0, limits(4, 128));
    assert!(middleware
        .round_trip(&ctx(), &request(r#"{__name__=~".+"}"#, 4))
        .is_err());
}

// Upstream: pkg/frontend/querymiddleware/shard_active_native_histogram_metrics_test.go::Test_shardActiveNativeHistogramMetricsMiddleware_RoundTrip
#[test]
fn test_shard_active_native_histogram_metrics_middleware_snappy() {
    let upstream: Arc<dyn RoundTripper> = Arc::new(|_req: &http::Request<Vec<u8>>| {
        response(200, json_response(vec![metric("metric_1", 1, 5, 5, 5)]))
    });
    let middleware = ShardActiveNativeHistogramMetricsMiddleware::new(upstream, 0, limits(2, 128));
    let mut req = request(r#"{__name__=~".+"}"#, 2);
    req.headers_mut()
        .insert("Accept-Encoding", http::HeaderValue::from_static("snappy"));
    let response = middleware.round_trip(&ctx(), &req).expect("round trip");
    assert_eq!(
        response
            .headers()
            .get("Content-Encoding")
            .and_then(|value| value.to_str().ok()),
        Some("snappy")
    );
    let body = snap::raw::Decoder::new()
        .decompress_vec(response.body())
        .expect("snappy decode");
    let decoded: ActiveNativeHistogramMetricsResponse =
        serde_json::from_slice(&body).expect("json");
    assert_eq!(decoded.data.expect("metrics")[0].metric, "metric_1");
}

// Upstream: pkg/frontend/querymiddleware/shard_active_native_histogram_metrics_test.go::TestShardActiveNativeHistogramMetricsMiddlewareRoundTripConcurrent
#[test]
fn test_shard_active_native_histogram_metrics_middleware_round_trip_concurrent() {
    let shard_count = 4usize;
    let upstream: Arc<dyn RoundTripper> = Arc::new(|req: &http::Request<Vec<u8>>| {
        let shard = shard_index(req);
        response(
            200,
            json_response(vec![metric(&format!("metric-{shard}"), 1, 5, 5, 5)]),
        )
    });
    let mut handles = Vec::new();
    for n in 0..20 {
        let upstream = upstream.clone();
        handles.push(std::thread::spawn(move || {
            let middleware =
                ShardActiveNativeHistogramMetricsMiddleware::new(upstream, 0, limits(4, 4));
            let mut req = http::Request::builder()
                .method("POST")
                .uri("/api/v1/cardinality/active_native_histogram_metrics")
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body(br#"selector={__name__=~"metric-.*"}"#.to_vec())
                .unwrap_or_else(|_| http::Request::new(Vec::new()));
            if n % 2 == 0 {
                req.headers_mut()
                    .insert("Accept-Encoding", http::HeaderValue::from_static("snappy"));
            }
            let response = middleware.round_trip(&ctx(), &req).expect("round trip");
            assert_eq!(response.status(), 200);
            let body = if response
                .headers()
                .get("Content-Encoding")
                .and_then(|value| value.to_str().ok())
                == Some("snappy")
            {
                snap::raw::Decoder::new()
                    .decompress_vec(response.body())
                    .unwrap_or_default()
            } else {
                response.body().clone()
            };
            let decoded: ActiveNativeHistogramMetricsResponse =
                serde_json::from_slice(&body).expect("json");
            assert_eq!(decoded.data.expect("metrics").len(), shard_count);
        }));
    }
    for handle in handles {
        handle.join().expect("thread");
    }
}

// Upstream: pkg/frontend/querymiddleware/shard_active_native_histogram_metrics_test.go::TestShardActiveNativeHistogramMetricsMiddlewareMergeResponseContextCancellation
#[test]
fn test_shard_active_native_histogram_metrics_middleware_merge_response_context_cancellation() {
    let cancellation = Cancellation::new();
    let data = (0..10_000)
        .map(|i| metric(&format!("metric-{i}"), 1, 5, 5, 5))
        .collect::<Vec<_>>();
    let body = json_response(data);
    let upstream: Arc<dyn RoundTripper> =
        Arc::new(move |_req: &http::Request<Vec<u8>>| response(200, body.clone()));
    let middleware = ShardActiveNativeHistogramMetricsMiddleware::new(
        upstream,
        0,
        Arc::new(MockLimits::default()),
    );
    let ctx = ctx().with_cancellation(cancellation.clone());
    cancellation.cancel("request canceled while streaming response");
    let reqs = (0..2)
        .map(|_| {
            http::Request::builder()
                .uri("/")
                .body(Vec::new())
                .unwrap_or_else(|_| http::Request::new(Vec::new()))
        })
        .collect();
    let response = middleware
        .merge_responses_with_context(&ctx, reqs, "")
        .expect("merge");
    let mut buf = Vec::new();
    response
        .body()
        .as_slice()
        .read_to_end(&mut buf)
        .expect("read");
    assert!(String::from_utf8_lossy(&buf).contains("request canceled while streaming response"));
}
