#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/request_validation_test.go.

use std::sync::Arc;

use mimir_frontend::querymiddleware::request_validation::{
    CardinalityQueryRequestValidationRoundTripper, LabelsQueryRequestValidationRoundTripper,
    MetricsQueryRequestValidationRoundTripper,
};
use mimir_frontend::querymiddleware::roundtrip::{APIErrorType, MiddlewareError, RoundTripper};

fn downstream() -> Arc<dyn RoundTripper> {
    Arc::new(|_req: &http::Request<Vec<u8>>| {
        Ok(http::Response::builder()
            .status(200)
            .body(Vec::new())
            .unwrap_or_else(|_| http::Response::new(Vec::new())))
    })
}

fn request(uri: &str) -> http::Request<Vec<u8>> {
    http::Request::builder()
        .uri(uri)
        .body(Vec::new())
        .expect("request")
}

fn assert_error_type<F>(
    result: Result<http::Response<Vec<u8>>, MiddlewareError>,
    expected: APIErrorType,
    _: F,
) where
    F: FnOnce(),
{
    let err = result.expect_err("expected validation error");
    let api = err.into_api_error(APIErrorType::Internal);
    assert_eq!(api.error_type, expected);
}

// Upstream: pkg/frontend/querymiddleware/request_validation_test.go::TestMetricsQueryRequestValidationRoundTripper
#[test]
fn test_metrics_query_request_validation_round_tripper() {
    let rt = MetricsQueryRequestValidationRoundTripper::new(downstream());
    for uri in [
        "/api/v1/query_range?query=up{&start=123&end=456&step=60s",
        "/api/v1/query_range?query=up{}&start=foo&end=456&step=60s",
        "/api/v1/query_range?query=up{}&start=123&end=bar&step=60s",
        "/api/v1/query_range?query=up{}&start=123&end=456&step=baz",
        "/api/v1/query?query=up{",
        "/api/v1/query?query=up{}&time=foo",
    ] {
        assert_error_type(rt.round_trip(&request(uri)), APIErrorType::BadData, || ());
    }
    for uri in [
        "/api/v1/query_range?query=up{}&start=123&end=456&step=60s",
        "/api/v1/query?query=up&start=123&end=456&step=60s",
        "/api/v1/query?query=up%7B%22test.label%22%3D%22test%22%7D",
        "/api/v1/query?query=%7B%22test.label%22%7D",
    ] {
        assert!(rt.round_trip(&request(uri)).is_ok(), "{uri}");
    }
}

// Upstream: pkg/frontend/querymiddleware/request_validation_test.go::TestLabelsQueryRequestValidationRoundTripper
#[test]
fn test_labels_query_request_validation_round_tripper() {
    let rt = LabelsQueryRequestValidationRoundTripper::new(downstream());
    for uri in [
        "/api/v1/labels?start=foo",
        "/api/v1/labels?end=foo",
        "/api/v1/labels?limit=foo",
    ] {
        assert_error_type(rt.round_trip(&request(uri)), APIErrorType::BadData, || ());
    }
    for uri in [
        "/api/v1/labels",
        "/api/v1/labels?match=up{}&start=123&end=456&limit=100",
    ] {
        assert!(rt.round_trip(&request(uri)).is_ok(), "{uri}");
    }
}

// Upstream: pkg/frontend/querymiddleware/request_validation_test.go::TestCardinalityQueryRequestValidationRoundTripper
#[test]
fn test_cardinality_query_request_validation_round_tripper() {
    let rt = CardinalityQueryRequestValidationRoundTripper::new(downstream());
    for uri in [
        "/api/v1/cardinality/label_names?selector=up{",
        "/api/v1/cardinality/label_names?limit=0&limit=10",
        "/api/v1/cardinality/label_names?count_method=foo",
        "/api/v1/cardinality/label_values?selector=up{",
        "/api/v1/cardinality/label_values?limit=0&limit=10",
        "/api/v1/cardinality/label_values?count_method=foo",
        "/api/v1/cardinality/label_values?label_names[]=%BD%B2%3D%BC%20%E2%8C%98",
        "/api/v1/cardinality/active_series?selector=up{",
    ] {
        assert_error_type(rt.round_trip(&request(uri)), APIErrorType::BadData, || ());
    }
    for uri in [
        "/api/v1/cardinality/label_names",
        "/api/v1/cardinality/label_values?label_names[]=some.label",
        "/api/v1/cardinality/label_values?label_names[]=foo",
        "/api/v1/cardinality/active_series?selector=up{}",
    ] {
        assert!(rt.round_trip(&request(uri)).is_ok(), "{uri}");
    }
}

#[test]
fn cardinality_validates_by_endpoint_before_calling_next() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let rt = CardinalityQueryRequestValidationRoundTripper::new(Arc::new(
        move |_: &http::Request<Vec<u8>>| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(http::Response::new(vec![]))
        },
    ));
    for (suffix, valid) in [
        ("label_names?count_method=inmemory", true),
        ("label_names?limit=0", true),
        ("label_values?label_names[]=caf%C3%A9", true),
        ("label_names?limit=9223372036854775807", true),
        ("label_names?count_method=estimated", false),
        ("label_names?limit=a", false),
        ("label_names?limit=-1", false),
        ("label_names?limit=9223372036854775808", false),
        ("label_values", false),
        ("label_values?label_names[]=", false),
        ("label_names?selector=1%2B2", false),
        ("label_names?selector=up&selector=down", false),
        ("active_series", false),
        ("active_series?selector=up&limit=ignored", true),
    ] {
        let before = calls.load(Ordering::SeqCst);
        let result = rt.round_trip(&request(&format!("/api/v1/cardinality/{suffix}")));
        assert_eq!(result.is_ok(), valid, "{suffix}: {result:?}");
        assert_eq!(
            calls.load(Ordering::SeqCst) - before,
            usize::from(valid),
            "{suffix}"
        );
    }
    let many = format!("/api/v1/cardinality/label_names?{}", "&".repeat(10_000));
    assert!(rt.round_trip(&request(&many)).is_err());
    let req = http::Request::post("/api/v1/cardinality/label_values?count_method=estimated")
        .header(
            http::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(b"count_method=inmemory&label_names%5B%5D=caf%C3%A9".to_vec())
        .unwrap();
    assert!(rt.round_trip(&req).is_ok());
}

#[test]
fn labels_and_metrics_validation_share_codec_form_semantics() {
    let rt = LabelsQueryRequestValidationRoundTripper::new(downstream());
    for uri in [
        "/api/v1/labels?limit=",
        "/api/v1/labels?limit=42&limit=bad",
        "/api/v1/labels?start=&end=",
    ] {
        assert!(rt.round_trip(&request(uri)).is_ok(), "{uri}");
    }
    let metrics = MetricsQueryRequestValidationRoundTripper::new(downstream());
    let req = http::Request::post("/api/v1/query_range")
        .header(
            http::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(b"query=up&start=0&end=60&step=15".to_vec())
        .unwrap();
    assert!(metrics.round_trip(&req).is_ok());
}

#[test]
fn range_codec_decodes_numeric_and_prometheus_model_durations() {
    use mimir_frontend::querymiddleware::codec::Codec;
    let codec = Codec::default();
    for (step, expected_ms) in [
        ("1h30m", 5_400_000),
        ("1w2d", 777_600_000),
        ("1y", 31_536_000_000),
        ("9223372036854ms", 9_223_372_036_854),
        ("1.25", 1250),
    ] {
        let decoded = codec
            .decode_metrics_query_request(&request(&format!(
                "/api/v1/query_range?query=up&start=0&end=7200&step={step}&lookback_delta=1m10s"
            )))
            .unwrap();
        assert_eq!(decoded.get_step(), expected_ms);
        assert_eq!(decoded.get_lookback_delta().as_millis(), 70_000);
    }
    for step in ["1m1h", "1h1h", "0.5h", "293y", "9223372036855ms"] {
        assert!(
            codec
                .decode_metrics_query_request(&request(&format!(
                    "/api/v1/query_range?query=up&start=0&end=7200&step={step}"
                )))
                .is_err(),
            "{step}"
        );
    }
}

#[test]
fn explain_requires_remote_execution_and_a_json_response_before_dispatch() {
    use mimir_frontend::querymiddleware::{
        codec::Codec,
        limits::MockLimits,
        roundtrip::{self, Config, Context, MetricsQueryRequest},
        tripperware::TripperwareBuilder,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    for (enabled, accept, ok) in [
        (false, "application/json", false),
        (true, "application/vnd.mimir.queryresponse+protobuf", false),
        (true, "text/plain", false),
        (true, "application/json", true),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let engine_calls = calls.clone();
        let http_calls = calls.clone();
        let tw = TripperwareBuilder::new(
            Config {
                enable_remote_execution: enabled,
                ..Config::default()
            },
            Arc::new(MockLimits::default()),
            Codec::default(),
        )
        .with_engine_handler(Arc::new(move |_: &Context, _: &MetricsQueryRequest| {
            engine_calls.fetch_add(1, Ordering::SeqCst);
            Ok(roundtrip::new_empty_prometheus_response())
        }))
        .build();
        let rt = tw(Arc::new(move |_: &http::Request<Vec<u8>>| {
            http_calls.fetch_add(1, Ordering::SeqCst);
            Err(MiddlewareError::internal("unexpected HTTP dispatch"))
        }));
        for path in [
            "query?query=up",
            "query_range?query=up&start=10&end=20&step=1",
        ] {
            let req = http::Request::get(format!("/api/v1/{path}&explain=cost"))
                .header(http::header::ACCEPT, accept)
                .header("X-Scope-OrgID", "test")
                .body(vec![])
                .unwrap();
            let result = rt.round_trip(&req);
            if ok {
                assert!(result.is_ok(), "{result:?}");
            } else {
                let err = result.unwrap_err().into_api_error(APIErrorType::Internal);
                assert_eq!(err.error_type, APIErrorType::BadData);
                assert_eq!(err.message, "query cost information is only supported for JSON responses when MQE remote execution is enabled");
            }
        }
        assert_eq!(calls.load(Ordering::SeqCst), if ok { 2 } else { 0 });
    }
}
