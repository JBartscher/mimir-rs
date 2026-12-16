//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/codec.go
//! (EncodeMetricsQueryRequest, EncodeLabelsSeriesQueryRequest): Go keeps the parameters in an
//! unbounded URL, `http::Uri` stops at 65534 bytes, so oversized requests travel as form POSTs.

use std::sync::{Arc, Mutex};

use mimir_frontend::querymiddleware::codec::{
    self, http_request_builder_from_url, Codec, CodecContext, LabelsSeriesQueryRequest, MAX_URI_LEN,
};
use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::roundtrip::Config;
use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;

fn large_query() -> String {
    format!("foo{{a=\"{}\"}}", "x".repeat(2 * MAX_URI_LEN))
}

fn form(pairs: &[(&str, &str)]) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish()
}

fn post(path: &str, body: String) -> http::Request<Vec<u8>> {
    http::Request::builder()
        .method("POST")
        .uri(path)
        .header("X-Scope-OrgID", "test")
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(body.into_bytes())
        .unwrap()
}

fn success(result_type: &str) -> http::Response<Vec<u8>> {
    http::Response::builder()
        .header("Content-Type", "application/json")
        .body(
            format!(
                r#"{{"status":"success","data":{{"resultType":"{result_type}","result":[]}}}}"#
            )
            .into_bytes(),
        )
        .unwrap()
}

fn assert_form_post(req: &http::Request<Vec<u8>>, path: &str) {
    assert_eq!(http::Method::POST, req.method());
    assert_eq!(path, req.uri().path());
    assert_eq!(None, req.uri().query());
    assert_eq!(
        "application/x-www-form-urlencoded",
        req.headers()["Content-Type"].to_str().unwrap()
    );
}

#[test]
fn large_post_queries_survive_tripperware_reencoding() {
    let query = large_query();
    for (path, body, result_type) in [
        (
            "/prometheus/api/v1/query_range",
            form(&[
                ("query", &query),
                ("start", "0"),
                ("end", "3600"),
                ("step", "60"),
            ]),
            "matrix",
        ),
        (
            "/prometheus/api/v1/query",
            form(&[("query", &query), ("time", "3600")]),
            "vector",
        ),
    ] {
        let downstream = Arc::new(Mutex::new(Vec::new()));
        let next = Arc::new({
            let downstream = downstream.clone();
            move |req: &http::Request<Vec<u8>>| {
                downstream.lock().unwrap().push(req.clone());
                Ok(success(result_type))
            }
        });
        let response = TripperwareBuilder::new(
            Config::default(),
            Arc::new(MockLimits::default()),
            Codec::default(),
        )
        .build()(next)
        .round_trip(&post(path, body))
        .unwrap_or_else(|err| panic!("{path}: {err:?}"));
        assert_eq!(200, response.status().as_u16(), "{path}");

        let downstream = downstream.lock().unwrap();
        assert!(!downstream.is_empty(), "{path}");
        for req in downstream.iter() {
            assert_form_post(req, path);
            let decoded = codec::decode_metrics_query_request(req, 300_000).unwrap();
            assert_eq!(query, decoded.get_query(), "{path}");
        }
    }
}

#[test]
fn queries_that_fit_in_a_uri_keep_go_get_encoding() {
    let codec = Codec::default();
    let req = codec
        .decode_metrics_query_request(&post(
            "/api/v1/query",
            form(&[("query", "up"), ("time", "10")]),
        ))
        .unwrap();
    let encoded = codec
        .encode_metrics_query_request(&CodecContext::default(), &req)
        .unwrap();
    assert_eq!(http::Method::GET, encoded.method());
    assert_eq!("/api/v1/query", encoded.uri().path());
    let decoded = codec::decode_metrics_query_request(&encoded, 300_000).unwrap();
    assert_eq!("up", decoded.get_query());
    assert_eq!(10_000, decoded.get_start());
    assert!(encoded.body().is_empty());
}

#[test]
fn oversized_labels_and_series_requests_are_form_posts() {
    let selector = large_query();
    let codec = Codec::default();
    for path in ["/api/v1/series", "/api/v1/labels"] {
        let req = codec
            .decode_labels_series_query_request(&post(
                path,
                form(&[("match[]", &selector), ("start", "0"), ("end", "3600")]),
            ))
            .unwrap();
        let encoded = codec
            .encode_labels_series_query_request(&CodecContext::default(), &req)
            .unwrap();
        assert_form_post(&encoded, path);
        let decoded = codec.decode_labels_series_query_request(&encoded).unwrap();
        let matchers = match &decoded {
            LabelsSeriesQueryRequest::LabelNames(req) => &req.label_matcher_sets,
            LabelsSeriesQueryRequest::LabelValues(req) => &req.label_matcher_sets,
            LabelsSeriesQueryRequest::Series(req) => &req.label_matcher_sets,
        };
        assert_eq!(&vec![selector.clone()], matchers, "{path}");
    }
}

#[test]
fn httpgrpc_urls_longer_than_a_uri_become_form_posts() {
    let query = form(&[("query", &large_query()), ("time", "10")]);
    let url = format!("/api/v1/query?{query}");
    assert!(url.len() > MAX_URI_LEN);
    let (builder, body) = http_request_builder_from_url("GET", &url, Vec::new());
    let req = builder.body(body).unwrap();
    assert_form_post(&req, "/api/v1/query");
    assert_eq!(query.as_bytes(), req.body().as_slice());

    let (builder, body) = http_request_builder_from_url("", "/api/v1/query?query=up", Vec::new());
    let req = builder.body(body).unwrap();
    assert_eq!(http::Method::GET, req.method());
    assert_eq!(Some("query=up"), req.uri().query());
}
