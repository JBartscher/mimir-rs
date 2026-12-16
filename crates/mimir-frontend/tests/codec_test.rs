#![allow(clippy::unwrap_used)]
//! Tests ported from codec_test.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_frontend::querymiddleware::codec::{
    self, Codec, CodecContext, CodecResponse, LabelsSeriesQueryRequest,
    PrometheusLabelNamesQueryRequest, PrometheusLabelValuesQueryRequest,
    PrometheusSeriesQueryRequest, DEFAULT_LOOKBACK_DELTA, FORMAT_JSON, FORMAT_PROTOBUF,
    ORG_ID_HEADER_NAME, READ_CONSISTENCY_MAX_DELAY_HEADER, READ_CONSISTENCY_OFFSETS_HEADER,
};
use mimir_frontend::querymiddleware::codec_json::JSON_MIME_TYPE;
use mimir_frontend::querymiddleware::codec_protobuf::PROTOBUF_CONTENT_TYPE;
use mimir_frontend::querymiddleware::model_extra::{
    PrometheusInstantQueryRequest, MAX_TIME_MS, MIN_TIME_MS,
};
use mimir_frontend::querymiddleware::read_consistency::{encode_offsets_v1, EncodedOffsets};
use mimir_frontend::querymiddleware::roundtrip::{
    APIErrorType, MetricsQueryRequest, PrometheusLabelsResponse, PrometheusSeriesResponse, Response,
};
use mimir_proto::queryrangepb::{PrometheusData, PrometheusHeader, PrometheusResponse};

const START_MS: i64 = 1_708_502_400_000;
const END_MS: i64 = 1_708_588_800_000;
const USER: &str = "user-1";

fn test_codec() -> Codec {
    Codec::new(DEFAULT_LOOKBACK_DELTA, FORMAT_JSON, &[])
}

fn test_codec_with_headers(extra: &[&str]) -> Codec {
    let extra = extra.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    Codec::new(DEFAULT_LOOKBACK_DELTA, FORMAT_JSON, &extra)
}

fn ctx() -> CodecContext {
    CodecContext::default().with_user_id(USER)
}

fn request(method: &str, uri: &str, body: &str) -> http::Request<Vec<u8>> {
    http::Request::builder()
        .method(method)
        .uri(uri)
        .body(body.as_bytes().to_vec())
        .unwrap_or_else(|err| panic!("request: {err}"))
}

fn request_with_headers(
    method: &str,
    uri: &str,
    body: &str,
    headers: &[(&str, &str)],
) -> http::Request<Vec<u8>> {
    let mut req = request(method, uri, body);
    for (name, value) in headers {
        req.headers_mut().append(
            http::HeaderName::from_bytes(name.as_bytes())
                .unwrap_or_else(|err| panic!("header name {name}: {err}")),
            value
                .parse()
                .unwrap_or_else(|err| panic!("header value {value}: {err}")),
        );
    }
    req
}

fn header_values(req: &http::Request<Vec<u8>>, name: &str) -> Vec<String> {
    req.headers()
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok().map(str::to_string))
        .collect()
}

fn parse(query: &str) -> mimir_promql::Expr {
    let (expr, result) = mimir_promql::parse_expr(query);
    result.unwrap_or_else(|err| panic!("parse {query}: {err}"));
    expr.unwrap_or_else(|| panic!("no expression for {query}"))
}

fn prom_headers(headers: &[(&str, &str)]) -> Vec<PrometheusHeader> {
    let mut grouped: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, value) in headers {
        grouped
            .entry(name.to_ascii_lowercase())
            .or_default()
            .push(value.to_string());
    }
    grouped
        .into_iter()
        .map(|(name, values)| PrometheusHeader { name, values })
        .collect()
}

#[test]
fn prefixed_label_values_requests_keep_the_name_in_cache_keys_and_rewrites() {
    use mimir_frontend::querymiddleware::tripperware::{
        CacheKeyGenerator, DefaultTripperwareCacheKeyGenerator,
    };
    let keys = DefaultTripperwareCacheKeyGenerator::new(test_codec(), Duration::from_secs(3600));
    let job = request("GET", "/prometheus/api/v1/label/job/values", "");
    let zone = request("GET", "/prometheus/api/v1/label/zone/values", "");
    assert_ne!(
        keys.label_values(&job).unwrap().key,
        keys.label_values(&zone).unwrap().key
    );
    let decoded = test_codec()
        .decode_labels_series_query_request(&job)
        .unwrap();
    let LabelsSeriesQueryRequest::LabelValues(rewritten) = decoded.with_label_name("zone").unwrap()
    else {
        panic!("expected label values")
    };
    assert_eq!(rewritten.label_name, "zone");
    assert_eq!(rewritten.path, zone.uri().path());
}

struct LabelCase {
    name: &'static str,
    url: &'static str,
    expected_url: &'static str,
    kind: &'static str,
    path: &'static str,
    label_name: &'static str,
    start: i64,
    end: i64,
    limit: u64,
    matchers: Vec<&'static str>,
    request_headers: Vec<(&'static str, &'static str)>,
    propagate: Vec<&'static str>,
    expected_label_name: &'static str,
    start_or_default: i64,
    end_or_default: i64,
    expected_error: Option<&'static str>,
}

fn label_case(
    name: &'static str,
    url: &'static str,
    kind: &'static str,
    path: &'static str,
    label_name: &'static str,
    start: i64,
    end: i64,
) -> LabelCase {
    LabelCase {
        name,
        url,
        expected_url: url,
        kind,
        path,
        label_name,
        start,
        end,
        limit: 0,
        matchers: Vec::new(),
        request_headers: Vec::new(),
        propagate: Vec::new(),
        expected_label_name: label_name,
        start_or_default: if start == 0 { MIN_TIME_MS } else { start },
        end_or_default: if end == 0 { MAX_TIME_MS } else { end },
        expected_error: None,
    }
}

fn expected_label_request(
    case: &LabelCase,
    headers: Vec<PrometheusHeader>,
) -> LabelsSeriesQueryRequest {
    let matchers = case.matchers.iter().map(|s| s.to_string()).collect();
    match case.kind {
        "names" => LabelsSeriesQueryRequest::LabelNames(PrometheusLabelNamesQueryRequest {
            path: case.path.to_string(),
            start: case.start,
            end: case.end,
            label_matcher_sets: matchers,
            id: 0,
            limit: case.limit,
            headers,
        }),
        "values" => LabelsSeriesQueryRequest::LabelValues(PrometheusLabelValuesQueryRequest {
            path: case.path.to_string(),
            label_name: case.label_name.to_string(),
            start: case.start,
            end: case.end,
            label_matcher_sets: matchers,
            id: 0,
            limit: case.limit,
            headers,
        }),
        _ => LabelsSeriesQueryRequest::Series(PrometheusSeriesQueryRequest {
            path: case.path.to_string(),
            start: case.start,
            end: case.end,
            label_matcher_sets: matchers,
            id: 0,
            limit: case.limit,
            headers,
        }),
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_DecodeEncodeLabelsQueryRequest
#[test]
fn test_codec_decode_encode_labels_query_request() {
    let mut cases = vec![
        label_case(
            "label names with start and end timestamps, no matcher sets",
            "/api/v1/labels?end=1708588800&start=1708502400",
            "names",
            "/api/v1/labels",
            "",
            START_MS,
            END_MS,
        ),
        label_case(
            "label values with start and end timestamps, no matcher sets",
            "/api/v1/label/job/values?end=1708588800&start=1708502400",
            "values",
            "/api/v1/label/job/values",
            "job",
            START_MS,
            END_MS,
        ),
        label_case(
            "label values with start timestamp, no end timestamp, no matcher sets",
            "/api/v1/label/job/values?start=1708502400",
            "values",
            "/api/v1/label/job/values",
            "job",
            START_MS,
            0,
        ),
        label_case(
            "label names with end timestamp, no start timestamp, no matcher sets",
            "/api/v1/labels?end=1708588800",
            "names",
            "/api/v1/labels",
            "",
            0,
            END_MS,
        ),
    ];
    cases[1].expected_label_name = "job";
    cases[2].expected_label_name = "job";
    cases[3].expected_label_name = "";
    let mut with_matchers = label_case(
        "label values with start and end timestamp, multiple matcher sets, limit",
        "/api/v1/label/job/values?end=1708588800&limit=10&match%5B%5D=go_goroutines%7Bcontainer%3D~%22quer.%2A%22%7D&match%5B%5D=go_goroutines%7Bcontainer%21%3D%22query-scheduler%22%7D&start=1708502400",
        "values",
        "/api/v1/label/job/values",
        "job",
        START_MS,
        END_MS,
    );
    with_matchers.limit = 10;
    with_matchers.matchers = vec![
        "go_goroutines{container=~\"quer.*\"}",
        "go_goroutines{container!=\"query-scheduler\"}",
    ];
    cases.push(with_matchers);
    let mut zero = label_case(
        "zero limit is allowed",
        "/api/v1/label/job/values?limit=0&start=1708502400&end=1708588800",
        "values",
        "/api/v1/label/job/values",
        "job",
        START_MS,
        END_MS,
    );
    zero.expected_url = "/api/v1/label/job/values?end=1708588800&start=1708502400";
    cases.push(zero);
    let mut negative = label_case(
        "negative limit is not allowed",
        "/api/v1/label/job/values?limit=-1",
        "values",
        "/api/v1/label/job/values",
        "job",
        0,
        0,
    );
    negative.expected_error = Some("limit parameter must be greater than or equal to 0, got -1");
    cases.push(negative);
    let mut propagated = label_case(
        "propagates headers",
        "/api/v1/labels?end=1708588800&start=1708502400",
        "names",
        "/api/v1/labels",
        "",
        START_MS,
        END_MS,
    );
    propagated.request_headers = vec![("X-Special-Header", "some-value")];
    propagated.propagate = vec!["X-Special-Header"];
    cases.push(propagated);
    for case in cases {
        for method in ["GET", "POST"] {
            let (req, headers) = if method == "GET" {
                let mut req = request("GET", case.url, "");
                for (name, value) in &case.request_headers {
                    req.headers_mut().append(
                        *name,
                        value.parse().unwrap_or_else(|err| panic!("header: {err}")),
                    );
                }
                (req, prom_headers(&case.request_headers))
            } else {
                let uri = http::Uri::try_from(case.url).unwrap_or_else(|err| panic!("uri: {err}"));
                let body = uri.query().unwrap_or_default().to_string();
                let path = uri.path().to_string();
                let mut req = request("POST", &path, &body);
                req.headers_mut().insert(
                    "content-type",
                    "application/x-www-form-urlencoded"
                        .parse()
                        .unwrap_or_else(|err| panic!("content type: {err}")),
                );
                for (name, value) in &case.request_headers {
                    req.headers_mut().append(
                        http::HeaderName::from_bytes(name.as_bytes())
                            .unwrap_or_else(|err| panic!("header name: {err}")),
                        value.parse().unwrap_or_else(|err| panic!("header: {err}")),
                    );
                }
                let mut headers = case.request_headers.clone();
                headers.push(("content-type", "application/x-www-form-urlencoded"));
                (req, prom_headers(&headers))
            };
            let codec = test_codec_with_headers(&case.propagate);
            let decoded = codec.decode_labels_series_query_request(&req);
            if let Some(expected) = case.expected_error {
                let err = decoded.err().unwrap_or_else(|| panic!("expected error"));
                let api = err.into_api_error(APIErrorType::Internal);
                assert_eq!(api.error_type, APIErrorType::BadData);
                assert_eq!(api.message, expected, "{}", case.name);
                continue;
            }
            let decoded = decoded.unwrap_or_else(|err| panic!("decode {}: {err}", case.name));
            assert_eq!(
                decoded.get_label_name(),
                case.expected_label_name,
                "{}",
                case.name
            );
            assert_eq!(
                decoded.get_start_or_default(),
                case.start_or_default,
                "{}",
                case.name
            );
            assert_eq!(
                decoded.get_end_or_default(),
                case.end_or_default,
                "{}",
                case.name
            );
            assert_eq!(decoded.get_limit(), case.limit, "{}", case.name);
            assert_eq!(
                decoded,
                expected_label_request(&case, headers),
                "{} {method}",
                case.name
            );
            let encoded = codec
                .encode_labels_series_query_request(&ctx(), &decoded)
                .unwrap_or_else(|err| panic!("encode {}: {err}", case.name));
            assert_eq!(
                encoded.uri().to_string(),
                case.expected_url,
                "{} {method}",
                case.name
            );
            assert_eq!(
                header_values(&encoded, ORG_ID_HEADER_NAME),
                vec![USER.to_string()]
            );
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_DecodeEncodeMultipleTimes_Labels
#[test]
fn test_codec_decode_encode_multiple_times_labels() {
    let codec = test_codec();
    let accept = PrometheusHeader {
        name: "Accept".to_string(),
        values: vec![JSON_MIME_TYPE.to_string()],
    };
    let cases = vec![
        (
            "label names - minimal",
            "/api/v1/labels?end=1708588800&start=1708502400",
            LabelsSeriesQueryRequest::LabelNames(PrometheusLabelNamesQueryRequest {
                path: "/api/v1/labels".to_string(),
                start: START_MS,
                end: END_MS,
                ..Default::default()
            }),
        ),
        (
            "label names - all",
            "/api/v1/labels?end=1708588800&limit=10&match%5B%5D=go_goroutines%7Bcontainer%3D~%22quer.%2A%22%7D&match%5B%5D=go_goroutines%7Bcontainer%21%3D%22query-scheduler%22%7D&start=1708502400",
            LabelsSeriesQueryRequest::LabelNames(PrometheusLabelNamesQueryRequest {
                path: "/api/v1/labels".to_string(),
                start: START_MS,
                end: END_MS,
                limit: 10,
                label_matcher_sets: vec![
                    "go_goroutines{container=~\"quer.*\"}".to_string(),
                    "go_goroutines{container!=\"query-scheduler\"}".to_string(),
                ],
                ..Default::default()
            }),
        ),
        (
            "label values - minimal",
            "/api/v1/label/job/values?end=1708588800&start=1708502400",
            LabelsSeriesQueryRequest::LabelValues(PrometheusLabelValuesQueryRequest {
                path: "/api/v1/label/job/values".to_string(),
                label_name: "job".to_string(),
                start: START_MS,
                end: END_MS,
                ..Default::default()
            }),
        ),
        (
            "label values - all",
            "/api/v1/label/job/values?end=1708588800&limit=10&match%5B%5D=go_goroutines%7Bcontainer%3D~%22quer.%2A%22%7D&match%5B%5D=go_goroutines%7Bcontainer%21%3D%22query-scheduler%22%7D&start=1708502400",
            LabelsSeriesQueryRequest::LabelValues(PrometheusLabelValuesQueryRequest {
                path: "/api/v1/label/job/values".to_string(),
                label_name: "job".to_string(),
                start: START_MS,
                end: END_MS,
                limit: 10,
                label_matcher_sets: vec![
                    "go_goroutines{container=~\"quer.*\"}".to_string(),
                    "go_goroutines{container!=\"query-scheduler\"}".to_string(),
                ],
                ..Default::default()
            }),
        ),
        (
            "series - minimal",
            "/api/v1/series?end=1708588800&match%5B%5D=go_goroutines%7Bcontainer%21%3D%22query-scheduler%22%7D&start=1708502400",
            LabelsSeriesQueryRequest::Series(PrometheusSeriesQueryRequest {
                path: "/api/v1/series".to_string(),
                start: START_MS,
                end: END_MS,
                label_matcher_sets: vec![
                    "go_goroutines{container!=\"query-scheduler\"}".to_string()
                ],
                ..Default::default()
            }),
        ),
        (
            "series - all",
            "/api/v1/series?end=1708588800&limit=10&match%5B%5D=go_goroutines%7Bcontainer%3D~%22quer.%2A%22%7D&match%5B%5D=go_goroutines%7Bcontainer%21%3D%22query-scheduler%22%7D&start=1708502400",
            LabelsSeriesQueryRequest::Series(PrometheusSeriesQueryRequest {
                path: "/api/v1/series".to_string(),
                start: START_MS,
                end: END_MS,
                limit: 10,
                label_matcher_sets: vec![
                    "go_goroutines{container=~\"quer.*\"}".to_string(),
                    "go_goroutines{container!=\"query-scheduler\"}".to_string(),
                ],
                ..Default::default()
            }),
        ),
    ];
    for (name, url, expected) in cases {
        let expected = expected.with_headers(vec![
            accept.clone(),
            PrometheusHeader {
                name: ORG_ID_HEADER_NAME.to_string(),
                values: vec![USER.to_string()],
            },
        ]);
        let req = request("GET", url, "");
        let decoded = codec
            .decode_labels_series_query_request(&req)
            .unwrap_or_else(|err| panic!("decode {name}: {err}"));
        let mut expected = expected;
        if decoded.get_headers().is_empty() {
            expected = expected.with_headers(Vec::new());
        }
        assert_eq!(decoded, expected, "{name}");
        let encoded = codec
            .encode_labels_series_query_request(&ctx(), &decoded)
            .unwrap_or_else(|err| panic!("encode {name}: {err}"));
        assert_eq!(encoded.uri().to_string(), url, "{name}");
        assert_eq!(
            encoded.headers(),
            &http::HeaderMap::from_iter([
                (
                    http::HeaderName::from_static("accept"),
                    http::HeaderValue::from_static(JSON_MIME_TYPE)
                ),
                (
                    http::HeaderName::from_static("x-scope-orgid"),
                    http::HeaderValue::from_static(USER)
                ),
            ]),
            "{name}"
        );
        let decoded2 = codec
            .decode_labels_series_query_request(&encoded)
            .unwrap_or_else(|err| panic!("decode2 {name}: {err}"));
        assert_eq!(
            decoded2,
            expected.with_headers(decoded2.get_headers().to_vec()),
            "{name}"
        );
        let encoded2 = codec
            .encode_labels_series_query_request(&ctx(), &decoded2)
            .unwrap_or_else(|err| panic!("encode2 {name}: {err}"));
        assert_eq!(encoded2.uri().to_string(), url, "{name}");
        assert_eq!(encoded2.headers(), encoded.headers(), "{name}");
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_DecodeEncode_Metrics
#[test]
fn test_codec_decode_encode_metrics() {
    let codec = test_codec();
    for (name, extra_headers) in [
        ("no custom headers", vec![]),
        ("shard count header", vec![("Sharding-Control", "128")]),
        (
            "shard count disabled via header",
            vec![("Sharding-Control", "0")],
        ),
        (
            "cache disabled via header",
            vec![("Cache-Control", "no-store")],
        ),
    ] {
        let url = "/api/v1/query?lookback_delta=123&query=sum+by+%28namespace%29+%28container_memory_rss%29&time=1704270202.066";
        let mut expected = request("GET", url, "");
        for (header, value) in &extra_headers {
            expected.headers_mut().append(
                http::HeaderName::from_bytes(header.as_bytes())
                    .unwrap_or_else(|err| panic!("header name: {err}")),
                value.parse().unwrap_or_else(|err| panic!("header: {err}")),
            );
        }
        let decoded = codec
            .decode_metrics_query_request(&expected)
            .unwrap_or_else(|err| panic!("decode {name}: {err}"));
        let encoded = codec
            .encode_metrics_query_request(&ctx(), &decoded)
            .unwrap_or_else(|err| panic!("encode {name}: {err}"));
        assert_eq!(encoded.uri(), expected.uri(), "{name}");
        let mut expected_headers = http::HeaderMap::new();
        for (header, value) in &extra_headers {
            expected_headers.append(
                http::HeaderName::from_bytes(header.as_bytes())
                    .unwrap_or_else(|err| panic!("header name: {err}")),
                value
                    .parse()
                    .unwrap_or_else(|err| panic!("header value: {err}")),
            );
        }
        expected_headers.insert(
            http::HeaderName::from_static("accept"),
            http::HeaderValue::from_static(JSON_MIME_TYPE),
        );
        expected_headers.insert(
            http::HeaderName::from_static("x-scope-orgid"),
            http::HeaderValue::from_static(USER),
        );
        assert_eq!(encoded.headers(), &expected_headers, "{name}");
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_DecodeMultipleTimes
#[test]
fn test_codec_decode_multiple_times() {
    let codec = test_codec();
    for (name, path, query, extra) in [
        (
            "instant query",
            "/api/v1/query",
            "sum by (namespace) (container_memory_rss)",
            "time=1000000000.011",
        ),
        (
            "range query",
            "/api/v1/query_range",
            "sum by (namespace) (container_memory_rss)",
            "start=1000000000.011&end=1000000010.022&step=1s",
        ),
    ] {
        let body = format!(
            "query={}&{extra}",
            url::form_urlencoded::Serializer::new(String::new())
                .append_pair("q", query)
                .finish()
                .trim_start_matches("q=")
        );
        let req = request_with_headers(
            "POST",
            &format!("{path}?"),
            &body,
            &[
                ("Content-Type", "application/x-www-form-urlencoded"),
                ("Accept", "application/json"),
            ],
        );
        let first = codec
            .decode_metrics_query_request(&req)
            .unwrap_or_else(|err| panic!("first decode {name}: {err}"));
        assert_eq!(first.get_query(), query, "{name}");
        let second = codec
            .decode_metrics_query_request(&req)
            .unwrap_or_else(|err| panic!("second decode {name}: {err}"));
        assert_eq!(second.get_query(), query, "{name}");
        assert_eq!(first.get_query(), second.get_query(), "{name}");
        assert_eq!(first.get_start(), second.get_start(), "{name}");
        assert_eq!(first.get_end(), second.get_end(), "{name}");
    }
}

struct CloseTracker {
    inner: CodecResponse,
    closed: Arc<AtomicBool>,
}

impl CloseTracker {
    fn new(response: Response) -> Self {
        let closed = Arc::new(AtomicBool::new(false));
        let flag = closed.clone();
        let inner = CodecResponse::new(response)
            .with_close_hook(Arc::new(move || flag.store(true, Ordering::Release)));
        Self { inner, closed }
    }

    fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn response(&self) -> &CodecResponse {
        &self.inner
    }
}

fn matrix_response() -> Response {
    Response::Prometheus(PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: vec![],
        }),
        ..Default::default()
    })
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_EncodeLabelsSeriesQueryResponse_ClosesResponseOnEarlyReturn
#[test]
fn test_codec_encode_labels_series_query_response_closes_response_on_early_return() {
    let codec = test_codec();
    for (is_series, response) in [
        (false, Response::Labels(PrometheusLabelsResponse::default())),
        (true, Response::Series(PrometheusSeriesResponse::default())),
    ] {
        let tracked = CloseTracker::new(response);
        let err = codec
            .encode_labels_series_query_response(
                tracked.response(),
                "testing/not-a-supported-content-type",
                is_series,
            )
            .err()
            .unwrap_or_else(|| panic!("expected error"));
        assert_eq!(
            err.into_api_error(APIErrorType::Internal).error_type,
            APIErrorType::NotAcceptable
        );
        assert!(tracked.closed());
    }
    for is_series in [false, true] {
        let tracked = CloseTracker::new(Response::Prometheus(PrometheusResponse::default()));
        let err = codec
            .encode_labels_series_query_response(tracked.response(), "", is_series)
            .err()
            .unwrap_or_else(|| panic!("expected error"));
        assert_eq!(
            err.into_api_error(APIErrorType::Internal).message,
            "invalid response format"
        );
        assert!(tracked.closed());
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_EncodeMetricsQueryRequest_AcceptHeader
#[test]
fn test_codec_encode_metrics_query_request_accept_header() {
    for format in [FORMAT_JSON, FORMAT_PROTOBUF] {
        let codec = Codec::new(DEFAULT_LOOKBACK_DELTA, format, &[]);
        let req = MetricsQueryRequest::Instant(PrometheusInstantQueryRequest::default());
        let encoded = codec
            .encode_metrics_query_request(&ctx(), &req)
            .unwrap_or_else(|err| panic!("encode: {err}"));
        let expected = match format {
            FORMAT_JSON => JSON_MIME_TYPE.to_string(),
            _ => format!("{PROTOBUF_CONTENT_TYPE},{JSON_MIME_TYPE}"),
        };
        assert_eq!(header_values(&encoded, "accept"), vec![expected]);
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_EncodeMetricsQueryRequest_Oneway
#[test]
fn test_codec_encode_metrics_query_request_oneway() {
    let codec = test_codec();
    let base = PrometheusInstantQueryRequest::new(
        "/api/v1/query".to_string(),
        Vec::new(),
        1_234_567_890_000,
        Duration::ZERO,
        Some(parse("up")),
        Default::default(),
        None,
        String::new(),
        Vec::new(),
    );
    let with_lookback = PrometheusInstantQueryRequest {
        lookback_delta: Duration::from_secs(50),
        ..base.clone()
    };
    let with_explain = PrometheusInstantQueryRequest {
        lookback_delta: Duration::from_secs(50),
        explain: vec!["cost".to_string()],
        ..base.clone()
    };
    for (name, req, expected) in [
        (
            "no lookback_delta or explain set",
            base,
            "/api/v1/query?query=up&time=1234567890",
        ),
        (
            "with lookback_delta set",
            with_lookback,
            "/api/v1/query?lookback_delta=50&query=up&time=1234567890",
        ),
        (
            "with lookback_delta and explain set",
            with_explain,
            "/api/v1/query?explain=cost&lookback_delta=50&query=up&time=1234567890",
        ),
    ] {
        let encoded = codec
            .encode_metrics_query_request(&ctx(), &MetricsQueryRequest::Instant(req))
            .unwrap_or_else(|err| panic!("encode {name}: {err}"));
        assert_eq!(encoded.uri().to_string(), expected, "{name}");
        assert_eq!(
            header_values(&encoded, ORG_ID_HEADER_NAME),
            vec![USER.to_string()]
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_EncodeMetricsQueryRequest_ReadConsistency
#[test]
fn test_codec_encode_metrics_query_request_read_consistency() {
    let codec = Codec::new(DEFAULT_LOOKBACK_DELTA, FORMAT_PROTOBUF, &[]);
    for level in ["strong", "eventual"] {
        for max_delay in [None, Some(Duration::from_secs(60))] {
            let mut ctx = ctx().with_read_consistency(level);
            if let Some(delay) = max_delay {
                ctx = ctx.with_read_consistency_max_delay(delay);
            }
            let encoded = codec
                .encode_metrics_query_request(
                    &ctx,
                    &MetricsQueryRequest::Instant(PrometheusInstantQueryRequest::default()),
                )
                .unwrap_or_else(|err| panic!("encode: {err}"));
            assert_eq!(
                header_values(&encoded, "x-read-consistency"),
                vec![level.to_string()]
            );
            match max_delay {
                Some(_) => assert_eq!(
                    header_values(&encoded, READ_CONSISTENCY_MAX_DELAY_HEADER),
                    vec!["1m0s".to_string()]
                ),
                None => {
                    assert!(header_values(&encoded, READ_CONSISTENCY_MAX_DELAY_HEADER).is_empty())
                }
            }
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_EncodeMetricsQueryRequest_ShouldPropagateHeadersInAllowList
#[test]
fn test_codec_encode_metrics_query_request_should_propagate_headers_in_allow_list() {
    let codec = Codec::new(DEFAULT_LOOKBACK_DELTA, FORMAT_PROTOBUF, &[]);
    let expected_offsets = HashMap::from([(0, 1), (1, 2)]);
    let encoded_offsets = encode_offsets_v1(&expected_offsets);
    let req = PrometheusInstantQueryRequest {
        headers: vec![
            PrometheusHeader {
                name: codec::FORCE_FALLBACK_HEADER_NAME.to_string(),
                values: vec!["true".to_string()],
            },
            PrometheusHeader {
                name: codec::CHUNK_INFO_LOGGING_HEADER.to_string(),
                values: vec!["label".to_string()],
            },
            PrometheusHeader {
                name: READ_CONSISTENCY_OFFSETS_HEADER.to_string(),
                values: vec![encoded_offsets],
            },
            PrometheusHeader {
                name: "X-Some-Name".to_string(),
                values: vec!["some-value".to_string()],
            },
        ],
        ..Default::default()
    };
    let encoded = codec
        .encode_metrics_query_request(&ctx(), &MetricsQueryRequest::Instant(req))
        .unwrap_or_else(|err| panic!("encode: {err}"));
    assert_eq!(
        header_values(&encoded, codec::FORCE_FALLBACK_HEADER_NAME),
        vec!["true".to_string()]
    );
    assert_eq!(
        header_values(&encoded, codec::CHUNK_INFO_LOGGING_HEADER),
        vec!["label".to_string()]
    );
    assert!(header_values(&encoded, "X-Some-Name").is_empty());
    let offsets = header_values(&encoded, READ_CONSISTENCY_OFFSETS_HEADER);
    assert_eq!(offsets.len(), 1);
    let decoded = EncodedOffsets(offsets[0].clone());
    for (partition, expected) in &expected_offsets {
        let actual = decoded
            .lookup(0, *partition)
            .unwrap_or_else(|| panic!("missing offset for {partition}"));
        assert_eq!(actual.for_kafka_cluster(0), *expected);
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_EncodeMetricsQueryResponse_ClosesResponseOnEarlyReturn
#[test]
fn test_codec_encode_metrics_query_response_closes_response_on_early_return() {
    let codec = test_codec();
    let tracked = CloseTracker::new(matrix_response());
    let err = codec
        .encode_metrics_query_response(tracked.response(), "testing/not-a-supported-content-type")
        .err()
        .unwrap_or_else(|| panic!("expected error"));
    assert_eq!(
        err.into_api_error(APIErrorType::Internal).error_type,
        APIErrorType::NotAcceptable
    );
    assert!(tracked.closed());

    let tracked = CloseTracker::new(Response::Labels(PrometheusLabelsResponse::default()));
    let err = codec
        .encode_metrics_query_response(tracked.response(), "")
        .err()
        .unwrap_or_else(|| panic!("expected error"));
    assert_eq!(
        err.into_api_error(APIErrorType::Internal).message,
        "invalid response format"
    );
    assert!(tracked.closed());
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_EncodeResponse_ContentNegotiation
#[test]
fn test_codec_encode_response_content_negotiation() {
    let response = Response::Prometheus(PrometheusResponse {
        status: "error".to_string(),
        error_type: "execution".to_string(),
        error: "something went wrong".to_string(),
        ..Default::default()
    });
    let (_, json_body) = codec::encode_metrics_query_response(&response, JSON_MIME_TYPE)
        .unwrap_or_else(|err| panic!("json: {err}"));
    let (_, protobuf_body) = codec::encode_metrics_query_response(&response, PROTOBUF_CONTENT_TYPE)
        .unwrap_or_else(|err| panic!("protobuf: {err}"));
    for (accept, expected_content_type, expected_body) in [
        ("", JSON_MIME_TYPE, &json_body),
        ("testing/not-a-supported-content-type", "", &json_body),
        (
            "testing/not-a-supported-content-type,testing/also-not-a-supported-content-type",
            "",
            &json_body,
        ),
        ("application/json", JSON_MIME_TYPE, &json_body),
        ("application/*", JSON_MIME_TYPE, &json_body),
        ("*/*", JSON_MIME_TYPE, &json_body),
        (
            "application/vnd.mimir.queryresponse+protobuf,application/json",
            PROTOBUF_CONTENT_TYPE,
            &protobuf_body,
        ),
    ] {
        let result = codec::encode_metrics_query_response(&response, accept);
        if expected_content_type.is_empty() {
            let err = result
                .err()
                .unwrap_or_else(|| panic!("expected error for {accept}"));
            assert_eq!(
                err.into_api_error(APIErrorType::Internal).error_type,
                APIErrorType::NotAcceptable
            );
            continue;
        }
        let (content_type, body) = result.unwrap_or_else(|err| panic!("encode {accept}: {err}"));
        assert_eq!(content_type, expected_content_type, "{accept}");
        assert_eq!(&body, expected_body, "{accept}");
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_MergeResponse_ClosesInputsOnValidationFailure
#[test]
fn test_codec_merge_response_closes_inputs_on_validation_failure() {
    let codec = test_codec();
    let cases: Vec<(&str, Response)> = vec![
        (
            "not a PrometheusResponse",
            Response::Labels(PrometheusLabelsResponse::default()),
        ),
        (
            "unsuccessful status",
            Response::Prometheus(PrometheusResponse {
                status: "error".to_string(),
                ..Default::default()
            }),
        ),
        (
            "missing data",
            Response::Prometheus(PrometheusResponse {
                status: "success".to_string(),
                data: None,
                ..Default::default()
            }),
        ),
        (
            "non-matrix result type",
            Response::Prometheus(PrometheusResponse {
                status: "success".to_string(),
                data: Some(PrometheusData {
                    result_type: "vector".to_string(),
                    result: vec![],
                }),
                ..Default::default()
            }),
        ),
    ];
    for (name, bad) in cases {
        let good1 = CloseTracker::new(matrix_response());
        let bad = CloseTracker::new(bad);
        let good2 = CloseTracker::new(matrix_response());
        let inputs = vec![
            good1.response().clone(),
            bad.response().clone(),
            good2.response().clone(),
        ];
        let err = codec
            .merge_response(&inputs)
            .err()
            .unwrap_or_else(|| panic!("expected error for {name}"));
        let _ = err;
        assert!(
            good1.closed(),
            "earlier valid response must be closed: {name}"
        );
        assert!(bad.closed(), "failing response must be closed: {name}");
        assert!(
            good2.closed(),
            "later valid response must be closed: {name}"
        );
    }
}
