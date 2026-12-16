#![allow(clippy::unwrap_used)]
//! Tests ported from codec_json_test.go and response_parsing_edge_cases_test.go.

use std::collections::HashMap;

use mimir_frontend::querymiddleware::codec::{
    decode_labels_series_query_response, decode_metrics_query_response,
    encode_labels_series_query_response, encode_metrics_query_response, merge_response,
};
use mimir_frontend::querymiddleware::codec_json::*;
use mimir_frontend::querymiddleware::roundtrip::{
    new_empty_prometheus_response, PrometheusLabelsResponse, PrometheusSeriesResponse, Response,
};
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{FloatHistogram, FloatHistogramPair, FloatSample};
use mimir_proto::queryrangepb::{NodeQueryCost, PrometheusData, PrometheusResponse, SampleStream};

fn headers(content_type: &str) -> http::HeaderMap {
    let mut headers = http::HeaderMap::new();
    if !content_type.is_empty() {
        headers.insert(
            "content-type",
            content_type
                .parse()
                .unwrap_or_else(|_| http::HeaderValue::from_static("application/octet-stream")),
        );
    }
    headers
}

fn matrix(streams: Vec<SampleStream>) -> PrometheusResponse {
    PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: streams,
        }),
        ..Default::default()
    }
}

fn stream(labels: &[(&str, &str)], samples: &[(i64, f64)]) -> SampleStream {
    SampleStream {
        labels: labels
            .iter()
            .map(|(name, value)| LabelAdapter {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect(),
        samples: samples
            .iter()
            .map(|(timestamp_ms, value)| FloatSample {
                value: *value,
                timestamp_ms: *timestamp_ms,
            })
            .collect(),
        histograms: Vec::new(),
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_json_test.go::TestCodec_JSONResponse_Metrics
#[test]
fn test_codec_json_response_metrics() {
    for response in [
        PrometheusResponse {
            status: "success".to_string(),
            data: Some(PrometheusData {
                result_type: "string".to_string(),
                result: vec![stream(&[("value", "foo")], &[(1_500, 0.0)])],
            }),
            ..Default::default()
        },
        PrometheusResponse {
            status: "success".to_string(),
            data: Some(PrometheusData {
                result_type: "scalar".to_string(),
                result: vec![stream(&[], &[(1_000, 200.0)])],
            }),
            ..Default::default()
        },
        PrometheusResponse {
            status: "success".to_string(),
            data: Some(PrometheusData {
                result_type: "vector".to_string(),
                result: vec![
                    stream(&[("foo", "bar")], &[(1_000, 200.0)]),
                    stream(&[("bar", "baz")], &[(1_000, 201.0)]),
                ],
            }),
            node_cost: vec![NodeQueryCost {
                node_id: 4,
                samples_read: 21,
            }],
            ..Default::default()
        },
        matrix(vec![
            stream(&[("foo", "bar")], &[(1_000, 100.0), (2_000, 200.0)]),
            stream(&[("bar", "baz")], &[(1_000, 101.0), (2_000, 201.0)]),
        ]),
    ] {
        let (content_type, body) = encode_metrics_query_response(
            &Response::Prometheus(response.clone()),
            "application/json",
        )
        .unwrap_or_else(|err| panic!("encode: {err}"));
        assert_eq!(content_type, JSON_MIME_TYPE);
        let decoded = decode_metrics_query_response(200, &headers(JSON_MIME_TYPE), &body)
            .unwrap_or_else(|err| panic!("decode: {err}"));
        let Response::Prometheus(decoded) = decoded else {
            panic!("unexpected response type")
        };
        assert_eq!(decoded.status, response.status);
        assert_eq!(decoded.error, response.error);
        assert_eq!(decoded.error_type, response.error_type);
        assert_eq!(decoded.data, response.data);
        assert_eq!(decoded.node_cost, response.node_cost);
        assert_eq!(decoded.headers[0].name, "content-type");
    }

    let (content_type, body) = encode_metrics_query_response(
        &Response::Prometheus(PrometheusResponse {
            status: "error".to_string(),
            error_type: "expected".to_string(),
            error: "failed".to_string(),
            ..Default::default()
        }),
        "application/json",
    )
    .unwrap_or_else(|err| panic!("encode: {err}"));
    assert_eq!(content_type, JSON_MIME_TYPE);
    let err = decode_metrics_query_response(200, &headers(JSON_MIME_TYPE), &body)
        .err()
        .unwrap_or_else(|| panic!("expected API error"));
    let api =
        err.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal);
    assert_eq!(api.error_type.as_str(), "internal");
    assert_eq!(api.message, "failed");
}

#[test]
fn labels_and_series_error_envelopes_return_the_downstream_api_error() {
    use mimir_frontend::querymiddleware::roundtrip::APIErrorType;
    let body = br#"{"status":"error","errorType":"bad_data","error":"invalid selector"}"#;
    for series in [false, true] {
        let err = decode_labels_series_query_response(400, &headers(JSON_MIME_TYPE), body, series)
            .unwrap_err()
            .into_api_error(APIErrorType::Internal);
        assert_eq!(err.status_code(), 400);
        assert_eq!(err.message, "invalid selector");
    }
}

#[test]
fn accept_quality_and_specificity_select_only_registered_formats() {
    use mimir_frontend::querymiddleware::roundtrip::APIErrorType;
    use mimir_frontend::querymiddleware::{
        codec::negotiate_content_type, codec_protobuf::PROTOBUF_CONTENT_TYPE,
    };
    for (header, expected) in [
        (
            format!("application/json;q=0.1,{PROTOBUF_CONTENT_TYPE};q=1"),
            PROTOBUF_CONTENT_TYPE,
        ),
        (
            format!("application/*,{PROTOBUF_CONTENT_TYPE}"),
            PROTOBUF_CONTENT_TYPE,
        ),
        (
            format!("{PROTOBUF_CONTENT_TYPE};q=0,application/json;q=0.1"),
            JSON_MIME_TYPE,
        ),
        ("*".into(), JSON_MIME_TYPE),
    ] {
        assert_eq!(negotiate_content_type(&header).unwrap().0, expected);
    }
    let err = negotiate_content_type("application/x-protobuf").unwrap_err();
    assert_eq!(
        err.into_api_error(APIErrorType::Internal).status_code(),
        406
    );
}

#[test]
fn native_histogram_json_buckets_and_decode_errors() {
    use mimir_proto::cortexpb::BucketSpan;
    use serde_json::json;

    let span = |offset, length| BucketSpan { offset, length };
    let h = FloatHistogram {
        count: 9001.0,
        sum: 789.1,
        schema: 3,
        zero_threshold: 1.23,
        zero_count: 456.0,
        positive_spans: vec![span(4, 1), span(3, 2)],
        positive_buckets: vec![100., 200., 300.],
        negative_spans: vec![span(7, 3), span(9, 1)],
        negative_buckets: vec![400., 500., 600., 700.],
        ..Default::default()
    };
    let buckets = json!([
        [1, "-5.187358218604039", "-4.756828460010884", "700"],
        [1, "-2.1810154653305154", "-2", "600"],
        [1, "-2", "-1.8340080864093422", "500"],
        [1, "-1.8340080864093422", "-1.6817928305074288", "400"],
        [3, "-1.23", "1.23", "456"],
        [0, "1.2968395546510096", "1.414213562373095", "100"],
        [0, "1.8340080864093422", "2", "200"],
        [0, "2", "2.1810154653305154", "300"]
    ]);
    for kind in ["matrix", "vector"] {
        let response = PrometheusResponse {
            status: "success".into(),
            data: Some(PrometheusData {
                result_type: kind.into(),
                result: vec![SampleStream {
                    histograms: vec![FloatHistogramPair {
                        timestamp_ms: 1234,
                        histogram: Some(h.clone()),
                    }],
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        let body = encode_query_response(&response).unwrap();
        let doc: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let sample = &doc["data"]["result"][0];
        let pair = if kind == "matrix" {
            &sample["histograms"][0]
        } else {
            &sample["histogram"]
        };
        assert_eq!(
            pair,
            &json!([1.234, {"count":"9001","sum":"789.1","buckets":buckets}])
        );
        assert_eq!(
            decode_query_response(&body).unwrap_err(),
            "cannot unmarshal native histogram from JSON"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_json_test.go::TestCodec_JSONResponse_Labels
#[test]
fn test_codec_json_response_labels() {
    let labels = Response::Labels(PrometheusLabelsResponse {
        status: "success".to_string(),
        data: vec!["foo".to_string(), "bar".to_string()],
        ..Default::default()
    });
    let (content_type, body) =
        encode_labels_series_query_response(&labels, "application/json", false)
            .unwrap_or_else(|err| panic!("encode labels: {err}"));
    assert_eq!(content_type, JSON_MIME_TYPE);
    let decoded = decode_labels_series_query_response(200, &headers(JSON_MIME_TYPE), &body, false)
        .unwrap_or_else(|err| panic!("decode labels: {err}"));
    let Response::Labels(decoded) = decoded else {
        panic!("expected labels response")
    };
    assert_eq!(decoded.data, vec!["foo", "bar"]);
    assert_eq!(decoded.headers[0].name, "content-type");

    let series = Response::Series(PrometheusSeriesResponse {
        status: "success".to_string(),
        data: vec![HashMap::from([
            ("__name__".to_string(), "series_1".to_string()),
            ("foo".to_string(), "bar".to_string()),
        ])],
        ..Default::default()
    });
    let (_, body) = encode_labels_series_query_response(&series, "application/json", true)
        .unwrap_or_else(|err| panic!("encode series: {err}"));
    let decoded = decode_labels_series_query_response(200, &headers(JSON_MIME_TYPE), &body, true)
        .unwrap_or_else(|err| panic!("decode series: {err}"));
    let Response::Series(decoded) = decoded else {
        panic!("expected series response")
    };
    assert_eq!(decoded.data[0]["__name__"], "series_1");
}

// Upstream: pkg/frontend/querymiddleware/codec_json_test.go::TestCodec_JSONEncoding_Metrics
#[test]
fn test_codec_json_encoding_metrics() {
    let matrix_response = matrix(vec![
        stream(&[("foo", "bar")], &[(1_000, 100.0), (2_000, 200.0)]),
        stream(&[("bar", "baz")], &[(1_000, 101.0), (2_000, 201.0)]),
    ]);
    let (_, body) =
        encode_metrics_query_response(&Response::Prometheus(matrix_response), "application/json")
            .unwrap_or_else(|err| panic!("encode matrix: {err}"));
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    assert_eq!(value["data"]["resultType"], "matrix");
    assert_eq!(
        value["data"]["result"],
        serde_json::json!([
            {"metric": {"foo": "bar"}, "values": [[1, "100"], [2, "200"]]},
            {"metric": {"bar": "baz"}, "values": [[1, "101"], [2, "201"]]}
        ])
    );
    let histogram = FloatHistogram {
        count: 9001.0,
        sum: 789.1,
        schema: 3,
        zero_threshold: 1.23,
        zero_count: 456.0,
        ..Default::default()
    };
    let response = matrix(vec![SampleStream {
        labels: vec![LabelAdapter {
            name: "foo".to_string(),
            value: "bar".to_string(),
        }],
        samples: vec![],
        histograms: vec![FloatHistogramPair {
            histogram: Some(histogram),
            timestamp_ms: 1_234,
        }],
    }]);
    let (_, body) =
        encode_metrics_query_response(&Response::Prometheus(response), "application/json")
            .unwrap_or_else(|err| panic!("encode: {err}"));
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    assert_eq!(value["data"]["resultType"], "matrix");
    assert_eq!(value["data"]["result"][0]["metric"]["foo"], "bar");
    assert_eq!(value["data"]["result"][0]["histograms"][0][0], 1.234);

    let scalar = PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "scalar".to_string(),
            result: vec![stream(&[], &[(1_000, 200.0)])],
        }),
        ..Default::default()
    };
    let (_, body) =
        encode_metrics_query_response(&Response::Prometheus(scalar), "application/json")
            .unwrap_or_else(|err| panic!("encode: {err}"));
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    assert_eq!(value["data"]["result"], serde_json::json!([1, "200"]));
}

// Upstream: pkg/frontend/querymiddleware/codec_json_test.go::TestCodec_JSONEncoding_Labels
#[test]
fn test_codec_json_encoding_labels() {
    let response = Response::Labels(PrometheusLabelsResponse {
        status: "success".to_string(),
        data: vec!["foo".to_string(), "bar".to_string()],
        ..Default::default()
    });
    let (_, body) = encode_labels_series_query_response(&response, "application/json", false)
        .unwrap_or_else(|err| panic!("encode: {err}"));
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    assert_eq!(
        value,
        serde_json::json!({"status":"success","data":["foo","bar"]})
    );
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_DecodeResponse_Errors
#[test]
fn test_codec_decode_response_errors() {
    for (status, error_type, body) in [
        (500, "internal", "something failed"),
        (429, "too_many_requests", "something failed"),
        (413, "too_large_entry", "something failed"),
        (503, "unavailable", "something failed"),
    ] {
        let err = decode_metrics_query_response(status, &headers(""), body.as_bytes())
            .err()
            .unwrap_or_else(|| panic!("expected error for {status}"));
        let api =
            err.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::BadData);
        assert_eq!(api.error_type.as_str(), error_type);
        assert_eq!(api.status_code(), status);
    }

    let body = br#"{"status":"error","errorType":"bad_data","error":"failed"}"#;
    let err = decode_metrics_query_response(400, &headers(JSON_MIME_TYPE), body)
        .err()
        .unwrap_or_else(|| panic!("expected API error"));
    let api =
        err.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal);
    assert_eq!(
        api.error_type,
        mimir_frontend::querymiddleware::roundtrip::APIErrorType::BadData
    );
    assert_eq!(api.message, "failed");
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_DecodeResponse_ContentTypeHandling
#[test]
fn test_codec_decode_response_content_type_handling() {
    let response = decode_metrics_query_response(
        200,
        &headers(JSON_MIME_TYPE),
        br#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#,
    )
    .unwrap_or_else(|err| panic!("json decode: {err}"));
    assert!(matches!(response, Response::Prometheus(_)));

    let proto = encode_metrics_query_response(
        &Response::Prometheus(PrometheusResponse {
            status: "success".to_string(),
            data: Some(PrometheusData {
                result_type: "matrix".to_string(),
                result: vec![],
            }),
            ..Default::default()
        }),
        mimir_frontend::querymiddleware::codec_protobuf::PROTOBUF_CONTENT_TYPE,
    )
    .unwrap_or_else(|err| panic!("protobuf encode: {err}"));
    assert_eq!(
        proto.0,
        mimir_frontend::querymiddleware::codec_protobuf::PROTOBUF_CONTENT_TYPE
    );

    for content_type in ["", "text/plain", "application/json; charset=utf-8"] {
        let err = decode_metrics_query_response(200, &headers(content_type), b"{}")
            .err()
            .unwrap_or_else(|| panic!("expected content type error for {content_type}"));
        assert!(err
            .into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal)
            .message
            .contains("unknown response content type"));
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestMergeAPIResponses
#[test]
fn test_merge_api_responses() {
    let first = Response::Prometheus(matrix(vec![stream(&[("a", "b")], &[(1_000, 1.0)])]));
    let second = Response::Prometheus(matrix(vec![stream(&[("a", "b")], &[(2_000, 2.0)])]));
    let merged = merge_response(&[first, second]).unwrap_or_else(|err| panic!("merge: {err}"));
    let Response::Prometheus(merged) = merged else {
        panic!("expected prometheus response")
    };
    let result = &merged.data.unwrap_or_default().result;
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].samples.len(), 2);
    assert!(merged.warnings.is_empty());

    let empty = merge_response(&[]).unwrap_or_else(|err| panic!("empty merge: {err}"));
    assert_eq!(
        empty
            .get_prometheus_response()
            .and_then(|r| r.data.as_ref())
            .map(|d| d.result.len()),
        Some(0)
    );
    assert!(merge_response(&[Response::Prometheus(PrometheusResponse {
        status: "error".to_string(),
        ..Default::default()
    })])
    .is_err());
    assert!(merge_response(&[Response::Prometheus(PrometheusResponse {
        status: "success".to_string(),
        data: None,
        ..Default::default()
    })])
    .is_err());
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_MatrixMerge_SeriesSortingShouldBeConsistentWithEngine
#[test]
fn test_codec_matrix_merge_series_sorting_should_be_consistent_with_engine() {
    let mk = |ts: i64, value: f64, labels: &[(&str, &str)]| {
        Response::Prometheus(matrix(vec![stream(labels, &[(ts, value)])]))
    };
    let merged = merge_response(&[
        mk(2000, 2.0, &[("a", "b"), ("c", "d")]),
        mk(1000, 1.0, &[("c", "d"), ("a", "b")]),
        mk(3000, 3.0, &[("a", "b"), ("c", "d")]),
    ])
    .unwrap_or_else(|err| panic!("merge: {err}"));
    let Response::Prometheus(merged) = merged else {
        panic!("expected prometheus response")
    };
    let result = &merged.data.unwrap_or_default().result;
    assert_eq!(result.len(), 2);
    assert_eq!(
        result
            .iter()
            .map(|stream| {
                stream
                    .samples
                    .iter()
                    .map(|sample| sample.timestamp_ms)
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>(),
        vec![vec![2000, 3000], vec![1000]]
    );
}

// Upstream: pkg/frontend/querymiddleware/response_parsing_edge_cases_test.go::TestCodec_ResponseParsingEdgeCases
#[test]
fn test_codec_response_parsing_edge_cases() {
    for body in [
        br#"{"someField":"someValue","anotherField":123,"nested":{"key":"value"}}"#.as_slice(),
        br#"{}"#.as_slice(),
        br#"{"status":"success","data":null}"#.as_slice(),
        "{\"message\":\"こんにちは世界\",\"emoji\":\"🚀🔥💻\"}".as_bytes(),
    ] {
        for status in [200, 404, 500, 503] {
            let decoded = decode_metrics_query_response(status, &headers(JSON_MIME_TYPE), body)
                .unwrap_or_else(|err| panic!("decode: {err}"));
            let Response::Prometheus(decoded) = decoded else {
                panic!("expected prometheus response")
            };
            assert!(decoded.data.is_none());
        }
    }

    for (body, expected) in [
        (br#"["item1", "item2"]"#.as_slice(), "expected JSON object"),
        (br#""just a string""#.as_slice(), "expected JSON object"),
        (br#"42"#.as_slice(), "expected JSON object"),
        (
            br#"{"status":"success","data":{"resultType":"matrix""#.as_slice(),
            "EOF",
        ),
    ] {
        let err = decode_metrics_query_response(200, &headers(JSON_MIME_TYPE), body)
            .err()
            .unwrap_or_else(|| panic!("expected parse error"));
        let message = err
            .into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::Internal)
            .message;
        assert!(message.contains("error decoding response"), "{message}");
        assert!(
            message.to_lowercase().contains(&expected.to_lowercase()),
            "{message}"
        );
    }

    for (content_type, body) in [
        (
            "text/plain",
            br#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#.as_slice(),
        ),
        ("text/html", b"<html></html>".as_slice()),
        ("application/xml", b"<?xml version=\"1.0\"?>".as_slice()),
        ("application/vnd.api+json", b"{}".as_slice()),
        ("application/json; charset=utf-8", b"{}".as_slice()),
        ("", b"{}".as_slice()),
    ] {
        assert!(decode_metrics_query_response(200, &headers(content_type), body).is_err());
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_DecodeEncode_Stats
#[test]
fn test_codec_decode_encode_stats() {
    let response = PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: vec![],
        }),
        warnings: vec!["warning".to_string()],
        infos: vec!["info".to_string()],
        ..Default::default()
    };
    let (_, body) =
        encode_metrics_query_response(&Response::Prometheus(response.clone()), "application/json")
            .unwrap_or_else(|err| panic!("encode: {err}"));
    let decoded = decode_metrics_query_response(200, &headers(JSON_MIME_TYPE), &body)
        .unwrap_or_else(|err| panic!("decode: {err}"));
    let Response::Prometheus(decoded) = decoded else {
        panic!("expected prometheus response")
    };
    assert_eq!(decoded.warnings, response.warnings);
    assert_eq!(decoded.infos, response.infos);
}

#[test]
fn test_empty_response_defaults() {
    let response = new_empty_prometheus_response();
    let response = response
        .get_prometheus_response()
        .unwrap_or_else(|| panic!("missing response"));
    assert_eq!(response.status, "success");
    assert_eq!(
        response.data.as_ref().map(|data| data.result_type.as_str()),
        Some("matrix")
    );
}
