#![allow(clippy::unwrap_used)]
//! Tests ported from codec_protobuf_test.go.

use mimir_frontend::querymiddleware::codec_protobuf::PROTOBUF_CONTENT_TYPE;
use mimir_frontend::querymiddleware::roundtrip::{APIErrorType, Response};
use mimir_proto::compat::{CounterResetHint, LabelAdapter};
use mimir_proto::cortexpb::{
    query_response, BucketSpan, FloatHistogram, FloatHistogramPair, FloatSample, MatrixData,
    MatrixSeries, QueryResponse, QueryStatus, ScalarData, StringData, VectorData, VectorHistogram,
    VectorSample,
};
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};
use prost::Message as _;

fn histogram(count: f64, zero_count: f64) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: CounterResetHint::GaugeType as i32 as u32,
        schema: 3,
        zero_threshold: 1.23,
        zero_count,
        count,
        sum: 789.1,
        positive_spans: vec![
            BucketSpan {
                offset: 4,
                length: 1,
            },
            BucketSpan {
                offset: 3,
                length: 2,
            },
        ],
        negative_spans: vec![
            BucketSpan {
                offset: 7,
                length: 3,
            },
            BucketSpan {
                offset: 9,
                length: 1,
            },
        ],
        positive_buckets: vec![100.0, 200.0, 300.0],
        negative_buckets: vec![400.0, 500.0, 600.0, 700.0],
        custom_values: Vec::new(),
    }
}

fn labels(pairs: &[(&str, &str)]) -> Vec<LabelAdapter> {
    pairs
        .iter()
        .map(|(name, value)| LabelAdapter {
            name: name.to_string(),
            value: value.to_string(),
        })
        .collect()
}

fn metric_labels(labels: &[(&str, &str)]) -> Vec<String> {
    labels
        .iter()
        .flat_map(|(name, value)| [name.to_string(), value.to_string()])
        .collect()
}

fn sample(timestamp_ms: i64, value: f64) -> FloatSample {
    FloatSample {
        value,
        timestamp_ms,
    }
}

fn stream(labels: &[(&str, &str)], samples: Vec<FloatSample>) -> SampleStream {
    SampleStream {
        labels: self::labels(labels),
        samples,
        histograms: Vec::new(),
    }
}

fn hist_stream(
    labels: &[(&str, &str)],
    histogram: FloatHistogram,
    timestamp_ms: i64,
) -> SampleStream {
    SampleStream {
        labels: self::labels(labels),
        samples: Vec::new(),
        histograms: vec![FloatHistogramPair {
            histogram: Some(histogram),
            timestamp_ms,
        }],
    }
}

fn vector_data(streams: Vec<SampleStream>) -> PrometheusData {
    PrometheusData {
        result_type: "vector".to_string(),
        result: streams,
    }
}

fn matrix_data(streams: Vec<SampleStream>) -> PrometheusData {
    PrometheusData {
        result_type: "matrix".to_string(),
        result: streams,
    }
}

fn scalar_data(timestamp_ms: i64, value: f64) -> PrometheusData {
    PrometheusData {
        result_type: "scalar".to_string(),
        result: vec![stream(&[], vec![sample(timestamp_ms, value)])],
    }
}

fn string_data(timestamp_ms: i64, value: &str) -> PrometheusData {
    PrometheusData {
        result_type: "string".to_string(),
        result: vec![stream(&[("value", value)], vec![sample(timestamp_ms, 0.0)])],
    }
}

fn response(
    status: &str,
    error_type: &str,
    error: &str,
    data: Option<PrometheusData>,
) -> PrometheusResponse {
    PrometheusResponse {
        status: status.to_string(),
        data,
        error_type: error_type.to_string(),
        error: error.to_string(),
        headers: Vec::new(),
        warnings: Vec::new(),
        infos: Vec::new(),
        node_cost: Vec::new(),
    }
}

fn success(data: PrometheusData) -> PrometheusResponse {
    response("success", "", "", Some(data))
}

fn query_response(data: query_response::Data) -> QueryResponse {
    QueryResponse {
        status: QueryStatus::Success as i32,
        data: Some(data),
        ..Default::default()
    }
}

fn header_map() -> http::HeaderMap {
    let mut headers = http::HeaderMap::new();
    headers.insert(
        "content-type",
        http::HeaderValue::from_static(PROTOBUF_CONTENT_TYPE),
    );
    headers
}

fn with_headers(mut response: PrometheusResponse) -> PrometheusResponse {
    response.headers = vec![mimir_proto::queryrangepb::PrometheusHeader {
        name: "content-type".to_string(),
        values: vec![PROTOBUF_CONTENT_TYPE.to_string()],
    }];
    response
}

struct Scenario {
    name: &'static str,
    payload: QueryResponse,
    response: Option<PrometheusResponse>,
    decode_error: Option<(APIErrorType, &'static str)>,
}

fn scenarios() -> Vec<Scenario> {
    let hist = histogram(9001.0, 456.0);
    let hist2 = histogram(9101.0, 556.0);
    vec![
        Scenario {
            name: "successful string response",
            payload: query_response(query_response::Data::String(StringData {
                value: "foo".to_string(),
                timestamp_ms: 1500,
            })),
            response: Some(with_headers(success(string_data(1500, "foo")))),
            decode_error: None,
        },
        Scenario {
            name: "successful scalar response",
            payload: query_response(query_response::Data::Scalar(ScalarData {
                value: 200.0,
                timestamp_ms: 1000,
            })),
            response: Some(with_headers(success(scalar_data(1000, 200.0)))),
            decode_error: None,
        },
        Scenario {
            name: "successful empty vector response",
            payload: query_response(query_response::Data::Vector(VectorData {
                samples: vec![],
                histograms: vec![],
            })),
            response: Some(with_headers(success(vector_data(vec![])))),
            decode_error: None,
        },
        Scenario {
            name: "successful vector response with single series with no labels",
            payload: query_response(query_response::Data::Vector(VectorData {
                samples: vec![VectorSample {
                    metric: vec![],
                    value: 200.0,
                    timestamp_ms: 1000,
                }],
                histograms: vec![],
            })),
            response: Some(with_headers(success(vector_data(vec![stream(
                &[],
                vec![sample(1000, 200.0)]
            )])))),
            decode_error: None,
        },
        Scenario {
            name: "successful vector response with single series with one label",
            payload: query_response(query_response::Data::Vector(VectorData {
                samples: vec![VectorSample {
                    metric: metric_labels(&[("foo", "bar")]),
                    value: 200.0,
                    timestamp_ms: 1000,
                }],
                histograms: vec![],
            })),
            response: Some(with_headers(success(vector_data(vec![stream(
                &[("foo", "bar")],
                vec![sample(1000, 200.0)]
            )])))),
            decode_error: None,
        },
        Scenario {
            name: "successful vector response with single series with many labels",
            payload: query_response(query_response::Data::Vector(VectorData {
                samples: vec![VectorSample {
                    metric: metric_labels(&[("foo", "bar"), ("baz", "blah")]),
                    value: 200.0,
                    timestamp_ms: 1000,
                }],
                histograms: vec![],
            })),
            response: Some(with_headers(success(vector_data(vec![stream(
                &[("foo", "bar"), ("baz", "blah")],
                vec![sample(1000, 200.0)]
            )])))),
            decode_error: None,
        },
        Scenario {
            name: "successful vector response with multiple series",
            payload: query_response(query_response::Data::Vector(VectorData {
                samples: vec![
                    VectorSample {
                        metric: metric_labels(&[("foo", "bar")]),
                        value: 200.0,
                        timestamp_ms: 1000,
                    },
                    VectorSample {
                        metric: metric_labels(&[("bar", "baz")]),
                        value: 201.0,
                        timestamp_ms: 1000,
                    },
                ],
                histograms: vec![],
            })),
            response: Some(with_headers(success(vector_data(vec![
                stream(&[("foo", "bar")], vec![sample(1000, 200.0)]),
                stream(&[("bar", "baz")], vec![sample(1000, 201.0)]),
            ])))),
            decode_error: None,
        },
        Scenario {
            name: "successful vector response with histogram value",
            payload: query_response(query_response::Data::Vector(VectorData {
                samples: vec![],
                histograms: vec![VectorHistogram {
                    metric: metric_labels(&[("name-1", "value-1")]),
                    timestamp_ms: 1234,
                    histogram: Some(hist.clone()),
                }],
            })),
            response: Some(with_headers(success(vector_data(vec![hist_stream(
                &[("name-1", "value-1")],
                hist.clone(),
                1234
            )])))),
            decode_error: None,
        },
        Scenario {
            name: "successful vector response with float and histogram values",
            payload: query_response(query_response::Data::Vector(VectorData {
                samples: vec![VectorSample {
                    metric: metric_labels(&[("foo", "bar")]),
                    value: 200.0,
                    timestamp_ms: 1000,
                }],
                histograms: vec![
                    VectorHistogram {
                        metric: metric_labels(&[("baz", "blah")]),
                        timestamp_ms: 1234,
                        histogram: Some(hist.clone()),
                    },
                    VectorHistogram {
                        metric: metric_labels(&[("baz2", "blah2")]),
                        timestamp_ms: 1234,
                        histogram: Some(hist2.clone()),
                    },
                ],
            })),
            response: Some(with_headers(success(vector_data(vec![
                stream(&[("foo", "bar")], vec![sample(1000, 200.0)]),
                hist_stream(&[("baz", "blah")], hist.clone(), 1234),
                hist_stream(&[("baz2", "blah2")], hist2.clone(), 1234),
            ])))),
            decode_error: None,
        },
        Scenario {
            name: "successful vector response with malformed metric symbols",
            payload: query_response(query_response::Data::Vector(VectorData {
                samples: vec![VectorSample {
                    metric: vec!["foo".to_string()],
                    value: 200.0,
                    timestamp_ms: 1000,
                }],
                histograms: vec![],
            })),
            response: None,
            decode_error: Some((
                APIErrorType::Internal,
                "error decoding response: metric is malformed: expected even number of symbols, but got 1"
            )),
        },
        Scenario {
            name: "successful matrix response with no series",
            payload: query_response(query_response::Data::Matrix(MatrixData { series: vec![] })),
            response: Some(with_headers(success(matrix_data(vec![])))),
            decode_error: None,
        },
        Scenario {
            name: "successful matrix response with single series with no labels and no samples",
            payload: query_response(query_response::Data::Matrix(MatrixData {
                series: vec![MatrixSeries {
                    metric: vec![],
                    samples: vec![],
                    histograms: vec![],
                }],
            })),
            response: Some(with_headers(success(matrix_data(vec![stream(&[], vec![])])))),
            decode_error: None,
        },
        Scenario {
            name: "successful matrix response with single series with one label and no samples",
            payload: query_response(query_response::Data::Matrix(MatrixData {
                series: vec![MatrixSeries {
                    metric: metric_labels(&[("foo", "bar")]),
                    samples: vec![],
                    histograms: vec![],
                }],
            })),
            response: Some(with_headers(success(matrix_data(vec![stream(
                &[("foo", "bar")],
                vec![]
            )])))),
            decode_error: None,
        },
        Scenario {
            name: "successful matrix response with single series with many labels and no samples",
            payload: query_response(query_response::Data::Matrix(MatrixData {
                series: vec![MatrixSeries {
                    metric: metric_labels(&[("foo", "bar"), ("baz", "blah")]),
                    samples: vec![],
                    histograms: vec![],
                }],
            })),
            response: Some(with_headers(success(matrix_data(vec![stream(
                &[("foo", "bar"), ("baz", "blah")],
                vec![]
            )])))),
            decode_error: None,
        },
        Scenario {
            name: "successful matrix response with single series with one sample",
            payload: query_response(query_response::Data::Matrix(MatrixData {
                series: vec![MatrixSeries {
                    metric: metric_labels(&[("foo", "bar"), ("baz", "blah")]),
                    samples: vec![sample(1000, 100.0)],
                    histograms: vec![],
                }],
            })),
            response: Some(with_headers(success(matrix_data(vec![stream(
                &[("foo", "bar"), ("baz", "blah")],
                vec![sample(1000, 100.0)]
            )])))),
            decode_error: None,
        },
        Scenario {
            name: "successful matrix response with single series with many samples",
            payload: query_response(query_response::Data::Matrix(MatrixData {
                series: vec![MatrixSeries {
                    metric: metric_labels(&[("foo", "bar"), ("baz", "blah")]),
                    samples: vec![sample(1000, 100.0), sample(1001, 101.0)],
                    histograms: vec![],
                }],
            })),
            response: Some(with_headers(success(matrix_data(vec![stream(
                &[("foo", "bar"), ("baz", "blah")],
                vec![sample(1000, 100.0), sample(1001, 101.0)]
            )])))),
            decode_error: None,
        },
        Scenario {
            name: "successful matrix response with multiple series",
            payload: query_response(query_response::Data::Matrix(MatrixData {
                series: vec![
                    MatrixSeries {
                        metric: metric_labels(&[("foo", "bar")]),
                        samples: vec![sample(1000, 100.0), sample(2000, 200.0)],
                        histograms: vec![],
                    },
                    MatrixSeries {
                        metric: metric_labels(&[("bar", "baz")]),
                        samples: vec![sample(1000, 101.0), sample(2000, 201.0)],
                        histograms: vec![],
                    },
                ],
            })),
            response: Some(with_headers(success(matrix_data(vec![
                stream(
                    &[("foo", "bar")],
                    vec![sample(1000, 100.0), sample(2000, 200.0)]
                ),
                stream(
                    &[("bar", "baz")],
                    vec![sample(1000, 101.0), sample(2000, 201.0)]
                ),
            ])))),
            decode_error: None,
        },
        Scenario {
            name: "successful matrix response with histogram value",
            payload: query_response(query_response::Data::Matrix(MatrixData {
                series: vec![MatrixSeries {
                    metric: metric_labels(&[("name-1", "value-1"), ("name-2", "value-2")]),
                    samples: vec![],
                    histograms: vec![FloatHistogramPair {
                        histogram: Some(hist.clone()),
                        timestamp_ms: 1234,
                    }],
                }],
            })),
            response: Some(with_headers(success(matrix_data(vec![hist_stream(
                &[("name-1", "value-1"), ("name-2", "value-2")],
                hist.clone(),
                1234
            )])))),
            decode_error: None,
        },
        Scenario {
            name: "successful matrix response with float and histogram values",
            payload: query_response(query_response::Data::Matrix(MatrixData {
                series: vec![MatrixSeries {
                    metric: metric_labels(&[("name-1", "value-1"), ("name-2", "value-2")]),
                    samples: vec![sample(1000, 200.0)],
                    histograms: vec![FloatHistogramPair {
                        histogram: Some(hist.clone()),
                        timestamp_ms: 1234,
                    }],
                }],
            })),
            response: Some(with_headers(success(matrix_data(vec![SampleStream {
                labels: self::labels(&[("name-1", "value-1"), ("name-2", "value-2")]),
                samples: vec![sample(1000, 200.0)],
                histograms: vec![FloatHistogramPair {
                    histogram: Some(hist.clone()),
                    timestamp_ms: 1234,
                }],
            }])))),
            decode_error: None,
        },
        Scenario {
            name: "successful matrix response with malformed metric symbols",
            payload: query_response(query_response::Data::Matrix(MatrixData {
                series: vec![MatrixSeries {
                    metric: vec!["foo".to_string()],
                    samples: vec![sample(1000, 100.0), sample(2000, 200.0)],
                    histograms: vec![],
                }],
            })),
            response: None,
            decode_error: Some((
                APIErrorType::Internal,
                "error decoding response: metric is malformed: expected even number of symbols, but got 1"
            )),
        },
        Scenario {
            name: "successful empty matrix response",
            payload: query_response(query_response::Data::Matrix(MatrixData { series: vec![] })),
            response: Some(with_headers(success(matrix_data(vec![])))),
            decode_error: None,
        },
        Scenario {
            name: "error response",
            payload: QueryResponse {
                status: QueryStatus::Error as i32,
                error_type: 6,
                error: "failed".to_string(),
                ..Default::default()
            },
            response: Some(with_headers(response("error", "unavailable", "failed", None))),
            decode_error: Some((APIErrorType::Unavailable, "failed")),
        },
    ]
}

// Upstream: pkg/frontend/querymiddleware/codec_protobuf_test.go::TestProtobufFormat_DecodeResponse
#[test]
fn test_protobuf_format_decode_response() {
    for scenario in scenarios() {
        let body = scenario.payload.encode_to_vec();
        let decoded = mimir_frontend::querymiddleware::codec::decode_metrics_query_response(
            200,
            &header_map(),
            &body,
        );
        match (&scenario.response, scenario.decode_error) {
            (Some(expected), None) => {
                let actual = decoded.unwrap_or_else(|err| panic!("{}: {err}", scenario.name));
                let Response::Prometheus(actual) = actual else {
                    panic!("{}: expected prometheus response", scenario.name)
                };
                assert_eq!(&actual, expected, "{}", scenario.name);
            }
            (_, Some((expected_type, expected_message))) => {
                let err = decoded
                    .err()
                    .unwrap_or_else(|| panic!("{}: expected error", scenario.name));
                let api = err.into_api_error(APIErrorType::Internal);
                assert_eq!(api.error_type, expected_type, "{}", scenario.name);
                assert_eq!(api.message, expected_message, "{}", scenario.name);
            }
            (None, None) => unreachable!(),
        }
    }
}
// Upstream: pkg/frontend/querymiddleware/codec_protobuf_test.go::TestProtobufFormat_EncodeResponse
#[test]
fn test_protobuf_format_encode_response() {
    for scenario in scenarios() {
        let Some(response) = scenario.response else {
            continue;
        };
        let expected_body = scenario.payload.encode_to_vec();
        let (content_type, body) =
            mimir_frontend::querymiddleware::codec::encode_metrics_query_response(
                &Response::Prometheus(response),
                PROTOBUF_CONTENT_TYPE,
            )
            .unwrap_or_else(|err| panic!("{}: {err}", scenario.name));
        assert_eq!(content_type, PROTOBUF_CONTENT_TYPE, "{}", scenario.name);
        assert_eq!(body.len(), expected_body.len(), "{}", scenario.name);
        let actual = QueryResponse::decode(body.as_slice())
            .unwrap_or_else(|err| panic!("{}: {err}", scenario.name));
        assert_eq!(actual, scenario.payload, "{}", scenario.name);
    }
}
