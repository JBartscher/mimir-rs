#![allow(clippy::unwrap_used)]
//! Ports github.com/grafana/mimir/pkg/frontend/transport/handler_test.go.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::header::{HeaderMap, HeaderValue, CONTENT_TYPE};
use http::{Request, StatusCode};
use mimir_common::logging::{LogLevel, Logger};
use mimir_frontend::transport::{
    write_error, ApiError, ApiErrorType, BoxError, ContextError, Handler, HandlerConfig,
    HandlerResponse, RoundTripper, TenantIds, RESPONSE_QUERY_STATS_HEADER_NAME,
    SERVICE_TIMING_HEADER_NAME, STATUS_CLIENT_CLOSED_REQUEST,
};
use mimir_proto::httpgrpcpb;
use prometheus::Registry;

#[derive(Clone, Default)]
struct TestLogger {
    inner: Arc<Mutex<TestLoggerInner>>,
}

#[derive(Default)]
struct TestLoggerInner {
    messages: Vec<Vec<(String, String)>>,
}

impl TestLogger {
    fn messages(&self) -> Vec<Vec<(String, String)>> {
        self.inner.lock().unwrap().messages.clone()
    }
    fn map(&self) -> Vec<BTreeMap<String, String>> {
        self.messages()
            .into_iter()
            .map(|kvs| kvs.into_iter().collect())
            .collect()
    }
}

impl Logger for TestLogger {
    fn log(&self, _level: LogLevel, kvs: &[(&str, &str)]) {
        let mut entry = Vec::new();
        for (k, v) in kvs {
            entry.push(((*k).to_string(), (*v).to_string()));
        }
        self.inner.lock().unwrap().messages.push(entry);
    }
}

struct RoundTripperFunc<F>(F);

impl<F> RoundTripper for RoundTripperFunc<F>
where
    F: Fn(Request<Vec<u8>>) -> Result<HandlerResponse, BoxError> + Send + Sync,
{
    fn round_trip(&self, request: Request<Vec<u8>>) -> Result<HandlerResponse, BoxError> {
        (self.0)(request)
    }
}

fn ok_response() -> HandlerResponse {
    let mut response = HandlerResponse::new(StatusCode::OK, b"{}".to_vec());
    response
        .headers
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response.content_length = 0;
    response
}

fn request(method: &str, uri: &str) -> Request<Vec<u8>> {
    Request::builder()
        .method(method)
        .uri(uri)
        .body(Vec::new())
        .unwrap()
}

fn with_tenant<B>(mut request: Request<B>, tenant: &str) -> Request<B> {
    request
        .extensions_mut()
        .insert(TenantIds(vec![tenant.to_string()]));
    request
}

fn params_map(params: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    params
        .iter()
        .map(|(k, values)| {
            (
                (*k).to_string(),
                values.iter().map(|v| (*v).to_string()).collect(),
            )
        })
        .collect()
}

// Upstream: pkg/frontend/transport/handler_test.go::TestWriteError
#[test]
fn test_write_error() {
    let cases: Vec<(u16, BoxError)> = vec![
        (500, Box::new(std::io::Error::other("unknown"))),
        (504, Box::new(ContextError::DeadlineExceeded)),
        (
            504,
            Box::new(WrappedError(
                "an error occurred".to_string(),
                Box::new(ContextError::DeadlineExceeded),
            )),
        ),
        (
            STATUS_CLIENT_CLOSED_REQUEST,
            Box::new(ContextError::Canceled),
        ),
        (
            STATUS_CLIENT_CLOSED_REQUEST,
            Box::new(WrappedError(
                "an error occurred".to_string(),
                Box::new(ContextError::Canceled),
            )),
        ),
        (400, httpgrpc_error(400, "")),
        (
            400,
            Box::new(WrappedError(
                "an error occurred".to_string(),
                httpgrpc_error(400, ""),
            )),
        ),
        (400, Box::new(ApiError::new(ApiErrorType::BadData, ""))),
        (
            400,
            Box::new(WrappedError(
                "an error occurred".to_string(),
                Box::new(ApiError::new(ApiErrorType::BadData, "invalid request")),
            )),
        ),
        (404, Box::new(ApiError::new(ApiErrorType::NotFound, ""))),
        (
            404,
            Box::new(WrappedError(
                "an error occurred".to_string(),
                Box::new(ApiError::new(ApiErrorType::NotFound, "invalid request")),
            )),
        ),
    ];
    for (status, err) in cases {
        let response = write_error(err.as_ref());
        assert_eq!(status, response.status().as_u16(), "{}", err);
        assert_eq!(status, response.status().as_u16());
    }
}

#[derive(Debug)]
struct WrappedError(String, BoxError);

impl std::fmt::Display for WrappedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.0, self.1)
    }
}

impl std::error::Error for WrappedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.1.as_ref())
    }
}

fn httpgrpc_error(code: i32, message: &str) -> BoxError {
    let response = httpgrpcpb::HttpResponse {
        code,
        headers: Vec::new(),
        body: message.as_bytes().to_vec().into(),
    };
    Box::new(mimir_proto::grpcutilpb::status_with_http_response(
        &response, message,
    ))
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_ServeHTTP
#[test]
fn test_handler_serve_http() {
    struct Case {
        name: &'static str,
        cfg: HandlerConfig,
        request: Request<Vec<u8>>,
        downstream: Result<HandlerResponse, BoxError>,
        status: u16,
        params: BTreeMap<String, Vec<String>>,
        metrics: usize,
        header_check: fn(&HeaderMap),
    }
    let form_request = |method: &str, uri: &str, body: &str| {
        let mut req = request(method, uri);
        *req.body_mut() = body.as_bytes().to_vec();
        req.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        req
    };
    let mut remote_read_body = Vec::new();
    {
        use prost::Message;
        let req = RemoteReadReq {
            queries: vec![
                RemoteReadQ {
                    start_timestamp_ms: 0,
                    end_timestamp_ms: 42,
                    matchers: vec![
                        RemoteReadM {
                            r#type: 0,
                            name: "__name__".into(),
                            value: "some_metric".into(),
                        },
                        RemoteReadM {
                            r#type: 2,
                            name: "foo".into(),
                            value: ".*bar.*".into(),
                        },
                    ],
                    hints: None,
                },
                RemoteReadQ {
                    start_timestamp_ms: 10,
                    end_timestamp_ms: 20,
                    matchers: vec![RemoteReadM {
                        r#type: 0,
                        name: "__name__".into(),
                        value: "up".into(),
                    }],
                    hints: Some(RemoteReadH {
                        step_ms: 1000,
                        func: String::new(),
                        start_ms: 0,
                        end_ms: 0,
                        grouping: vec![],
                        by: false,
                        range_ms: 0,
                    }),
                },
            ],
        };
        req.encode(&mut remote_read_body).unwrap();
    }
    let remote_read_compressed = snap::raw::Encoder::new()
        .compress_vec(&remote_read_body)
        .unwrap();
    let mut remote_read_request = request("GET", "/api/v1/read");
    remote_read_request.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-protobuf"),
    );
    remote_read_request
        .headers_mut()
        .insert("Content-Encoding", HeaderValue::from_static("snappy"));
    *remote_read_request.body_mut() = remote_read_compressed;

    let check_default = |_: &HeaderMap| {};
    let check_querier_stats = |headers: &HeaderMap| {
        let value = headers
            .get(SERVICE_TIMING_HEADER_NAME)
            .unwrap()
            .to_str()
            .unwrap();
        for expected in [
            "querier_wall_time;dur=0",
            "response_time;dur=",
            "bytes_processed;val=0",
            "samples_processed;val=0",
            "equivalent_samples_read;val=0",
        ] {
            assert!(value.contains(expected), "{value}");
        }
        assert!(!value.contains("physical_samples_read"));
        assert!(!value.contains("root_query_id"));
    };
    let check_all_stats = |headers: &HeaderMap| {
        let value = headers
            .get(SERVICE_TIMING_HEADER_NAME)
            .unwrap()
            .to_str()
            .unwrap();
        for expected in [
            "encode_time_seconds;dur=0",
            "estimated_series_count;val=0",
            "fetched_chunk_bytes;val=0",
            "fetched_chunks_count;val=0",
            "fetched_index_bytes;val=0",
            "fetched_series_count;val=0",
            "query_wall_time_seconds;dur=0",
            "queue_time_seconds;dur=0",
            "response_size_bytes;val=0",
            "response_time;dur=",
            "results_cache_hit_bytes;val=0",
            "results_cache_miss_bytes;val=0",
            "sharded_queries;val=0",
            "split_queries;val=0",
            "remote_execution_request_count;val=0",
            "physical_samples_read;val=0",
        ] {
            assert!(value.contains(expected), "{value}");
        }
        let re = regex::Regex::new("root_query_id;val=[0-9a-f-]{36}").unwrap();
        assert!(re.is_match(value), "{value}");
    };
    let cases = vec![
        Case {
            name: "stats enabled POST",
            cfg: HandlerConfig {
                query_stats_enabled: true,
                max_body_size: 1024,
                ..HandlerConfig::default()
            },
            request: form_request(
                "POST",
                "/api/v1/query",
                "query=some_metric&time=42&lookback_delta=600",
            ),
            downstream: Ok(ok_response()),
            status: 200,
            params: params_map(&[
                ("query", &["some_metric"]),
                ("time", &["42"]),
                ("lookback_delta", &["600"]),
            ]),
            metrics: 8,
            header_check: check_default,
        },
        Case {
            name: "stats enabled GET",
            cfg: HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            request: request(
                "GET",
                "/api/v1/query?query=some_metric&time=42&lookback_delta=600",
            ),
            downstream: Ok(ok_response()),
            status: 200,
            params: params_map(&[
                ("query", &["some_metric"]),
                ("time", &["42"]),
                ("lookback_delta", &["600"]),
            ]),
            metrics: 8,
            header_check: check_default,
        },
        Case {
            name: "stats enabled GET without params",
            cfg: HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            request: request("GET", "/api/v1/query"),
            downstream: Ok(ok_response()),
            status: 200,
            params: BTreeMap::new(),
            metrics: 8,
            header_check: check_default,
        },
        Case {
            name: "stats disabled GET",
            cfg: HandlerConfig {
                query_stats_enabled: false,
                ..HandlerConfig::default()
            },
            request: request("GET", "/api/v1/query?query=some_metric&time=42"),
            downstream: Ok(ok_response()),
            status: 200,
            params: params_map(&[("query", &["some_metric"]), ("time", &["42"])]),
            metrics: 0,
            header_check: check_default,
        },
        Case {
            name: "remote read snappy",
            cfg: HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            request: remote_read_request,
            downstream: Ok(ok_response()),
            status: 200,
            params: params_map(&[
                (
                    "matchers_0",
                    &["{__name__=\"some_metric\",foo=~\".*bar.*\"}"],
                ),
                ("start_0", &["0"]),
                ("end_0", &["42"]),
                ("matchers_1", &["{__name__=\"up\"}"]),
                ("start_1", &["10"]),
                ("end_1", &["20"]),
                ("hints_1", &["{\"step_ms\":1000}"]),
            ]),
            metrics: 8,
            header_check: check_default,
        },
        Case {
            name: "downstream apierror",
            cfg: HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            request: request("GET", "/api/v1/query?query=some_metric&time=42"),
            downstream: Err(Box::new(ApiError::new(
                ApiErrorType::BadData,
                "invalid request",
            ))),
            status: 400,
            params: params_map(&[("query", &["some_metric"]), ("time", &["42"])]),
            metrics: 8,
            header_check: check_default,
        },
        Case {
            name: "downstream grpc error",
            cfg: HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            request: request("GET", "/api/v1/query?query=some_metric&time=42"),
            downstream: Err(httpgrpc_error(400, "invalid request")),
            status: 400,
            params: params_map(&[("query", &["some_metric"]), ("time", &["42"])]),
            metrics: 8,
            header_check: check_default,
        },
        Case {
            name: "downstream generic error",
            cfg: HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            request: request("GET", "/api/v1/query?query=some_metric&time=42"),
            downstream: Err(Box::new(std::io::Error::other(
                "something unexpected happened",
            ))),
            status: 500,
            params: params_map(&[("query", &["some_metric"]), ("time", &["42"])]),
            metrics: 8,
            header_check: check_default,
        },
        Case {
            name: "Server-Timing",
            cfg: HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            request: form_request("POST", "/api/v1/query", "query=some_metric&time=42"),
            downstream: Ok(ok_response()),
            status: 200,
            params: params_map(&[("query", &["some_metric"]), ("time", &["42"])]),
            metrics: 8,
            header_check: check_querier_stats,
        },
        Case {
            name: "Server-Timing all",
            cfg: HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            request: {
                let mut req = form_request("POST", "/api/v1/query", "query=some_metric&time=42");
                req.headers_mut().insert(
                    RESPONSE_QUERY_STATS_HEADER_NAME,
                    HeaderValue::from_static("true"),
                );
                req
            },
            downstream: Ok(ok_response()),
            status: 200,
            params: params_map(&[("query", &["some_metric"]), ("time", &["42"])]),
            metrics: 8,
            header_check: check_all_stats,
        },
        Case {
            name: "Server-Timing all stats disabled",
            cfg: HandlerConfig {
                query_stats_enabled: false,
                ..HandlerConfig::default()
            },
            request: {
                let mut req = form_request("POST", "/api/v1/query", "query=some_metric&time=42");
                req.headers_mut().insert(
                    RESPONSE_QUERY_STATS_HEADER_NAME,
                    HeaderValue::from_static("1"),
                );
                req
            },
            downstream: Ok(ok_response()),
            status: 200,
            params: params_map(&[("query", &["some_metric"]), ("time", &["42"])]),
            metrics: 0,
            header_check: check_all_stats,
        },
    ];
    for case in cases {
        let mut req = with_tenant(case.request, "12345");
        req.extensions_mut()
            .insert(mimir_frontend::transport::RouteName(
                "the_test_route".into(),
            ));
        let observed = Arc::new(Mutex::new(None));
        let observed2 = observed.clone();
        let downstream = Arc::new(Mutex::new(Some(case.downstream)));
        let rt = RoundTripperFunc(move |req: Request<Vec<u8>>| {
            *observed2.lock().unwrap() = Some(req);
            match downstream.lock().unwrap().take() {
                Some(result) => result,
                None => Ok(ok_response()),
            }
        });
        let registry = Registry::new();
        let logger = TestLogger::default();
        let handler = Handler::new(
            case.cfg.clone(),
            Arc::new(rt),
            Arc::new(logger.clone()),
            Some(&registry),
        );
        let response = handler.serve_http(req);
        assert_eq!(case.status, response.status().as_u16(), "{}", case.name);
        let observed = observed.lock().unwrap().take().unwrap();
        if observed
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            != Some("application/x-protobuf")
        {
            let mut parsed = BTreeMap::new();
            let form = parse_form_for_test(&observed);
            parsed.extend(form);
            assert_eq!(case.params, parsed, "{}", case.name);
        }
        let count = gather_count(&registry);
        assert_eq!(case.metrics, count, "{}", case.name);
        (case.header_check)(response.headers());
        let messages = logger.map();
        if case.cfg.query_stats_enabled {
            assert_eq!(1, messages.len(), "{}", case.name);
            let msg = &messages[0];
            assert_eq!("query stats", msg["msg"].as_str());
            assert_eq!("query-frontend", msg["component"].as_str());
            assert_eq!(case.status.to_string(), msg["status_code"].as_str());
            assert_eq!("12345", msg["user"].as_str());
            assert_eq!(case.status.to_string(), msg["status_code"]);
            assert_eq!(
                if (200..300).contains(&case.status) {
                    "success"
                } else {
                    "failed"
                },
                msg["status"]
            );
            for key in [
                "response_time",
                "query_wall_time_seconds",
                "fetched_series_count",
                "fetched_chunk_bytes",
                "fetched_chunks_count",
                "fetched_index_bytes",
                "queue_time_seconds",
                "root_query_id",
                "retries",
                "equivalent_samples_read",
                "physical_samples_read",
            ] {
                assert!(msg.contains_key(key), "{} missing {key}", case.name);
            }
            for (key, values) in &case.params {
                assert_eq!(values[0], msg[&format!("param_{key}")]);
            }
        } else {
            assert!(messages.is_empty(), "{}", case.name);
        }
    }
}

fn parse_form_for_test(request: &Request<Vec<u8>>) -> BTreeMap<String, Vec<String>> {
    let mut out = BTreeMap::new();
    if let Some(query) = request.uri().query() {
        parse_pairs(query.as_bytes(), &mut out);
    }
    let is_form = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/x-www-form-urlencoded"));
    if is_form {
        parse_pairs(request.body(), &mut out);
    }
    out
}

fn parse_pairs(input: &[u8], out: &mut BTreeMap<String, Vec<String>>) {
    for (key, value) in url::form_urlencoded::parse(input) {
        out.entry(key.into_owned())
            .or_default()
            .push(value.into_owned());
    }
}

fn gather_count(registry: &Registry) -> usize {
    let names = [
        "cortex_query_seconds_total",
        "cortex_query_fetched_series_total",
        "cortex_query_fetched_chunk_bytes_total",
        "cortex_query_fetched_chunks_total",
        "cortex_query_fetched_index_bytes_total",
        "cortex_query_samples_processed_total",
        "cortex_query_physical_samples_read_total",
        "cortex_query_equivalent_samples_read_total",
    ];
    registry
        .gather()
        .iter()
        .filter(|family| names.contains(&family.get_name()))
        .map(|family| family.get_metric().len())
        .sum()
}

#[derive(Clone, PartialEq, prost::Message)]
struct RemoteReadReq {
    #[prost(message, repeated, tag = "1")]
    queries: Vec<RemoteReadQ>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct RemoteReadQ {
    #[prost(int64, tag = "1")]
    start_timestamp_ms: i64,
    #[prost(int64, tag = "2")]
    end_timestamp_ms: i64,
    #[prost(message, repeated, tag = "3")]
    matchers: Vec<RemoteReadM>,
    #[prost(message, optional, tag = "4")]
    hints: Option<RemoteReadH>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct RemoteReadM {
    #[prost(int32, tag = "1")]
    r#type: i32,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(string, tag = "3")]
    value: String,
}
#[derive(Clone, PartialEq, prost::Message)]
struct RemoteReadH {
    #[prost(int64, tag = "1")]
    step_ms: i64,
    #[prost(string, tag = "2")]
    func: String,
    #[prost(int64, tag = "3")]
    start_ms: i64,
    #[prost(int64, tag = "4")]
    end_ms: i64,
    #[prost(string, repeated, tag = "5")]
    grouping: Vec<String>,
    #[prost(bool, tag = "6")]
    by: bool,
    #[prost(int64, tag = "7")]
    range_ms: i64,
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_FailedRoundTrip
#[test]
fn test_handler_failed_round_trip() {
    let cases = [
        (
            "canceled",
            false,
            "/api/v1/query?query=up&time=2015-07-01T20:10:51.781Z",
            Err(Box::new(ContextError::Canceled) as BoxError),
            STATUS_CLIENT_CLOSED_REQUEST,
            0,
            "canceled",
            true,
        ),
        (
            "no params",
            true,
            "/api/v1/query",
            Err(Box::new(ContextError::Canceled) as BoxError),
            STATUS_CLIENT_CLOSED_REQUEST,
            8,
            "canceled",
            false,
        ),
        (
            "http response",
            true,
            "/api/v1/query",
            Ok(HandlerResponse::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                b"{}".to_vec(),
            )),
            500,
            8,
            "failed",
            false,
        ),
    ];
    for (name, stats, uri, downstream, status, metrics, status_log, expect_param) in cases {
        let rt = RoundTripperFunc(move |_| -> Result<HandlerResponse, BoxError> {
            match &downstream {
                Ok(response) => Ok(response.clone()),
                Err(err) => Err(Box::new(std::io::Error::other(err.to_string()))),
            }
        });
        let registry = Registry::new();
        let logger = TestLogger::default();
        let handler = Handler::new(
            HandlerConfig {
                query_stats_enabled: stats,
                ..HandlerConfig::default()
            },
            Arc::new(rt),
            Arc::new(logger.clone()),
            Some(&registry),
        );
        let req = with_tenant(request("GET", uri), "12345");
        let response = handler.serve_http(req);
        assert_eq!(status, response.status().as_u16(), "{name}");
        assert!(
            logger
                .messages()
                .iter()
                .flatten()
                .any(|(k, v)| k == "status" && v == status_log),
            "{name}"
        );
        let has_param = logger
            .messages()
            .iter()
            .flatten()
            .any(|(k, _)| k == "param_query");
        assert_eq!(expect_param, has_param, "{name}");
        assert_eq!(metrics, gather_count(&registry), "{name}");
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_Stop
#[test]
fn test_handler_stop() {
    let in_progress = Arc::new(Mutex::new(Vec::new()));
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let rt = RoundTripperFunc({
        let in_progress = in_progress.clone();
        move |_| {
            let mut guard = in_progress.lock().unwrap();
            guard.push(());
            started_tx.send(()).unwrap();
            drop(guard);
            Ok(ok_response())
        }
    });
    let handler = Arc::new(Handler::new(
        HandlerConfig::default(),
        Arc::new(rt),
        Arc::new(TestLogger::default()),
        None,
    ));
    let mut threads = Vec::new();
    for _ in 0..10 {
        let handler = handler.clone();
        threads.push(std::thread::spawn(move || {
            let req = with_tenant(request("GET", "/api/v1/query?query=up"), "12345");
            let response = handler.serve_http(req);
            assert_eq!(200, response.status().as_u16());
        }));
    }
    for _ in 0..10 {
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    }
    let stop_handler = handler.clone();
    let stop = std::thread::spawn(move || stop_handler.stop());
    std::thread::sleep(Duration::from_millis(50));
    let response = handler.serve_http(with_tenant(request("GET", "/api/v1/query"), "12345"));
    assert_eq!(503, response.status().as_u16());
    assert!(String::from_utf8_lossy(response.body()).contains("frontend stopped"));
    for thread in threads {
        thread.join().unwrap();
    }
    stop.join().unwrap();
}

// Regression: stopping from the async runtime must not block it while in-flight requests still
// need it to complete (a single-threaded runtime makes a blocking stop deadlock).
#[test]
fn test_handler_stop_async_does_not_block_the_runtime_draining_inflight_requests() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let rt = RoundTripperFunc(move |_| {
        started_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
        Ok(ok_response())
    });
    let handler = Arc::new(Handler::new(
        HandlerConfig::default(),
        Arc::new(rt),
        Arc::new(TestLogger::default()),
        None,
    ));
    let inflight = {
        let handler = handler.clone();
        std::thread::spawn(move || {
            let req = with_tenant(request("GET", "/api/v1/query?query=up"), "12345");
            handler.serve_http(req).status().as_u16()
        })
    };
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    runtime.block_on(async {
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            release_tx.send(()).unwrap();
        });
        tokio::time::timeout(Duration::from_secs(5), handler.clone().stop_async())
            .await
            .expect("stop must finish once the in-flight request completes");
    });
    assert_eq!(200, inflight.join().unwrap());
    let response = handler.serve_http(with_tenant(request("GET", "/api/v1/query"), "12345"));
    assert_eq!(503, response.status().as_u16());
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandlerMaxInflightMetricsDisabledByDefault
#[test]
fn test_handler_max_inflight_metrics_disabled_by_default() {
    let cfg = HandlerConfig::default_with_flag_values();
    assert!(!cfg.max_inflight_metrics_enabled);
    let registry = Registry::new();
    let rt = RoundTripperFunc(|_| Ok(ok_response()));
    let handler = Handler::new(
        cfg,
        Arc::new(rt),
        Arc::new(TestLogger::default()),
        Some(&registry),
    );
    handler.serve_http(with_tenant(
        request("GET", "/api/v1/query?query=up"),
        "12345",
    ));
    assert!(gather_names(
        &registry,
        &[MAX_INFLIGHT_REQUESTS_METRIC, MAX_INFLIGHT_AGE_METRIC]
    )
    .is_empty());
}

const MAX_INFLIGHT_REQUESTS_METRIC: &str = "cortex_query_frontend_max_inflight_requests";
const MAX_INFLIGHT_AGE_METRIC: &str = "cortex_query_frontend_max_inflight_request_age_seconds";

type ReleaseSignal = Arc<(Mutex<bool>, std::sync::Condvar)>;

struct BlockingRoundTripper {
    started: std::sync::mpsc::SyncSender<()>,
    release: ReleaseSignal,
}

impl BlockingRoundTripper {
    fn new(capacity: usize) -> (Self, std::sync::mpsc::Receiver<()>, ReleaseSignal) {
        let (started_tx, started_rx) = std::sync::mpsc::sync_channel(capacity);
        let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        (
            Self {
                started: started_tx,
                release: release.clone(),
            },
            started_rx,
            release,
        )
    }
}

impl RoundTripper for BlockingRoundTripper {
    fn round_trip(&self, _request: Request<Vec<u8>>) -> Result<HandlerResponse, BoxError> {
        self.started.send(()).unwrap();
        let (lock, cond) = &*self.release;
        let mut released = lock.lock().unwrap();
        while !*released {
            released = cond.wait(released).unwrap();
        }
        Ok(ok_response())
    }
}

fn start_concurrent_queries(
    handler: &Arc<Handler>,
    started: &std::sync::mpsc::Receiver<()>,
    tenant: &str,
    concurrency: usize,
) -> Vec<std::thread::JoinHandle<()>> {
    let mut threads = Vec::new();
    for _ in 0..concurrency {
        let handler = handler.clone();
        let tenant = tenant.to_string();
        threads.push(std::thread::spawn(move || {
            handler.serve_http(with_tenant(
                request("GET", "/api/v1/query?query=up"),
                &tenant,
            ));
        }));
    }
    for _ in 0..concurrency {
        started.recv_timeout(Duration::from_secs(1)).unwrap();
    }
    threads
}

fn gather_names(registry: &Registry, names: &[&str]) -> String {
    let mut out = String::new();
    for family in registry.gather() {
        if !names.contains(&family.get_name()) {
            continue;
        }
        out.push_str(&format!(
            "# HELP {} {}",
            family.get_name(),
            family.get_help()
        ));
        out.push('\n');
        out.push_str(&format!("# TYPE {} gauge", family.get_name()));
        out.push('\n');
        for metric in family.get_metric() {
            out.push_str(family.get_name());
            out.push('{');
            let mut first = true;
            for label in metric.get_label() {
                if !first {
                    out.push(',');
                }
                first = false;
                out.push_str(&format!("{}=\"{}\"", label.get_name(), label.get_value()));
            }
            out.push_str(&format!("}} {}", metric.get_gauge().get_value()));
            out.push('\n');
        }
    }
    out
}

fn expected_max_inflight(series: &str) -> String {
    format!(
        "# HELP {MAX_INFLIGHT_REQUESTS_METRIC} Peak number of concurrent in-flight requests for a tenant since the last metric collection (reset on each scrape). The type label is \"http\" for requests entering the query-frontend, or \"dispatched\" for the sub-requests sent on to query-schedulers.
# TYPE {MAX_INFLIGHT_REQUESTS_METRIC} gauge
{series}"
    )
}

fn gather_count_named(registry: &Registry, name: &str) -> usize {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .map(|family| family.get_metric().len())
        .unwrap_or(0)
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandlerMaxInflightMetrics
#[test]
fn test_handler_max_inflight_metrics() {
    for stats_enabled in [true, false] {
        let registry = Registry::new();
        let (rt, started, release) = BlockingRoundTripper::new(3);
        let handler = Arc::new(Handler::new(
            HandlerConfig {
                max_body_size: 1024,
                query_stats_enabled: stats_enabled,
                max_inflight_metrics_enabled: true,
                ..HandlerConfig::default()
            },
            Arc::new(rt),
            Arc::new(TestLogger::default()),
            Some(&registry),
        ));
        let threads = start_concurrent_queries(&handler, &started, "12345", 3);
        let got = gather_names(&registry, &[MAX_INFLIGHT_REQUESTS_METRIC]);
        assert_eq!(
            expected_max_inflight(&format!(
                "{MAX_INFLIGHT_REQUESTS_METRIC}{{type=\"http\",user=\"12345\"}} 3
"
            )),
            got,
            "stats {stats_enabled}"
        );
        assert_eq!(1, gather_count_named(&registry, MAX_INFLIGHT_AGE_METRIC));
        *release.0.lock().unwrap() = true;
        release.1.notify_all();
        for thread in threads {
            thread.join().unwrap();
        }
        let got = gather_names(&registry, &[MAX_INFLIGHT_REQUESTS_METRIC]);
        assert_eq!(
            expected_max_inflight(&format!(
                "{MAX_INFLIGHT_REQUESTS_METRIC}{{type=\"http\",user=\"12345\"}} 3
"
            )),
            got
        );
        assert!(gather_names(
            &registry,
            &[MAX_INFLIGHT_REQUESTS_METRIC, MAX_INFLIGHT_AGE_METRIC]
        )
        .is_empty());
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandlerMaxInflightMetricsSkipRequestsWithoutTenant
#[test]
fn test_handler_max_inflight_metrics_skip_requests_without_tenant() {
    let registry = Registry::new();
    let rt = RoundTripperFunc(|_| Ok(ok_response()));
    let handler = Handler::new(
        HandlerConfig {
            max_body_size: 1024,
            max_inflight_metrics_enabled: true,
            ..HandlerConfig::default()
        },
        Arc::new(rt),
        Arc::new(TestLogger::default()),
        Some(&registry),
    );
    handler.serve_http(request("GET", "/api/v1/query?query=up"));
    assert!(gather_names(
        &registry,
        &[MAX_INFLIGHT_REQUESTS_METRIC, MAX_INFLIGHT_AGE_METRIC]
    )
    .is_empty());
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandlerMaxInflightMetricsPerTenant
#[test]
fn test_handler_max_inflight_metrics_per_tenant() {
    let registry = Registry::new();
    let (rt, started, release) = BlockingRoundTripper::new(3);
    let handler = Arc::new(Handler::new(
        HandlerConfig {
            max_body_size: 1024,
            max_inflight_metrics_enabled: true,
            ..HandlerConfig::default()
        },
        Arc::new(rt),
        Arc::new(TestLogger::default()),
        Some(&registry),
    ));
    let threads_a = start_concurrent_queries(&handler, &started, "tenant-a", 2);
    let threads_b = start_concurrent_queries(&handler, &started, "tenant-b", 1);
    let got = gather_names(&registry, &[MAX_INFLIGHT_REQUESTS_METRIC]);
    assert_eq!(
        expected_max_inflight(&format!(
            "{MAX_INFLIGHT_REQUESTS_METRIC}{{type=\"http\",user=\"tenant-a\"}} 2
{MAX_INFLIGHT_REQUESTS_METRIC}{{type=\"http\",user=\"tenant-b\"}} 1
"
        )),
        got
    );
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
    for thread in threads_a.into_iter().chain(threads_b) {
        thread.join().unwrap();
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandlerMaxInflightMetricsNoLeakWhenQueryFails
#[test]
fn test_handler_max_inflight_metrics_no_leak_when_query_fails() {
    #[derive(Clone, Copy)]
    enum Case {
        Error,
        ServerError,
        Panic,
    }
    for case in [Case::Error, Case::ServerError, Case::Panic] {
        let registry = Registry::new();
        let rt = RoundTripperFunc(move |_| -> Result<HandlerResponse, BoxError> {
            match case {
                Case::Error => Err(Box::new(std::io::Error::other("downstream failed"))),
                Case::ServerError => Ok(HandlerResponse::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    b"nope".to_vec(),
                )),
                Case::Panic => panic!("downstream panicked"),
            }
        });
        let handler = Handler::new(
            HandlerConfig {
                max_body_size: 1024,
                max_inflight_metrics_enabled: true,
                ..HandlerConfig::default()
            },
            Arc::new(rt),
            Arc::new(TestLogger::default()),
            Some(&registry),
        );
        let req = with_tenant(request("GET", "/api/v1/query?query=up"), "12345");
        if matches!(case, Case::Panic) {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                handler.serve_http(req);
            }));
            assert!(result.is_err());
        } else {
            handler.serve_http(req);
        }
        assert_eq!(
            expected_max_inflight(&format!(
                "{MAX_INFLIGHT_REQUESTS_METRIC}{{type=\"http\",user=\"12345\"}} 1
"
            )),
            gather_names(&registry, &[MAX_INFLIGHT_REQUESTS_METRIC])
        );
        assert!(gather_names(
            &registry,
            &[MAX_INFLIGHT_REQUESTS_METRIC, MAX_INFLIGHT_AGE_METRIC]
        )
        .is_empty());
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandlerMaxInflightMetricsNoLeakWhenClientCancels
#[test]
fn test_handler_max_inflight_metrics_no_leak_when_client_cancels() {
    let registry = Registry::new();
    let (cancel_tx, cancel_rx) = std::sync::mpsc::channel();
    let rt = RoundTripperFunc(move |_| -> Result<HandlerResponse, BoxError> {
        cancel_tx.send(()).ok();
        std::thread::sleep(Duration::from_millis(50));
        Err(Box::new(ContextError::Canceled))
    });
    let handler = Arc::new(Handler::new(
        HandlerConfig {
            max_body_size: 1024,
            max_inflight_metrics_enabled: true,
            ..HandlerConfig::default()
        },
        Arc::new(rt),
        Arc::new(TestLogger::default()),
        Some(&registry),
    ));
    let handle = {
        let handler = handler.clone();
        std::thread::spawn(move || {
            handler.serve_http(with_tenant(
                request("GET", "/api/v1/query?query=up"),
                "12345",
            ));
        })
    };
    cancel_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    handle.join().unwrap();
    assert_eq!(
        expected_max_inflight(&format!(
            "{MAX_INFLIGHT_REQUESTS_METRIC}{{type=\"http\",user=\"12345\"}} 1
"
        )),
        gather_names(&registry, &[MAX_INFLIGHT_REQUESTS_METRIC])
    );
    assert!(gather_names(
        &registry,
        &[MAX_INFLIGHT_REQUESTS_METRIC, MAX_INFLIGHT_AGE_METRIC]
    )
    .is_empty());
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandlerMaxInflightMetricsScrapeDuringStop
#[test]
fn test_handler_max_inflight_metrics_scrape_during_stop() {
    let registry = Registry::new();
    let (rt, started, release) = BlockingRoundTripper::new(1);
    let handler = Arc::new(Handler::new(
        HandlerConfig {
            max_body_size: 1024,
            max_inflight_metrics_enabled: true,
            ..HandlerConfig::default()
        },
        Arc::new(rt),
        Arc::new(TestLogger::default()),
        Some(&registry),
    ));
    let threads = start_concurrent_queries(&handler, &started, "12345", 1);
    let stop_handler = handler.clone();
    let stop = std::thread::spawn(move || stop_handler.stop());
    let mut count = 0;
    for _ in 0..100 {
        count = gather_count_named(&registry, MAX_INFLIGHT_REQUESTS_METRIC);
        if count == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(1, count);
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
    for thread in threads {
        thread.join().unwrap();
    }
    stop.join().unwrap();
}
