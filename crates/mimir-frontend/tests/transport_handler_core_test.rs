#![allow(clippy::unwrap_used)]
//! Ports github.com/grafana/mimir/pkg/frontend/transport/handler_test.go.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::header::{HeaderMap, HeaderValue, CONTENT_TYPE};
use http::{Request, StatusCode};
use mimir_common::logging::{LogLevel, Logger};
use mimir_frontend::querymiddleware::querydetails::{QueryDetails, SharedQueryDetails};
use mimir_frontend::transport::{
    format_query_string, new_safe_header, safe_headers_to_log, sanitize_header_value, BoxError,
    ContextError, Handler, HandlerConfig, HandlerResponse, RootQueryId, RoundTripper, SafeHeader,
    TenantIds,
};

#[derive(Clone, Default)]
struct TestLogger {
    inner: Arc<Mutex<TestLoggerInner>>,
}

#[derive(Default)]
struct TestLoggerInner {
    messages: Vec<Vec<(String, String)>>,
    duplicates: Vec<String>,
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
    fn duplicates(&self) -> Vec<String> {
        self.inner.lock().unwrap().duplicates.clone()
    }
}

impl Logger for TestLogger {
    fn log(&self, _level: LogLevel, kvs: &[(&str, &str)]) {
        let mut seen = BTreeMap::new();
        let mut entry = Vec::new();
        for (k, v) in kvs {
            if seen.contains_key(*k) {
                self.inner.lock().unwrap().duplicates.push((*k).to_string());
            }
            seen.insert(*k, *v);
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

fn set_details(details: &SharedQueryDetails, f: impl FnOnce(&mut QueryDetails)) {
    let mut guard = mimir_frontend::querymiddleware::querydetails::details_lock(details).unwrap();
    f(&mut guard);
}

fn query_details_for_log(request: &Request<Vec<u8>>) -> SharedQueryDetails {
    request
        .extensions()
        .get::<mimir_frontend::querymiddleware::querydetails::QueryDetailsContext>()
        .map(|context| context.details.clone())
        .unwrap_or_default()
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_LogsFormattedQueryDetails
#[test]
fn test_handler_logs_formatted_query_details() {
    struct Case {
        name: &'static str,
        form: Vec<&'static str>,
        headers: Vec<(&'static str, &'static str)>,
        logged_headers: Vec<String>,
        set_details: fn(&mut QueryDetails),
        expected: Vec<(&'static str, String)>,
        missing: Vec<&'static str>,
        approx: Vec<(&'static str, Duration)>,
    }
    let cases = vec![
        Case {
            name: "query_range",
            form: vec!["start", "end", "step"],
            headers: vec![],
            logged_headers: vec![],
            set_details: |d| {
                let t1 = UNIX_EPOCH + Duration::from_millis(1_698_421_429_219);
                let t2 = t1 + Duration::from_secs(3600);
                d.start = Some(t1);
                d.min_t = Some(t1 - Duration::from_secs(60));
                d.end = Some(t2);
                d.max_t = Some(t2);
                d.step = Duration::from_secs(60);
            },
            expected: vec![
                ("param_start", "2023-10-27T15:43:49.219Z".to_string()),
                ("param_end", "2023-10-27T16:43:49.219Z".to_string()),
                ("param_step", "60000".to_string()),
                ("length", "1h1m0s".to_string()),
            ],
            missing: vec![],
            approx: vec![],
        },
        Case {
            name: "instant",
            form: vec!["time"],
            headers: vec![],
            logged_headers: vec![],
            set_details: |d| {
                let t1 = UNIX_EPOCH + Duration::from_millis(1_698_421_429_219);
                d.start = Some(t1);
                d.end = Some(t1);
            },
            expected: vec![("param_time", "2023-10-27T15:43:49.219Z".to_string())],
            missing: vec![],
            approx: vec![],
        },
        Case {
            name: "instant missing time",
            form: vec![],
            headers: vec![],
            logged_headers: vec![],
            set_details: |d| {
                let t1 = UNIX_EPOCH + Duration::from_millis(1_698_421_429_219);
                d.start = Some(t1);
                d.end = Some(t1);
            },
            expected: vec![],
            missing: vec!["param_time"],
            approx: vec![],
        },
        Case {
            name: "not a query",
            form: vec![],
            headers: vec![],
            logged_headers: vec![],
            set_details: |_| {},
            expected: vec![],
            missing: vec![
                "length",
                "param_time",
                "time_since_param_start",
                "time_since_param_end",
            ],
            approx: vec![],
        },
        Case {
            name: "results cache stats",
            form: vec![],
            headers: vec![],
            logged_headers: vec![],
            set_details: |d| {
                d.results_cache_miss_bytes = 10;
                d.results_cache_miss_count = 1;
                d.results_cache_hit_bytes = 200;
                d.results_cache_hit_count = 2;
                d.results_cache_set_count = 3;
            },
            expected: vec![
                ("results_cache_miss_bytes", "10".to_string()),
                ("results_cache_hit_bytes", "200".to_string()),
                ("results_cache_miss_count", "1".to_string()),
                ("results_cache_hit_count", "2".to_string()),
                ("results_cache_set_count", "3".to_string()),
                ("header_cache_control", String::new()),
            ],
            missing: vec![],
            approx: vec![],
        },
        Case {
            name: "response counts",
            form: vec![],
            headers: vec![],
            logged_headers: vec![],
            set_details: |d| {
                d.response_series_count = 42;
                d.response_samples_count = 1234;
            },
            expected: vec![
                ("response_series_count", "42".to_string()),
                ("response_samples_count", "1234".to_string()),
            ],
            missing: vec![],
            approx: vec![],
        },
        Case {
            name: "cache control no-store",
            form: vec![],
            headers: vec![("Cache-Control", "no-store")],
            logged_headers: vec![],
            set_details: |d| {
                d.results_cache_miss_bytes = 200;
                d.results_cache_hit_bytes = 0;
            },
            expected: vec![
                ("results_cache_miss_bytes", "200".to_string()),
                ("results_cache_hit_bytes", "0".to_string()),
                ("header_cache_control", "no-store".to_string()),
            ],
            missing: vec![],
            approx: vec![],
        },
        Case {
            name: "header upper",
            form: vec![],
            headers: vec![("Cache-Control", "no-store"), ("X-Form-ID", "12345")],
            logged_headers: vec!["Cache-Control".into(), "X-Form-ID".into()],
            set_details: |d| {
                d.results_cache_miss_bytes = 200;
                d.results_cache_hit_bytes = 0;
            },
            expected: vec![
                ("results_cache_miss_bytes", "200".to_string()),
                ("results_cache_hit_bytes", "0".to_string()),
                ("header_cache_control", "no-store".to_string()),
                ("header_x_form_id", "12345".to_string()),
            ],
            missing: vec![],
            approx: vec![],
        },
        Case {
            name: "header lower",
            form: vec![],
            headers: vec![("Cache-Control", "no-store"), ("x-form-id", "12345")],
            logged_headers: vec!["cache-control".into(), "X-Form-ID".into()],
            set_details: |d| {
                d.results_cache_miss_bytes = 200;
                d.results_cache_hit_bytes = 0;
            },
            expected: vec![
                ("results_cache_miss_bytes", "200".to_string()),
                ("results_cache_hit_bytes", "0".to_string()),
                ("header_cache_control", "no-store".to_string()),
                ("header_x_form_id", "12345".to_string()),
            ],
            missing: vec![],
            approx: vec![],
        },
    ];
    for case in cases {
        let set_details_fn = case.set_details;
        let rt = RoundTripperFunc(move |req: Request<Vec<u8>>| {
            let details = req
                .extensions()
                .get::<mimir_frontend::querymiddleware::querydetails::QueryDetailsContext>()
                .unwrap()
                .details
                .clone();
            set_details(&details, set_details_fn);
            Ok(ok_response())
        });
        let logger = TestLogger::default();
        let handler = Handler::new(
            HandlerConfig {
                query_stats_enabled: true,
                max_body_size: 1024,
                log_query_request_headers: case.logged_headers.clone(),
                ..HandlerConfig::default()
            },
            Arc::new(rt),
            Arc::new(logger.clone()),
            None,
        );
        let mut req = with_tenant(request("POST", "/api/v1/query"), "12345");
        for (key, value) in case.headers {
            req.headers_mut().insert(
                http::header::HeaderName::from_bytes(key.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        let mut query = String::new();
        for field in case.form {
            if !query.is_empty() {
                query.push('&');
            }
            query.push_str(field);
            query.push_str("=1");
        }
        req.extensions_mut()
            .insert(mimir_frontend::transport::FormForTest(query));
        let response = handler.serve_http(req);
        assert_eq!(200, response.status().as_u16(), "{}", case.name);
        let messages = logger.map();
        assert_eq!(1, messages.len(), "{}", case.name);
        assert!(logger.duplicates().is_empty(), "{}", case.name);
        let msg = &messages[0];
        for (field, expected) in case.expected {
            assert_eq!(expected, msg[field], "{} {field}", case.name);
        }
        for field in case.missing {
            assert!(!msg.contains_key(field), "{} {field}", case.name);
        }
        for (field, expected) in case.approx {
            let actual = parse_go_duration(&msg[field]).unwrap();
            assert!(
                actual.abs_diff(expected) <= Duration::from_secs(1),
                "{}",
                case.name
            );
        }
    }
}

fn parse_go_duration(value: &str) -> Option<Duration> {
    if let Some(value) = value.strip_suffix("ms") {
        return value
            .parse::<f64>()
            .ok()
            .map(|v| Duration::from_secs_f64(v / 1000.0));
    }
    if let Some(value) = value.strip_suffix("us") {
        return value
            .parse::<f64>()
            .ok()
            .map(|v| Duration::from_secs_f64(v / 1e6));
    }
    if let Some(value) = value.strip_suffix('s') {
        return value.parse::<f64>().ok().map(Duration::from_secs_f64);
    }
    None
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_RootQueryID
#[test]
fn test_handler_root_query_id() {
    for (name, stats_enabled, downstream_error, expect_log) in [
        ("stats enabled", true, false, true),
        ("stats disabled success", false, false, false),
        ("stats disabled failure", false, true, true),
    ] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let rt = RoundTripperFunc({
            let seen = seen.clone();
            move |req: Request<Vec<u8>>| -> Result<HandlerResponse, BoxError> {
                seen.lock()
                    .unwrap()
                    .push(req.extensions().get::<RootQueryId>().unwrap().0.clone());
                if downstream_error {
                    return Err::<HandlerResponse, _>(Box::new(std::io::Error::other(
                        "something went wrong",
                    )));
                }
                Ok(ok_response())
            }
        });
        let logger = TestLogger::default();
        let handler = Handler::new(
            HandlerConfig {
                query_stats_enabled: stats_enabled,
                ..HandlerConfig::default()
            },
            Arc::new(rt),
            Arc::new(logger.clone()),
            None,
        );
        for _ in 0..3 {
            handler.serve_http(with_tenant(
                request("GET", "/api/v1/query?query=up"),
                "12345",
            ));
        }
        let ids = seen.lock().unwrap().clone();
        assert_eq!(3, ids.len(), "{name}");
        assert!(ids.iter().all(|id| !id.is_empty()), "{name}");
        let unique: std::collections::HashSet<_> = ids.iter().collect();
        assert_eq!(3, unique.len(), "{name}");
        let messages = logger.map();
        if !expect_log {
            assert!(messages.is_empty(), "{name}");
            continue;
        }
        assert_eq!(3, messages.len(), "{name}");
        for (i, msg) in messages.iter().enumerate() {
            assert_eq!("query stats", msg["msg"], "{name}");
            assert_eq!(ids[i], msg["root_query_id"], "{name}");
        }
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_SlowQueryLogReportsRootQueryID
#[test]
fn test_handler_slow_query_log_reports_root_query_id() {
    let rt = RoundTripperFunc(|_| {
        std::thread::sleep(Duration::from_nanos(50));
        Ok(ok_response())
    });
    let logger = TestLogger::default();
    let handler = Handler::new(
        HandlerConfig {
            query_stats_enabled: false,
            deprecated_log_queries_longer_than: Duration::from_nanos(1),
            ..HandlerConfig::default()
        },
        Arc::new(rt),
        Arc::new(logger.clone()),
        None,
    );
    handler.serve_http(with_tenant(
        request("GET", "/api/v1/query?query=up"),
        "12345",
    ));
    let messages = logger.map();
    assert_eq!(1, messages.len());
    assert_eq!("slow query detected", messages[0]["msg"]);
    assert!(!messages[0]["root_query_id"].is_empty());
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_QueryStringLoggedLast
#[test]
fn test_handler_query_string_logged_last() {
    let rt = RoundTripperFunc(|_| {
        std::thread::sleep(Duration::from_nanos(50));
        Ok(ok_response())
    });
    let logger = TestLogger::default();
    let handler = Handler::new(
        HandlerConfig {
            query_stats_enabled: true,
            deprecated_log_queries_longer_than: Duration::from_nanos(1),
            ..HandlerConfig::default()
        },
        Arc::new(rt),
        Arc::new(logger.clone()),
        None,
    );
    handler.serve_http(with_tenant(
        request("GET", "/api/v1/query?query=some_metric"),
        "12345",
    ));
    let messages = logger.messages();
    let mut saw_slow = false;
    let mut saw_stats = false;
    for message in messages {
        let map: BTreeMap<String, String> = message.iter().cloned().collect();
        match map.get("msg").map(String::as_str) {
            Some("slow query detected") => {
                saw_slow = true;
                assert_eq!("param_query", message.last().unwrap().0);
                assert_eq!("some_metric", message.last().unwrap().1);
            }
            Some("query stats") => {
                saw_stats = true;
                assert_eq!("param_query", message.last().unwrap().0);
                assert_eq!("some_metric", message.last().unwrap().1);
            }
            _ => {}
        }
    }
    assert!(saw_slow && saw_stats);
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_FormatRequestHeaders
#[test]
fn test_handler_format_request_headers() {
    let mut headers = HeaderMap::new();
    headers.insert(
        "X-Header-To-Log",
        HeaderValue::from_static("i should be logged!"),
    );
    headers.insert(
        "X-Header-To-Not-Log",
        HeaderValue::from_static("i shouldn't be logged!"),
    );
    headers.insert(
        "Authorization",
        HeaderValue::from_static("Bearer super-secret-token"),
    );
    headers.insert("X-Api-Key", HeaderValue::from_static("secret-api-key"));
    let rt = RoundTripperFunc(|_| Ok(ok_response()));
    let handler = Handler::new(
        HandlerConfig {
            log_query_request_headers: vec![
                "X-Header-To-Log".into(),
                "X-Header-Not-Present".into(),
                "Authorization".into(),
                "X-Api-Key".into(),
            ],
            ..HandlerConfig::default()
        },
        Arc::new(rt),
        Arc::new(TestLogger::default()),
        None,
    );
    let fields = handler.format_request_headers(&headers);
    assert_eq!(
        vec![
            ("header_cache_control".to_string(), String::new()),
            (
                "header_x_header_to_log".to_string(),
                "i should be logged!".to_string()
            ),
        ],
        fields
    );
}

// Upstream: pkg/frontend/transport/handler_test.go::TestSafeHeadersToLog
#[test]
fn test_safe_headers_to_log() {
    let got = safe_headers_to_log(&[
        "X-Header-To-Log".into(),
        "Cache-Control".into(),
        "Authorization".into(),
        "X-Api-Key".into(),
        "X-Trace-Id".into(),
    ]);
    assert_eq!(
        vec![
            SafeHeader::from_name("X-Header-To-Log").unwrap(),
            SafeHeader::from_name("X-Trace-Id").unwrap(),
        ],
        got
    );
    let got = safe_headers_to_log(&[
        "X-Header-To-Log".into(),
        "Authorization".into(),
        "X-Api-Key".into(),
        "X-Trace-Id".into(),
    ]);
    assert_eq!(
        vec![
            SafeHeader::from_name("X-Header-To-Log").unwrap(),
            SafeHeader::from_name("X-Trace-Id").unwrap(),
        ],
        got
    );
}

// Upstream: pkg/frontend/transport/handler_test.go::TestNewSafeHeader
#[test]
fn test_new_safe_header() {
    let safe = new_safe_header("X-Custom-Header").unwrap();
    assert_eq!("X-Custom-Header", safe.as_str());
    assert_eq!("header_x_custom_header", safe.log());
    for name in mimir_frontend::transport::SENSITIVE_HEADER_NAMES {
        assert!(new_safe_header(name).is_none(), "{name}");
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestSanitizeHeaderValue
#[test]
fn test_sanitize_header_value() {
    for (name, value, accept_empty, expected_value, expected_status) in [
        (
            "non-sensitive header passes through",
            "some-value",
            false,
            "some-value",
            true,
        ),
        ("empty value accepted", "", true, "", true),
        ("empty value rejected", "", false, "", false),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert("X-Custom-Header", HeaderValue::from_str(value).unwrap());
        let safe = new_safe_header("X-Custom-Header").unwrap();
        let got = sanitize_header_value(&headers, &safe, accept_empty);
        assert_eq!(expected_status, got.is_some(), "{name}");
        assert_eq!(expected_value, got.unwrap_or_default(), "{name}");
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandlerConfig_Validate
#[test]
fn test_handler_config_validate() {
    let cases: Vec<(Vec<&str>, bool, Vec<&str>)> = vec![
        (vec![], false, vec![]),
        (
            vec!["User-Agent", "X-Trace-Id", "X-Custom-Tenant"],
            false,
            vec![],
        ),
        (vec!["Authorization"], true, vec!["Authorization"]),
        (
            vec!["User-Agent", "Authorization", "X-Api-Key", "X-Trace-Id"],
            true,
            vec!["Authorization", "X-Api-Key"],
        ),
        (vec!["AUTHORIZATION"], true, vec!["AUTHORIZATION"]),
    ];
    for (headers, expect_err, substrings) in cases {
        let cfg = HandlerConfig {
            log_query_request_headers: headers.into_iter().map(String::from).collect(),
            ..HandlerConfig::default()
        };
        let err = cfg.validate();
        assert_eq!(expect_err, err.is_err());
        if let Err(err) = err {
            for substring in substrings {
                assert!(err.contains(substring), "{err}");
            }
        }
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestFormatQueryString_KeepsQueriesWithLineBreaksParseable
#[test]
fn test_format_query_string_keeps_queries_with_line_breaks_parseable() {
    for (name, query) in [
        ("LF", "sum(up)\nor\nsum(down)"),
        ("CRLF", "sum(up)\r\nor\r\nsum(down)"),
    ] {
        let params = params_map(&[("query", &[query])]);
        let fields = format_query_string(None, &params);
        assert_eq!(1, fields.len(), "{name}");
        assert_eq!("param_query", fields[0].0, "{name}");
        let logged = &fields[0].1;
        let (_, parsed) = mimir_promql::parse_expr(logged);
        parsed.unwrap_or_else(|err| panic!("{name}: logged query should parse: {logged}: {err}"));
        assert_eq!(
            vec!["sum(up)", "or", "sum(down)"],
            logged.split_whitespace().collect::<Vec<_>>(),
            "{name}"
        );
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestRemoteRead_StreamingIncomplete
#[test]
fn test_remote_read_streaming_incomplete() {
    let response_data = vec![0u8; 8192];
    for (name, limit, reader_error, expected_error) in [
        ("no limit should succeed", -1, None, None),
        (
            "short write without error",
            2,
            None,
            Some(std::io::ErrorKind::UnexpectedEof),
        ),
        (
            "early out should fail with ErrUnexpectedEOF",
            response_data.len() as i64 - 10,
            Some(std::io::ErrorKind::UnexpectedEof),
            Some(std::io::ErrorKind::UnexpectedEof),
        ),
        (
            "all err should be ErrUnexpectedEOF with a server",
            response_data.len() as i64 - 10,
            Some(std::io::ErrorKind::BrokenPipe),
            Some(std::io::ErrorKind::UnexpectedEof),
        ),
    ] {
        let response_data = response_data.clone();
        let response_data_for_writer = response_data.clone();
        let rt = RoundTripperFunc(move |_| {
            Ok(HandlerResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: response_data.clone(),
                content_length: response_data.len() as i64,
            })
        });
        let logger = TestLogger::default();
        let handler = Handler::new(
            HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            Arc::new(rt),
            Arc::new(logger.clone()),
            None,
        );
        let mut writer = FailingWriter::new(limit, reader_error);
        let result = handler.serve_http_to_writer(
            with_tenant(request("GET", "/api/v1/query"), "12345"),
            &mut writer,
        );
        match expected_error {
            None => {
                assert!(result.is_ok(), "{name}: {result:?}");
                assert_eq!(200, writer.status);
                assert_eq!(response_data_for_writer.len(), writer.written);
            }
            Some(kind) => {
                let err = result.unwrap_err();
                assert_eq!(kind, err.kind(), "{name}");
                assert_eq!(200, writer.status);
                assert!(writer.written < response_data_for_writer.len(), "{name}");
            }
        }
    }
}

#[test]
fn inflight_request_is_tracked_through_writer_flush() {
    struct ScrapingWriter<'a>(FailingWriter, &'a prometheus::Registry);
    impl mimir_frontend::transport::ResponseWriter for ScrapingWriter<'_> {
        fn header(&mut self) -> &mut HeaderMap {
            self.0.header()
        }
        fn write_header(&mut self, status: u16) {
            self.0.write_header(status);
        }
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            for _ in 0..2 {
                assert!(self.1.gather().iter().any(|f| f.get_name()
                    == "cortex_query_frontend_max_inflight_requests"
                    && f.get_metric()[0].get_gauge().get_value() == 1.0));
            }
            Ok(())
        }
    }
    let registry = prometheus::Registry::new();
    let handler = Handler::new(
        HandlerConfig {
            max_inflight_metrics_enabled: true,
            ..Default::default()
        },
        Arc::new(RoundTripperFunc(|_| Ok(ok_response()))),
        Arc::new(TestLogger::default()),
        Some(&registry),
    );
    handler
        .serve_http_to_writer(
            with_tenant(request("GET", "/api/v1/query"), "12345"),
            &mut ScrapingWriter(FailingWriter::new(-1, None), &registry),
        )
        .unwrap();
    registry.gather();
    assert!(registry.gather().is_empty());
}

struct FailingWriter {
    limit: i64,
    error: Option<std::io::ErrorKind>,
    header: HeaderMap,
    status: u16,
    written: usize,
    body: Vec<u8>,
}

impl FailingWriter {
    fn new(limit: i64, error: Option<std::io::ErrorKind>) -> Self {
        Self {
            limit,
            error,
            header: HeaderMap::new(),
            status: 200,
            written: 0,
            body: Vec::new(),
        }
    }
}

impl mimir_frontend::transport::ResponseWriter for FailingWriter {
    fn header(&mut self) -> &mut HeaderMap {
        &mut self.header
    }
    fn write_header(&mut self, status: u16) {
        self.status = status;
    }
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if let Some(error) = self.error {
            let remaining = self.limit - self.written as i64;
            if remaining <= 0 {
                return Err(std::io::Error::new(error, "injected"));
            }
            let count = (remaining as usize).min(buf.len());
            self.body.extend_from_slice(&buf[..count]);
            self.written += count;
            if count < buf.len() {
                return Err(std::io::Error::new(error, "injected"));
            }
            return Ok(count);
        }
        let buf = if self.limit >= 0 {
            &buf[..buf.len().min(self.limit as usize)]
        } else {
            buf
        };
        self.body.extend_from_slice(buf);
        self.written += buf.len();
        Ok(buf.len())
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_ActiveSeriesWriteTimeout
#[test]
fn test_handler_active_series_write_timeout() {
    let timeout = Duration::from_millis(150);
    for (path, request_duration, should_expire) in [
        ("/api/v1/query", Duration::from_millis(100), false),
        (
            "/api/v1/cardinality/active_series",
            Duration::from_millis(100),
            false,
        ),
        (
            "/api/v1/cardinality/active_series",
            Duration::from_millis(200),
            true,
        ),
    ] {
        let rt = RoundTripperFunc(
            move |request: Request<Vec<u8>>| -> Result<HandlerResponse, BoxError> {
                let deadline = request
                    .extensions()
                    .get::<mimir_frontend::transport::ActiveSeriesWriteDeadline>()
                    .cloned();
                if let Some(deadline) = deadline {
                    assert_eq!(timeout, deadline.timeout);
                    std::thread::sleep(request_duration);
                    assert_eq!(should_expire, deadline.is_expired());
                    if should_expire {
                        assert_eq!(
                            "context canceled: write deadline exceeded (timeout: 150ms)",
                            deadline.cause()
                        );
                        return Err::<HandlerResponse, _>(Box::new(ContextError::Canceled));
                    }
                } else {
                    assert!(!should_expire);
                    std::thread::sleep(request_duration);
                }
                Ok(ok_response())
            },
        );
        let logger = TestLogger::default();
        let handler = Handler::new(
            HandlerConfig {
                active_series_write_timeout: timeout,
                ..HandlerConfig::default()
            },
            Arc::new(rt),
            Arc::new(logger),
            None,
        );
        let mut writer = FailingWriter::new(-1, None);
        let result =
            handler.serve_http_to_writer(with_tenant(request("GET", path), "12345"), &mut writer);
        assert!(result.is_ok(), "{path}: {result:?}");
        assert_eq!(
            if should_expire { 499 } else { 200 },
            writer.status,
            "{path}"
        );
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_QueryStatsLogFieldsPerEndpoint
#[test]
fn test_handler_query_stats_log_fields_per_endpoint() {
    let always = [
        "response_time",
        "response_size_bytes",
        "query_wall_time_seconds",
        "queue_time_seconds",
        "retries",
    ];
    let fetched_series = ["fetched_series_count"];
    let fetched_index = ["fetched_index_bytes"];
    let fetched_chunks = ["fetched_chunk_bytes", "fetched_chunks_count"];
    let samples_read = ["equivalent_samples_read", "physical_samples_read"];
    let sharded = ["sharded_queries"];
    let results_cache = ["results_cache_hit_bytes", "results_cache_miss_bytes"];
    let metrics = [
        "split_queries",
        "spun_off_subqueries",
        "split_range_vectors",
        "estimated_series_count",
        "encode_time_seconds",
        "remote_execution_request_count",
        "samples_processed",
        "results_cache_hit_count",
        "results_cache_miss_count",
        "results_cache_set_count",
        "response_series_count",
        "response_samples_count",
    ];
    let all_optional: Vec<&str> = [
        &fetched_series[..],
        &fetched_index[..],
        &fetched_chunks[..],
        &samples_read[..],
        &sharded[..],
        &results_cache[..],
        &metrics[..],
    ]
    .concat();
    let cases: Vec<(&str, Vec<&str>)> = vec![
        ("/prometheus/api/v1/query_range", all_optional.clone()),
        ("/prometheus/api/v1/query", all_optional.clone()),
        (
            "/prometheus/api/v1/read",
            [
                &fetched_series[..],
                &fetched_index[..],
                &fetched_chunks[..],
                &samples_read[..],
            ]
            .concat(),
        ),
        (
            "/prometheus/api/v1/series",
            [&fetched_series[..], &fetched_index[..]].concat(),
        ),
        (
            "/prometheus/api/v1/cardinality/active_series",
            [&fetched_series[..], &sharded[..]].concat(),
        ),
        (
            "/prometheus/api/v1/cardinality/active_native_histogram_metrics",
            [&fetched_series[..], &sharded[..]].concat(),
        ),
        (
            "/prometheus/api/v1/cardinality/label_names",
            results_cache.to_vec(),
        ),
        (
            "/prometheus/api/v1/cardinality/label_values",
            results_cache.to_vec(),
        ),
        ("/prometheus/api/v1/labels", results_cache.to_vec()),
        (
            "/prometheus/api/v1/label/__name__/values",
            results_cache.to_vec(),
        ),
        ("/prometheus/api/v1/metadata", all_optional.clone()),
    ];
    for (path, expected_optional) in cases {
        let rt = RoundTripperFunc(|request: Request<Vec<u8>>| {
            let details = query_details_for_log(&request);
            set_details(&details, |_| {});
            Ok(ok_response())
        });
        let logger = TestLogger::default();
        let handler = Handler::new(
            HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            Arc::new(rt),
            Arc::new(logger.clone()),
            None,
        );
        handler.serve_http(with_tenant(request("GET", path), "12345"));
        let messages = logger.map();
        assert_eq!(1, messages.len(), "{path}");
        let message = &messages[0];
        assert!(logger.duplicates().is_empty(), "{path}");
        assert_eq!("query stats", message["msg"], "{path}");
        for field in always {
            assert!(message.contains_key(field), "{path}: missing {field}");
        }
        for field in &all_optional {
            assert_eq!(
                expected_optional.contains(field),
                message.contains_key(*field),
                "{path}: {field}"
            );
        }
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestHandler_QueryStatsLogFieldsOnFailedRoundTripWithoutDetails
#[test]
fn test_handler_query_stats_log_fields_on_failed_round_trip_without_details() {
    for (path, expected_present, expected_absent) in [
        (
            "/prometheus/api/v1/query_range",
            vec![
                "fetched_series_count",
                "sharded_queries",
                "split_queries",
                "samples_processed",
            ],
            vec!["results_cache_hit_bytes", "response_series_count"],
        ),
        (
            "/prometheus/api/v1/label/__name__/values",
            vec![],
            vec![
                "fetched_series_count",
                "sharded_queries",
                "split_queries",
                "samples_processed",
                "results_cache_hit_bytes",
                "response_series_count",
            ],
        ),
    ] {
        let rt = RoundTripperFunc(|_| {
            Err(Box::new(std::io::Error::other("downstream failure")) as BoxError)
        });
        let logger = TestLogger::default();
        let handler = Handler::new(
            HandlerConfig {
                query_stats_enabled: false,
                ..HandlerConfig::default()
            },
            Arc::new(rt),
            Arc::new(logger.clone()),
            None,
        );
        handler.serve_http(with_tenant(request("GET", path), "12345"));
        let messages = logger.map();
        assert_eq!(1, messages.len(), "{path}");
        let message = &messages[0];
        assert_eq!("query stats", message["msg"], "{path}");
        assert_eq!("failed", message["status"], "{path}");
        for field in [
            "response_time",
            "query_wall_time_seconds",
            "queue_time_seconds",
            "retries",
        ] {
            assert!(message.contains_key(field), "{path}: {field}");
        }
        for field in expected_present {
            assert!(message.contains_key(field), "{path}: {field}");
        }
        for field in expected_absent {
            assert!(!message.contains_key(field), "{path}: {field}");
        }
    }
}

// Upstream: pkg/frontend/transport/handler_test.go::TestQueryStatsLogFieldsDocumentedInRunbook
#[test]
fn test_query_stats_log_fields_documented_in_runbook() {
    let rt = RoundTripperFunc(|request: Request<Vec<u8>>| {
        let details = query_details_for_log(&request);
        set_details(&details, |details| {
            details.min_t = Some(SystemTime::now() - Duration::from_secs(3600));
            details.max_t = Some(SystemTime::now());
            details.results_cache_hit_bytes = 100;
            details.results_cache_miss_bytes = 200;
            details.response_series_count = 5;
            details.response_samples_count = 50;
        });
        Ok(ok_response())
    });
    let logger = TestLogger::default();
    let handler = Handler::new(
        HandlerConfig {
            query_stats_enabled: true,
            max_body_size: 1024,
            ..HandlerConfig::default()
        },
        Arc::new(rt),
        Arc::new(logger.clone()),
        None,
    );
    let mut req = with_tenant(
        request("GET", "/api/v1/query?query=up&start=1&end=2&step=1"),
        "test-org",
    );
    mimir_frontend::transport::with_read_consistency_level(&mut req, "strong");
    mimir_frontend::transport::with_read_consistency_max_delay(&mut req, Duration::from_secs(60));
    handler.serve_http(req);

    let messages = logger.map();
    let message = messages
        .iter()
        .find(|message| message.get("msg").map(String::as_str) == Some("query stats"))
        .unwrap_or_else(|| panic!("expected a query stats log message"));
    let runbook_path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/testdata/upstream/runbooks_query_stats.md"
    );
    let runbook = std::fs::read_to_string(runbook_path)
        .unwrap_or_else(|err| panic!("read {}: {err}", runbook_path));
    let start_marker = "When looking at `msg=\"query stats\"` consider the following attributes;";
    let end_marker =
        "When looking at `msg=\"evaluation stats\"` consider the following attributes;";
    let start = runbook
        .find(start_marker)
        .unwrap_or_else(|| panic!("runbook query stats section not found"));
    let section = &runbook[start..];
    let end = section
        .find(end_marker)
        .unwrap_or_else(|| panic!("runbook evaluation stats section not found"));
    let section = &section[..end];
    let undocumented = ["msg", "component", "method", "path", "route_name", "level"];
    for field in message.keys() {
        if undocumented.contains(&field.as_str()) {
            continue;
        }
        assert!(
            section.contains(&format!("- {field}")),
            "field {field} logged in query stats is not documented in the runbook"
        );
    }
}
