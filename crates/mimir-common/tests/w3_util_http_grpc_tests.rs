#![allow(clippy::unwrap_used)]
//! Upstream tests for pkg/util/http.go, grpc.go, requestbuffers.go, process.

use std::sync::{mpsc, Arc, Mutex};

use bytes::Bytes;
use mimir_common::grpc::{
    close_and_exhaust, SharedStream, Stream, ERR_CLOSE_AND_EXHAUST_TIMED_OUT,
};
use mimir_common::grpcstats::{DataTransferStatsHandler, RpcStats};
use mimir_common::http_util::{
    is_request_body_too_large, is_valid_url, new_msg_compressed_size_too_large_err,
    new_msg_uncompressed_size_too_large_err, new_msg_unknown_size_too_large_err,
    parse_proto_reader, parse_request_form_without_consuming_body,
    read_request_body_without_consuming, render_http_response, serialize_proto_response,
    stream_write_yaml_response, write_text_response, CompressionType, HttpResponse,
    MsgSizeTooLargeErr,
};
use mimir_common::process::ProcessCollector;
use mimir_common::requestbuffers::{
    BufferPool, Pool, RequestBuffers, SharedBytes, DEFAULT_POOL_BUFFER_CAP,
};
use mimir_proto::cortexpb;
use prometheus::{Counter, Registry};
use prost::Message as _;

fn pairs(values: &[(&str, Vec<&str>)]) -> Vec<(String, Vec<String>)> {
    values
        .iter()
        .map(|(k, vs)| (k.to_string(), vs.iter().map(|v| v.to_string()).collect()))
        .collect()
}

// Upstream: pkg/util/http_test.go::TestRenderHTTPResponse
#[test]
fn test_render_http_response() {
    let value = [("name", "testName"), ("value", "42")];
    let mut json = HttpResponse::new();
    render_http_response(&mut json, "application/json", &value, "<html></html>");
    assert_eq!(json.header("Content-Type"), Some("application/json"));
    assert_eq!(json.status, 200);
    assert_eq!(json.body_string(), r#"{"name":"testName","value":"42"}"#);

    let mut html = HttpResponse::new();
    render_http_response(&mut html, "", &value, "<html>{{ .name }}</html>");
    assert_eq!(
        html.header("Content-Type"),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(html.status, 200);
    assert_eq!(html.body_string(), "<html>testName</html>");
}

// Upstream: pkg/util/http_test.go::TestWriteTextResponse
#[test]
fn test_write_text_response() {
    let mut w = HttpResponse::new();
    write_text_response(&mut w, "hello world");
    assert_eq!(w.status, 200);
    assert_eq!(w.body_string(), "hello world");
    assert_eq!(w.header("Content-Type"), Some("text/plain"));
}

// Upstream: pkg/util/http_test.go::TestStreamWriteYAMLResponse
#[test]
fn test_stream_write_yaml_response() {
    let mut map = std::collections::BTreeMap::new();
    map.insert(
        "testName0".to_string(),
        serde_yaml::to_value(serde_json::json!({"name": "testName0", "value": 0})).unwrap(),
    );
    let expected = serde_yaml::to_string(&map).unwrap();
    let (tx, rx) = mpsc::channel();
    tx.send(serde_yaml::to_value(map).unwrap()).unwrap();
    drop(tx);
    let mut w = HttpResponse::new();
    stream_write_yaml_response(&mut w, rx).unwrap();
    assert_eq!(w.header("Content-Type"), Some("application/yaml"));
    assert_eq!(w.status, 200);
    assert_eq!(w.body_string(), expected);
}

fn write_request() -> cortexpb::WriteRequest {
    cortexpb::WriteRequest {
        timeseries: vec![cortexpb::TimeSeries {
            labels: vec![cortexpb::LabelPair::from_static("foo", "bar")],
            samples: vec![
                cortexpb::Sample {
                    value: 10.0,
                    timestamp_ms: 1,
                },
                cortexpb::Sample {
                    value: 20.0,
                    timestamp_ms: 2,
                },
                cortexpb::Sample {
                    value: 30.0,
                    timestamp_ms: 3,
                },
            ],
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn check_proto_case(compression: CompressionType, max_size: usize, use_bytes_buffer: bool) {
    let req = write_request();
    let mut w = HttpResponse::new();
    serialize_proto_response(&mut w, &req, compression).unwrap();
    let mut reader = w.body.as_slice();
    let mut buf;
    if use_bytes_buffer {
        buf = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut buf).unwrap();
        reader = buf.as_slice();
    }
    let (size, decoded): (usize, cortexpb::WriteRequest) =
        parse_proto_reader(&mut reader, 0, max_size, compression).unwrap();
    assert_eq!(size, req.encoded_len());
    assert_eq!(decoded, req);
}

// Go gzip.Reader is multistream: concatenated members decode as one body.
#[test]
fn test_parse_proto_reader_gzip_multiple_members() {
    use std::io::Write as _;
    let req = write_request();
    let raw = req.encode_to_vec();
    let (first, second) = raw.split_at(raw.len() / 2);
    let mut body = Vec::new();
    for part in [first, second] {
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(part).unwrap();
        body.extend(enc.finish().unwrap());
    }
    let mut reader = body.as_slice();
    let (size, decoded): (usize, cortexpb::WriteRequest) =
        parse_proto_reader(&mut reader, 0, 1 << 20, CompressionType::Gzip).unwrap();
    assert_eq!(size, raw.len());
    assert_eq!(decoded, req);
}

// Upstream: pkg/util/http_test.go::TestParseProtoReader
#[test]
fn test_parse_proto_reader() {
    for (compression, max_size, expect_err) in [
        (CompressionType::RawSnappy, 53, false),
        (CompressionType::NoCompression, 53, false),
        (CompressionType::Gzip, 53, false),
        (CompressionType::RawSnappy, 10, true),
        (CompressionType::RawSnappy, 50, true),
        (CompressionType::NoCompression, 10, true),
        (CompressionType::Gzip, 10, true),
        (CompressionType::Gzip, 50, true),
    ] {
        for use_bytes_buffer in [false, true] {
            if expect_err {
                let req = write_request();
                let mut w = HttpResponse::new();
                serialize_proto_response(&mut w, &req, compression).unwrap();
                let mut reader = w.body.as_slice();
                let mut buf;
                if use_bytes_buffer {
                    buf = Vec::new();
                    std::io::Read::read_to_end(&mut reader, &mut buf).unwrap();
                    reader = buf.as_slice();
                }
                let result: Result<(usize, cortexpb::WriteRequest), String> =
                    parse_proto_reader(&mut reader, 0, max_size, compression);
                assert!(result.is_err(), "{compression:?} max={max_size}");
            } else {
                check_proto_case(compression, max_size, use_bytes_buffer);
            }
        }
    }
}

// Upstream: pkg/util/http_test.go::TestIsRequestBodyTooLargeRegression
#[test]
fn test_is_request_body_too_large_regression() {
    assert!(is_request_body_too_large("http: request body too large"));
    assert!(!is_request_body_too_large("other error"));
}

// Upstream: pkg/util/http_test.go::TestNewMsgSizeTooLargeErr
#[test]
fn test_new_msg_size_too_large_err() {
    let err = new_msg_uncompressed_size_too_large_err(100, 50);
    assert_eq!(
        err.to_string(),
        "the request has been rejected because its size of 100 bytes (uncompressed) exceeds the limit of 50 bytes"
    );
    let err = new_msg_compressed_size_too_large_err(100, 50);
    assert_eq!(
        err.to_string(),
        "the request has been rejected because its size of 100 bytes (compressed) exceeds the limit of 50 bytes"
    );
    let err = new_msg_unknown_size_too_large_err(50);
    assert_eq!(
        err.to_string(),
        "the request has been rejected because its size exceeds the limit of 50 bytes"
    );
    let source = err;
    assert!(MsgSizeTooLargeErr::is_same_type(&source));
}
// Upstream: pkg/util/http_test.go::TestParseRequestFormWithoutConsumingBody
#[test]
fn test_parse_request_form_without_consuming_body() {
    let expected = pairs(&[("first", vec!["a", "b"]), ("second", vec!["c"])]);
    let query = "first=a&first=b&second=c";

    let mut body = None;
    let actual = parse_request_form_without_consuming_body("GET", query, &mut body, "").unwrap();
    assert_eq!(actual, expected);
    assert!(body.is_none());

    let mut body = Some(Bytes::from(query));
    let actual = parse_request_form_without_consuming_body(
        "POST",
        "",
        &mut body,
        "application/x-www-form-urlencoded",
    )
    .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(body.as_deref(), Some(query.as_bytes()));
    assert!(read_request_body_without_consuming(&mut body)
        .unwrap()
        .is_some());
    assert_eq!(body.as_deref(), Some(query.as_bytes()));
}

// Upstream: pkg/util/http_test.go::TestIsValidURL
#[test]
fn test_is_valid_url() {
    for (endpoint, valid) in [
        ("https://sts.eu-central-1.amazonaws.com", true),
        ("sts.eu-central-1.amazonaws.com", false),
        ("https:///sts.eu-central-1.amazonaws.com", false),
        ("https://", false),
    ] {
        assert_eq!(is_valid_url(endpoint), valid, "{endpoint}");
    }
}

struct MockStream {
    close_send_error: Option<String>,
    recv_error: Option<String>,
}

impl Stream<String> for MockStream {
    fn close_send(&mut self) -> Result<(), String> {
        match &self.close_send_error {
            Some(err) => Err(err.clone()),
            None => Ok(()),
        }
    }

    fn recv(&mut self) -> Result<String, String> {
        match &self.recv_error {
            Some(err) => Err(err.clone()),
            None => Err("EOF".to_string()),
        }
    }
}

// Upstream: pkg/util/grpc_test.go::TestCloseAndExhaust
#[test]
fn test_close_and_exhaust() {
    let stream: SharedStream<String> = Arc::new(Mutex::new(MockStream {
        close_send_error: Some("something went wrong".to_string()),
        recv_error: None,
    }));
    assert_eq!(
        close_and_exhaust(stream).unwrap_err(),
        "something went wrong"
    );

    for recv_error in [Some("EOF".to_string()), None] {
        let stream: SharedStream<String> = Arc::new(Mutex::new(MockStream {
            close_send_error: None,
            recv_error,
        }));
        assert!(close_and_exhaust(stream).is_ok());
    }

    struct BlockingStream;
    impl Stream<String> for BlockingStream {
        fn close_send(&mut self) -> Result<(), String> {
            Ok(())
        }
        fn recv(&mut self) -> Result<String, String> {
            std::thread::sleep(std::time::Duration::from_secs(5));
            Err("timeout".to_string())
        }
    }
    let stream: SharedStream<String> = Arc::new(Mutex::new(BlockingStream));
    assert_eq!(
        close_and_exhaust(stream).unwrap_err(),
        ERR_CLOSE_AND_EXHAUST_TIMED_OUT
    );
}

// Upstream: pkg/util/grpcstats/bytes_tracker_test.go::TestDataTransferStatsHandler
#[test]
fn test_data_transfer_stats_handler() {
    let reg = Registry::new();
    let counter = Counter::new("test_grpc_bytes_transferred_total", "help").unwrap();
    reg.register(Box::new(counter.clone())).unwrap();
    let handler = DataTransferStatsHandler::new(counter.clone());
    assert_eq!(counter.get(), 0.0);
    handler.handle_rpc(RpcStats::Begin);
    handler.handle_rpc(RpcStats::End);
    handler.handle_rpc(RpcStats::OutHeader);
    handler.handle_rpc(RpcStats::OutTrailer { wire_length: 100 });
    handler.handle_rpc(RpcStats::InHeader { wire_length: 10 });
    handler.handle_rpc(RpcStats::InPayload { wire_length: 20 });
    handler.handle_rpc(RpcStats::InTrailer { wire_length: 30 });
    handler.handle_rpc(RpcStats::OutPayload { wire_length: 40 });
    assert_eq!(counter.get(), 100.0);
}

struct FakePool {
    max_buffer_cap: usize,
    buffers: Mutex<Vec<SharedBytes>>,
}

impl FakePool {
    fn new(max_buffer_cap: usize) -> Self {
        Self {
            max_buffer_cap,
            buffers: Mutex::new(Vec::new()),
        }
    }
}

impl Pool for FakePool {
    fn get(&self) -> SharedBytes {
        self.buffers
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_else(|| Arc::new(Mutex::new(Vec::with_capacity(DEFAULT_POOL_BUFFER_CAP))))
    }

    fn put(&self, s: SharedBytes) {
        let capacity = s.lock().unwrap().capacity();
        if self.max_buffer_cap > 0 && capacity > self.max_buffer_cap {
            return;
        }
        self.buffers.lock().unwrap().push(s);
    }
}

// Upstream: pkg/util/requestbuffers_test.go::TestRequestBuffers
#[test]
fn test_request_buffers() {
    let rb = RequestBuffers::with_pool(Arc::new(FakePool::new(0)));
    let b = rb.get(1024);
    assert!(b.capacity() >= 1024);
    assert_eq!(b.len(), 0);
    b.extend_from_slice(b"test");
    let ptr = b.as_ptr();
    rb.cleanup();
    let b1 = rb.get(1024);
    assert_eq!(b1.as_ptr(), ptr);
    assert!(b1.capacity() >= 1024);
    assert_eq!(b1.len(), 0);
    rb.cleanup();

    let nil = RequestBuffers::new(None);
    let b = nil.get(1024);
    assert!(b.capacity() >= 1024);
    assert_eq!(b.len(), 0);
}

// Upstream: pkg/util/requestbuffers_test.go::TestRequestsBuffersMaxPoolBufferSize
#[test]
fn test_requests_buffers_max_pool_buffer_size() {
    let rb = RequestBuffers::with_pool(Arc::new(FakePool::new(DEFAULT_POOL_BUFFER_CAP)));
    let b0 = rb.get(DEFAULT_POOL_BUFFER_CAP);
    let ptr = b0.as_ptr();
    rb.cleanup();
    let b1 = rb.get(DEFAULT_POOL_BUFFER_CAP);
    assert_eq!(b1.as_ptr(), ptr);

    let rb = RequestBuffers::with_pool(Arc::new(BufferPool::new(DEFAULT_POOL_BUFFER_CAP)));
    let b0 = rb.get(DEFAULT_POOL_BUFFER_CAP + 1);
    let ptr = b0.as_ptr();
    rb.cleanup();
    let b1 = rb.get(DEFAULT_POOL_BUFFER_CAP + 1);
    assert_ne!(b1.as_ptr(), ptr);
}

// Upstream: pkg/util/process/collector_test.go::TestProcessCollector
#[test]
fn test_process_collector() {
    let dir = tempfile::tempdir().unwrap();
    let maps = ProcessCollector::process_maps_path(dir.path(), 1);
    let limit = ProcessCollector::vm_maps_limit_path(dir.path());
    std::fs::create_dir_all(maps.parent().unwrap()).unwrap();
    std::fs::create_dir_all(limit.parent().unwrap()).unwrap();
    std::fs::write(&maps, b"1\n2\n3\n4\n5\n").unwrap();
    std::fs::write(&limit, b"262144\n").unwrap();

    let collector = ProcessCollector::new_with_proc(1, dir.path()).unwrap();
    let reg = Registry::new();
    reg.register(Box::new(collector)).unwrap();
    let families = reg.gather();
    let names: Vec<&str> = families.iter().map(|m| m.get_name()).collect();
    assert!(names.contains(&"process_memory_map_areas"));
    assert!(names.contains(&"process_memory_map_areas_limit"));
    let value = |name: &str| {
        families
            .iter()
            .find(|m| m.get_name() == name)
            .and_then(|m| m.get_metric().first())
            .map(|m| m.get_gauge().get_value())
    };
    assert_eq!(value("process_memory_map_areas"), Some(5.0));
    assert_eq!(value("process_memory_map_areas_limit"), Some(262144.0));
}

// Upstream: pkg/util/process/collector_test.go::TestProcessCollector_UnsupportedPlatform
#[test]
fn test_process_collector_unsupported_platform() {
    let err = ProcessCollector::new_with_proc(1, std::path::Path::new("/path/to/invalid/proc"))
        .err()
        .unwrap();
    assert_eq!(err, "unsupported platform");
}

// Upstream: pkg/util/test/histogram_test.go::TestSampleHistogram
#[test]
fn test_sample_histogram() {
    use mimir_common::test_util::histogram::{
        generate_test_histogram, generate_test_sample_histogram, histogram_to_float,
        sample_from_float,
    };
    for i in [0, 1, 3, 100] {
        let fh = histogram_to_float(&generate_test_histogram(i));
        assert_eq!(
            sample_from_float(&fh),
            generate_test_sample_histogram(i),
            "histogram i={i}"
        );
    }
}

// Upstream: pkg/util/test/histogram_test.go::TestSampleFloatHistogram
#[test]
fn test_sample_float_histogram() {
    use mimir_common::test_util::histogram::{
        generate_test_float_histogram, generate_test_sample_histogram, sample_from_float,
    };
    for i in [0, 1, 3, 100] {
        let fh = generate_test_float_histogram(i);
        assert_eq!(
            sample_from_float(&fh),
            generate_test_sample_histogram(i),
            "float histogram i={i}"
        );
    }
}
