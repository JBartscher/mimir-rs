#![allow(clippy::unwrap_used)]
//! Regression tests for the wave-1 distributor conformance hunt findings.
//!
//! Expected bytes come from Go Mimir 3.2.5 (pkg/distributor/push.go,
//! pkg/util/http.go, pkg/distributor/http_admin.go, ha_tracker_nop.go,
//! distributor.go) captured against the live twin.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use mimir_config::ModelDuration;
use mimir_distributor::distributor_test_support::{
    make_write_request, prepare, prepare_ingest_storage, PrepConfig, Prepared,
};
use mimir_distributor::http_admin::{ha_tracker_disabled_handler, render_all_user_stats};
use mimir_distributor::http_server::{router, HttpPushHandler};
use mimir_distributor::push::{PushMetrics, RetryConfig};
use mimir_distributor::query::{UserIDStats, UserStats};
use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest};
use mimir_proto::zerocopy::from_write_request_to_rw2;
use prost::Message;
use tower::ServiceExt;

const RW1: &str = "application/x-protobuf";
const RW2: &str = "application/x-protobuf;proto=io.prometheus.write.v2.Request";

fn snappy(body: &[u8]) -> Vec<u8> {
    snap::raw::Encoder::new()
        .compress_vec(body)
        .expect("snappy")
}

fn handler(prepared: &Prepared) -> HttpPushHandler {
    HttpPushHandler {
        distributor: Arc::new(prepared.distributor.clone()),
        metrics: Arc::new(PushMetrics::new(None)),
        retry: RetryConfig::default(),
        max_request_size: 1024 * 1024,
        allow_skip_label_name_validation: false,
        allow_skip_label_count_validation: false,
    }
}

fn request(body: Vec<u8>, content_type: &str, extra: &[(&str, &str)]) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/api/v1/push")
        .header("x-scope-orgid", "write-demo")
        .header("content-type", content_type);
    for (name, value) in extra {
        builder = builder.header(*name, *value);
    }
    builder.body(Body::from(body)).expect("request")
}

async fn send(handler: HttpPushHandler, req: Request<Body>) -> (StatusCode, HeaderMap, String) {
    let response = router(handler).oneshot(req).await.expect("response");
    let status = response.status();
    let headers = response.headers().clone();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, headers, String::from_utf8_lossy(&body).into_owned())
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn assert_go_http_error(headers: &HeaderMap) {
    assert_eq!(
        header(headers, "content-type"),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(header(headers, "x-content-type-options"), Some("nosniff"));
}

fn series(name: &str, value: f64) -> WriteRequest {
    WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                LabelPair::from_strs("__name__", name),
                LabelPair::from_strs("job", "a"),
            ],
            samples: vec![Sample {
                value,
                timestamp_ms: 1_797_099_399_430,
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn scrape(registry: &prometheus::Registry, family: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut text = String::new();
    prometheus::TextEncoder::new()
        .encode_utf8(&registry.gather(), &mut text)
        .expect("encode");
    for line in text.lines() {
        if line.starts_with(&format!("{family}{{")) || line.starts_with(&format!("{family} ")) {
            out.push(line.to_string());
        }
    }
    out
}

// S5: Go "utf" capture. Invalid metric name is BAD_DATA -> 400 via http.Error.
#[tokio::test]
async fn s5_invalid_metric_name_is_400_with_go_http_error_framing() {
    let prepared = prepare(PrepConfig::default());
    let mut req = series("δοκιμή", 2.0);
    req.timeseries[0].labels = vec![
        LabelPair::from_strs("__name__", "δοκιμή"),
        LabelPair::from_strs("温度", "a"),
    ];
    let (status, headers, body) = send(
        handler(&prepared[0]),
        request(snappy(&req.encode_to_vec()), RW1, &[]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_go_http_error(&headers);
    assert!(header(&headers, "retry-after").is_none());
    assert_eq!(
        body,
        "received a series with invalid metric name: ' (non-ascii characters removed)' (err-mimir-metric-name-invalid)\n"
    );
}

// S5: ingester BAD_DATA (duplicate / out-of-order sample) maps to 400, not 500.
#[tokio::test]
async fn s5_ingester_bad_data_is_400_without_retry_after() {
    let prepared = prepare(PrepConfig::default());
    prepared[0].ingesters[0]
        .soft_push_error
        .store(true, Ordering::SeqCst);
    let (status, headers, body) = send(
        handler(&prepared[0]),
        request(snappy(&series("edge_time", 2.0).encode_to_vec()), RW1, &[]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_go_http_error(&headers);
    assert!(header(&headers, "retry-after").is_none());
    assert!(body.starts_with("send data to ingesters: failed pushing to ingester ingester-0: "));
    assert!(body.ends_with('\n'));
}

// S6: Go "empty-wire" capture.
#[tokio::test]
async fn s6_empty_body_reports_go_snappy_decoded_length_error() {
    let prepared = prepare(PrepConfig::default());
    let (status, headers, body) = send(
        handler(&prepared[0]),
        request(Vec::new(), RW1, &[("content-encoding", "snappy")]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_go_http_error(&headers);
    assert_eq!(
        body,
        "getting snappy decoded length: snappy: corrupt input\n"
    );

    let corrupt = vec![0x10, 0x00];
    let (_, _, body) = send(handler(&prepared[0]), request(corrupt, RW1, &[])).await;
    assert_eq!(body, "decompress snappy: snappy: corrupt input\n");
}

// Success responses carry no Content-Type and no Server-Timing without a delay.
#[tokio::test]
async fn success_response_matches_go_headers() {
    let prepared = prepare(PrepConfig::default());
    let (status, headers, body) = send(
        handler(&prepared[0]),
        request(snappy(&series("edge_plus", 1.0).encode_to_vec()), RW1, &[]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "");
    assert!(header(&headers, "content-type").is_none());
    assert!(header(&headers, "server-timing").is_none());
}

// P2-5: Go always snappy-decodes /api/v1/push regardless of Content-Encoding.
#[tokio::test]
async fn p2_5_content_encoding_is_ignored() {
    let prepared = prepare(PrepConfig::default());
    let (status, _, body) = send(
        handler(&prepared[0]),
        request(
            snappy(&series("gzip_label", 1.0).encode_to_vec()),
            RW1,
            &[("content-encoding", "gzip")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, _, body) = send(
        handler(&prepared[0]),
        request(
            series("raw_proto", 1.0).encode_to_vec(),
            RW1,
            &[("content-encoding", "identity")],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("snappy: corrupt input"), "{body}");
}

// P2-6: an oversized Content-Length is reported as the compressed size.
#[tokio::test]
async fn p2_6_oversize_message_uses_content_length() {
    let prepared = prepare(PrepConfig::default());
    let mut h = handler(&prepared[0]);
    h.max_request_size = 16;
    let wire = snappy(&series("too_large", 1.0).encode_to_vec());
    let len = wire.len().to_string();
    let (status, headers, body) =
        send(h, request(wire.clone(), RW1, &[("content-length", &len)])).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_go_http_error(&headers);
    assert!(
        body.contains(&format!(
            "its message size of {} bytes (compressed) is larger than the allowed limit of 16 bytes",
            wire.len()
        )),
        "{body}"
    );
    assert!(body.ends_with('\n'));
    assert_eq!(prepared[0].ingesters[0].count_calls("Push"), 0);
}

// P2-1: Go does not trim parameters, so "; proto=..." is RW1.
#[tokio::test]
async fn p2_1_spaced_proto_parameter_is_remote_write_1() {
    let prepared = prepare(PrepConfig::default());
    let (status, headers, body) = send(
        handler(&prepared[0]),
        request(
            snappy(&series("spaced", 1.0).encode_to_vec()),
            "application/x-protobuf; proto=io.prometheus.write.v2.Request",
            &[],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(header(&headers, "x-prometheus-remote-write-samples-written").is_none());
}

// P2-2: Go writes the 400 for a malformed Content-Type, then still pushes as RW1.
#[tokio::test]
async fn p2_2_malformed_content_type_writes_400_and_still_pushes() {
    let prepared = prepare(PrepConfig::default());
    let (status, headers, body) = send(
        handler(&prepared[0]),
        request(
            snappy(&series("malformed_ct", 1.0).encode_to_vec()),
            "application/x-protobuf;proto",
            &[],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_go_http_error(&headers);
    assert_eq!(
        body,
        "as per https://www.rfc-editor.org/rfc/rfc9110#parameter expected parameters to be key-values, got proto in application/x-protobuf;proto content-type\n"
    );
    assert_eq!(prepared[0].ingesters[0].count_calls("Push"), 1);
}

// P1-12: Retry-After grows with the Retry-Attempt request header.
#[tokio::test]
async fn p1_12_retry_after_honors_retry_attempt() {
    let prepared = prepare(PrepConfig {
        happy_ingesters: 0,
        ..Default::default()
    });
    let retry = RetryConfig {
        enabled: true,
        min_backoff: Duration::from_secs(10),
        max_backoff: Duration::from_secs(1000),
    };
    let mut h = handler(&prepared[0]);
    h.retry = retry.clone();
    let wire = snappy(&series("retry", 1.0).encode_to_vec());
    let (status, _, _) = send(h.clone(), request(wire.clone(), RW1, &[])).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    for _ in 0..10 {
        let (_, headers, _) = send(h.clone(), request(wire.clone(), RW1, &[])).await;
        let secs: u64 = header(&headers, "retry-after").unwrap().parse().unwrap();
        assert!((10..=15).contains(&secs), "attempt 1: {secs}");
        let (_, headers, _) = send(
            h.clone(),
            request(wire.clone(), RW1, &[("retry-attempt", "5")]),
        )
        .await;
        let secs: u64 = header(&headers, "retry-after").unwrap().parse().unwrap();
        assert!((80..=240).contains(&secs), "attempt 5: {secs}");
    }
}

// P2-4: Server-Timing is emitted whenever an artificial delay is configured.
#[tokio::test]
async fn p2_4_server_timing_reports_artificial_delay() {
    let prepared = prepare(PrepConfig {
        limits: mimir_config::LimitsConfig {
            ingestion_artificial_delay: ModelDuration(Duration::from_millis(5).as_nanos() as i64),
            ..Default::default()
        },
        ..Default::default()
    });
    let (status, headers, _) = send(
        handler(&prepared[0]),
        request(snappy(&series("delayed", 1.0).encode_to_vec()), RW1, &[]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let timing = header(&headers, "server-timing").expect("server-timing");
    let dur: f64 = timing
        .strip_prefix("artificial_delay;dur=")
        .expect("prefix")
        .parse()
        .expect("ms");
    assert!((0.0..=5.5).contains(&dur), "{timing}");
}

// P1-11: requests_in_total carries version="2.0" for RW2, and cleanup drops both.
#[tokio::test]
async fn p1_11_requests_in_total_version_label() {
    let prepared = prepare(PrepConfig::default());
    let req = make_write_request(1_000, 1, 0, false, false, "rw_version");
    let rw2 = from_write_request_to_rw2(&req, 0, None)
        .expect("rw2")
        .encode_to_vec();
    let (status, _, body) = send(handler(&prepared[0]), request(snappy(&rw2), RW2, &[])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _, _) = send(
        handler(&prepared[0]),
        request(snappy(&req.encode_to_vec()), RW1, &[]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let family = "cortex_distributor_requests_in_total";
    assert_eq!(
        scrape(&prepared[0].registry, family),
        vec![
            format!("{family}{{user=\"write-demo\",version=\"1.0\"}} 1"),
            format!("{family}{{user=\"write-demo\",version=\"2.0\"}} 1"),
        ]
    );
    prepared[0].distributor.cleanup_inactive_user("write-demo");
    assert!(scrape(&prepared[0].registry, family).is_empty());
}

// A1: instance-limit gauges and zero rejection counters exist at startup and
// follow runtime limit changes.
#[tokio::test]
async fn a1_instance_limit_gauges_and_zero_rejection_counters() {
    let inflight = Arc::new(AtomicI64::new(2000));
    let source = Arc::clone(&inflight);
    let prepared = prepare(PrepConfig {
        configure: Some(Box::new(move |cfg| {
            let source = Arc::clone(&source);
            cfg.instance_limits_fn = Some(Arc::new(move || {
                mimir_distributor::instance_limits::InstanceLimits {
                    max_inflight_push_requests: source.load(Ordering::SeqCst),
                    ..Default::default()
                }
            }));
        })),
        ..Default::default()
    });
    let limits = "cortex_distributor_instance_limits";
    assert_eq!(
        scrape(&prepared[0].registry, limits),
        vec![
            format!("{limits}{{limit=\"max_inflight_push_requests\"}} 2000"),
            format!("{limits}{{limit=\"max_inflight_push_requests_bytes\"}} 0"),
            format!("{limits}{{limit=\"max_ingestion_rate\"}} 0"),
        ]
    );
    inflight.store(7, Ordering::SeqCst);
    assert_eq!(
        scrape(&prepared[0].registry, limits)[0],
        format!("{limits}{{limit=\"max_inflight_push_requests\"}} 7")
    );
    let rejected = "cortex_distributor_instance_rejected_requests_total";
    assert_eq!(
        scrape(&prepared[0].registry, rejected),
        vec![
            format!("{rejected}{{reason=\"distributor_max_inflight_push_requests\"}} 0"),
            format!("{rejected}{{reason=\"distributor_max_inflight_push_requests_bytes\"}} 0"),
            format!("{rejected}{{reason=\"distributor_max_ingestion_rate\"}} 0"),
        ]
    );
}

// K2: partition errors are wrapped as Go: send data to partitions ->
// deadline wrap -> failed pushing to partitions.
#[tokio::test]
async fn k2_partition_errors_keep_go_wrap_order() {
    let prepared = prepare_ingest_storage(PrepConfig::default());
    let p = &prepared[0];
    p.partition_writer.set_fail(true);
    let err = p
        .distributor
        .push_request("user", series("partition_fail", 1.0))
        .await
        .expect_err("fail");
    assert_eq!(
        err.message,
        "send data to partitions: failed pushing to partitions: partition write failed"
    );
    p.partition_writer.set_fail(false);

    p.partition_writer.set_error(Arc::new(
        mimir_common::errors::ContextError::DeadlineExceeded,
    ));
    let err = p
        .distributor
        .push_request("user", series("partition_deadline", 1.0))
        .await
        .expect_err("deadline");
    assert_eq!(
        err.message,
        "send data to partitions: exceeded configured distributor remote timeout: failed pushing to partitions: context deadline exceeded"
    );
    assert_eq!(err.grpc_code, mimir_common::errors::Code::DeadlineExceeded);
    assert_eq!(mimir_distributor::push::to_http_status(&err), 500);
}

#[tokio::test]
async fn k2_partition_data_item_too_large_is_bad_data() {
    let prepared = prepare_ingest_storage(PrepConfig::default());
    let p = &prepared[0];
    p.partition_writer.set_max_record_size(1);
    let err = p
        .distributor
        .push_request("user", series("too_large", 1.0))
        .await
        .expect_err("too large");
    assert!(
        err.message
            .starts_with("send data to partitions: failed pushing to partitions: "),
        "{}",
        err.message
    );
    assert_eq!(mimir_distributor::push::to_http_status(&err), 400);
}

fn demo_stats() -> Vec<UserIDStats> {
    vec![
        UserIDStats {
            user_id: "query-demo".to_string(),
            stats: UserStats {
                ingestion_rate: 0.8666666666666667,
                num_series: 1,
                api_ingestion_rate: 0.8666666666666667,
                rule_ingestion_rate: 0.0,
            },
        },
        UserIDStats {
            user_id: "write-demo".to_string(),
            stats: UserStats {
                ingestion_rate: 0.0,
                num_series: 13,
                api_ingestion_rate: 0.0,
                rule_ingestion_rate: 0.0,
            },
        },
    ]
}

async fn body_string(response: axum::response::Response) -> String {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    String::from_utf8_lossy(&bytes).into_owned()
}

// A6: Go capture for Accept: application/json.
#[tokio::test]
async fn a6_all_user_stats_json_is_sorted_array() {
    let mut headers = HeaderMap::new();
    headers.insert("accept", HeaderValue::from_static("application/json"));
    let response = render_all_user_stats(demo_stats(), &headers, 3, SystemTime::now());
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        header(response.headers(), "content-type"),
        Some("text/plain; charset=utf-8")
    );
    let body = body_string(response).await;
    assert_eq!(
        body,
        "[{\"userID\":\"write-demo\",\"ingestionRate\":0,\"numSeries\":13,\"APIIngestionRate\":0,\"RuleIngestionRate\":0},{\"userID\":\"query-demo\",\"ingestionRate\":0.8666666666666667,\"numSeries\":1,\"APIIngestionRate\":0.8666666666666667,\"RuleIngestionRate\":0}]\n"
    );
    assert_eq!(body.len(), 235);
}

// A6: Go capture for Accept: */*.
#[tokio::test]
async fn a6_all_user_stats_html_without_json_accept() {
    let mut headers = HeaderMap::new();
    headers.insert("accept", HeaderValue::from_static("*/*"));
    let now = SystemTime::UNIX_EPOCH + Duration::new(1_797_099_130, 882_866);
    let response = render_all_user_stats(demo_stats(), &headers, 3, now);
    assert_eq!(
        header(response.headers(), "content-type"),
        Some("text/html; charset=utf-8")
    );
    let body = body_string(response).await;
    assert!(body.starts_with("<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Ingester Stats</title>\n</head>\n<body>\n<h1>Ingester Stats</h1>\n<p>Current time: 2026-12-12 18:12:10.000882866 &#43;0000 UTC</p>\n"), "{body}");
    assert!(body.contains("currently set to 3</b>"));
    let write = body.find("<td>write-demo</td>").expect("write-demo row");
    let query = body.find("<td>query-demo</td>").expect("query-demo row");
    assert!(write < query);
    assert!(body.contains("<td align='right'>0.87</td>"));
}

// A7: Go nopHaTracker serves http.NotFoundHandler.
#[tokio::test]
async fn a7_disabled_ha_tracker_is_go_404() {
    let response = ha_tracker_disabled_handler().await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_go_http_error(response.headers());
    assert_eq!(body_string(response).await, "404 page not found\n");
}
