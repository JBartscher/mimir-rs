#![allow(clippy::unwrap_used)]
//! Regression tests for the wave-1 OTLP and Influx conformance findings
//! (I2-I6). Request bodies are the live-twin captures against Go Mimir 3.2.5
//! (pkg/distributor/otel.go, influx.go, influxpush/parser.go).

use std::sync::{Arc, Mutex};

use http::{Request, Response};
use mimir_distributor::otel::{
    influx_handler, otlp_handler, InfluxHandlerConfig, OtlpHandlerConfig, OtlpPushRequest,
};
use mimir_proto::cortexpb::{TimeSeries, WriteRequest};

const GAUGE_JSON: &str = r#"{"resourceMetrics":[{"scopeMetrics":[{"scope":{"name":"conformance"},"metrics":[{"name":"ingest_demo_room","unit":"s","gauge":{"dataPoints":[{"startTimeUnixNano":"1797099119791000000","timeUnixNano":"1797099120791000000","asDouble":5.25}]}}]}]}]}"#;
const EXP_HIST_JSON: &str = r#"{"resourceMetrics":[{"scopeMetrics":[{"scope":{"name":"conformance"},"metrics":[{"name":"ingest_demo_exp","exponentialHistogram":{"aggregationTemporality":2,"dataPoints":[{"startTimeUnixNano":"1797099119791000000","timeUnixNano":"1797099120791000000","count":"3","sum":1.5,"scale":-1,"positive":{"offset":-1,"bucketCounts":["3"]}}]}}]}]}]}"#;
const LOW_SCALE_JSON: &str = r#"{"resourceMetrics":[{"scopeMetrics":[{"scope":{"name":"conformance"},"metrics":[{"name":"ingest_demo_scale_low","exponentialHistogram":{"aggregationTemporality":2,"dataPoints":[{"startTimeUnixNano":"1797099119791000000","timeUnixNano":"1797099120791000000","count":"1","sum":1.5,"scale":-5,"positive":{"offset":0,"bucketCounts":["1"]}}]}}]}]}]}"#;

type Captured = Arc<Mutex<Vec<WriteRequest>>>;

fn capture(
    seen: Captured,
) -> impl Fn(&mut OtlpPushRequest) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
       + Send
       + Sync
       + 'static {
    move |req: &mut OtlpPushRequest| {
        seen.lock().unwrap().push(req.write_request().clone());
        Ok(())
    }
}

fn otlp_json(body: &str) -> (Response<Vec<u8>>, Vec<WriteRequest>) {
    let seen: Captured = Arc::default();
    let handler = otlp_handler(
        OtlpHandlerConfig {
            tenant_id: "write-demo".to_string(),
            ..OtlpHandlerConfig::default()
        },
        capture(Arc::clone(&seen)),
    );
    let request = Request::builder()
        .method("POST")
        .uri("/otlp/v1/metrics")
        .header("content-type", "application/json")
        .header("x-scope-orgid", "write-demo")
        .body(body.as_bytes().to_vec())
        .unwrap();
    let response = handler(request);
    let seen = seen.lock().unwrap().clone();
    (response, seen)
}

fn label<'a>(series: &'a TimeSeries, name: &str) -> Option<&'a str> {
    series
        .labels
        .iter()
        .find(|l| l.name_str().unwrap_or_default() == name)
        .and_then(|l| l.value_str().ok())
}

fn names(requests: &[WriteRequest]) -> Vec<String> {
    requests
        .iter()
        .flat_map(|r| r.timeseries.iter())
        .filter_map(|s| label(s, "__name__").map(ToOwned::to_owned))
        .filter(|n| n != "target_info")
        .collect()
}

// I2: Go defaults -distributor.otel-metric-suffixes-enabled=false, so the
// derived strategy is UnderscoreEscapingWithoutSuffixes and no unit suffix is added.
// I4: the JSON request gets a JSON response.
#[test]
fn i2_i4_default_limits_add_no_suffix_and_mirror_json_content_type() {
    let (response, seen) = otlp_json(GAUGE_JSON);
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(response.headers()["x-content-type-options"], "nosniff");
    assert_eq!(response.headers()["content-length"], "2");
    assert_eq!(response.body().as_slice(), b"{}");
    assert_eq!(names(&seen), vec!["ingest_demo_room".to_string()]);
}

// I3: signed scale and offset survive JSON decoding.
#[test]
fn i3_json_exponential_histogram_keeps_negative_scale_and_offset() {
    let (response, seen) = otlp_json(EXP_HIST_JSON);
    assert_eq!(response.status(), 200);
    let series: Vec<&TimeSeries> = seen
        .iter()
        .flat_map(|r| r.timeseries.iter())
        .filter(|s| label(s, "__name__") == Some("ingest_demo_exp"))
        .collect();
    assert_eq!(series.len(), 1);
    let h = &series[0].histograms[0];
    assert_eq!(h.schema, -1);
    assert_eq!(h.positive_spans.len(), 1);
    assert_eq!(h.positive_spans[0].offset, 0);
    assert_eq!(h.positive_spans[0].length, 1);
    assert_eq!(h.positive_deltas, vec![3]);
}

// I3 + I4: Go "otlp-json-low-scale" capture, error body and JSON content type.
#[test]
fn i3_json_low_scale_is_rejected_with_go_json_error() {
    let (response, _) = otlp_json(LOW_SCALE_JSON);
    assert_eq!(response.status(), 400);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(response.headers()["x-content-type-options"], "nosniff");
    assert_eq!(
        String::from_utf8_lossy(response.body()),
        r#"{"code":400,"message":"otlp parse error: cannot convert exponential to native histogram. Scale must be \u003e= -4, was -5"}"#
    );
    assert_eq!(response.headers()["content-length"], "123");
}

fn influx(line: &str) -> (u16, Vec<WriteRequest>) {
    let seen: Captured = Arc::default();
    let handler = influx_handler(
        InfluxHandlerConfig {
            max_recv_msg_size: 1 << 20,
            ..InfluxHandlerConfig::default()
        },
        capture(Arc::clone(&seen)),
    );
    let request = Request::builder()
        .method("POST")
        .uri("/api/v1/push/influx/write?precision=ms")
        .header("content-type", "text/plain")
        .header("x-scope-orgid", "write-demo")
        .body(line.as_bytes().to_vec())
        .unwrap();
    let status = handler(request).status().as_u16();
    let seen = seen.lock().unwrap().clone();
    (status, seen)
}

// I5: a string field is skipped; its numeric sibling is still ingested.
#[test]
fn i5_influx_string_field_is_skipped() {
    let (status, seen) =
        influx("ingest_demo_mixed,location=west temp=12.5,state=\"warm\" 1797099120791\n");
    assert_eq!(status, 204);
    let series: Vec<&TimeSeries> = seen.iter().flat_map(|r| r.timeseries.iter()).collect();
    assert_eq!(series.len(), 1);
    assert_eq!(label(series[0], "__name__"), Some("ingest_demo_mixed_temp"));
    assert_eq!(label(series[0], "location"), Some("west"));
    assert_eq!(series[0].samples[0].value, 12.5);
    assert_eq!(series[0].samples[0].timestamp_ms, 1_797_099_120_791);
}

// I6: an escaped space stays inside the tag value.
#[test]
fn i6_influx_escaped_tag_space() {
    let (status, seen) =
        influx("ingest_demo_escaped,location=west\\ hall temp=12.5 1797099120791\n");
    assert_eq!(status, 204);
    let series: Vec<&TimeSeries> = seen.iter().flat_map(|r| r.timeseries.iter()).collect();
    assert_eq!(series.len(), 1);
    assert_eq!(
        label(series[0], "__name__"),
        Some("ingest_demo_escaped_temp")
    );
    assert_eq!(label(series[0], "location"), Some("west hall"));
    assert_eq!(label(series[0], "__proxy_source__"), Some("influx"));
}
