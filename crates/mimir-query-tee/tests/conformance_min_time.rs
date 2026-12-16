#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/codec.go (DecodeMetricsQueryRequest),
//! stats.go (ExtractMinMaxTime) and prometheus promql/engine.go (FindMinMaxTime)

use std::sync::Arc;

use bytes::Bytes;
use chrono::{TimeZone, Utc};
use http::Request;
use mimir_query_tee::comparator::ModelTime;
use mimir_query_tee::endpoint::QueryRequestDecoder;
use mimir_query_tee::CodecQueryDecoder;

const NOW_MS: i64 = 1_700_000_000_000;
const LOOKBACK_MS: i64 = 300_000;

fn decoder() -> CodecQueryDecoder {
    CodecQueryDecoder {
        lookback_delta: std::time::Duration::from_millis(LOOKBACK_MS as u64),
        now: Arc::new(|| {
            Utc.timestamp_millis_opt(NOW_MS)
                .single()
                .unwrap_or_else(Utc::now)
        }),
    }
}

fn get(path_and_query: &str) -> Request<Bytes> {
    Request::builder()
        .method("GET")
        .uri(path_and_query)
        .body(Bytes::new())
        .unwrap_or_else(|e| panic!("{e}"))
}

fn enc(query: &str) -> String {
    url::form_urlencoded::byte_serialize(query.as_bytes()).collect()
}

fn instant(query: &str, extra: &str) -> Option<i64> {
    decoder()
        .decode_min_time(&get(&format!(
            "/api/v1/query?time=1700000000&query={}{extra}",
            enc(query)
        )))
        .map(|t: ModelTime| t.0)
}

fn range(query: &str, extra: &str) -> Option<i64> {
    decoder()
        .decode_min_time(&get(&format!(
            "/api/v1/query_range?start=1700000000&end=1700003600&step=60&query={}{extra}",
            enc(query)
        )))
        .map(|t: ModelTime| t.0)
}

#[test]
fn instant_queries_use_findminmaxtime() {
    assert_eq!(instant("up", ""), Some(NOW_MS - LOOKBACK_MS + 1));
    assert_eq!(
        instant("increase(x[30d])", ""),
        Some(NOW_MS - 30 * 86_400_000 + 1)
    );
    assert_eq!(
        instant("rate(x[5m] offset 7d)", ""),
        Some(NOW_MS - 300_000 - 7 * 86_400_000 + 1)
    );
    assert_eq!(
        instant("max_over_time(x[1d:])", ""),
        Some(NOW_MS - 86_400_000 - LOOKBACK_MS + 1)
    );
    assert_eq!(instant("x @ 1000", ""), Some(1_000_000 - LOOKBACK_MS + 1));
    assert_eq!(
        instant("up + increase(x[2d])", ""),
        Some(NOW_MS - 2 * 86_400_000 + 1)
    );
}

#[test]
fn selector_free_queries_yield_unix_epoch_not_unset() {
    assert_eq!(instant("1 + 1", ""), Some(0));
}

#[test]
fn undecodable_requests_yield_no_time() {
    assert_eq!(instant("up{", ""), None);
    assert_eq!(
        decoder().decode_min_time(&get("/api/v1/query_exemplars?query=up&time=1700000000")),
        None
    );
    assert_eq!(
        decoder().decode_min_time(&get(
            "/api/v1/query_range?start=1700000000&end=1700003600&step=0&query=up"
        )),
        None
    );
    assert_eq!(instant("up", "&lookback_delta=0"), None);
    assert_eq!(
        decoder().decode_min_time(&get(
            "/api/v1/query_range?start=1700000000&end=1700864000&step=1&query=up"
        )),
        None
    );
}

#[test]
fn lookback_delta_param_overrides_default() {
    assert_eq!(
        instant("up", "&lookback_delta=1m"),
        Some(NOW_MS - 60_000 + 1)
    );
}

#[test]
fn range_queries_start_from_the_request_start() {
    assert_eq!(range("up", ""), Some(1_700_000_000_000 - LOOKBACK_MS + 1));
    assert_eq!(
        range("sum(rate(x[1h]))", ""),
        Some(1_700_000_000_000 - 3_600_000 + 1)
    );
}

#[test]
fn missing_instant_time_defaults_to_now() {
    let min = decoder().decode_min_time(&get(&format!("/api/v1/query?query={}", enc("up"))));
    assert_eq!(min.map(|t| t.0), Some(NOW_MS - LOOKBACK_MS + 1));
}

#[test]
fn form_body_values_take_precedence_over_url_query() {
    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/query?time=1&query=up")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Bytes::from("time=1700000000&query=increase%28x%5B1d%5D%29"))
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        decoder().decode_min_time(&req).map(|t| t.0),
        Some(NOW_MS - 86_400_000 + 1)
    );
}
