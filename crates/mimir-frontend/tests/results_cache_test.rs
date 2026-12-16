//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/results_cache_test.go.

use std::time::Duration;

use mimir_frontend::querymiddleware::results_cache::*;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::FloatSample;
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};

const STEP: i64 = 10;

fn mk_api_response(start: i64, end: i64, step: i64) -> Response {
    let mut samples = Vec::new();
    let mut t = start;
    while t <= end {
        samples.push(FloatSample {
            value: t as f64,
            timestamp_ms: t,
        });
        t += step;
    }
    Response::Prometheus(mimir_proto::queryrangepb::PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: vec![SampleStream {
                labels: vec![LabelAdapter {
                    name: "foo".to_string(),
                    value: "bar".to_string(),
                }],
                samples,
                histograms: Vec::new(),
            }],
        }),
        ..Default::default()
    })
}

fn mk_extent(start: i64, end: i64) -> CacheExtent {
    mk_extent_with_step_and_query_time(start, end, 10, 0)
}

fn mk_extent_with_step_and_query_time(
    start: i64,
    end: i64,
    step: i64,
    query_time: i64,
) -> CacheExtent {
    CacheExtent {
        start,
        end,
        response: Some(
            marshal_response_any(&mk_api_response(start, end, step))
                .unwrap_or_else(|err| panic!("{err}")),
        ),
        trace_id: String::new(),
        query_timestamp_ms: query_time,
    }
}

fn request(
    start: i64,
    end: i64,
    step: i64,
    query: &str,
) -> mimir_frontend::PrometheusRangeQueryRequest {
    let expr = mimir_promql::parse_expr(query)
        .0
        .unwrap_or_else(|| panic!("parse returned no expression for {query:?}"));
    mimir_frontend::PrometheusRangeQueryRequest::new(
        "/".to_string(),
        Vec::new(),
        start,
        end,
        step,
        Duration::from_secs(300),
        Some(expr),
        Default::default(),
        None,
        String::new(),
        Vec::new(),
    )
}

#[test]
// Upstream: pkg/frontend/querymiddleware/results_cache_test.go::TestResultsCacheConfig_Validate
fn test_results_cache_config_validate() {
    let mut cfg = ResultsCacheConfig::default();
    assert!(cfg.validate().is_ok());

    cfg.backend = "memcached".to_string();
    cfg.memcached_addresses = vec!["localhost".to_string()];
    assert!(cfg.validate().is_ok());

    cfg.memcached_addresses.clear();
    assert_eq!(
        cfg.validate().err().as_deref(),
        Some("no memcached addresses provided")
    );

    cfg.backend = "unsupported".to_string();
    assert!(cfg
        .validate()
        .err()
        .unwrap_or_default()
        .contains("unsupported cache backend"));
}

#[test]
// Upstream: pkg/frontend/querymiddleware/results_cache_test.go::TestIsRequestCachable
fn test_is_request_cachable() {
    let max_cache_time = 150_000;
    let cases = [
        ("metric @ 123", 0, 125_000, 5, false, true),
        ("metric @ 127", 0, 125_000, 5, false, false),
        ("metric @ 151", 0, 200_000, 5, false, false),
        ("metric @ start()", 100_000, 200_000, 5, false, true),
        ("metric @ end()", 100_000, 200_000, 5, false, false),
        ("rate(metric[5m] @ 123)", 0, 125_000, 5, false, true),
        ("rate(metric[5m] @ 127)", 0, 125_000, 5, false, false),
        (
            "sum_over_time(rate(metric[1m])[10m:1m] @ 123)",
            0,
            125_000,
            5,
            false,
            true,
        ),
        (
            "sum_over_time(rate(metric[1m])[10m:1m] @ 151)",
            0,
            125_000,
            5,
            false,
            false,
        ),
        ("metric offset 1ms", 0, 200_000, 5, false, true),
        ("metric offset -1ms", 0, 125_000, 5, false, false),
        (
            "sum_over_time(rate(metric[1m])[10m:1m] offset 1ms)",
            100_000,
            200_000,
            5,
            false,
            true,
        ),
        (
            "sum_over_time(rate(metric[1m])[10m:1m] offset -1ms)",
            100_000,
            200_000,
            5,
            false,
            false,
        ),
        ("query", 100_000, 200_000, 10, false, true),
        ("query", 100_000, 200_000, 3, false, false),
        ("query", 100_000, 200_000, 3, true, true),
    ];

    for (query, start, end, step, unaligned, expected) in cases {
        let req = request(start, end, step, query);
        let (actual, reason) = is_request_cachable(&req, max_cache_time, unaligned);
        assert_eq!(actual, expected, "query={query}, reason={reason}");
        if expected {
            assert!(reason.is_empty());
        }
    }

    let unaligned = request(100_000, 200_000, 3, "query");
    assert_eq!(
        is_request_cachable(&unaligned, max_cache_time, false),
        (false, NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE.to_string())
    );
    let too_new = request(200_000, 200_010, 10, "query");
    assert_eq!(
        is_request_cachable(&too_new, max_cache_time, true),
        (false, NOT_CACHABLE_REASON_TOO_NEW.to_string())
    );
    let modifier = request(0, 125_000, 5, "metric @ 127");
    assert_eq!(
        is_request_cachable(&modifier, max_cache_time, false),
        (
            false,
            NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE.to_string()
        )
    );
}

#[test]
// Upstream: pkg/frontend/querymiddleware/results_cache_test.go::TestResponseHeadersAllowCaching
fn test_response_headers_allow_caching() {
    let mut response = PrometheusResponse {
        headers: vec![mimir_proto::queryrangepb::PrometheusHeader {
            name: "meaninglessheader".to_string(),
            values: vec![],
        }],
        ..Default::default()
    };
    assert!(response_headers_allow_caching(&Response::Prometheus(
        response.clone()
    )));

    response.headers = vec![mimir_proto::queryrangepb::PrometheusHeader {
        name: CACHE_CONTROL_HEADER.to_string(),
        values: vec![NO_STORE_VALUE.to_string()],
    }];
    assert!(!response_headers_allow_caching(&Response::Prometheus(
        response.clone()
    )));

    response.headers[0].values = vec!["foo".to_string(), NO_STORE_VALUE.to_string()];
    assert!(!response_headers_allow_caching(&Response::Prometheus(
        response
    )));

    assert!(response_headers_allow_caching(&Response::Prometheus(
        Default::default()
    )));
}

#[test]
// Upstream: pkg/frontend/querymiddleware/results_cache_test.go::TestPartitionCacheExtents
fn test_partition_cache_extents() {
    let cases = [
        (
            0,
            100,
            10,
            vec![mk_extent(0, 100)],
            vec![],
            vec![mk_api_response(0, 100, 10)],
        ),
        (
            0,
            100,
            10,
            vec![mk_extent(110, 210)],
            vec![(0, 100)],
            vec![],
        ),
        (
            0,
            100,
            10,
            vec![mk_extent(50, 100)],
            vec![(0, 50)],
            vec![mk_api_response(50, 100, 10)],
        ),
        (
            100,
            200,
            10,
            vec![mk_extent(50, 120), mk_extent(160, 250)],
            vec![(120, 160)],
            vec![mk_api_response(100, 120, 10), mk_api_response(160, 200, 10)],
        ),
        (
            100,
            160,
            10,
            vec![mk_extent(50, 120), mk_extent(122, 130)],
            vec![(120, 160)],
            vec![mk_api_response(100, 120, 10)],
        ),
        (
            100,
            100,
            10,
            vec![mk_extent(50, 90)],
            vec![(100, 100)],
            vec![],
        ),
        (
            100,
            100,
            10,
            vec![mk_extent(100, 100)],
            vec![],
            vec![mk_api_response(100, 105, 10)],
        ),
        (
            123,
            1000,
            33,
            vec![mk_extent_with_step_and_query_time(486, 625, 33, 1)],
            vec![(123, 486), (651, 1000)],
            vec![mk_api_response(486, 625, 33)],
        ),
    ];

    for (start, end, step, extents, expected_requests, expected_responses) in cases {
        let req = request(start, end, step, "foo");
        let (requests, responses) =
            partition_cache_extents(&req, &extents, 10, &PrometheusResponseExtractor)
                .unwrap_or_else(|err| panic!("{err}"));
        let ranges: Vec<_> = requests
            .iter()
            .map(|request| (request.start, request.end))
            .collect();
        assert_eq!(ranges, expected_requests);
        assert_eq!(responses.len(), expected_responses.len());
        for (actual, expected) in responses.iter().zip(&expected_responses) {
            assert_eq!(
                actual
                    .get_prometheus_response()
                    .and_then(|response| response.data.as_ref()),
                expected
                    .get_prometheus_response()
                    .and_then(|response| response.data.as_ref())
            );
        }
        for request in &requests {
            assert_eq!(request.step, step);
            assert_eq!(start % step, request.start % step);
        }
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/results_cache_test.go::TestDefaultSplitter_QueryRequest
fn test_default_splitter_query_request() {
    let lookback = Duration::from_secs(10 * 60);
    let gen = DefaultCacheKeyGenerator::new(Duration::from_secs(30 * 60), lookback);
    let cases = [
        (0, 10, "foo{}", "fake:foo:10:0"),
        (10 * 60_000, 10, "foo{}", "fake:foo:10:0"),
        (30 * 60_000, 10, "foo{}", "fake:foo:10:1"),
        (91 * 60_000, 10, "foo{}", "fake:foo:10:3"),
    ];
    for (start, step, query, expected) in cases {
        let mut req = request(start, start + step, step, query);
        req.lookback_delta = lookback;
        assert_eq!(gen.query_request("fake", &req), expected);
    }

    let gen = DefaultCacheKeyGenerator::new(Duration::from_secs(24 * 3600), lookback);
    let mut req = request(77 * 3_600_000, 77 * 3_600_000 + 10, 10, "foo{}");
    req.lookback_delta = lookback;
    assert_eq!(gen.query_request("fake", &req), "fake:foo:10:3");

    let mut req = request(30 * 60_000, 30 * 60_000 + 10, 10, "foo{}");
    req.lookback_delta = Duration::from_secs(3 * 60);
    let gen = DefaultCacheKeyGenerator::new(Duration::from_secs(30 * 60), lookback);
    assert_eq!(gen.query_request("fake", &req), "fake:foo:10:1:0:3m0s");
}

#[derive(Clone, Copy)]
struct TestMerger;
impl ExtentMerger for TestMerger {
    fn merge_response(&self, responses: &[Response]) -> Result<Response, String> {
        let mut result = new_empty_response();
        for response in responses {
            let Response::Prometheus(prometheus) = response else {
                return Err("unexpected response".to_string());
            };
            let Some(data) = &prometheus.data else {
                continue;
            };
            let Some(target) = &mut result.data else {
                continue;
            };
            target.result.extend(data.result.clone());
        }
        Ok(Response::Prometheus(result))
    }
}

fn new_empty_response() -> PrometheusResponse {
    PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: Vec::new(),
        }),
        ..Default::default()
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/results_cache_test.go::TestMergeCacheExtentsForRequest
fn test_merge_cache_extents_for_request() {
    let req = request(100, 300, 10, "foo");
    let one = merge_cache_extents_for_request(&req, &TestMerger, vec![mk_extent(100, 200)])
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(one.len(), 1);
    assert_eq!((one[0].start, one[0].end), (100, 200));

    let two = merge_cache_extents_for_request(
        &req,
        &TestMerger,
        vec![mk_extent(100, 200), mk_extent(220, 300)],
    )
    .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(two.len(), 2);

    let merged = merge_cache_extents_for_request(
        &req,
        &TestMerger,
        vec![mk_extent(100, 250), mk_extent(200, 300)],
    )
    .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(merged.len(), 1);
    assert_eq!((merged[0].start, merged[0].end), (100, 300));

    let merged = merge_cache_extents_for_request(
        &req,
        &TestMerger,
        vec![mk_extent(100, 200), mk_extent(210, 300)],
    )
    .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(merged.len(), 1);
    assert_eq!((merged[0].start, merged[0].end), (100, 300));

    let merged = merge_cache_extents_for_request(
        &req,
        &TestMerger,
        vec![mk_extent(100, 200), mk_extent(210, 210)],
    )
    .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(merged.len(), 1);
    assert_eq!((merged[0].start, merged[0].end), (100, 210));
}

#[test]
// Upstream: pkg/frontend/querymiddleware/results_cache_test.go::TestFilterRecentCacheExtents
fn test_filter_recent_cache_extents() {
    let now = mimir_frontend::querymiddleware::query_blocker::now_ms();
    let now = (now / STEP) * STEP;
    let freshness = Duration::from_secs(30 * 60);
    let req = request(now - 24 * 3_600_000, now, STEP, "foo");

    let old = mk_extent_with_step_and_query_time(now - 3 * 3_600_000, now - 2 * 3_600_000, 1000, 0);
    let old_end = old.end;
    let result =
        filter_recent_cache_extents(&req, freshness, &PrometheusResponseExtractor, vec![old])
            .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(result[0].end, old_end);

    let recent = mk_extent_with_step_and_query_time(now - 3_600_000, now, 1000, 0);
    let recent_end = recent.end;
    let result =
        filter_recent_cache_extents(&req, freshness, &PrometheusResponseExtractor, vec![recent])
            .unwrap_or_else(|err| panic!("{err}"));
    assert!(result[0].end < recent_end);
}

#[test]
fn merged_extents_persist_annotations_and_coalesce_overlapping_streams() {
    let mut extents = Vec::new();
    for (start, end, note) in [(0, 20, "a"), (20, 40, "b")] {
        let req = request(start, end, STEP, "up");
        let Response::Prometheus(mut response) = mk_api_response(start, end, STEP) else {
            unreachable!()
        };
        response.warnings = vec![format!("warning {note}"), "shared".into()];
        response.infos = vec![format!("info {note}")];
        extents.push(
            CacheExtent::from_response(&req, &Response::Prometheus(response), 0, "").unwrap(),
        );
    }
    let merged = merge_cache_extents_for_request(
        &request(0, 40, STEP, "up"),
        &PrometheusResponseExtractor,
        extents,
    )
    .unwrap();
    assert_eq!(merged.len(), 1);
    let Response::Prometheus(response) = merged[0].to_response().unwrap() else {
        unreachable!()
    };
    assert_eq!(response.warnings, ["warning a", "shared", "warning b"]);
    assert_eq!(response.infos, ["info a", "info b"]);
    let streams = response.data.unwrap().result;
    assert_eq!(streams.len(), 1);
    assert_eq!(
        streams[0]
            .samples
            .iter()
            .map(|s| s.timestamp_ms)
            .collect::<Vec<_>>(),
        [0, 10, 20, 30, 40]
    );
}
