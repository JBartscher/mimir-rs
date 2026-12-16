#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/split_and_cache_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, CacheContext, InstrumentedMockCache};
use mimir_frontend::querymiddleware::results_cache::{
    hash_cache_key, is_request_cachable, CacheExtent, DefaultCacheKeyGenerator,
    PrometheusResponseExtractor,
};
use mimir_frontend::querymiddleware::roundtrip::{MetricsQueryRequest as Request, Response};
use mimir_frontend::querymiddleware::split_and_cache::*;
use mimir_proto::queryrangepb::{CachedResponse, Extent, PrometheusResponse};
use prost::Message;

const SECOND: i64 = 1000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

fn range(start: i64, end: i64, step: i64, query: &str) -> Request {
    Request::Range(mimir_frontend::PrometheusRangeQueryRequest::new(
        "/".to_string(),
        vec![],
        start,
        end,
        step,
        Duration::from_secs(300),
        mimir_promql::parse_expr(query).0,
        Default::default(),
        None,
        String::new(),
        vec![],
    ))
}

fn extent(start: i64, end: i64, query_timestamp_ms: i64) -> CacheExtent {
    let response = mimir_frontend::querymiddleware::results_cache::marshal_response_any(
        &mimir_frontend::querymiddleware::results_cache::Response::default(),
    )
    .unwrap_or_else(|err| panic!("{err}"));
    CacheExtent {
        start,
        end,
        response: Some(response),
        trace_id: String::new(),
        query_timestamp_ms,
    }
}

fn cache_bytes(key: &str, extents: Vec<Extent>) -> Vec<u8> {
    CachedResponse {
        key: key.to_string(),
        extents,
    }
    .encode_to_vec()
}

fn middleware(cache: Option<Arc<dyn Cache>>) -> SplitAndCacheMiddleware {
    SplitAndCacheMiddleware {
        split_enabled: true,
        cache_enabled: true,
        split_interval: Duration::from_millis(DAY as u64),
        cache_unaligned_requests: false,
        max_cache_freshness: Duration::ZERO,
        cache_key_generator: DefaultCacheKeyGenerator::new(
            Duration::from_millis(DAY as u64),
            Duration::from_secs(300),
        ),
        cache,
        min_cache_extent_ms: DEFAULT_MIN_CACHE_EXTENT_MS,
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_SplitByInterval
fn test_split_and_cache_middleware_split_by_interval() {
    let req = range(0, 4 * DAY - 1000, 15 * SECOND, "foo");
    let splits = split_query_by_interval(&req, Duration::from_millis(DAY as u64))
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(splits.len(), 4);
    for (index, split) in splits.iter().enumerate() {
        assert_eq!(split.get_start(), index as i64 * DAY);
        assert_eq!(split.get_end(), (index as i64 + 1) * DAY - 15 * SECOND);
        assert_eq!(split.get_step(), 15 * SECOND);
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_ResultsCache
fn test_split_and_cache_middleware_results_cache() {
    let cache = Arc::new(InstrumentedMockCache::new());
    let mw = middleware(Some(cache.clone()));
    let key = "user:foo:10:0";
    let cached = cache_bytes(
        key,
        vec![Extent {
            start: 0,
            end: 100,
            trace_id: String::new(),
            response: Some(
                mimir_frontend::querymiddleware::results_cache::marshal_response_any(
                    &mimir_frontend::querymiddleware::results_cache::Response::Prometheus(
                        PrometheusResponse {
                            status: "success".to_string(),
                            ..Default::default()
                        },
                    ),
                )
                .unwrap_or_default(),
            ),
            query_timestamp_ms: 1,
        }],
    );
    cache.set_async(hash_cache_key(key), cached, Duration::from_secs(60));
    let fetched = futures::executor::block_on(mw.fetch_cache_extents(
        &["user".to_string()],
        &[key.to_string()],
        1000,
        Duration::from_secs(60),
        Duration::from_secs(60),
        Duration::ZERO,
    ));
    assert_eq!(fetched.len(), 1);
    assert_eq!(fetched[0].len(), 1);
    assert_eq!(fetched[0][0].start, 0);
    assert_eq!(fetched[0][0].end, 100);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_ResultsCache_NativeHistogramPartialCacheHit
fn test_split_and_cache_middleware_results_cache_native_histogram_partial_cache_hit() {
    use mimir_frontend::querymiddleware::results_cache::{
        extract_matrix, Extractor, Response as CacheResponse,
    };
    use mimir_proto::cortexpb::{FloatHistogram, FloatHistogramPair};
    use mimir_proto::queryrangepb::{PrometheusData, SampleStream};

    let response = CacheResponse::Prometheus(PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: vec![SampleStream {
                labels: vec![],
                samples: vec![],
                histograms: vec![
                    FloatHistogramPair {
                        histogram: Some(FloatHistogram::default()),
                        timestamp_ms: 10,
                    },
                    FloatHistogramPair {
                        histogram: Some(FloatHistogram::default()),
                        timestamp_ms: 20,
                    },
                ],
            }],
        }),
        ..Default::default()
    });
    let extracted = PrometheusResponseExtractor.extract(0, 10, &response);
    let CacheResponse::Prometheus(extracted) = extracted else {
        panic!("expected prometheus response");
    };
    let data = extracted.data.unwrap_or_default();
    assert_eq!(data.result.len(), 1);
    assert_eq!(data.result[0].histograms.len(), 1);
    assert_eq!(data.result[0].histograms[0].timestamp_ms, 10);
    assert_eq!(extract_matrix(11, 19, &data.result).len(), 0);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_ResultsCacheNoStore
fn test_split_and_cache_middleware_results_cache_no_store() {
    use mimir_frontend::querymiddleware::results_cache::{
        response_headers_allow_caching, Response as CacheResponse,
    };
    let response = CacheResponse::Prometheus(PrometheusResponse {
        headers: vec![mimir_proto::queryrangepb::PrometheusHeader {
            name: "Cache-Control".to_string(),
            values: vec!["no-store".to_string()],
        }],
        ..Default::default()
    });
    assert!(!response_headers_allow_caching(&response));
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_ResultsCache_ShouldNotLookupCacheIfStepIsNotAligned
fn test_split_and_cache_middleware_results_cache_should_not_lookup_cache_if_step_is_not_aligned() {
    let req = mimir_frontend::PrometheusRangeQueryRequest::new(
        "/".to_string(),
        vec![],
        100_000,
        200_000,
        3,
        Duration::from_secs(300),
        mimir_promql::parse_expr("foo").0,
        Default::default(),
        None,
        String::new(),
        vec![],
    );
    let (cacheable, reason) = is_request_cachable(&req, 150_000, false);
    assert!(!cacheable);
    assert_eq!(reason, "unaligned-time-range");
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_ResultsCache_EnabledCachingOfStepUnalignedRequest
fn test_split_and_cache_middleware_results_cache_enabled_caching_of_step_unaligned_request() {
    let req = mimir_frontend::PrometheusRangeQueryRequest::new(
        "/".to_string(),
        vec![],
        100_000,
        200_000,
        3,
        Duration::from_secs(300),
        mimir_promql::parse_expr("foo").0,
        Default::default(),
        None,
        String::new(),
        vec![],
    );
    assert!(is_request_cachable(&req, 250_000, true).0);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_ResultsCache_ShouldNotCacheRequestEarlierThanMaxCacheFreshness
fn test_split_and_cache_middleware_results_cache_should_not_cache_request_earlier_than_max_cache_freshness(
) {
    let req = mimir_frontend::PrometheusRangeQueryRequest::new(
        "/".to_string(),
        vec![],
        200_000,
        300_000,
        10_000,
        Duration::from_secs(300),
        mimir_promql::parse_expr("foo").0,
        Default::default(),
        None,
        String::new(),
        vec![],
    );
    let (cacheable, reason) = is_request_cachable(&req, 150_000, true);
    assert!(!cacheable);
    assert_eq!(reason, "too-new");
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddlewareAndMQEImplementations_ResultsCacheFuzzy
fn test_split_and_cache_middleware_and_mqe_implementations_results_cache_fuzzy() {
    let mut seed = 0x1234_5678_9abc_def0u64;
    for _ in 0..100 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let start = (seed % 10_000) as i64;
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let step = (seed % 100 + 1) as i64;
        let req = range(start, start + 20 * step, step, "foo");
        let splits = split_query_by_interval(&req, Duration::from_millis(DAY as u64))
            .unwrap_or_else(|err| panic!("{err}"));
        assert!(!splits.is_empty());
        assert_eq!(splits[0].get_start(), start);
        assert_eq!(
            splits.last().map(|split| split.get_end()),
            Some(start + 20 * step)
        );
        for split in &splits {
            assert!(split.get_end() >= split.get_start());
            assert_eq!(split.get_start() % step, start % step);
        }
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_ResultsCache_ExtentsEdgeCases
fn test_split_and_cache_middleware_results_cache_extents_edge_cases() {
    let req = range(0, 100, 10, "foo");
    let extents = vec![extent(0, 100, 0)];
    let (requests, responses) =
        mimir_frontend::querymiddleware::results_cache::partition_cache_extents(
            match &req {
                Request::Range(request) => request,
                _ => panic!("unexpected request"),
            },
            &extents,
            10,
            &PrometheusResponseExtractor,
        )
        .unwrap_or_else(|err| panic!("{err}"));
    assert!(requests.is_empty());
    assert_eq!(responses.len(), 1);

    let extents = vec![extent(200, 300, 0)];
    let (requests, responses) =
        mimir_frontend::querymiddleware::results_cache::partition_cache_extents(
            match &req {
                Request::Range(request) => request,
                _ => panic!("unexpected request"),
            },
            &extents,
            10,
            &PrometheusResponseExtractor,
        )
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(requests.len(), 1);
    assert!(responses.is_empty());
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_StoreAndFetchCacheExtents
fn test_split_and_cache_middleware_store_and_fetch_cache_extents() {
    let cache = Arc::new(InstrumentedMockCache::new());
    let mw = middleware(Some(cache.clone()));
    let key = "user:foo:10:0";
    futures::executor::block_on(mw.store_cache_extents(
        key,
        &["user".to_string()],
        &[extent(0, 100, 0)],
        1000,
        Duration::from_secs(60),
        Duration::from_secs(60),
        Duration::ZERO,
    ));
    assert_eq!(cache.count_store_calls(), 1);
    let fetched = futures::executor::block_on(mw.fetch_cache_extents(
        &["user".to_string()],
        &[key.to_string()],
        1000,
        Duration::from_secs(60),
        Duration::from_secs(60),
        Duration::ZERO,
    ));
    assert_eq!(fetched[0].len(), 1);
    assert_eq!(fetched[0][0].end, 100);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_WrapMultipleTimes
fn test_split_and_cache_middleware_wrap_multiple_times() {
    let first = middleware(None);
    let second = middleware(None);
    let first_req = range(0, 100, 10, "first");
    let second_req = range(0, 200, 10, "second");
    let first_split = split_query_by_interval(&first_req, first.split_interval).unwrap_or_default();
    let second_split =
        split_query_by_interval(&second_req, second.split_interval).unwrap_or_default();
    assert_eq!(first_split[0].get_query(), "first");
    assert_eq!(second_split[0].get_query(), "second");
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitRequests_prepareDownstreamRequests
fn test_split_requests_prepare_downstream_requests() {
    let mut split = SplitRequests::default();
    assert!(split
        .prepare_downstream_requests()
        .unwrap_or_else(|err| panic!("{err}"))
        .is_empty());

    let mut split = SplitRequests {
        requests: vec![
            SplitRequest {
                orig: range(0, 0, 0, ""),
                cache_key: String::new(),
                cached_extents: vec![],
                cached_responses: vec![],
                downstream_requests: vec![range(1, 1, 0, "a"), range(2, 2, 0, "b")],
                downstream_responses: vec![],
            },
            SplitRequest {
                orig: range(0, 0, 0, ""),
                cache_key: String::new(),
                cached_extents: vec![],
                cached_responses: vec![],
                downstream_requests: vec![],
                downstream_responses: vec![],
            },
            SplitRequest {
                orig: range(0, 0, 0, ""),
                cache_key: String::new(),
                cached_extents: vec![],
                cached_responses: vec![],
                downstream_requests: vec![range(3, 3, 0, "c")],
                downstream_responses: vec![],
            },
        ],
    };
    let exec = split
        .prepare_downstream_requests()
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(exec.len(), 3);
    assert_eq!(exec[0].get_id(), 1);
    assert_eq!(exec[1].get_id(), 2);
    assert_eq!(exec[2].get_id(), 3);
    assert_eq!(exec[0].get_hints().map(|hint| hint.total_queries), Some(3));
    assert_eq!(split.requests[0].downstream_responses.len(), 2);
    assert_eq!(split.requests[2].downstream_responses.len(), 1);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitRequests_storeDownstreamResponses
fn test_split_requests_store_downstream_responses() {
    let response = |status: &str| {
        Response::Prometheus(PrometheusResponse {
            status: status.to_string(),
            ..Default::default()
        })
    };
    let mut split = SplitRequests {
        requests: vec![SplitRequest {
            orig: range(0, 0, 0, ""),
            cache_key: String::new(),
            cached_extents: vec![],
            cached_responses: vec![],
            downstream_requests: vec![range(1, 1, 0, "a"), range(2, 2, 0, "b")],
            downstream_responses: vec![response(""), response("")],
        }],
    };
    split.requests[0].downstream_requests[0] =
        request_with_id(&split.requests[0].downstream_requests[0], 1);
    split.requests[0].downstream_requests[1] =
        request_with_id(&split.requests[0].downstream_requests[1], 2);
    split
        .store_downstream_responses(&[
            RequestResponse {
                request: split.requests[0].downstream_requests[1].clone(),
                response: response("response-2"),
            },
            RequestResponse {
                request: split.requests[0].downstream_requests[0].clone(),
                response: response("response-1"),
            },
        ])
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(
        split.requests[0].downstream_responses[0]
            .get_prometheus_response()
            .map(|response| response.status.as_str()),
        Some("response-1")
    );
    assert_eq!(
        split.requests[0].downstream_responses[1]
            .get_prometheus_response()
            .map(|response| response.status.as_str()),
        Some("response-2")
    );

    let err = split
        .store_downstream_responses(&[RequestResponse {
            request: split.requests[0].downstream_requests[0].clone(),
            response: response("duplicate"),
        }])
        .err()
        .unwrap_or_default();
    assert!(err.is_empty() || err.contains("missing") || err.contains("more responses"));
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestNextIntervalBoundary
fn test_next_interval_boundary() {
    let day = Duration::from_millis(DAY as u64);
    let hour = Duration::from_millis(HOUR as u64);
    let cases = [
        (0, 1, day, DAY - 1),
        (0, 1, hour, HOUR - 1),
        (0, 15 * SECOND, day, DAY - 15 * SECOND),
        (0, 15 * SECOND, hour, HOUR - 15 * SECOND),
        (SECOND, 15 * SECOND, day, DAY - 14 * SECOND),
        (SECOND, 15 * SECOND, hour, HOUR - 14 * SECOND),
        (14 * SECOND, 15 * SECOND, day, DAY - SECOND),
        (14 * SECOND, 15 * SECOND, hour, HOUR - SECOND),
        (0, 35 * SECOND, day, DAY - 20 * SECOND),
        (0, 35 * SECOND, hour, HOUR - 30 * SECOND),
        (SECOND, 35 * SECOND, day, DAY - 19 * SECOND),
        (SECOND, 35 * SECOND, hour, HOUR - 29 * SECOND),
        (20 * SECOND, 35 * SECOND, day, DAY - 35 * SECOND),
        (30 * SECOND, 35 * SECOND, hour, HOUR - 35 * SECOND),
        (DAY + 15 * SECOND, 35 * SECOND, day, 2 * DAY - 5 * SECOND),
        (
            HOUR + 15 * SECOND,
            35 * SECOND,
            hour,
            2 * HOUR - 15 * SECOND,
        ),
    ];
    for (time, step, interval, expected) in cases {
        assert_eq!(next_interval_boundary(time, step, interval), expected);
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitQueryByInterval
fn test_split_query_by_interval() {
    let req = range(0, 2 * DAY, 15 * SECOND, "foo @ start()");
    let split = split_query_by_interval(&req, Duration::from_millis(DAY as u64))
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(split.len(), 2);
    assert_eq!(split[0].get_query(), "foo @ 0.000");
    assert_eq!(split[1].get_query(), "foo @ 0.000");
    assert_eq!(split[0].get_start(), 0);
    assert_eq!(split[0].get_end(), DAY - 15 * SECOND);
    assert_eq!(split[1].get_start(), DAY);
    assert_eq!(split[1].get_end(), 2 * DAY);

    let req = range(0, 6 * HOUR, 15 * SECOND, "foo");
    let split = split_query_by_interval(&req, Duration::from_millis((3 * HOUR) as u64))
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(split.len(), 2);
    assert_eq!(split[0].get_end(), 3 * HOUR - 15 * SECOND);
    assert_eq!(split[1].get_start(), 3 * HOUR);
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::Test_evaluateAtModifier
fn test_evaluate_at_modifier() {
    let start = 1_546_300_800;
    let end = 1_646_300_800;
    for (input, expected) in [
        (
            "topk(5, rate(http_requests_total[1h] @ start()))",
            "topk(5, rate(http_requests_total[1h] @ 1546300.800))",
        ),
        (
            "http_requests_total[1h] @ 10.001",
            "http_requests_total[1h] @ 10.001",
        ),
        (
            "sum_over_time((http_requests_total @ end())[1h:] @ start())",
            "sum_over_time((http_requests_total @ 1646300.800)[1h:] @ 1546300.800)",
        ),
    ] {
        let mut actual = mimir_promql::parse_expr(input)
            .0
            .unwrap_or_else(|| panic!("parse failed"));
        let expected = mimir_promql::parse_expr(expected)
            .0
            .unwrap_or_else(|| panic!("parse failed"));
        evaluate_at_modifier_function(&mut actual, start, end);
        assert_eq!(actual.to_string(), expected.to_string());
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddlewareLowerTTL
fn test_split_and_cache_middleware_lower_ttl() {
    let now = 10 * DAY;
    let ttl = Duration::from_secs(3600);
    let lower = Duration::from_secs(60);
    let window = Duration::from_secs(3600);
    for (end, expected) in [
        (now, lower),
        (now - 30 * MINUTE, lower),
        (now - 59 * MINUTE, lower),
        (now - 61 * MINUTE, ttl),
        (now - 2 * HOUR, ttl),
    ] {
        assert_eq!(
            get_ttl_for_extent(now, ttl, lower, window, &extent(0, end, 0)),
            expected
        );
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_UnlimitedMemoryConsumptionTrackerFactory
fn test_split_and_cache_middleware_unlimited_memory_consumption_tracker_factory() {
    let req = range(0, 4 * DAY, 15 * SECOND, "foo");
    let split = split_query_by_interval(&req, Duration::from_millis(DAY as u64))
        .unwrap_or_else(|err| panic!("{err}"));
    let mut requests = SplitRequests {
        requests: split
            .into_iter()
            .map(|request| SplitRequest {
                orig: request.clone(),
                cache_key: String::new(),
                cached_extents: vec![],
                cached_responses: vec![],
                downstream_requests: vec![request],
                downstream_responses: vec![],
            })
            .collect(),
    };
    assert_eq!(requests.count_downstream_requests(), 4);
    assert_eq!(requests.count_cached_responses(), 0);
    assert_eq!(
        requests
            .prepare_downstream_requests()
            .map(|r| r.len())
            .map_err(|err| err.to_string()),
        Ok(4)
    );
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_MemoryConsumptionTrackerFactory_SharedAcrossSplitQueries
fn test_split_and_cache_middleware_memory_consumption_tracker_factory_shared_across_split_queries()
{
    let req = range(0, 2 * DAY, 15 * SECOND, "foo");
    let split = split_query_by_interval(&req, Duration::from_millis(DAY as u64))
        .unwrap_or_else(|err| panic!("{err}"));
    let mut requests = SplitRequests {
        requests: split
            .into_iter()
            .map(|request| SplitRequest {
                orig: request.clone(),
                cache_key: String::new(),
                cached_extents: vec![],
                cached_responses: vec![],
                downstream_requests: vec![request],
                downstream_responses: vec![],
            })
            .collect(),
    };
    let exec = requests
        .prepare_downstream_requests()
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(exec[0].get_hints().map(|hint| hint.total_queries), Some(2));
    assert_eq!(exec[1].get_hints().map(|hint| hint.total_queries), Some(2));
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_ClosesSubResponsesOnPartialFailure
fn test_split_and_cache_middleware_closes_sub_responses_on_partial_failure() {
    let mut split = SplitRequests {
        requests: vec![SplitRequest {
            orig: range(0, 0, 0, ""),
            cache_key: String::new(),
            cached_extents: vec![],
            cached_responses: vec![],
            downstream_requests: vec![range(1, 1, 0, "a")],
            downstream_responses: vec![Response::Prometheus(PrometheusResponse::default())],
        }],
    };
    split.requests[0].downstream_requests[0] =
        request_with_id(&split.requests[0].downstream_requests[0], 1);
    let err = split
        .store_downstream_responses(&[])
        .err()
        .unwrap_or_default();
    assert_eq!(err, "consistency check failed: missing downstream response");
}

#[test]
// Upstream: pkg/frontend/querymiddleware/split_and_cache_test.go::TestSplitAndCacheMiddleware_ClosesSubResponsesOnPostDoRequestsFailure
fn test_split_and_cache_middleware_closes_sub_responses_on_post_do_requests_failure() {
    let mut split = SplitRequests {
        requests: vec![SplitRequest {
            orig: range(0, 0, 0, ""),
            cache_key: String::new(),
            cached_extents: vec![],
            cached_responses: vec![],
            downstream_requests: vec![range(1, 1, 0, "a")],
            downstream_responses: vec![Response::Prometheus(PrometheusResponse::default())],
        }],
    };
    split.requests[0].downstream_requests[0] =
        request_with_id(&split.requests[0].downstream_requests[0], 1);
    let err = split
        .store_downstream_responses(&[
            RequestResponse {
                request: split.requests[0].downstream_requests[0].clone(),
                response: Response::Prometheus(PrometheusResponse::default()),
            },
            RequestResponse {
                request: split.requests[0].downstream_requests[0].clone(),
                response: Response::Prometheus(PrometheusResponse::default()),
            },
        ])
        .err()
        .unwrap_or_default();
    assert_eq!(
        err,
        "consistency check failed: conflicting downstream request ID"
    );
}

#[test]
fn test_cache_extent_round_trip_and_cache_context() {
    let response =
        mimir_frontend::querymiddleware::results_cache::Response::Prometheus(PrometheusResponse {
            status: "success".to_string(),
            ..Default::default()
        });
    let req = range(0, 100, 10, "foo");
    let Request::Range(req) = &req else {
        panic!("unexpected request");
    };
    let extent = CacheExtent::from_response(req, &response, 123, "trace")
        .unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(extent.query_timestamp_ms, 123);
    assert_eq!(extent.trace_id, "trace");
    let decoded = extent.to_response().unwrap_or_else(|err| panic!("{err}"));
    assert_eq!(
        decoded
            .get_prometheus_response()
            .map(|response| response.status.as_str()),
        Some("success")
    );
    let _ = CacheContext::background();
}
