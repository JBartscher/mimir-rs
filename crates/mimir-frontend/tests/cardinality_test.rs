#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/cardinality_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, InstrumentedMockCache};
use mimir_frontend::querymiddleware::cardinality::*;
use mimir_frontend::querymiddleware::roundtrip::MetricsQueryRequest;
use mimir_proto::queryrangepb::QueryStatistics;
use prost::Message;

fn request(start: i64, end: i64, query: &str) -> mimir_frontend::PrometheusRangeQueryRequest {
    mimir_frontend::PrometheusRangeQueryRequest::new(
        "/".to_string(),
        vec![],
        start,
        end,
        1000,
        Duration::from_secs(300),
        mimir_promql::parse_expr(query).0,
        Default::default(),
        None,
        String::new(),
        vec![],
    )
}

fn rfc3339_ms(value: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|time| time.timestamp_millis())
        .unwrap_or(0)
}

fn wrapped(req: &mimir_frontend::PrometheusRangeQueryRequest) -> MetricsQueryRequest {
    MetricsQueryRequest::Range(req.clone())
}

#[test]
// Upstream: pkg/frontend/querymiddleware/cardinality_test.go::Test_cardinalityEstimateBucket_QueryRequest_keyFormat
fn test_cardinality_estimate_bucket_query_request_key_format() {
    let request_time = rfc3339_ms("2023-01-09T03:24:12Z");
    let long_tenant = ('a'..='z')
        .map(|c| format!("tenant-{c}"))
        .collect::<Vec<_>>()
        .join("|");
    for (tenant, req) in [
        ("tenant-a", request(request_time, request_time, "up")),
        (
            "tenant-b",
            request(request_time, request_time + 2 * 3_600_000, "up"),
        ),
        (
            "tenant-b",
            request(request_time, request_time + 25 * 3_600_000, "up"),
        ),
        (
            &long_tenant,
            request(request_time, request_time + 25 * 3_600_000, "up"),
        ),
    ] {
        let key = generate_cardinality_estimation_cache_key(
            tenant,
            &wrapped(&req),
            Duration::from_secs(24 * 3600),
        );
        assert!(key.len() <= 250);
        assert!(key.starts_with("QS:"));
    }
    let key = generate_cardinality_estimation_cache_key(
        "tenant-a",
        &wrapped(&request(request_time, request_time, "up")),
        Duration::from_secs(24 * 3600),
    );
    let hours = request_time / 3_600_000;
    let days = hours / 24;
    assert_eq!(
        key,
        format!(
            "QS:{}:{}:{days}:0",
            mimir_frontend::querymiddleware::results_cache::hash_cache_key("tenant-a"),
            mimir_frontend::querymiddleware::results_cache::hash_cache_key("up")
        )
    );
}

#[tokio::test]
// Upstream: pkg/frontend/querymiddleware/cardinality_test.go::Test_cardinalityEstimation_lookupCardinalityForKey
async fn test_cardinality_estimation_lookup_cardinality_for_key() {
    let cache = Arc::new(InstrumentedMockCache::new());
    let estimator =
        CardinalityEstimation::<mimir_frontend::PrometheusRangeQueryRequest, String>::new(
            Some(cache.clone()),
            Some("tenant-a".to_string()),
            |_, _| unreachable!(),
        );
    let key = format!(
        "QS:tenant-a:{}:1234:4321",
        mimir_frontend::querymiddleware::results_cache::hash_cache_key("up")
    );
    estimator
        .store_cardinality_for_key(&key, 25, "tenant-a")
        .await;
    assert_eq!(
        estimator.lookup_cardinality_for_key(&key, "tenant-a").await,
        Some(25)
    );
    assert_eq!(
        estimator.lookup_cardinality_for_key(&key, "tenant-b").await,
        None
    );
    assert_eq!(
        estimator
            .lookup_cardinality_for_key("missing", "tenant-a")
            .await,
        None
    );
    let empty = CardinalityEstimation::<mimir_frontend::PrometheusRangeQueryRequest, String>::new(
        None,
        Some("tenant-a".to_string()),
        |_, _| unreachable!(),
    );
    assert_eq!(
        empty.lookup_cardinality_for_key(&key, "tenant-a").await,
        None
    );
}

#[test]
// Upstream: pkg/frontend/querymiddleware/cardinality_test.go::Test_cardinalityEstimateBucket_QueryRequest_requestEquality
fn test_cardinality_estimate_bucket_query_request_request_equality() {
    let start = rfc3339_ms("2023-01-31T09:00:00Z");
    let end = rfc3339_ms("2023-01-31T10:00:00Z");
    let range = request(start, end, "up");
    let sum = request(start, end, "sum(up)");
    let bucket = CARDINALITY_ESTIMATE_BUCKET_SIZE;
    let key = |tenant: &str, req: &mimir_frontend::PrometheusRangeQueryRequest| {
        generate_cardinality_estimation_cache_key(tenant, &wrapped(req), bucket)
    };
    assert_eq!(key("1", &range), key("1", &range));
    assert_ne!(key("1", &range), key("2", &range));
    let shifted = range.with_start_end(start + 5 * 60_000, end + 5 * 60_000);
    assert_eq!(key("1", &range), key("1", &shifted));
    let shifted = range.with_start_end(
        start + 2 * bucket.as_millis() as i64,
        end + 2 * bucket.as_millis() as i64,
    );
    assert_ne!(key("1", &range), key("1", &shifted));
    let shifted = range.with_start_end(start, end + 1000);
    assert_eq!(key("1", &range), key("1", &shifted));
    let shifted = range.with_start_end(start + 5 * 60_000, end + 2 * bucket.as_millis() as i64);
    assert_ne!(key("1", &range), key("1", &shifted));
    let shifted = sum.with_start_end(
        start + bucket.as_millis() as i64 / 2,
        end + bucket.as_millis() as i64 / 2,
    );
    assert_ne!(key("1", &sum), key("1", &shifted));
    let shifted = range.with_start_end(
        start + bucket.as_millis() as i64 / 2,
        end + bucket.as_millis() as i64 / 2,
    );
    assert_eq!(key("1", &range), key("1", &shifted));
}

#[test]
// Upstream: pkg/frontend/querymiddleware/cardinality_test.go::Test_newCardinalityEstimationMiddleware_canWrapMoreThanOnce
fn test_new_cardinality_estimation_middleware_can_wrap_more_than_once() {
    for _ in 0..2 {
        let estimator = CardinalityEstimation::<MetricsQueryRequest, String>::new(
            None,
            Some("test".to_string()),
            |request, _| Ok::<_, String>(request),
        );
        let request = MetricsQueryRequest::Range(request(0, 0, "up"));
        let result = futures::executor::block_on(estimator.do_request(request, |_| 0));
        assert!(result.is_ok());
    }
}

#[tokio::test]
// Upstream: pkg/frontend/querymiddleware/cardinality_test.go::Test_cardinalityEstimation_Do
async fn test_cardinality_estimation_do() {
    const NUM_SERIES: u64 = 25;
    let start = rfc3339_ms("2023-01-31T09:00:00Z");
    let end = rfc3339_ms("2023-01-31T10:00:00Z");
    let request = wrapped(&request(start, end, "up"));
    let cache_key =
        generate_cardinality_estimation_cache_key("1", &request, CARDINALITY_ESTIMATE_BUCKET_SIZE);
    let marshaled = |count: u64, user_id: &str| {
        QueryStatistics {
            estimated_series_count: count,
            user_id: user_id.to_string(),
        }
        .encode_to_vec()
    };

    struct Case {
        name: &'static str,
        tenant: Option<&'static str>,
        hints_expected: Option<u64>,
        fetched: u64,
        cache_content: Option<(String, Vec<u8>)>,
        downstream_error: bool,
        expected_loads: i32,
        expected_stores: i32,
    }
    let cases = vec![
        Case {
            name: "no tenantID",
            tenant: None,
            hints_expected: None,
            fetched: 0,
            cache_content: None,
            downstream_error: false,
            expected_loads: 0,
            expected_stores: 0,
        },
        Case {
            name: "downstream error",
            tenant: Some("1"),
            hints_expected: None,
            fetched: 0,
            cache_content: None,
            downstream_error: true,
            expected_loads: 1,
            expected_stores: 0,
        },
        Case {
            name: "with populated cache and unchanged cardinality",
            tenant: Some("1"),
            hints_expected: Some(NUM_SERIES),
            fetched: NUM_SERIES,
            cache_content: Some((cache_key.clone(), marshaled(NUM_SERIES, "1"))),
            downstream_error: false,
            expected_loads: 1,
            expected_stores: 0,
        },
        Case {
            name: "with populated cache and marginally changed cardinality",
            tenant: Some("1"),
            hints_expected: Some(NUM_SERIES),
            fetched: NUM_SERIES + 1,
            cache_content: Some((cache_key.clone(), marshaled(NUM_SERIES, "1"))),
            downstream_error: false,
            expected_loads: 1,
            expected_stores: 0,
        },
        Case {
            name: "with populated cache and different userID",
            tenant: Some("1"),
            hints_expected: Some(0),
            fetched: 0,
            cache_content: Some((cache_key.clone(), marshaled(NUM_SERIES, "2"))),
            downstream_error: false,
            expected_loads: 1,
            expected_stores: 1,
        },
        Case {
            name: "with populated cache and significantly changed cardinality",
            tenant: Some("1"),
            hints_expected: Some(NUM_SERIES),
            fetched: NUM_SERIES * 2,
            cache_content: Some((cache_key.clone(), marshaled(NUM_SERIES, "1"))),
            downstream_error: false,
            expected_loads: 1,
            expected_stores: 1,
        },
        Case {
            name: "with empty cache",
            tenant: Some("1"),
            hints_expected: None,
            fetched: NUM_SERIES,
            cache_content: None,
            downstream_error: false,
            expected_loads: 1,
            expected_stores: 1,
        },
    ];

    for case in cases {
        let cache = Arc::new(InstrumentedMockCache::new());
        if let Some((key, value)) = &case.cache_content {
            cache.set_async(key.clone(), value.clone(), Duration::from_secs(60));
        }
        let observed_hint = Arc::new(std::sync::Mutex::new(None::<u64>));
        let observed_hint_for_next = observed_hint.clone();
        let estimator = CardinalityEstimation::<MetricsQueryRequest, String>::new(
            Some(cache.clone()),
            case.tenant.map(str::to_string),
            move |request, _| {
                let hints = request.get_hints();
                let estimate = hints
                    .as_ref()
                    .and_then(|hints| hints.estimated_series_count.as_ref())
                    .map(|estimate| estimate.estimated_series_count);
                *observed_hint_for_next
                    .lock()
                    .unwrap_or_else(|err| err.into_inner()) = Some(estimate.unwrap_or(0));
                if case.downstream_error {
                    Err("test error".to_string())
                } else {
                    Ok(request)
                }
            },
        );
        let baseline_stores = cache.count_store_calls();
        let result = estimator
            .do_request(request.clone(), |_| case.fetched)
            .await;
        assert_eq!(result.is_err(), case.downstream_error, "{}", case.name);
        if let Some(expected_hint) = case.hints_expected {
            assert_eq!(
                *observed_hint.lock().unwrap_or_else(|err| err.into_inner()),
                Some(expected_hint),
                "{}",
                case.name
            );
        }
        assert_eq!(
            cache.count_fetch_calls(),
            case.expected_loads,
            "{} loads",
            case.name
        );
        assert_eq!(
            cache.count_store_calls() - baseline_stores,
            case.expected_stores,
            "{} stores",
            case.name
        );
    }
}

#[test]
fn test_is_cardinality_similar() {
    assert!(is_cardinality_similar(0, 0));
    assert!(!is_cardinality_similar(0, 1));
    assert!(is_cardinality_similar(100, 105));
    assert!(!is_cardinality_similar(100, 120));
    let _ = QueryStatistics::default().encode_to_vec();
}
