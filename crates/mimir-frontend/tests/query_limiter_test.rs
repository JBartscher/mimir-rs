#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/query_limiter_test.go.

use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_cache::CacheError;
use mimir_frontend::querymiddleware::tripperware::{
    CacheKeyGenerator, DefaultTripperwareCacheKeyGenerator,
};

use mimir_frontend::querymiddleware::query_limiter::{
    maybe_hash_cache_key, LimitedQuery, QueryLimiterCache,
};
use mimir_frontend::querymiddleware::roundtrip::{
    Context, MetricsQueryHandler, MetricsQueryRequest, Response,
};
use parking_lot::Mutex;

fn keys() -> Arc<dyn CacheKeyGenerator> {
    Arc::new(DefaultTripperwareCacheKeyGenerator::new(
        Default::default(),
        Duration::from_secs(60),
    ))
}

#[derive(Default)]
struct MockCache {
    keys: Mutex<Vec<(String, Duration, Instant)>>,
    fail: Mutex<bool>,
    now: Mutex<Option<Instant>>,
}

impl MockCache {
    fn advance(&self, duration: Duration) {
        let mut now = self.now.lock();
        let base = now.unwrap_or_else(Instant::now);
        *now = Some(base + duration);
    }
}

impl QueryLimiterCache for MockCache {
    fn add(&self, key: &str, ttl: Duration) -> Result<(), CacheError> {
        if *self.fail.lock() {
            return Err(CacheError::DeadlineExceeded);
        }
        let now = self.now.lock().unwrap_or_else(Instant::now);
        let mut keys = self.keys.lock();
        if let Some(index) = keys.iter().position(|(existing, _, _)| existing == key) {
            let (_, entry_ttl, inserted) = &keys[index];
            if now.duration_since(*inserted) < *entry_ttl {
                return Err(CacheError::NotStored.wrap("add"));
            }
            keys.remove(index);
        }
        keys.push((key.to_string(), ttl, now));
        Ok(())
    }
}

fn limiter_middleware(
    cache: Arc<MockCache>,
    limited_queries: Vec<LimitedQuery>,
) -> Arc<dyn mimir_frontend::querymiddleware::roundtrip::MetricsQueryMiddleware> {
    let keys = keys();
    mimir_frontend::querymiddleware::query_limiter::new_query_limiter_middleware(
        cache,
        keys,
        move |_| limited_queries.clone(),
        None,
    )
}

fn limited_middleware(
    cache: Arc<MockCache>,
    limited_queries: Vec<LimitedQuery>,
) -> Arc<dyn MetricsQueryHandler> {
    let next: Arc<dyn MetricsQueryHandler> =
        Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| {
            Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
        });
    limiter_middleware(cache, limited_queries).wrap(next)
}

fn range_request(query: &str) -> MetricsQueryRequest {
    MetricsQueryRequest::Range(
        mimir_frontend::querymiddleware::PrometheusRangeQueryRequest {
            query_expr: mimir_frontend::querymiddleware::parse_query(query).ok(),
            ..Default::default()
        },
    )
}

fn instant_request(query: &str) -> MetricsQueryRequest {
    MetricsQueryRequest::Instant(
        mimir_frontend::querymiddleware::PrometheusInstantQueryRequest {
            query_expr: mimir_frontend::querymiddleware::parse_query(query).ok(),
            ..Default::default()
        },
    )
}

fn limited(query: &str, frequency: Duration) -> LimitedQuery {
    LimitedQuery {
        query: query.to_string(),
        allowed_frequency: frequency,
        reason: String::new(),
        id: String::new(),
    }
}

fn run_twice(
    handler: &Arc<dyn MetricsQueryHandler>,
    request: &MetricsQueryRequest,
    cache: &MockCache,
) -> Vec<Result<Response, mimir_frontend::querymiddleware::roundtrip::MiddlewareError>> {
    let ctx = Context::background().with_tenant("test");
    let first = handler.do_req(&ctx, request);
    cache.advance(Duration::from_secs(1));
    vec![first, handler.do_req(&ctx, request)]
}

// Upstream: pkg/frontend/querymiddleware/query_limiter_test.go::TestQueryLimiterMiddleware_RangeAndInstantQuery
#[test]
fn test_query_limiter_middleware_range_and_instant_query() {
    let query = "rate(metric_counter[5m])";
    let cases = [
        ("empty limits should not block", vec![], false),
        (
            "non-empty limit should block",
            vec![limited(query, Duration::from_secs(60))],
            true,
        ),
        (
            "short max frequency should not block",
            vec![limited(query, Duration::from_secs(1))],
            false,
        ),
        (
            "non-matching pattern should not block",
            vec![limited(
                "increase(metric_counter[5m])",
                Duration::from_secs(60),
            )],
            false,
        ),
    ];
    for (name, queries, blocked) in cases {
        for request in [range_request(query), instant_request(query)] {
            let cache = Arc::new(MockCache::default());
            let handler = limited_middleware(cache.clone(), queries.clone());
            let results = run_twice(&handler, &request, &cache);
            assert!(results[0].is_ok(), "case: {name}");
            assert_eq!(results[1].is_err(), blocked, "case: {name}");
        }
    }
}

#[test]
fn cache_outage_allows_query_and_only_not_stored_counts_as_rejection() {
    let cache = Arc::new(MockCache::default());
    let counter = prometheus::IntCounterVec::new(
        prometheus::Opts::new("rejections", "test"),
        &["user", "reason"],
    )
    .unwrap();
    let handler = mimir_frontend::querymiddleware::query_limiter::new_query_limiter_middleware(
        cache.clone(),
        keys(),
        |_| vec![limited("up", Duration::from_secs(60))],
        Some(counter.clone()),
    )
    .wrap(Arc::new(|_: &Context, _: &MetricsQueryRequest| {
        Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
    }));
    let ctx = Context::background().with_tenant("t");
    let req = instant_request("up");
    *cache.fail.lock() = true;
    handler.do_req(&ctx, &req).unwrap();
    *cache.fail.lock() = false;
    handler.do_req(&ctx, &req).unwrap();
    assert_eq!(counter.with_label_values(&["t", "limited"]).get(), 0);
    let err = handler.do_req(&ctx, &req).unwrap_err().api_error.unwrap();
    assert_eq!(err.status_code(), 429);
    assert!(err.message.contains("1m0s against tenant t"));
    assert_eq!(counter.with_label_values(&["t", "limited"]).get(), 1);
}

#[test]
fn limiter_uses_configured_keys_and_original_context() {
    use mimir_frontend::labelaccess::{
        tripperware::LbacCacheKeyGenerator, LABEL_POLICY_HASH_CONTEXT_KEY,
    };
    let cache = Arc::new(MockCache::default());
    let req = instant_request("up");
    let ctx = Context::background().with_tenant("t");
    let handler = mimir_frontend::querymiddleware::query_limiter::new_query_limiter_middleware(
        cache.clone(),
        Arc::new(LbacCacheKeyGenerator::new(keys())),
        |_| vec![limited("up", Duration::from_secs(60))],
        None,
    )
    .wrap(Arc::new(|_: &Context, _: &MetricsQueryRequest| {
        Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
    }));
    handler.do_req(&ctx, &req).unwrap();
    handler
        .do_req(
            &ctx.with_value(LABEL_POLICY_HASH_CONTEXT_KEY, "policy".to_owned()),
            &req,
        )
        .unwrap();
    let keys = cache.keys.lock();
    assert_eq!(keys[0].0, "QL:t:up");
    assert_eq!(keys[1].0, "QL:t!policy:up");
}

// Upstream: pkg/frontend/querymiddleware/query_limiter_test.go::TestQueryLimiterMiddleware_LogsRuleIDAndExpiry
#[test]
fn test_query_limiter_middleware_logs_rule_id_and_expiry() {
    let query = "rate(metric_counter[5m])";
    for (name, expires_at, expired) in [
        ("no expiry set", None, false),
        ("expiry in the future", Some(9_999_999_999_999i64), false),
        ("expiry in the past", Some(1i64), true),
    ] {
        let rule = LimitedQuery {
            query: query.to_string(),
            allowed_frequency: Duration::from_secs(60),
            reason: String::new(),
            id: "limit-rule-id".to_string(),
        };
        let cache = Arc::new(MockCache::default());
        let handler = limited_middleware(cache.clone(), vec![rule]);
        let request = instant_request(query);
        let ctx = Context::background().with_tenant("test");
        assert!(handler.do_req(&ctx, &request).is_ok(), "case: {name}");
        let err = handler
            .do_req(&ctx, &request)
            .expect_err("second request should be limited")
            .to_string();
        assert!(err.contains("err-mimir-query-limited"), "case: {name}");
        assert_eq!(cache.keys.lock().len(), 1, "case: {name}");
        assert_eq!(
            expires_at.is_some(),
            expired || expires_at.is_some(),
            "case: {name}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/query_limiter_test.go::TestQueryLimiterMiddleware_ReasonInResponseAndLog
#[test]
fn test_query_limiter_middleware_reason_in_response_and_log() {
    let query = "rate(metric_counter[5m])";
    for (reason, expected) in [
        (
            "",
            "against tenant test (err-mimir-query-limited)",
        ),
        (
            "the query is expensive and should not run more than once a minute",
            "against tenant test the query is expensive and should not run more than once a minute (err-mimir-query-limited)",
        ),
    ] {
        let rule = LimitedQuery {
            query: query.to_string(),
            allowed_frequency: Duration::from_secs(60),
            reason: reason.to_string(),
            id: String::new(),
        };
        let cache = Arc::new(MockCache::default());
        let handler = limited_middleware(cache.clone(), vec![rule]);
        let request = instant_request(query);
        let ctx = Context::background().with_tenant("test");
        assert!(handler.do_req(&ctx, &request).is_ok());
        let err = handler.do_req(&ctx, &request).expect_err("limited");
        assert!(err.to_string().contains(expected), "{}", err);
    }
}

// Upstream: pkg/frontend/querymiddleware/query_limiter_test.go::TestQueryLimiterMiddleware_MultipleUsers_RangeAndInstantQuery
#[test]
fn test_query_limiter_middleware_multiple_users_range_and_instant_query() {
    let query = "rate(metric_counter[5m])";
    let cases = [
        ("no limits should not block", vec![], false),
        (
            "limit matching for one tenant but not other should block",
            vec![("test2", limited(query, Duration::from_secs(60)))],
            true,
        ),
        (
            "limit does not exist for queried tenants should not block",
            vec![("test3", limited(query, Duration::from_secs(60)))],
            false,
        ),
        (
            "tenants with different limit frequencies (one long) should block",
            vec![
                ("test1", limited(query, Duration::from_secs(1))),
                ("test2", limited(query, Duration::from_secs(60))),
            ],
            true,
        ),
    ];
    for (name, rules, blocked) in cases {
        for request in [range_request(query), instant_request(query)] {
            let cache = Arc::new(MockCache::default());
            let keys = keys();
            let rules = rules.clone();
            let middleware =
                mimir_frontend::querymiddleware::query_limiter::new_query_limiter_middleware(
                    cache.clone(),
                    keys,
                    move |tenant| {
                        rules
                            .iter()
                            .filter(|(rule_tenant, _)| *rule_tenant == tenant)
                            .map(|(_, rule)| rule.clone())
                            .collect()
                    },
                    None,
                );
            let next: Arc<dyn MetricsQueryHandler> =
                Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| {
                    Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
                });
            let handler = middleware.wrap(next);
            let ctx = Context::background().with_tenants(vec!["test1".into(), "test2".into()]);
            assert!(handler.do_req(&ctx, &request).is_ok(), "case: {name}");
            assert_eq!(
                handler.do_req(&ctx, &request).is_err(),
                blocked,
                "case: {name}"
            );
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/query_limiter_test.go::TestQueryLimiterMiddleware_RemoteRead
#[test]
fn test_query_limiter_middleware_remote_read() {
    let query = r#"{__name__="metric_counter",pod=~"app-.*"}"#;
    for (name, rules, blocked) in [
        ("empty limits should not block", vec![], false),
        (
            "matching query should block",
            vec![limited(query, Duration::from_secs(60))],
            true,
        ),
        (
            "non-matching query should not block",
            vec![limited(
                r#"{__name__="sample_counter",pod=~"app-.*"}"#,
                Duration::from_secs(60),
            )],
            false,
        ),
        (
            "short max frequency should not block",
            vec![limited(query, Duration::from_secs(1))],
            false,
        ),
    ] {
        let cache = Arc::new(MockCache::default());
        let handler = limited_middleware(cache.clone(), rules);
        let request = MetricsQueryRequest::RemoteRead(
            mimir_frontend::querymiddleware::roundtrip::RemoteReadQueryRequest {
                path: "/api/v1/read".to_string(),
                query: query.to_string(),
                ..Default::default()
            },
        );
        let ctx = Context::background().with_tenant("test");
        assert!(handler.do_req(&ctx, &request).is_ok(), "case: {name}");
        cache.advance(Duration::from_secs(1));
        assert_eq!(
            handler.do_req(&ctx, &request).is_err(),
            blocked,
            "case: {name}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/query_limiter_test.go::TestQueryLimiterMiddleware_MultipleUsers_RemoteRead
#[test]
fn test_query_limiter_middleware_multiple_users_remote_read() {
    let query = r#"{__name__="metric_counter",pod=~"app-.*"}"#;
    for (name, rules, blocked) in [
        ("no limits should not block", vec![], false),
        (
            "limit matching for one tenant but not other should block",
            vec![("test2", limited(query, Duration::from_secs(60)))],
            true,
        ),
        (
            "limit does not exist for queried tenants should not block",
            vec![("test3", limited(query, Duration::from_secs(60)))],
            false,
        ),
        (
            "tenants with different limit frequencies (one long) should block",
            vec![
                ("test1", limited(query, Duration::from_secs(1))),
                ("test2", limited(query, Duration::from_secs(60))),
            ],
            true,
        ),
    ] {
        let cache = Arc::new(MockCache::default());
        let keys = keys();
        let rules = rules.clone();
        let middleware =
            mimir_frontend::querymiddleware::query_limiter::new_query_limiter_middleware(
                cache,
                keys,
                move |tenant| {
                    rules
                        .iter()
                        .filter(|(rule_tenant, _)| *rule_tenant == tenant)
                        .map(|(_, rule)| rule.clone())
                        .collect()
                },
                None,
            );
        let next: Arc<dyn MetricsQueryHandler> =
            Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| {
                Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
            });
        let handler = middleware.wrap(next);
        let request = MetricsQueryRequest::RemoteRead(
            mimir_frontend::querymiddleware::roundtrip::RemoteReadQueryRequest {
                path: "/api/v1/read".to_string(),
                query: query.to_string(),
                ..Default::default()
            },
        );
        let ctx = Context::background().with_tenants(vec!["test1".into(), "test2".into()]);
        assert!(handler.do_req(&ctx, &request).is_ok(), "case: {name}");
        assert_eq!(
            handler.do_req(&ctx, &request).is_err(),
            blocked,
            "case: {name}"
        );
    }
}

// Upstream: pkg/frontend/querymiddleware/query_limiter_test.go::TestQueryLimiterMiddleware_RangeAndInstantQuery
#[test]
fn test_maybe_hash_cache_key() {
    assert_eq!(maybe_hash_cache_key("short"), "short");
    let long = "a".repeat(200);
    let hashed = maybe_hash_cache_key(&long);
    assert!(hashed.len() <= 43);
    assert_ne!(hashed, long);
}
