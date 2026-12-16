#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/error_caching_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, CacheContext, InstrumentedMockCache};
use mimir_frontend::querymiddleware::error_caching::*;
use mimir_frontend::querymiddleware::results_cache::hash_cache_key;
use mimir_frontend::querymiddleware::results_cache::DefaultCacheKeyGenerator;
use mimir_frontend::querymiddleware::roundtrip::{
    APIError, APIErrorType, MetricsQueryRequest, MiddlewareError, Response,
};
use mimir_proto::queryrangepb::CachedError;
use prost::Message;

fn request(time: i64) -> MetricsQueryRequest {
    MetricsQueryRequest::Instant(mimir_frontend::PrometheusInstantQueryRequest::new(
        "/".to_string(),
        vec![],
        time,
        Duration::from_secs(300),
        mimir_promql::parse_expr("up").0,
        Default::default(),
        None,
        String::new(),
        vec![],
    ))
}

fn key_gen() -> DefaultCacheKeyGenerator {
    DefaultCacheKeyGenerator::new(Duration::from_secs(1), Duration::from_secs(300))
}

async fn run(
    cache: Arc<InstrumentedMockCache>,
    req: &MetricsQueryRequest,
    next: impl FnOnce() -> Result<Response, MiddlewareError>,
) -> Result<Response, MiddlewareError> {
    let mut handler =
        ErrorCachingHandler::new(cache, key_gen(), "1234", Duration::from_secs(60), true);
    handler.do_request(req, next).await
}

#[tokio::test]
// Upstream: pkg/frontend/querymiddleware/error_caching_test.go::TestErrorCachingHandler_Do
async fn test_error_caching_handler_do() {
    let cache = Arc::new(InstrumentedMockCache::new());
    let req = request(100);
    let response = run(cache.clone(), &req, || {
        Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
    })
    .await;
    assert!(response.is_ok());
    assert_eq!(cache.count_fetch_calls(), 1);
    assert_eq!(cache.count_store_calls(), 0);

    let cache = Arc::new(InstrumentedMockCache::new());
    let req = request(100);
    let key = match &req {
        MetricsQueryRequest::Instant(request) => key_gen().query_request_error("1234", request),
        MetricsQueryRequest::Range(request) => key_gen().query_request_error("1234", request),
        MetricsQueryRequest::RemoteRead(_) => String::new(),
    };
    let cached = CachedError {
        key: key.clone(),
        error_type: "execution".to_string(),
        error_message: "limits error".to_string(),
    };
    cache
        .set(
            &CacheContext::background(),
            &hash_cache_key(&key),
            cached.encode_to_vec(),
            Duration::from_secs(60),
        )
        .await
        .unwrap_or(());
    let err = run(cache.clone(), &req, || panic!("must be served from cache"))
        .await
        .err();
    assert!(err.is_some());
    assert_eq!(cache.count_fetch_calls(), 1);

    let cache = Arc::new(InstrumentedMockCache::new());
    let req = request(100);
    let key = match &req {
        MetricsQueryRequest::Instant(request) => key_gen().query_request_error("1234", request),
        MetricsQueryRequest::Range(request) => key_gen().query_request_error("1234", request),
        MetricsQueryRequest::RemoteRead(_) => String::new(),
    };
    let collision = CachedError {
        key: "different key".to_string(),
        error_type: "execution".to_string(),
        error_message: "limits error".to_string(),
    };
    cache
        .set(
            &CacheContext::background(),
            &hash_cache_key(&key),
            collision.encode_to_vec(),
            Duration::from_secs(60),
        )
        .await
        .unwrap_or(());
    let response = run(cache.clone(), &req, || {
        Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
    })
    .await;
    assert!(response.is_ok());
    assert_eq!(cache.count_fetch_calls(), 1);
    assert_eq!(cache.count_store_calls(), 1);

    let cache = Arc::new(InstrumentedMockCache::new());
    let req = request(100);
    let key = match &req {
        MetricsQueryRequest::Instant(request) => key_gen().query_request_error("1234", request),
        MetricsQueryRequest::Range(request) => key_gen().query_request_error("1234", request),
        MetricsQueryRequest::RemoteRead(_) => String::new(),
    };
    cache
        .set(
            &CacheContext::background(),
            &hash_cache_key(&key),
            vec![0, 0, 0, 0],
            Duration::from_secs(60),
        )
        .await
        .unwrap_or(());
    let response = run(cache.clone(), &req, || {
        Ok(mimir_frontend::querymiddleware::roundtrip::new_empty_prometheus_response())
    })
    .await;
    assert!(response.is_ok());

    let cache = Arc::new(InstrumentedMockCache::new());
    let req = request(100);
    let response = run(cache.clone(), &req, || {
        Err(MiddlewareError::from("something unexpected happened"))
    })
    .await;
    assert!(response.is_err());
    assert_eq!(cache.count_store_calls(), 0);

    let cache = Arc::new(InstrumentedMockCache::new());
    let req = request(100);
    let response = run(cache.clone(), &req, || {
        Err(MiddlewareError::from_api(APIError::new(
            APIErrorType::Unavailable,
            "service unavailable",
        )))
    })
    .await;
    assert!(response.is_err());
    assert_eq!(cache.count_store_calls(), 0);

    let cache = Arc::new(InstrumentedMockCache::new());
    let req = request(100);
    let response = run(cache.clone(), &req, || {
        Err(MiddlewareError::from_api(APIError::new(
            APIErrorType::TooLargeEntry,
            "response is too big",
        )))
    })
    .await;
    assert!(response.is_err());
    assert_eq!(cache.count_store_calls(), 1);
}

#[tokio::test]
// Upstream: pkg/frontend/querymiddleware/error_caching_test.go::TestErrorCachingHandler_Do_subsequentInstantQueries
async fn test_error_caching_handler_do_subsequent_instant_queries() {
    let cache = Arc::new(InstrumentedMockCache::new());
    let req1 = request(100);
    let req2 = request(200);
    let mut handler = ErrorCachingHandler::new(
        cache.clone(),
        key_gen(),
        "1234",
        Duration::from_secs(60),
        true,
    );
    let err = handler
        .do_request(&req1, || {
            Err(MiddlewareError::from_api(APIError::new(
                APIErrorType::TooLargeEntry,
                "response is too big",
            )))
        })
        .await
        .err();
    assert!(err.is_some());
    assert_eq!(cache.count_fetch_calls(), 1);
    assert_eq!(cache.count_store_calls(), 1);

    let err = handler
        .do_request(&req2, || panic!("must be served from cache"))
        .await
        .err();
    let err = err.unwrap_or_else(|| MiddlewareError::from("missing error"));
    assert_eq!(
        err.api_error
            .as_ref()
            .map(|api| api.error_type)
            .unwrap_or(APIErrorType::None),
        APIErrorType::TooLargeEntry
    );
    assert_eq!(cache.count_fetch_calls(), 2);
    assert_eq!(cache.count_store_calls(), 1);
}
