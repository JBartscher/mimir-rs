//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/error_caching.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, CacheContext};
use mimir_proto::queryrangepb::CachedError;
use prost::Message;

use crate::querymiddleware::results_cache::{hash_cache_key, DefaultCacheKeyGenerator};
use crate::querymiddleware::roundtrip::{
    tenant_ids, APIError, APIErrorType, Context, MetricsQueryHandler, MetricsQueryMiddleware,
    MetricsQueryMiddlewareFunc, MetricsQueryRequest, MiddlewareError, Response,
};

pub const REASON_NOT_API_ERROR: &str = "not-api-error";
pub const REASON_NOT_CACHEABLE_ERROR: &str = "not-cacheable-api-error";

#[derive(Clone, Debug, Default)]
pub struct ErrorCacheMetrics {
    pub load_attempted: u64,
    pub load_hits: u64,
    pub store_attempted: u64,
    pub store_skipped: Vec<(String, u64)>,
}

pub struct ErrorCachingHandler {
    cache: Arc<dyn Cache>,
    key_gen: DefaultCacheKeyGenerator,
    tenant_id: String,
    ttl: Duration,
    should_cache_request: bool,
    pub metrics: ErrorCacheMetrics,
}

impl ErrorCachingHandler {
    pub fn new(
        cache: Arc<dyn Cache>,
        key_gen: DefaultCacheKeyGenerator,
        tenant_id: impl Into<String>,
        ttl: Duration,
        should_cache_request: bool,
    ) -> Self {
        Self {
            cache,
            key_gen,
            tenant_id: tenant_id.into(),
            ttl,
            should_cache_request,
            metrics: ErrorCacheMetrics::default(),
        }
    }

    pub async fn do_request(
        &mut self,
        request: &MetricsQueryRequest,
        next: impl FnOnce() -> Result<Response, MiddlewareError>,
    ) -> Result<Response, MiddlewareError> {
        if !self.should_cache_request {
            return next();
        }
        self.metrics.load_attempted += 1;
        let key = match request {
            MetricsQueryRequest::Range(r) => self.key_gen.query_request_error(&self.tenant_id, r),
            MetricsQueryRequest::Instant(r) => self.key_gen.query_request_error(&self.tenant_id, r),
            MetricsQueryRequest::RemoteRead(_) => String::new(),
        };
        let hashed_key = hash_cache_key(&key);
        if let Some(cached) = load_error_from_cache(self.cache.as_ref(), &key, &hashed_key).await {
            self.metrics.load_hits += 1;
            return Err(MiddlewareError::from_api(cached));
        }

        let result = next();
        if let Err(err) = &result {
            self.metrics.store_attempted += 1;
            let Some(api_error) = &err.api_error else {
                self.record_skip(REASON_NOT_API_ERROR);
                return result;
            };
            if !is_cacheable(api_error) {
                self.record_skip(REASON_NOT_CACHEABLE_ERROR);
                return result;
            }
            store_error_to_cache(self.cache.as_ref(), &key, &hashed_key, self.ttl, api_error);
        }
        result
    }

    fn record_skip(&mut self, reason: &str) {
        if let Some((_, count)) = self
            .metrics
            .store_skipped
            .iter_mut()
            .find(|(existing, _)| existing == reason)
        {
            *count += 1;
        } else {
            self.metrics.store_skipped.push((reason.to_string(), 1));
        }
    }
}

async fn load_error_from_cache(cache: &dyn Cache, key: &str, hashed_key: &str) -> Option<APIError> {
    let hits = cache
        .get_multi(&CacheContext::background(), &[hashed_key.to_string()], &[])
        .await;
    let bytes = hits.get(hashed_key)?;
    let cached = CachedError::decode(bytes.as_slice()).ok()?;
    if cached.key != key {
        return None;
    }
    Some(APIError::new(
        api_error_type_from_str(&cached.error_type),
        cached.error_message,
    ))
}

fn store_error_to_cache(
    cache: &dyn Cache,
    key: &str,
    hashed_key: &str,
    ttl: Duration,
    api_error: &APIError,
) {
    let cached = CachedError {
        key: key.to_string(),
        error_type: api_error.error_type.as_str().to_string(),
        error_message: api_error.message.clone(),
    };
    cache.set_async(hashed_key.to_string(), cached.encode_to_vec(), ttl);
}

pub fn is_cacheable(api_error: &APIError) -> bool {
    matches!(
        api_error.error_type,
        APIErrorType::BadData | APIErrorType::Exec | APIErrorType::TooLargeEntry
    )
}

pub fn api_error_type_from_str(error_type: &str) -> APIErrorType {
    match error_type {
        "bad_data" => APIErrorType::BadData,
        "execution" => APIErrorType::Exec,
        "too_large_entry" => APIErrorType::TooLargeEntry,
        "unavailable" => APIErrorType::Unavailable,
        "timeout" => APIErrorType::Timeout,
        "canceled" => APIErrorType::Canceled,
        "not_found" => APIErrorType::NotFound,
        "too_many_requests" => APIErrorType::TooManyRequests,
        "not_acceptable" => APIErrorType::NotAcceptable,
        "cost_limit" => APIErrorType::CostLimit,
        _ => APIErrorType::Internal,
    }
}

pub fn middleware(
    cache: Arc<dyn Cache>,
    keys: Arc<dyn super::tripperware::CacheKeyGenerator>,
    limits: Arc<dyn super::limits::Limits>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(
        move |next: Arc<dyn MetricsQueryHandler>| {
            let (cache, keys, limits) = (cache.clone(), keys.clone(), limits.clone());
            Arc::new(move |ctx: &Context, req: &MetricsQueryRequest| {
                let Ok(tenants) = tenant_ids(ctx) else {
                    return next.do_req(ctx, req);
                };
                if req.get_options().cache_disabled {
                    return next.do_req(ctx, req);
                }
                let key = keys.query_request_error(ctx, &tenants.join("|"), req);
                let hashed = hash_cache_key(&key);
                if let Some(error) = super::tripperware::block_on(load_error_from_cache(
                    cache.as_ref(),
                    &key,
                    &hashed,
                )) {
                    return Err(MiddlewareError::from_api(error));
                }
                let result = next.do_req(ctx, req);
                if let Some(error) = result
                    .as_ref()
                    .err()
                    .and_then(|e| e.api_error.as_ref())
                    .filter(|e| is_cacheable(e))
                {
                    let ttl = tenants
                        .iter()
                        .map(|id| limits.results_cache_ttl_for_errors(id))
                        .min()
                        .unwrap_or_default();
                    store_error_to_cache(cache.as_ref(), &key, &hashed, ttl, error);
                }
                result
            })
        },
    )))
}
