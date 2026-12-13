//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/query_limiter.go.

use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;

use super::roundtrip::{
    join_tenant_ids, tenant_ids, HandlerResult, MetricsQueryHandler, MetricsQueryMiddleware,
    MetricsQueryMiddlewareFunc, MetricsQueryRequest, MiddlewareError,
};
use super::tripperware::CacheKeyGenerator;

pub trait QueryLimiterCache: Send + Sync {
    fn add(&self, key: &str, ttl: Duration) -> Result<(), mimir_cache::CacheError>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LimitedQuery {
    pub query: String,
    pub allowed_frequency: Duration,
    pub reason: String,
    pub id: String,
}

pub fn new_query_limiter_middleware(
    cache: Arc<dyn QueryLimiterCache>,
    keys: Arc<dyn CacheKeyGenerator>,
    limited_queries: impl Fn(&str) -> Vec<LimitedQuery> + Send + Sync + 'static,
    blocked_queries_counter: Option<prometheus::IntCounterVec>,
) -> Arc<dyn MetricsQueryMiddleware> {
    let limited_queries = Arc::new(limited_queries);
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(QueryLimiterMiddleware {
            cache: cache.clone(),
            keys: keys.clone(),
            limited_queries: limited_queries.clone(),
            blocked_queries_counter: blocked_queries_counter.clone(),
            next,
        })
    })))
}

type LimitedQueriesFn = dyn Fn(&str) -> Vec<LimitedQuery> + Send + Sync;

struct QueryLimiterMiddleware {
    cache: Arc<dyn QueryLimiterCache>,
    keys: Arc<dyn CacheKeyGenerator>,
    limited_queries: Arc<LimitedQueriesFn>,
    blocked_queries_counter: Option<prometheus::IntCounterVec>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl MetricsQueryHandler for QueryLimiterMiddleware {
    fn do_req(&self, ctx: &super::roundtrip::Context, req: &MetricsQueryRequest) -> HandlerResult {
        let Ok(tenants) = tenant_ids(ctx) else {
            return self.next.do_req(ctx, req);
        };
        let key = self
            .keys
            .query_request_limiter(ctx, &join_tenant_ids(&tenants), req);
        let query = req.get_query().trim().to_string();
        let mut to_enforce: Option<(String, LimitedQuery)> = None;
        for tenant in &tenants {
            for limited in (self.limited_queries)(tenant) {
                if limited.query.trim() == query {
                    let replace = to_enforce.as_ref().is_none_or(|(_, current)| {
                        limited.allowed_frequency > current.allowed_frequency
                    });
                    if replace {
                        to_enforce = Some((tenant.clone(), limited));
                    }
                }
            }
        }
        if let Some((tenant, limited)) = to_enforce {
            if let Err(err) = self
                .cache
                .add(&maybe_hash_cache_key(&key), limited.allowed_frequency)
            {
                if err.is_not_stored() {
                    if let Some(counter) = &self.blocked_queries_counter {
                        counter.with_label_values(&[&tenant, "limited"]).inc();
                    }
                    return Err(MiddlewareError::from_api(
                        super::errors::new_query_limited_error(
                            limited.allowed_frequency,
                            &tenant,
                            &limited.reason,
                        ),
                    ));
                }
                tracing::warn!(err = %err, "error while adding to query limiter cache");
            }
        }
        self.next.do_req(ctx, req)
    }
}

pub fn maybe_hash_cache_key(key: &str) -> String {
    const ENCODED_LEN: usize = 43;
    if key.len() <= ENCODED_LEN {
        return key.to_string();
    }
    use blake2::digest::consts::U32;
    use blake2::{Blake2b, Digest};
    let digest = Blake2b::<U32>::digest(key.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest)
}
