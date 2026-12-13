//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/cardinality.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_cache::{Cache, CacheContext};
use mimir_proto::queryrangepb::QueryStatistics;
use prost::Message;

use crate::querymiddleware::results_cache::hash_cache_key;
use crate::querymiddleware::roundtrip::{
    tenant_ids, Context, MetricsQueryMiddleware, MetricsQueryMiddlewareFunc, MetricsQueryRequest,
};
use mimir_proto::statspb::SafeStats;

pub const CARDINALITY_ESTIMATE_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);
pub const CARDINALITY_ESTIMATE_BUCKET_SIZE: Duration = Duration::from_secs(2 * 60 * 60);
pub const CACHE_ERROR_TOLERANCE_FRACTION: f64 = 0.1;

pub struct CardinalityEstimation<Resp, Err> {
    cache: Option<Arc<dyn Cache>>,
    tenant_id: Option<String>,
    next: Arc<dyn Fn(MetricsQueryRequest, u64) -> Result<Resp, Err> + Send + Sync>,
}

impl<Resp, Err> CardinalityEstimation<Resp, Err> {
    pub fn new(
        cache: Option<Arc<dyn Cache>>,
        tenant_id: Option<String>,
        next: impl Fn(MetricsQueryRequest, u64) -> Result<Resp, Err> + Send + Sync + 'static,
    ) -> Self {
        Self {
            cache,
            tenant_id,
            next: Arc::new(next),
        }
    }

    pub async fn do_request(
        &self,
        request: MetricsQueryRequest,
        fetched_series: impl FnOnce(&Resp) -> u64,
    ) -> Result<Resp, Err> {
        let Some(tenant_id) = &self.tenant_id else {
            return (self.next)(request, 0);
        };
        let key = generate_cardinality_estimation_cache_key(
            tenant_id,
            &request,
            CARDINALITY_ESTIMATE_BUCKET_SIZE,
        );
        let estimated = self.lookup_cardinality_for_key(&key, tenant_id).await;
        let estimate = estimated.unwrap_or(0);
        let hinted_request = if estimated.is_some() {
            request
                .with_estimated_series_count_hint(estimate)
                .unwrap_or(request)
        } else {
            request
        };
        let response = (self.next)(hinted_request, estimate)?;
        let actual = fetched_series(&response);
        if estimated.is_none() || !is_cardinality_similar(actual, estimate) {
            self.store_cardinality_for_key(&key, actual, tenant_id)
                .await;
        }
        Ok(response)
    }

    pub async fn lookup_cardinality_for_key(&self, key: &str, user_id: &str) -> Option<u64> {
        let cache = self.cache.as_ref()?;
        let hits = cache
            .get_multi(&CacheContext::background(), &[key.to_string()], &[])
            .await;
        let value = hits.get(key)?;
        let stats = QueryStatistics::decode(value.as_slice()).ok()?;
        if stats.user_id != user_id {
            return None;
        }
        Some(stats.estimated_series_count)
    }

    pub async fn store_cardinality_for_key(&self, key: &str, count: u64, user_id: &str) {
        let Some(cache) = &self.cache else {
            return;
        };
        let stats = QueryStatistics {
            estimated_series_count: count,
            user_id: user_id.to_string(),
        };
        cache.set_async(
            key.to_string(),
            stats.encode_to_vec(),
            CARDINALITY_ESTIMATE_TTL,
        );
    }
}

pub fn middleware(cache: Arc<dyn Cache>) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        let cache = cache.clone();
        Arc::new(move |ctx: &Context, request: &MetricsQueryRequest| {
            let Ok(tenants) = tenant_ids(ctx) else {
                return next.do_req(ctx, request);
            };
            let stats = SafeStats::new();
            let child = ctx
                .clone()
                .with_value(crate::v2::frontend::stats_key(), stats.clone());
            let next = next.clone();
            let estimator = CardinalityEstimation::new(
                Some(cache.clone()),
                Some(tenants.join("|")),
                move |req, _| next.do_req(&child, &req),
            );
            let result = super::tripperware::block_on(
                estimator.do_request(request.clone(), |_| stats.load_fetched_series()),
            );
            if let Some(parent) = ctx.value::<SafeStats>(crate::v2::frontend::stats_key()) {
                parent.merge(&stats);
            }
            result
        })
    })))
}

pub fn generate_cardinality_estimation_cache_key(
    user_id: &str,
    request: &MetricsQueryRequest,
    bucket_size: Duration,
) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in request.get_query().as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let bucket_ms = bucket_size.as_millis() as i64;
    let offset = (hash % bucket_ms as u64) as i64;
    let start_bucket = (request.get_start() + offset) / bucket_ms;
    let range_bucket = (request.get_end() - request.get_start()) / bucket_ms;
    format!(
        "QS:{}:{}:{start_bucket}:{range_bucket}",
        hash_cache_key(user_id),
        hash_cache_key(&request.get_query())
    )
}

pub fn is_cardinality_similar(actual_cardinality: u64, estimated_cardinality: u64) -> bool {
    if actual_cardinality == 0 {
        return estimated_cardinality == actual_cardinality;
    }
    let estimate = estimated_cardinality as f64;
    let actual = actual_cardinality as f64;
    (estimate / actual - 1.0).abs() < CACHE_ERROR_TOLERANCE_FRACTION
}
