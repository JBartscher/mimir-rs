//! The query-frontend's side of MQE splitting and caching: Go `TenantQueryLimitsProvider`'s
//! results cache limits (pkg/querier/limits.go), `caching.NewAdaptor` over the results cache
//! client, and `caching.TenantPrefixGenerator` wrapped by
//! `labelaccess.CachePrefixGenerator` (pkg/frontend/labelaccess/cache_splitter.go).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_cache::cache::{Cache, CacheContext};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::CacheBackend;
use mimir_streamingpromql::optimize::plan::splitandcache::planning::{
    CachePrefixGenerator, LimitsProvider,
};
use mimir_streamingpromql::planning::QueryContext;

use super::limits::{all_true_per_tenant, smallest_positive_non_zero_duration, Limits};
use super::roundtrip::Context;
use crate::v2::remoteexec::RemoteExecutionQueryContext;

fn middleware_context(ctx: Option<&QueryContext>) -> Option<&Context> {
    ctx.and_then(|ctx| ctx.as_any().downcast_ref::<RemoteExecutionQueryContext>())
        .map(|ctx| &ctx.middleware)
}

/// Go `tenant.TenantIDs(ctx)`.
fn tenant_ids(ctx: Option<&QueryContext>) -> Result<Vec<String>, String> {
    match middleware_context(ctx) {
        Some(ctx) if !ctx.tenant_ids.is_empty() => Ok(ctx.tenant_ids.clone()),
        _ => Err("no org id".to_string()),
    }
}

/// Go `TenantQueryLimitsProvider`'s results cache limits.
pub struct TenantResultsCacheLimits {
    limits: Arc<dyn Limits>,
}

impl TenantResultsCacheLimits {
    pub fn new(limits: Arc<dyn Limits>) -> Self {
        Self { limits }
    }
}

impl LimitsProvider for TenantResultsCacheLimits {
    fn get_min_results_cache_ttl(&self, ctx: Option<&QueryContext>) -> Result<Duration, String> {
        let tenants = tenant_ids(ctx)?;
        let values: Vec<Duration> = tenants
            .iter()
            .map(|t| self.limits.results_cache_ttl(t))
            .collect();
        Ok(smallest_positive_non_zero_duration(&values))
    }

    fn get_min_out_of_order_results_cache_ttl(
        &self,
        ctx: Option<&QueryContext>,
    ) -> Result<Duration, String> {
        let tenants = tenant_ids(ctx)?;
        let values: Vec<Duration> = tenants
            .iter()
            .map(|t| {
                self.limits
                    .results_cache_ttl_for_out_of_order_time_window(t)
            })
            .collect();
        Ok(smallest_positive_non_zero_duration(&values))
    }

    fn get_max_cache_freshness(&self, ctx: Option<&QueryContext>) -> Result<Duration, String> {
        let tenants = tenant_ids(ctx)?;
        Ok(tenants
            .iter()
            .map(|t| self.limits.max_cache_freshness(t))
            .max()
            .unwrap_or(Duration::ZERO))
    }

    fn get_max_out_of_order_time_window(
        &self,
        ctx: Option<&QueryContext>,
    ) -> Result<Duration, String> {
        let tenants = tenant_ids(ctx)?;
        Ok(tenants
            .iter()
            .map(|t| self.limits.out_of_order_time_window(t))
            .max()
            .unwrap_or(Duration::ZERO))
    }

    fn allow_caching_unaligned_queries(&self, ctx: Option<&QueryContext>) -> Result<bool, String> {
        let tenants = tenant_ids(ctx)?;
        Ok(all_true_per_tenant(&tenants, |t| {
            self.limits.results_cache_for_unaligned_query_enabled(t)
        }))
    }
}

/// The range vector splitting materializer and intermediate results cache read the same limits.
impl mimir_streamingpromql::optimize::plan::rangevectorsplitting::planning::LimitsProvider
    for TenantResultsCacheLimits
{
    fn get_max_out_of_order_time_window(
        &self,
        ctx: Option<&QueryContext>,
    ) -> Result<Duration, String> {
        LimitsProvider::get_max_out_of_order_time_window(self, ctx)
    }

    fn get_min_results_cache_ttl(&self, ctx: Option<&QueryContext>) -> Result<Duration, String> {
        LimitsProvider::get_min_results_cache_ttl(self, ctx)
    }
}

/// Go `caching.TenantPrefixGenerator`, wrapped by `labelaccess.CachePrefixGenerator` when label
/// access control is enabled.
pub fn cache_prefix_generator(label_access_control_enabled: bool) -> CachePrefixGenerator {
    Arc::new(move |ctx: Option<&QueryContext>| {
        let tenants = tenant_ids(ctx)?;
        let inner = format!("{}:", mimir_common::tenant::join_tenant_ids(&tenants));
        if !label_access_control_enabled {
            return Ok(inner);
        }
        let hash = middleware_context(ctx)
            .and_then(|ctx| {
                ctx.value::<String>(crate::labelaccess::LABEL_POLICY_HASH_CONTEXT_KEY)
                    .map(|hash| (*hash).clone())
                    .or_else(|| {
                        ctx.value::<crate::labelaccess::LabelPolicySet>(
                            crate::labelaccess::LABEL_POLICY_CONTEXT_KEY,
                        )
                        .filter(|policies| !policies.is_empty())
                        .map(|policies| crate::labelaccess::policy_hash(&policies))
                    })
            })
            .unwrap_or_default();
        if hash.is_empty() {
            return Ok(inner);
        }
        Ok(format!(
            "{hash}{}{inner}",
            crate::labelaccess::LABEL_POLICY_SEPARATOR
        ))
    })
}

/// Go `caching.NewAdaptor`.
pub struct ResultsCacheBackend {
    cache: Arc<dyn Cache>,
}

impl ResultsCacheBackend {
    pub fn new(cache: Arc<dyn Cache>) -> Self {
        Self { cache }
    }
}

impl CacheBackend for ResultsCacheBackend {
    fn get_multi(&self, keys: &[String]) -> Result<HashMap<String, Vec<u8>>, String> {
        let cache = Arc::clone(&self.cache);
        let keys = keys.to_vec();
        Ok(super::tripperware::block_on(async move {
            cache
                .get_multi(&CacheContext::background(), &keys, &[])
                .await
        }))
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) -> Result<(), String> {
        self.cache.set_async(key, value, ttl);
        Ok(())
    }
}
