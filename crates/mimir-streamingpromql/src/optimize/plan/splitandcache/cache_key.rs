//! Cache key generation shared by split-and-cache operators.
//!
//! Cache entries live for one interval-aligned cache entry window (normally
//! 24h). The full unhashed key is stored in the value so hash collisions can be
//! detected.

use crate::optimize::plan::model::{QueryParameters, QueryTimeRange};
use crate::optimize::plan::node::PlanNode;

pub const DEFAULT_CACHE_ENTRY_INTERVAL_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheKey {
    pub full: Vec<u8>,
    pub hashed: String,
    pub cache_entry_start_t: i64,
    pub offset_from_step_grid: i64,
}

pub fn cache_entry_start_t(start_t: i64, interval_ms: i64) -> i64 {
    start_t.div_euclid(interval_ms) * interval_ms
}

pub fn encode_query_parameters_for_cache_key(params: &QueryParameters) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(params.original_expression.as_bytes());
    out.push(u8::from(params.enable_delayed_name_removal));
    out.extend_from_slice(&params.lookback_delta_ms.to_le_bytes());
    out.push(u8::from(params.cache_disabled));
    out
}

pub fn encode_plan_for_cache_key(inner: &PlanNode) -> Vec<u8> {
    format!("{inner:?}").into_bytes()
}

pub fn compute_cache_key(
    tenant_prefix: &str,
    inner: &PlanNode,
    desired_time_range: &QueryTimeRange,
    query_parameters: &QueryParameters,
    cache_entry_interval_ms: i64,
) -> Result<CacheKey, String> {
    if cache_entry_interval_ms <= 0 {
        return Err("cache entry interval must be positive".into());
    }
    if desired_time_range.interval_milliseconds <= 0 {
        return Err("query step must be positive".into());
    }

    let cache_entry_start_t =
        cache_entry_start_t(desired_time_range.start_t, cache_entry_interval_ms);
    let offset_from_step_grid = (desired_time_range.start_t - cache_entry_start_t)
        .rem_euclid(desired_time_range.interval_milliseconds);

    let mut params = query_parameters.clone();
    params.time_range = QueryTimeRange::default();

    let mut key = Vec::new();
    key.extend_from_slice(tenant_prefix.as_bytes());
    key.push(1); // cache version
    key.extend_from_slice(b"MQEQR");
    key.extend_from_slice(cache_entry_start_t.to_string().as_bytes());
    key.push(b':');
    key.extend_from_slice(
        desired_time_range
            .interval_milliseconds
            .to_string()
            .as_bytes(),
    );
    key.push(b':');
    key.extend_from_slice(offset_from_step_grid.to_string().as_bytes());
    key.push(b':');
    key.extend_from_slice(&encode_query_parameters_for_cache_key(&params));
    key.extend_from_slice(&encode_plan_for_cache_key(inner));

    let hashed = crate::optimize::plan::rangevectorsplitting::cache::hash_cache_key(&key, false);
    Ok(CacheKey {
        full: key,
        hashed,
        cache_entry_start_t,
        offset_from_step_grid,
    })
}
