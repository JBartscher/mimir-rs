//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/cardinality_estimation_cache.go.

use std::sync::Arc;

use mimir_cache::tracing::NoopTenantResolver;
use mimir_cache::{Cache, SpanlessTracingCache};

use crate::querymiddleware::roundtrip::{CardinalityEstimationCacheConfig, ResultsCacheConfig};

pub const CARDINALITY_ESTIMATION_CACHE_NAME: &str = "frontend-cardinality-cache";

pub fn validate_cardinality_estimation_cache_config(
    config: &CardinalityEstimationCacheConfig,
) -> Result<(), String> {
    config.validate()
}

pub fn validate_results_cache_config(config: &ResultsCacheConfig) -> Result<(), String> {
    config.validate()
}

pub fn new_cardinality_estimation_cache(
    config: &CardinalityEstimationCacheConfig,
    results: Arc<dyn Cache>,
    create_client: impl FnOnce(&str) -> Result<Option<Arc<dyn Cache>>, String>,
) -> Result<Arc<dyn Cache>, String> {
    if config.backend.is_empty() {
        return Ok(results);
    }
    config.validate()?;
    let client = create_client(CARDINALITY_ESTIMATION_CACHE_NAME)?
        .ok_or_else(|| format!("unsupported cache backend: {}", config.backend))?;
    Ok(Arc::new(SpanlessTracingCache::new(
        client,
        None,
        Arc::new(NoopTenantResolver),
    )))
}
