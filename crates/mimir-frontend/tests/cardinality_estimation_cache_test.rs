#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/cardinality_estimation_cache_test.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_cache::{Cache, CacheContext, CacheError, InstrumentedMockCache};
use mimir_frontend::querymiddleware::cardinality_estimation_cache::{
    new_cardinality_estimation_cache, validate_cardinality_estimation_cache_config,
};
use mimir_frontend::querymiddleware::roundtrip::CardinalityEstimationCacheConfig;

struct NamedCache {
    name: String,
}

#[async_trait]
impl Cache for NamedCache {
    async fn get_multi(
        &self,
        _ctx: &CacheContext,
        _keys: &[String],
        _opts: &[mimir_cache::Option],
    ) -> HashMap<String, Vec<u8>> {
        HashMap::new()
    }

    async fn get_multi_with_error(
        &self,
        _ctx: &CacheContext,
        _keys: &[String],
        _opts: &[mimir_cache::Option],
    ) -> (HashMap<String, Vec<u8>>, Option<CacheError>) {
        (HashMap::new(), None)
    }

    fn set_async(&self, _key: String, _value: Vec<u8>, _ttl: Duration) {}
    fn set_multi_async(&self, _data: HashMap<String, Vec<u8>>, _ttl: Duration) {}

    async fn set(
        &self,
        _ctx: &CacheContext,
        _key: &str,
        _value: Vec<u8>,
        _ttl: Duration,
    ) -> Result<(), CacheError> {
        Ok(())
    }

    async fn add(
        &self,
        _ctx: &CacheContext,
        _key: &str,
        _value: Vec<u8>,
        _ttl: Duration,
    ) -> Result<(), CacheError> {
        Ok(())
    }

    async fn delete(&self, _ctx: &CacheContext, _key: &str) -> Result<(), CacheError> {
        Ok(())
    }

    fn stop(&self) {}

    fn name(&self) -> String {
        self.name.clone()
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/cardinality_estimation_cache_test.go::TestCardinalityEstimationCacheConfig_Validate
fn test_cardinality_estimation_cache_config_validate() {
    let cases: Vec<(CardinalityEstimationCacheConfig, Option<&str>)> = vec![
        (CardinalityEstimationCacheConfig::default(), None),
        (
            CardinalityEstimationCacheConfig {
                backend: "memcached".to_string(),
                memcached_addresses: vec!["localhost".to_string()],
            },
            None,
        ),
        (
            CardinalityEstimationCacheConfig {
                backend: "memcached".to_string(),
                memcached_addresses: vec![],
            },
            Some("no memcached addresses"),
        ),
        (
            CardinalityEstimationCacheConfig {
                backend: "redis".to_string(),
                memcached_addresses: vec![],
            },
            Some("unsupported cache backend"),
        ),
    ];
    for (config, expected) in cases {
        let result = validate_cardinality_estimation_cache_config(&config);
        match expected {
            Some(message) => {
                let err = result.err().unwrap_or_default();
                assert!(
                    err.contains(message),
                    "expected {err:?} to contain {message:?}"
                );
            }
            None => assert!(result.is_ok(), "unexpected error: {result:?}"),
        }
    }
}

#[test]
// Upstream: pkg/frontend/querymiddleware/cardinality_estimation_cache_test.go::TestNewCardinalityEstimationCache_EmptyBackendReturnsResultsCache
fn test_new_cardinality_estimation_cache_empty_backend_returns_results_cache() {
    let results: Arc<dyn Cache> = Arc::new(InstrumentedMockCache::new());
    let cache = new_cardinality_estimation_cache(
        &CardinalityEstimationCacheConfig::default(),
        results.clone(),
        |_| Ok(None),
    )
    .unwrap_or_else(|err| panic!("{err}"));
    assert!(Arc::ptr_eq(&results, &cache));
}

#[test]
// Upstream: pkg/frontend/querymiddleware/cardinality_estimation_cache_test.go::TestNewCardinalityEstimationCache_MemcachedAlongsideResultsCache
fn test_new_cardinality_estimation_cache_memcached_alongside_results_cache() {
    let results: Arc<dyn Cache> = Arc::new(InstrumentedMockCache::new());
    let config = CardinalityEstimationCacheConfig {
        backend: "memcached".to_string(),
        memcached_addresses: vec!["localhost:11211".to_string()],
    };
    let cache = new_cardinality_estimation_cache(&config, results.clone(), |name| {
        Ok(Some(Arc::new(NamedCache {
            name: name.to_string(),
        })))
    })
    .unwrap_or_else(|err| panic!("{err}"));
    assert!(!Arc::ptr_eq(&results, &cache));
    assert_eq!(cache.name(), "frontend-cardinality-cache");
}
