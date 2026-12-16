//! Store-gateway cache wiring.
//!
//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_stores.go (NewBucketStores),
//! pkg/storage/tsdb/indexcache/cache.go (NewIndexCache) and
//! pkg/storage/tsdb/caching_config.go (New*CacheClient, NewStoreCachingBucket).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_cache::{Cache, CacheContext};
use mimir_ring::kv::Registerer;
use mimir_storage::tsdb_blocks::bucketcache::cache::{
    CacheError as BucketCacheError, CacheResult as BucketCacheResult,
    RemoteCache as BucketRemoteCache,
};
use mimir_storage::tsdb_blocks::bucketcache::caching_bucket::CachingBucket;
use mimir_storage::tsdb_blocks::bucketcache::caching_bucket_config::CachingBucketConfig;
use mimir_storage::tsdb_blocks::caching_config as storage_caching;
use mimir_storage::tsdb_blocks::indexcache::IndexCache;
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::Registry;

const BACKEND_MEMCACHED: &str = "memcached";

fn component_registerer(registry: &Registry, component: &str) -> Registerer {
    Registerer::new(registry).wrap_with([("component", component)])
}

/// Exposes every metric of private registries through `registerer`. Used for collectors
/// whose constructors only accept a plain `prometheus::Registry` but must appear with
/// Go's `component` label (and optional name prefix). Families present in several
/// registries (e.g. `thanos_memcached_*` of the index cache and the bucket caches) are
/// merged, as they share one Go registerer.
struct SubRegistryCollector {
    registries: Vec<Registry>,
    descs: Vec<Desc>,
}

fn gather_merged(registries: &[Registry]) -> Vec<MetricFamily> {
    let mut merged: std::collections::BTreeMap<String, MetricFamily> =
        std::collections::BTreeMap::new();
    for registry in registries {
        for mut mf in registry.gather() {
            match merged.get_mut(mf.get_name()) {
                Some(existing) => {
                    for metric in mf.take_metric() {
                        existing.mut_metric().push(metric);
                    }
                }
                None => {
                    merged.insert(mf.get_name().to_string(), mf);
                }
            }
        }
    }
    merged.into_values().collect()
}

impl SubRegistryCollector {
    fn register(registerer: &Registerer, registries: Vec<Registry>) -> Result<(), String> {
        let mut descs = Vec::new();
        for mf in gather_merged(&registries) {
            let labels = mf
                .get_metric()
                .first()
                .map(|m| {
                    m.get_label()
                        .iter()
                        .map(|l| l.get_name().to_string())
                        .collect()
                })
                .unwrap_or_default();
            descs.push(
                Desc::new(
                    mf.get_name().to_string(),
                    mf.get_help().to_string(),
                    labels,
                    HashMap::new(),
                )
                .map_err(|e| e.to_string())?,
            );
        }
        if descs.is_empty() {
            return Ok(());
        }
        registerer
            .register(Box::new(SubRegistryCollector { registries, descs }))
            .map_err(|e| e.to_string())
    }
}

impl Collector for SubRegistryCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        gather_merged(&self.registries)
    }
}

/// Private registries collecting every store-gateway cache metric; exposed once, with
/// the `component` label, on the main registry by [`CacheRegistries::register`].
pub struct CacheRegistries {
    plain: Registry,
    thanos: Registry,
    cortex: Registry,
}

impl CacheRegistries {
    pub fn new() -> Result<Self, String> {
        Ok(Self {
            plain: Registry::new(),
            thanos: Registry::new_custom(Some("thanos".to_string()), None)
                .map_err(|e| e.to_string())?,
            cortex: Registry::new_custom(Some("cortex".to_string()), None)
                .map_err(|e| e.to_string())?,
        })
    }

    pub fn register(self, registry: Option<&Registry>) -> Result<(), String> {
        self.register_for_component("store-gateway", registry)
    }

    pub fn register_for_component(
        self,
        component: &str,
        registry: Option<&Registry>,
    ) -> Result<(), String> {
        let Some(registry) = registry else {
            return Ok(());
        };
        let registerer = component_registerer(registry, component);
        SubRegistryCollector::register(&registerer, vec![self.plain, self.thanos, self.cortex])
    }
}

/// Go `indexcache.NewIndexCache`, registered with the store-gateway `component` label.
pub fn new_index_cache(
    cfg: &mimir_config::IndexCacheConfig,
    registries: &CacheRegistries,
) -> Result<Arc<dyn IndexCache>, String> {
    mimir_storage::tsdb_blocks::indexcache::cache::new_index_cache_from_config(
        cfg,
        Some(&registries.plain),
    )
    .map_err(|e| e.to_string())
}

/// Go `cache.NewMemcachedClientWithConfig` registered through
/// `prometheus.WrapRegistererWithPrefix("thanos_", reg)`.
fn new_memcached_client(
    name: &str,
    cfg: &mimir_config::MemcachedClientConfig,
    thanos: &Registry,
) -> Result<Arc<dyn Cache>, String> {
    let client = mimir_cache::memcached_client::create_memcached_client(
        name,
        mimir_cache::MemcachedClientConfig::from_mimir_config(cfg),
        None,
        Some(thanos.clone()),
    )
    .map_err(|e| e.to_string())?;
    Ok(Arc::new(client))
}

/// Go `cache.CreateClient` for the bucket caches: "" disables, "memcached" connects.
fn new_backend_client(
    name: &str,
    backend: &str,
    memcached: &mimir_config::MemcachedClientConfig,
    registries: &CacheRegistries,
) -> Result<Option<Arc<dyn Cache>>, String> {
    match backend {
        "" => Ok(None),
        BACKEND_MEMCACHED => new_memcached_client(name, memcached, &registries.thanos)
            .map(Some)
            .map_err(|e| format!("{name}: {e}")),
        other => Err(format!("{name}: unsupported cache backend: {other}")),
    }
}

type BucketCacheHandle = mimir_storage::tsdb_blocks::bucketcache::cache::CacheHandle;

fn bucket_handle(name: &str, inner: Arc<dyn Cache>) -> BucketCacheHandle {
    Arc::new(BucketCacheAdapter {
        inner,
        name: name.to_string(),
        runtime: cache_runtime(),
    })
}

/// Go `cache.WrapWithLRUCache(cache, name, prometheus.WrapRegistererWithPrefix("cortex_", reg), ...)`
/// when `max_items > 0`.
fn wrap_with_lru(
    cache: Arc<dyn Cache>,
    name: &str,
    max_items: i64,
    ttl: mimir_config::GoDuration,
    registries: &CacheRegistries,
) -> Result<Arc<dyn Cache>, String> {
    if max_items <= 0 {
        return Ok(cache);
    }
    let lru = mimir_cache::lru::LruCache::wrap(
        cache,
        name,
        Some(&registries.cortex),
        max_items as usize,
        ttl.as_std().unwrap_or_default(),
        None,
    )
    .map_err(|e| format!("wrap {name} with in-memory cache: {e}"))?;
    Ok(Arc::new(lru))
}

/// Go `tsdb.NewStoreCachingBucket` with the metadata, index-header and chunks cache clients.
/// Returns `None` when no bucket cache is configured.
pub fn new_store_caching_bucket(
    bucket: &mimir_storage::BucketClient,
    cache_bucket_id: &str,
    cfg: &mimir_config::BucketStoreConfig,
    registries: &CacheRegistries,
) -> Result<Option<CachingBucket>, String> {
    let metadata = new_backend_client(
        "metadata-cache",
        &cfg.metadata_cache.backend,
        &cfg.metadata_cache.memcached,
        registries,
    )?;
    let chunks = new_backend_client(
        "chunks-cache",
        &cfg.chunks_cache.backend,
        &cfg.chunks_cache.memcached,
        registries,
    )?;
    let index_header = new_backend_client(
        "index-header-cache",
        &cfg.index_header_cache.backend,
        &cfg.index_header_cache.memcached,
        registries,
    )?;
    if metadata.is_none() && chunks.is_none() && index_header.is_none() {
        return Ok(None);
    }
    let mut attribute_caches = storage_caching::StoreAttributeCaches::default();
    let index_header = match index_header {
        Some(index_header) => {
            let attributes = metadata.clone().unwrap_or_else(|| index_header.clone());
            attribute_caches.index_header = Some(bucket_handle(
                "metadata-cache",
                wrap_with_lru(
                    attributes,
                    "block-index-header-attributes-cache",
                    cfg.index_header_cache.attributes_in_memory_max_items,
                    cfg.index_header_cache.attributes_ttl,
                    registries,
                )?,
            ));
            Some(bucket_handle(
                "index-header-cache",
                wrap_with_lru(
                    index_header,
                    "block-index-header-cache",
                    cfg.index_header_cache.subrange_in_memory_max_items,
                    cfg.index_header_cache.subrange_ttl,
                    registries,
                )?,
            ))
        }
        None => None,
    };
    let chunks = match chunks {
        Some(chunks) => {
            let attributes = metadata.clone().unwrap_or_else(|| chunks.clone());
            attribute_caches.chunks = Some(bucket_handle(
                "metadata-cache",
                wrap_with_lru(
                    attributes,
                    "chunks-attributes-cache",
                    cfg.chunks_cache.attributes_in_memory_max_items,
                    cfg.chunks_cache.attributes_ttl,
                    registries,
                )?,
            ));
            Some(bucket_handle("chunks-cache", chunks))
        }
        None => None,
    };
    let metadata = metadata.map(|m| bucket_handle("metadata-cache", m));
    let storage_cfg = storage_caching::BlocksStorageConfig {
        bucket_store: storage_caching::StoreCachingConfig {
            metadata_cache: storage_metadata_cache_config(&cfg.metadata_cache),
            index_header_cache: storage_caching::IndexHeaderCacheConfig {
                attributes_ttl: cfg.index_header_cache.attributes_ttl,
                attributes_in_memory_max_items: cfg
                    .index_header_cache
                    .attributes_in_memory_max_items,
                subrange_ttl: cfg.index_header_cache.subrange_ttl,
                subrange_in_memory_max_items: cfg.index_header_cache.subrange_in_memory_max_items,
                max_get_range_requests: cfg.index_header_cache.max_get_range_requests,
                ..Default::default()
            },
            chunks_cache: storage_caching::ChunksCacheConfig {
                max_get_range_requests: cfg.chunks_cache.max_get_range_requests,
                attributes_ttl: cfg.chunks_cache.attributes_ttl,
                attributes_in_memory_max_items: cfg.chunks_cache.attributes_in_memory_max_items,
                subrange_ttl: cfg.chunks_cache.subrange_ttl,
                ..Default::default()
            },
        },
    };
    let mut caching_cfg = CachingBucketConfig::new();
    let caching = storage_caching::new_store_caching_bucket_with_attribute_caches(
        &mut caching_cfg,
        cache_bucket_id,
        &storage_cfg,
        metadata,
        index_header,
        chunks,
        attribute_caches,
        bucket.clone(),
        &registries.plain,
    )
    .map_err(|e| format!("create caching bucket: {e}"))?;
    Ok(caching.as_caching().cloned())
}

/// Go `tsdb.CreateCachingBucket` for components that only use the metadata cache (querier).
/// Returns `None` when no metadata cache backend is configured.
pub fn new_metadata_caching_bucket(
    bucket: &mimir_storage::BucketClient,
    cache_bucket_id: &str,
    component: &str,
    cfg: &mimir_config::MetadataCacheConfig,
    registry: Option<&Registry>,
) -> Result<Option<CachingBucket>, String> {
    if cfg.backend.is_empty() {
        return Ok(None);
    }
    let registries = CacheRegistries::new()?;
    let client = new_backend_client("metadata-cache", &cfg.backend, &cfg.memcached, &registries)?;
    let Some(client) = client else {
        return Ok(None);
    };
    let caching =
        new_metadata_caching_bucket_with_client(bucket, cache_bucket_id, cfg, client, &registries)?;
    registries.register_for_component(component, registry)?;
    Ok(Some(caching))
}

/// Same as [`new_metadata_caching_bucket`] with an explicit cache client.
pub fn new_metadata_caching_bucket_with_cache(
    bucket: &mimir_storage::BucketClient,
    cache_bucket_id: &str,
    component: &str,
    cfg: &mimir_config::MetadataCacheConfig,
    cache: Arc<dyn Cache>,
    registry: Option<&Registry>,
) -> Result<CachingBucket, String> {
    let registries = CacheRegistries::new()?;
    let caching =
        new_metadata_caching_bucket_with_client(bucket, cache_bucket_id, cfg, cache, &registries)?;
    registries.register_for_component(component, registry)?;
    Ok(caching)
}

fn new_metadata_caching_bucket_with_client(
    bucket: &mimir_storage::BucketClient,
    cache_bucket_id: &str,
    cfg: &mimir_config::MetadataCacheConfig,
    client: Arc<dyn Cache>,
    registries: &CacheRegistries,
) -> Result<CachingBucket, String> {
    let mut caching_cfg = CachingBucketConfig::new();
    storage_caching::configure_metadata_caching(
        &bucket_handle("metadata-cache", client),
        &storage_metadata_cache_config(cfg),
        &mut caching_cfg,
    );
    mimir_storage::tsdb_blocks::bucketcache::caching_bucket::new_caching_bucket(
        cache_bucket_id,
        bucket.name(),
        bucket.clone(),
        caching_cfg,
        &registries.plain,
    )
    .map_err(|e| format!("create caching bucket: {e}"))
}

fn storage_metadata_cache_config(
    cfg: &mimir_config::MetadataCacheConfig,
) -> storage_caching::MetadataCacheConfig {
    storage_caching::MetadataCacheConfig {
        backend_config: Default::default(),
        tenants_list_ttl: cfg.tenants_list_ttl,
        tenant_blocks_list_ttl: cfg.tenant_blocks_list_ttl,
        chunks_list_ttl: cfg.chunks_list_ttl,
        metafile_exists_ttl: cfg.metafile_exists_ttl,
        metafile_doesnt_exist_ttl: cfg.metafile_doesnt_exist_ttl,
        metafile_content_ttl: cfg.metafile_content_ttl,
        metafile_max_size: cfg.metafile_max_size_bytes,
        metafile_attributes_ttl: cfg.metafile_attributes_ttl,
        block_index_attributes_ttl: cfg.block_index_attributes_ttl,
        bucket_index_content_ttl: cfg.bucket_index_content_ttl,
        bucket_index_max_size: cfg.bucket_index_max_size_bytes,
    }
}

/// Runtime the memcached clients were created on; cache I/O is always driven there.
fn cache_runtime() -> tokio::runtime::Handle {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            handle
        }
        _ => RUNTIME
            .get_or_init(|| {
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .thread_name("store-gateway-cache")
                    .enable_all()
                    .build()
                    .unwrap_or_else(|e| panic!("store-gateway cache runtime: {e}"))
            })
            .handle()
            .clone(),
    }
}

/// Runs a cache operation from synchronous caching-bucket code. The operation runs as a task on
/// the cache runtime and the caller waits on a channel, so it works from worker threads, from
/// blocking threads nested in a `Handle::block_on` and from per-sync current-thread runtimes
/// (whose only thread must not be the one driving the memcached I/O).
fn block_on<T, F>(runtime: &tokio::runtime::Handle, future: F) -> Option<T>
where
    T: Send + 'static,
    F: std::future::Future<Output = T> + Send + 'static,
{
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    runtime.spawn(async move {
        let _ = tx.send(future.await);
    });
    let on_multi_thread_worker = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if on_multi_thread_worker {
        tokio::task::block_in_place(|| rx.recv()).ok()
    } else {
        rx.recv().ok()
    }
}

/// Adapts a dskit-style cache client to the caching bucket's backend.
struct BucketCacheAdapter {
    inner: Arc<dyn Cache>,
    name: String,
    runtime: tokio::runtime::Handle,
}

fn to_bucket_cache_error(err: mimir_cache::CacheError) -> BucketCacheError {
    BucketCacheError::Other(err.to_string())
}

#[async_trait]
impl BucketRemoteCache for BucketCacheAdapter {
    fn get_multi(&self, keys: &[String]) -> HashMap<String, Vec<u8>> {
        let inner = Arc::clone(&self.inner);
        let keys = keys.to_vec();
        block_on(&self.runtime, async move {
            inner
                .get_multi(&CacheContext::background(), &keys, &[])
                .await
        })
        .unwrap_or_default()
    }

    fn get_multi_with_error(&self, keys: &[String]) -> BucketCacheResult<HashMap<String, Vec<u8>>> {
        let inner = Arc::clone(&self.inner);
        let keys = keys.to_vec();
        let Some((found, err)) = block_on(&self.runtime, async move {
            inner
                .get_multi_with_error(&CacheContext::background(), &keys, &[])
                .await
        }) else {
            return Err(BucketCacheError::Other(
                "cache operation task dropped".to_string(),
            ));
        };
        match err {
            Some(err) => Err(to_bucket_cache_error(err)),
            None => Ok(found),
        }
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
        self.inner.set_async(key, value, ttl);
    }

    fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
        self.inner.set_multi_async(data, ttl);
    }

    async fn set(&self, key: String, value: Vec<u8>, ttl: Duration) -> BucketCacheResult<()> {
        self.inner
            .set(&CacheContext::background(), &key, value, ttl)
            .await
            .map_err(to_bucket_cache_error)
    }

    async fn add(&self, key: String, value: Vec<u8>, ttl: Duration) -> BucketCacheResult<()> {
        self.inner
            .add(&CacheContext::background(), &key, value, ttl)
            .await
            .map_err(to_bucket_cache_error)
    }

    async fn delete(&self, key: String) -> BucketCacheResult<()> {
        self.inner
            .delete(&CacheContext::background(), &key)
            .await
            .map_err(to_bucket_cache_error)
    }

    fn stop(&self) {
        self.inner.stop();
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A cache whose reads need the runtime the client was created on (like memcached I/O).
    struct TimerCache(mimir_cache::mock::MockCache);

    #[async_trait]
    impl Cache for TimerCache {
        async fn get_multi(
            &self,
            ctx: &CacheContext,
            keys: &[String],
            opts: &[mimir_cache::Option],
        ) -> HashMap<String, Vec<u8>> {
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.0.get_multi(ctx, keys, opts).await
        }
        async fn get_multi_with_error(
            &self,
            ctx: &CacheContext,
            keys: &[String],
            opts: &[mimir_cache::Option],
        ) -> (HashMap<String, Vec<u8>>, Option<mimir_cache::CacheError>) {
            tokio::time::sleep(Duration::from_millis(5)).await;
            self.0.get_multi_with_error(ctx, keys, opts).await
        }
        fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) {
            self.0.set_async(key, value, ttl)
        }
        fn set_multi_async(&self, data: HashMap<String, Vec<u8>>, ttl: Duration) {
            self.0.set_multi_async(data, ttl)
        }
        async fn set(
            &self,
            ctx: &CacheContext,
            key: &str,
            value: Vec<u8>,
            ttl: Duration,
        ) -> Result<(), mimir_cache::CacheError> {
            self.0.set(ctx, key, value, ttl).await
        }
        async fn add(
            &self,
            ctx: &CacheContext,
            key: &str,
            value: Vec<u8>,
            ttl: Duration,
        ) -> Result<(), mimir_cache::CacheError> {
            self.0.add(ctx, key, value, ttl).await
        }
        async fn delete(
            &self,
            ctx: &CacheContext,
            key: &str,
        ) -> Result<(), mimir_cache::CacheError> {
            self.0.delete(ctx, key).await
        }
        fn stop(&self) {}
        fn name(&self) -> String {
            "timer".to_string()
        }
    }

    fn counter_sum(registry: &Registry, name: &str, component: &str) -> f64 {
        registry
            .gather()
            .iter()
            .filter(|mf| mf.get_name() == name)
            .flat_map(|mf| mf.get_metric().iter())
            .filter(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "component" && l.get_value() == component)
            })
            .map(|m| m.get_counter().get_value())
            .sum()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn querier_metadata_caching_bucket_caches_bucket_index_and_emits_metrics() {
        let bucket = mimir_storage::BucketClient::new_in_memory("bkt");
        let idx = mimir_storage::tsdb_blocks::bucketindex::Index {
            version: 1,
            updated_at: 123,
            ..Default::default()
        };
        mimir_storage::tsdb_blocks::bucketindex::write_index(bucket.clone(), "tenant-a", &idx)
            .await
            .unwrap();

        let registry = Registry::new();
        let cache = Arc::new(mimir_cache::mock::MockCache::new());
        let cfg = mimir_config::MetadataCacheConfig::default();
        let caching = new_metadata_caching_bucket_with_cache(
            &bucket,
            "",
            "querier",
            &cfg,
            cache,
            Some(&registry),
        )
        .unwrap();
        let store: Arc<dyn mimir_storage::tsdb_blocks::bucketindex::BucketIndexStore> =
            Arc::new(caching);

        let first = mimir_storage::tsdb_blocks::bucketindex::read_index_with_bucket(
            Arc::clone(&store),
            "tenant-a",
        )
        .await
        .unwrap();
        assert_eq!(first.updated_at, 123);

        // Remove the object: a second read can only succeed from the metadata cache.
        bucket
            .delete("tenant-a/bucket-index.json.gz")
            .await
            .unwrap();
        let second =
            mimir_storage::tsdb_blocks::bucketindex::read_index_with_bucket(store, "tenant-a")
                .await
                .unwrap();
        assert_eq!(second.updated_at, 123);

        let requests = counter_sum(
            &registry,
            "thanos_store_bucket_cache_operation_requests_total",
            "querier",
        );
        let hits = counter_sum(
            &registry,
            "thanos_store_bucket_cache_operation_hits_total",
            "querier",
        );
        assert!(requests > 0.0, "requests={requests}");
        assert!(hits > 0.0, "hits={hits}");
    }

    #[test]
    fn bucket_cache_reads_complete_from_current_thread_sync_runtimes() {
        let main = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let handle = main.block_on(async {
            let inner = Arc::new(TimerCache(mimir_cache::mock::MockCache::new()));
            inner.set_async("k".to_string(), b"v".to_vec(), Duration::from_secs(60));
            bucket_handle("metadata-cache", inner)
        });
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let found =
                rt.block_on(async { handle.get_multi(&["k".to_string(), "missing".to_string()]) });
            let with_error = rt.block_on(async { handle.get_multi_with_error(&["k".to_string()]) });
            let _ = tx.send((found, with_error.map_err(|e| e.to_string())));
        });
        let (found, with_error) = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("cache read from a current-thread runtime must not deadlock");
        worker.join().unwrap();
        assert_eq!(found.get("k").map(Vec::as_slice), Some(&b"v"[..]));
        assert!(!found.contains_key("missing"));
        assert_eq!(
            with_error.unwrap().get("k").map(Vec::as_slice),
            Some(&b"v"[..])
        );
    }
}
