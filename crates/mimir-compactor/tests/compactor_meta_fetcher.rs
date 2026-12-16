#![allow(clippy::unwrap_used)]
//! Upstream batch caching meta fetcher tests.
//!
//! Ported from pkg/compactor/batch_caching_meta_fetcher_test.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use mimir_compactor::batch_caching_meta_fetcher::{
    BatchCachingMetaFetcher, BatchCachingMetaFetcherError, MetaFetcherBucket,
};
use mimir_storage::bucket::BucketError;
use mimir_storage::shipper::{
    BlockMeta, DeletionMark, NoCompactMark, NoCompactReason, META_FILENAME,
};
use mimir_storage::tsdb_blocks::block::fetcher::{
    FetcherMetrics, MetaFetcherError, MetadataFilter, CORRUPTED_META, FAILED_META, LOADED_META,
    MARKED_FOR_DELETION_META, MARKED_FOR_NO_COMPACTION_META, NO_META,
};
use mimir_storage::tsdb_blocks::block::markers::{
    deletion_mark_filepath, no_compact_mark_filepath,
};
use mimir_storage::tsdb_blocks::bucketcache::{content_key, MockRemoteCache, RemoteCache};
use prometheus::GaugeVec;
use ulid::Ulid;

const TENANT: &str = "tenant";

#[derive(Clone, Default)]
struct MemBucket {
    objects: Arc<std::sync::Mutex<HashMap<String, Bytes>>>,
    fail_iter: Option<String>,
    fail_get: Option<String>,
}

impl MemBucket {
    fn insert(&self, name: String, data: Bytes) {
        self.objects.lock().expect("lock").insert(name, data);
    }

    fn with_iter_error(mut self, message: &str) -> Self {
        self.fail_iter = Some(message.to_string());
        self
    }

    fn with_get_error(mut self, name: &str) -> Self {
        self.fail_get = Some(name.to_string());
        self
    }
}

#[async_trait]
impl MetaFetcherBucket for MemBucket {
    async fn get(&self, name: &str) -> Result<Bytes, BucketError> {
        if self.fail_get.as_deref() == Some(name) {
            return Err(BucketError::Config("injected get error".to_string()));
        }
        self.objects
            .lock()
            .expect("lock")
            .get(name)
            .cloned()
            .ok_or_else(|| BucketError::NotFound(name.to_string()))
    }

    async fn iter(&self, dir: &str) -> Result<Vec<String>, BucketError> {
        if let Some(message) = &self.fail_iter {
            return Err(BucketError::Config(message.clone()));
        }
        let prefix = dir.trim_end_matches('/');
        let mut names: Vec<String> = self
            .objects
            .lock()
            .expect("lock")
            .keys()
            .filter(|name| {
                if prefix.is_empty() {
                    true
                } else {
                    name.starts_with(&format!("{prefix}/"))
                }
            })
            .cloned()
            .collect();
        names.sort();
        Ok(names)
    }
}

struct RemoveBlockFilter {
    id: Ulid,
}

#[async_trait]
impl MetadataFilter for RemoveBlockFilter {
    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        _synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        metas.remove(&self.id);
        Ok(())
    }
}

fn block_meta(id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: Default::default(),
    }
}

fn new_block_meta(hours_ago: u64) -> BlockMeta {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("now")
        .as_millis() as i64;
    let min_time = now - (hours_ago as i64) * 60 * 60 * 1000;
    let max_time = min_time + 60 * 60 * 1000;
    let id = Ulid::from_parts(min_time.max(0) as u64, 0);
    block_meta(id, min_time, max_time)
}

fn tenant_meta_cache_key(tenant: &str, id: Ulid) -> String {
    let object_name = if tenant.is_empty() {
        format!("{id}/{META_FILENAME}")
    } else {
        format!("{tenant}/{id}/{META_FILENAME}")
    };
    content_key("", &object_name)
}

fn upload_meta(bucket: &MemBucket, _tenant: &str, meta: &BlockMeta) {
    let data = serde_json::to_vec(meta).expect("json");
    bucket.insert(format!("{}/{META_FILENAME}", meta.ulid), data.into());
}

fn upload_to_cache(cache: &MockRemoteCache, tenant: &str, meta: &BlockMeta) {
    let data = serde_json::to_vec(meta).expect("json");
    let key = mimir_storage::tsdb_blocks::bucketcache::content_key(
        "",
        &format!("{tenant}/{}/{META_FILENAME}", meta.ulid),
    );
    cache.set_async(key, data, Duration::from_secs(24 * 60 * 60));
}

fn upload_no_compact_mark(bucket: &MemBucket, id: Ulid) {
    let mark = NoCompactMark {
        id,
        version: 1,
        details: String::new(),
        no_compact_time: 0,
        reason: NoCompactReason::Manual,
    };
    let data = serde_json::to_vec(&mark).expect("json");
    bucket.insert(no_compact_mark_filepath(id), data.into());
}

fn upload_deletion_mark(bucket: &MemBucket, id: Ulid) {
    let mark = DeletionMark {
        id,
        version: 1,
        details: String::new(),
        deletion_time: 0,
    };
    let data = serde_json::to_vec(&mark).expect("json");
    bucket.insert(deletion_mark_filepath(id), data.into());
}

fn new_test_fetcher(
    tenant: &str,
) -> (
    BatchCachingMetaFetcher,
    MemBucket,
    MockRemoteCache,
    FetcherMetrics,
) {
    let bucket = MemBucket::default();
    let cache = MockRemoteCache::new();
    let metrics = FetcherMetrics::new(None).expect("metrics");
    let fetcher = BatchCachingMetaFetcher::new(
        bucket.clone(),
        Some(Arc::new(cache.clone())),
        tenant,
        2,
        Duration::from_secs(24 * 60 * 60),
        "",
    );
    (fetcher, bucket, cache, metrics)
}

fn metric_gauge(metrics: &FetcherMetrics, state: &str) -> f64 {
    metrics.synced.with_label_values(&[state]).get()
}

fn assert_meta(map: &HashMap<Ulid, BlockMeta>, id: Ulid) {
    assert!(map.contains_key(&id));
}

// Upstream: pkg/compactor/batch_caching_meta_fetcher_test.go::TestBatchCachingMetaFetcher_FetchCompactableMetasFromListing
#[tokio::test]
async fn test_batch_caching_meta_fetcher_fetch_compactable_metas_from_listing() {
    let block1 = new_block_meta(1);
    let block2 = new_block_meta(2);
    let block3 = new_block_meta(3);

    {
        let (fetcher, bucket, cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        upload_meta(&bucket, TENANT, &block2);
        upload_to_cache(&cache, TENANT, &block1);
        upload_to_cache(&cache, TENANT, &block2);

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(2, metas.len());
        assert_meta(&metas, block1.ulid);
        assert_meta(&metas, block2.ulid);
        assert_eq!(1.0, metrics.syncs.get());
        assert_eq!(2.0, metrics.loads.get());
        assert_eq!(2.0, metrics.cached_loads.get());
        assert_eq!(2.0, metric_gauge(&metrics, LOADED_META));
    }

    {
        let (fetcher, bucket, cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        upload_meta(&bucket, TENANT, &block2);

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(2, metas.len());
        assert_meta(&metas, block1.ulid);
        assert_meta(&metas, block2.ulid);
        assert_eq!(2.0, metrics.loads.get());
        assert_eq!(0.0, metrics.cached_loads.get());
        assert_eq!(2.0, metric_gauge(&metrics, LOADED_META));

        let cached = cache.get_multi(&[
            tenant_meta_cache_key(TENANT, block1.ulid),
            tenant_meta_cache_key(TENANT, block2.ulid),
        ]);
        assert_eq!(2, cached.len());
    }

    {
        let (fetcher, bucket, cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        upload_to_cache(&cache, TENANT, &block1);
        upload_meta(&bucket, TENANT, &block2);

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(2, metas.len());
        assert_meta(&metas, block1.ulid);
        assert_meta(&metas, block2.ulid);
        assert_eq!(2.0, metrics.loads.get());
        assert_eq!(1.0, metrics.cached_loads.get());
        assert_eq!(2.0, metric_gauge(&metrics, LOADED_META));
    }

    {
        let (fetcher, bucket, _cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        upload_meta(&bucket, TENANT, &block3);

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::from_secs(2 * 60 * 60), &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
        assert_eq!(1.0, metric_gauge(&metrics, "lookback-excluded"));
        assert_eq!(1.0, metric_gauge(&metrics, LOADED_META));
    }

    {
        let (fetcher, bucket, _cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        upload_meta(&bucket, TENANT, &block2);
        upload_deletion_mark(&bucket, block2.ulid);

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
        assert_eq!(1.0, metric_gauge(&metrics, MARKED_FOR_DELETION_META));
        assert_eq!(1.0, metric_gauge(&metrics, LOADED_META));
    }

    {
        let (fetcher, bucket, _cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        upload_meta(&bucket, TENANT, &block2);
        upload_no_compact_mark(&bucket, block2.ulid);

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
        assert_eq!(1.0, metric_gauge(&metrics, MARKED_FOR_NO_COMPACTION_META));
        assert_eq!(1.0, metric_gauge(&metrics, LOADED_META));
    }

    {
        let (fetcher, bucket, cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        cache.set_async(
            tenant_meta_cache_key(TENANT, block1.ulid),
            b"not valid json".to_vec(),
            Duration::from_secs(24 * 60 * 60),
        );

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
    }

    {
        let (fetcher, bucket, cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        let data = serde_json::to_vec(&block2).expect("json");
        cache
            .set(
                tenant_meta_cache_key(TENANT, block1.ulid),
                data,
                Duration::from_secs(24 * 60 * 60),
            )
            .await
            .expect("cache set");

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
        assert!(!metas.contains_key(&block2.ulid));
    }

    {
        let (fetcher, bucket, _cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        bucket.insert(format!("{}/index", block2.ulid), Bytes::new());

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
        assert_eq!(0.0, metrics.cached_loads.get());
        assert_eq!(1.0, metric_gauge(&metrics, NO_META));
        assert_eq!(1.0, metric_gauge(&metrics, LOADED_META));
    }

    {
        let (fetcher, bucket, _cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        bucket.insert(
            format!("{}/{META_FILENAME}", block2.ulid),
            Bytes::from_static(b"not valid json"),
        );

        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
        assert_eq!(1.0, metric_gauge(&metrics, CORRUPTED_META));
        assert_eq!(1.0, metric_gauge(&metrics, LOADED_META));
    }

    {
        let metrics = FetcherMetrics::new(None).expect("metrics");
        let fetcher = BatchCachingMetaFetcher::new(
            MemBucket::default().with_iter_error("injected iter error"),
            Some(Arc::new(MockRemoteCache::new())),
            TENANT,
            2,
            Duration::from_secs(24 * 60 * 60),
            "",
        );
        let result = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await;
        assert!(result.is_err());
        assert_eq!(1.0, metrics.syncs.get());
        assert_eq!(1.0, metrics.sync_failures.get());
    }

    {
        let metrics = FetcherMetrics::new(None).expect("metrics");
        let bucket = MemBucket::default();
        upload_meta(&bucket, TENANT, &block1);
        let failing = bucket.with_get_error(&format!("{}/{META_FILENAME}", block1.ulid));
        let fetcher = BatchCachingMetaFetcher::new(
            failing,
            None,
            TENANT,
            2,
            Duration::from_secs(24 * 60 * 60),
            "",
        );
        let result = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await;
        assert!(result.is_err());
        assert_eq!(1.0, metrics.syncs.get());
        assert_eq!(1.0, metrics.sync_failures.get());
        assert_eq!(1.0, metric_gauge(&metrics, FAILED_META));
    }

    {
        let (fetcher, _bucket, _cache, metrics) = new_test_fetcher(TENANT);
        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert!(metas.is_empty());
    }

    {
        let bucket = MemBucket::default();
        upload_meta(&bucket, TENANT, &block1);
        let metrics = FetcherMetrics::new(None).expect("metrics");
        let fetcher = BatchCachingMetaFetcher::new(
            bucket,
            None,
            TENANT,
            2,
            Duration::from_secs(24 * 60 * 60),
            "",
        );
        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[], &metrics)
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
    }

    {
        let (fetcher, bucket, _cache, metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        upload_meta(&bucket, TENANT, &block2);
        let filter = RemoveBlockFilter { id: block2.ulid };
        let metas = fetcher
            .fetch_compactable_metas_from_listing(Duration::ZERO, &[Arc::new(filter)], &metrics)
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
        assert!(!metas.contains_key(&block2.ulid));
    }
}

// Upstream: pkg/compactor/batch_caching_meta_fetcher_test.go::TestBatchCachingMetaFetcher_FetchMetasFromIDs
#[tokio::test]
async fn test_batch_caching_meta_fetcher_fetch_metas_from_ids() {
    let block1 = new_block_meta(1);
    let block2 = new_block_meta(2);
    let block3 = new_block_meta(3);

    {
        let (fetcher, bucket, _cache, _metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        upload_meta(&bucket, TENANT, &block2);
        upload_meta(&bucket, TENANT, &block3);
        let metas = fetcher
            .fetch_metas_from_ids(&[block1.ulid, block2.ulid], &[])
            .await
            .expect("fetch");
        assert_eq!(2, metas.len());
        assert_meta(&metas, block1.ulid);
        assert_meta(&metas, block2.ulid);
        assert!(!metas.contains_key(&block3.ulid));
    }

    {
        let (fetcher, bucket, _cache, _metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        bucket.insert(format!("{}/index", block2.ulid), Bytes::new());
        let err = fetcher
            .fetch_metas_from_ids(&[block1.ulid, block2.ulid], &[])
            .await
            .expect_err("must fail");
        assert!(matches!(
            err,
            BatchCachingMetaFetcherError::MetaNotFound { .. }
        ));
        assert!(err.to_string().contains(&block2.ulid.to_string()));
    }

    {
        let (fetcher, bucket, _cache, _metrics) = new_test_fetcher(TENANT);
        upload_meta(&bucket, TENANT, &block1);
        bucket.insert(
            format!("{}/{META_FILENAME}", block2.ulid),
            Bytes::from_static(b"not valid json"),
        );
        let err = fetcher
            .fetch_metas_from_ids(&[block1.ulid, block2.ulid], &[])
            .await
            .expect_err("must fail");
        assert!(matches!(
            err,
            BatchCachingMetaFetcherError::MetaCorrupted { .. }
        ));
    }

    {
        let (fetcher, _bucket, cache, _metrics) = new_test_fetcher(TENANT);
        upload_to_cache(&cache, TENANT, &block1);
        let metas = fetcher
            .fetch_metas_from_ids(&[block1.ulid], &[])
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
    }

    {
        let bucket = MemBucket::default();
        upload_meta(&bucket, TENANT, &block1);
        let fetcher = BatchCachingMetaFetcher::new(
            bucket,
            None,
            TENANT,
            2,
            Duration::from_secs(24 * 60 * 60),
            "",
        );
        let metas = fetcher
            .fetch_metas_from_ids(&[block1.ulid], &[])
            .await
            .expect("fetch");
        assert_eq!(1, metas.len());
        assert_meta(&metas, block1.ulid);
    }
}

#[test]
fn tenant_meta_cache_key_matches_bucketcache_content_key() {
    let id = Ulid::from_parts(1, 0);
    assert_eq!(
        content_key("", &format!("{TENANT}/{id}/{META_FILENAME}")),
        tenant_meta_cache_key(TENANT, id)
    );
    let _ = BTreeMap::<String, String>::new();
}
