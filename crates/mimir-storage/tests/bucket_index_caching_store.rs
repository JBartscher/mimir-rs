#![allow(clippy::unwrap_used)]
//! The bucket index is read and written through the store caching bucket like Go does
//! (NewBucketIndexLoader(userID, cachingBucket)): the tenant prefix sits outside the cache layer.

use std::sync::Arc;
use std::time::Duration;

use mimir_storage::tsdb_blocks::bucketcache::{
    CacheHandle, CachingBucket, CachingBucketConfig, MockRemoteCache,
};
use mimir_storage::tsdb_blocks::bucketindex::{
    read_index_with_bucket, write_index_with_bucket, BucketIndexStore, Index,
};
use mimir_storage::tsdb_blocks::caching_config::is_bucket_index_file;
use mimir_storage::BucketClient;

fn caching(bucket: BucketClient) -> (CachingBucket, MockRemoteCache) {
    let mock = MockRemoteCache::new();
    let cache: CacheHandle = Arc::new(mock.clone());
    let mut cfg = CachingBucketConfig::new();
    cfg.cache_get(
        "bucket-index",
        cache,
        is_bucket_index_file,
        1024 * 1024,
        Duration::from_secs(300),
        Duration::ZERO,
        Duration::ZERO,
    );
    (
        CachingBucket::new("test", "test", bucket, cfg, &prometheus::Registry::new()).unwrap(),
        mock,
    )
}

/// The caching bucket stores content asynchronously (`set_async`); wait for it to land.
async fn wait_for_cached_content(mock: &MockRemoteCache, tenant: &str) {
    for _ in 0..200 {
        if mock
            .get_items()
            .keys()
            .any(|k| k.contains(":content:") && k.contains(tenant) && !k.ends_with(":lock"))
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "bucket index content of {tenant} never reached the cache: {:?}",
        mock.get_items().keys().collect::<Vec<_>>()
    );
}

fn index_with_updated_at(updated_at: i64) -> Index {
    Index {
        version: 1,
        updated_at,
        ..Default::default()
    }
}

#[tokio::test]
async fn bucket_index_content_is_cached_under_a_tenant_specific_key() {
    let bucket = BucketClient::new_in_memory("test");
    let (caching, mock) = caching(bucket.clone());
    let store: Arc<dyn BucketIndexStore> = Arc::new(caching);
    // Writers (the compactor) use the plain bucket; writing through the caching bucket would also take the
    // invalidation lock that keeps readers from re-caching for a while.
    let raw: Arc<dyn BucketIndexStore> = Arc::new(bucket.clone());

    write_index_with_bucket(raw.clone(), "tenant-a", &index_with_updated_at(111))
        .await
        .unwrap();
    assert_eq!(
        read_index_with_bucket(store.clone(), "tenant-a")
            .await
            .unwrap()
            .updated_at,
        111
    );
    wait_for_cached_content(&mock, "tenant-a").await;

    // Served from the cache while the object is gone.
    bucket
        .for_user("tenant-a")
        .delete("bucket-index.json.gz")
        .await
        .unwrap();
    assert_eq!(
        read_index_with_bucket(store.clone(), "tenant-a")
            .await
            .unwrap()
            .updated_at,
        111
    );

    // Another tenant never sees tenant-a's cached content.
    let err = read_index_with_bucket(store.clone(), "tenant-b")
        .await
        .unwrap_err();
    assert!(err.is_index_not_found(), "{err}");
    write_index_with_bucket(raw.clone(), "tenant-b", &index_with_updated_at(222))
        .await
        .unwrap();
    assert_eq!(
        read_index_with_bucket(store.clone(), "tenant-b")
            .await
            .unwrap()
            .updated_at,
        222
    );
    wait_for_cached_content(&mock, "tenant-b").await;
    bucket
        .for_user("tenant-b")
        .delete("bucket-index.json.gz")
        .await
        .unwrap();
    assert_eq!(
        read_index_with_bucket(store.clone(), "tenant-b")
            .await
            .unwrap()
            .updated_at,
        222
    );
    assert_eq!(
        read_index_with_bucket(store.clone(), "tenant-a")
            .await
            .unwrap()
            .updated_at,
        111
    );
}

#[tokio::test]
async fn writing_the_bucket_index_through_the_caching_bucket_invalidates_the_cache() {
    let bucket = BucketClient::new_in_memory("test");
    let (caching, _mock) = caching(bucket);
    let store: Arc<dyn BucketIndexStore> = Arc::new(caching);
    write_index_with_bucket(store.clone(), "tenant-a", &index_with_updated_at(1))
        .await
        .unwrap();
    assert_eq!(
        read_index_with_bucket(store.clone(), "tenant-a")
            .await
            .unwrap()
            .updated_at,
        1
    );
    write_index_with_bucket(store.clone(), "tenant-a", &index_with_updated_at(2))
        .await
        .unwrap();
    assert_eq!(
        read_index_with_bucket(store.clone(), "tenant-a")
            .await
            .unwrap()
            .updated_at,
        2
    );
}

#[tokio::test]
async fn user_view_lists_names_relative_to_the_tenant() {
    let bucket = BucketClient::new_in_memory("test");
    let (caching, _mock) = caching(bucket.clone());
    bucket
        .upload("tenant-a/01ARZ3NDEKTSV4RRFFQ69G5FAV/meta.json", "{}")
        .await
        .unwrap();
    bucket
        .upload("tenant-a/bucket-index.json.gz", "x")
        .await
        .unwrap();
    let store: Arc<dyn BucketIndexStore> = Arc::new(caching);
    let user = store.for_user("tenant-a");
    let mut listed = user.list_all("").await.unwrap();
    listed.sort();
    assert_eq!(
        listed,
        vec![
            "01ARZ3NDEKTSV4RRFFQ69G5FAV/meta.json".to_string(),
            "bucket-index.json.gz".to_string()
        ]
    );
    assert!(user.exists("bucket-index.json.gz").await.unwrap());
    assert!(!user.exists("nope").await.unwrap());
}
