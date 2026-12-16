#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache/cache_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_streamingpromql::optimize::plan::kinds::Function;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::{
    generate_key_suffix, hash_cache_key, test_generate_hashed_cache_key, Cache, CacheBackend,
    CacheFactory, CacheKeyGenerator, CacheStats, CachedAnnotations, CachedSeries, GetRange,
    InMemoryCache, SplitCodec, StaticPrefixGenerator, StaticTtl,
};
use mimir_streamingpromql::types::data::SeriesMetadata;
use mimir_streamingpromql::types::Labels;

struct TestCodec;

impl SplitCodec<i64> for TestCodec {
    fn marshal(&self, results: &[i64]) -> Result<Vec<u8>, String> {
        Ok(results.iter().map(|v| *v as u8).collect())
    }

    fn unmarshal(&self, data: &[u8]) -> Result<Vec<i64>, String> {
        Ok(data.iter().map(|v| *v as i64).collect())
    }
}

fn key_generator(prefix: &str) -> CacheKeyGenerator {
    CacheKeyGenerator::new(Arc::new(StaticPrefixGenerator(prefix.to_string())), false)
}

fn factory(backend: Arc<InMemoryCache>, prefix: &str) -> CacheFactory {
    CacheFactory::new(
        backend,
        Arc::new(StaticTtl(Duration::from_secs(3600))),
        key_generator(prefix),
    )
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache/cache_test.go::TestCacheGetMulti
#[test]
fn test_cache_get_multi() {
    let backend = Arc::new(InMemoryCache::new());
    let cache = Cache::new(
        &factory(Arc::clone(&backend), "tenant-a:"),
        Arc::new(TestCodec),
    );
    let inner = b"inner";
    let hit1 = GetRange { start: 0, end: 100 };
    let miss = GetRange {
        start: 100,
        end: 200,
    };
    let hit2 = GetRange {
        start: 200,
        end: 300,
    };
    let undecodable = GetRange {
        start: 300,
        end: 400,
    };
    let collision = GetRange {
        start: 400,
        end: 500,
    };

    let mut stats = CacheStats::default();
    cache
        .set(
            Function::SUM_OVER_TIME,
            inner,
            hit1.start,
            hit1.end,
            vec![SeriesMetadata {
                labels: Labels::from_pairs([("__name__", "a"), ("env", "prod")]),
                drop_name: false,
            }],
            CachedAnnotations::default(),
            &[1, 2],
            Vec::new(),
            2,
            &mut stats,
        )
        .unwrap();
    cache
        .set(
            Function::SUM_OVER_TIME,
            inner,
            hit2.start,
            hit2.end,
            vec![SeriesMetadata {
                labels: Labels::from_pairs([("__name__", "b")]),
                drop_name: true,
            }],
            CachedAnnotations::default(),
            &[3],
            Vec::new(),
            1,
            &mut stats,
        )
        .unwrap();

    let undecodable_key = test_generate_hashed_cache_key(
        &key_generator("tenant-a:"),
        Function::SUM_OVER_TIME,
        inner,
        undecodable.start,
        undecodable.end,
    )
    .unwrap();
    backend
        .set_async(
            undecodable_key,
            vec![0xff, 0xff, 0xff],
            Duration::from_secs(3600),
        )
        .unwrap();

    let collided = CachedSeries {
        cache_key: b"some-other-key".to_vec(),
        ..Default::default()
    };
    let collision_key = test_generate_hashed_cache_key(
        &key_generator("tenant-a:"),
        Function::SUM_OVER_TIME,
        inner,
        collision.start,
        collision.end,
    )
    .unwrap();
    backend
        .set_async(
            collision_key,
            collided.marshal().unwrap(),
            Duration::from_secs(3600),
        )
        .unwrap();

    let mut stats = CacheStats::default();
    let results = cache
        .get_multi(
            Function::SUM_OVER_TIME,
            inner,
            &[hit1, miss, hit2, undecodable, collision],
            &mut stats,
        )
        .unwrap();
    assert_eq!(5, results.len());
    assert!(results[0].found);
    assert_eq!((hit1.start, hit1.end), (results[0].start, results[0].end));
    assert_eq!(vec![1, 2], results[0].results);
    assert_eq!(
        Labels::from_pairs([("__name__", "a"), ("env", "prod")]),
        results[0].series_metadata[0].labels
    );
    assert!(!results[0].series_metadata[0].drop_name);
    assert!(!results[1].found);
    assert!(results[2].found);
    assert_eq!(vec![3], results[2].results);
    assert!(results[2].series_metadata[0].drop_name);
    assert!(!results[3].found, "undecodable entry must be a miss");
    assert!(!results[4].found, "colliding entry must be a miss");
    assert_eq!(1, backend.get_count());
    assert_eq!(5, backend.keys_count());
    assert!(stats.read_entries >= 2);

    let encoded = results[0].results.clone();
    assert_eq!(vec![1, 2], encoded);
    let _ = generate_key_suffix(Function::SUM_OVER_TIME, inner, 0, 1);
    assert_ne!(hash_cache_key(b"a", false), hash_cache_key(b"b", false));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache/cache_test.go::TestCacheKeysIsolatesPrefixes
#[test]
fn test_cache_keys_isolates_prefixes() {
    let tenant_a = Cache::new(
        &factory(Arc::new(InMemoryCache::new()), "tenant-a:"),
        Arc::new(TestCodec),
    );
    let tenant_b = Cache::new(
        &factory(Arc::new(InMemoryCache::new()), "tenant-b:"),
        Arc::new(TestCodec),
    );
    let (key_a, hashed_a) = tenant_a
        .cache_keys(Function::SUM_OVER_TIME, b"inner", 0, 100)
        .unwrap();
    let (key_b, hashed_b) = tenant_b
        .cache_keys(Function::SUM_OVER_TIME, b"inner", 0, 100)
        .unwrap();
    assert!(key_a.starts_with(b"tenant-a:"));
    assert!(key_b.starts_with(b"tenant-b:"));
    assert_ne!(key_a, key_b);
    assert_ne!(hashed_a, hashed_b);
    assert_ne!(
        generate_key_suffix(Function::SUM_OVER_TIME, b"inner", 0, 100),
        generate_key_suffix(Function::SUM_OVER_TIME, b"inner", 0, 101)
    );
    assert_ne!(hash_cache_key(b"a", false), hash_cache_key(b"b", false));
    let cryptographic =
        CacheKeyGenerator::new(Arc::new(StaticPrefixGenerator("tenant:".to_string())), true);
    let (plain, hashed) = cryptographic.compute_cache_key(b"suffix").unwrap();
    assert_eq!(b"tenant:" as &[u8], &plain[..7]);
    assert_eq!(43, hashed.len());
    assert!(!hashed.contains('='));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache/cache_test.go::TestCacheIsolatesTenants
#[test]
fn test_cache_isolates_tenants() {
    let backend = Arc::new(InMemoryCache::new());
    let cache_a = Cache::new(
        &factory(Arc::clone(&backend), "tenant-a:"),
        Arc::new(TestCodec),
    );
    let ranges = [GetRange { start: 0, end: 100 }];
    let mut stats = CacheStats::default();
    cache_a
        .set(
            Function::SUM_OVER_TIME,
            b"inner",
            0,
            100,
            Vec::new(),
            CachedAnnotations::default(),
            &[1],
            Vec::new(),
            1,
            &mut stats,
        )
        .unwrap();
    let results = cache_a
        .get_multi(Function::SUM_OVER_TIME, b"inner", &ranges, &mut stats)
        .unwrap();
    assert!(results[0].found);

    let cache_b = Cache::new(&factory(backend, "tenant-b:"), Arc::new(TestCodec));
    let results = cache_b
        .get_multi(Function::SUM_OVER_TIME, b"inner", &ranges, &mut stats)
        .unwrap();
    assert!(!results[0].found);
}
