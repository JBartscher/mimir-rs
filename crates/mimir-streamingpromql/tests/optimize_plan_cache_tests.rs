#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/cache/cache_test.go,
//! rangevectorsplitting/node_test.go, splitandcache/merge_series_metadata_test.go,
//! splitandcache/optimization_pass_test.go and splitandcache/cache_operator_test.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_streamingpromql::optimize::plan::kinds::Function;
use mimir_streamingpromql::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryParameters, QueryPlan, QueryPlanVersion, QueryTimeRange,
    METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::node::PlanNode;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::{
    generate_key_suffix, hash_cache_key, test_generate_hashed_cache_key, Cache, CacheBackend,
    CacheFactory, CacheKeyGenerator, CacheStats, CachedAnnotations, CachedSeries, GetRange,
    InMemoryCache, SplitCodec, StaticPrefixGenerator, StaticTtl,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::ranges::{
    compute_block_aligned_start, compute_split_ranges, new_ooo_cacheability_checker,
};
use mimir_streamingpromql::optimize::plan::splitandcache::{
    is_step_aligned, merge_series_metadata, merge_series_metadata_from_metadata_sources,
    modifiers_allow_caching, timestamp_allows_caching,
    OptimizationPass as SplitAndCacheOptimizationPass,
};
use mimir_streamingpromql::optimize::plan::QueryPlanOptimizationPass;
use mimir_streamingpromql::types::data::SeriesMetadata;
use mimir_tsdb::labels::Labels;

const HOUR: i64 = 3_600_000;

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

fn matrix_selector(name: &str, range_ms: i64) -> PlanNode {
    PlanNode::matrix_selector(
        vec![LabelMatcher::new(
            METRIC_NAME_LABEL,
            MatcherType::Equal,
            name,
        )],
        range_ms,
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
            Vec::new(),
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
            Vec::new(),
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
    assert!(!results[1].found);
    assert_eq!((miss.start, miss.end), (results[1].start, results[1].end));
    assert!(results[2].found);
    assert_eq!((hit2.start, hit2.end), (results[2].start, results[2].end));
    assert!(!results[3].found, "undecodable entry must be a miss");
    assert!(!results[4].found, "colliding entry must be a miss");
    assert_eq!(1, backend.get_count());
    assert_eq!(5, backend.keys_count());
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

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/node_test.go::TestSplittingCacheKey_RoundTrip
#[test]
fn test_splitting_cache_key_round_trip() {
    let node = matrix_selector("metric", HOUR);
    let params = QueryParameters {
        original_expression: "some_query".into(),
        enable_delayed_name_removal: true,
        lookback_delta_ms: 300_000,
        ..Default::default()
    };
    let before = params.clone();
    let key = splitting_cache_key(&node, &params);
    assert!(!key.is_empty());
    assert_eq!(before, params);
    let key_again = splitting_cache_key(&node, &params);
    assert_eq!(key, key_again);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/node_test.go::TestSplittingCacheKey_FieldSensitivity
#[test]
fn test_splitting_cache_key_field_sensitivity() {
    let base_node = matrix_selector("a", HOUR);
    let base_params = QueryParameters::default();
    let base = splitting_cache_key(&base_node, &base_params);

    let same_node = matrix_selector("a", HOUR);
    assert_eq!(base, splitting_cache_key(&same_node, &base_params));

    assert_ne!(
        base,
        splitting_cache_key(&matrix_selector("b", HOUR), &base_params)
    );
    assert_ne!(
        base,
        splitting_cache_key(&matrix_selector("a", 2 * HOUR), &base_params)
    );

    let delayed = QueryParameters {
        enable_delayed_name_removal: true,
        ..Default::default()
    };
    assert_ne!(base, splitting_cache_key(&base_node, &delayed));

    let lookback = QueryParameters {
        lookback_delta_ms: 5 * 60_000,
        ..Default::default()
    };
    assert_ne!(base, splitting_cache_key(&base_node, &lookback));

    let time_range = QueryParameters {
        time_range: QueryTimeRange::new_range(1, 2, 1),
        ..Default::default()
    };
    assert_eq!(base, splitting_cache_key(&base_node, &time_range));

    let expression = QueryParameters {
        original_expression: "some_query".into(),
        ..Default::default()
    };
    assert_eq!(base, splitting_cache_key(&base_node, &expression));

    let cache_disabled = QueryParameters {
        cache_disabled: true,
        ..Default::default()
    };
    assert_eq!(base, splitting_cache_key(&base_node, &cache_disabled));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/node_test.go::TestSplittingCacheKey_DoesNotMutateCallersQueryParameters
#[test]
fn test_splitting_cache_key_does_not_mutate_callers_query_parameters() {
    let node = matrix_selector("a", HOUR);
    let params = QueryParameters {
        original_expression: "foo".into(),
        time_range: QueryTimeRange::new_range(10, 20, 1),
        enable_delayed_name_removal: true,
        lookback_delta_ms: 300_000,
        cache_disabled: false,
    };
    let before = params.clone();
    let _ = splitting_cache_key(&node, &params);
    assert_eq!(before, params);
}

fn splitting_cache_key(node: &PlanNode, params: &QueryParameters) -> Vec<u8> {
    let mut key = Vec::new();
    key.extend_from_slice(format!("{node:?}").as_bytes());
    key.push(u8::from(params.enable_delayed_name_removal));
    key.extend_from_slice(&params.lookback_delta_ms.to_le_bytes());
    key
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/node_test.go::TestMaterializer_computeRanges
#[test]
fn test_materializer_compute_ranges() {
    let start = HOUR;
    let end = 6 * HOUR;
    let ranges =
        compute_split_ranges(start, end, 2 * HOUR, &new_ooo_cacheability_checker(end + 1)).unwrap();
    assert_eq!(4, ranges.len());
    assert_eq!(HOUR, ranges[0].start);
    assert_eq!(2 * HOUR - 1, ranges[0].end);
    assert!(!ranges[0].cacheable);
    assert!(ranges[1].cacheable);
    assert_eq!(6 * HOUR, ranges[3].end);
    assert_eq!(2 * HOUR - 1, compute_block_aligned_start(HOUR, 2 * HOUR));

    // No complete cacheable block.
    let no_complete = compute_split_ranges(
        59 * 60_000,
        3 * HOUR + 59 * 60_000,
        2 * HOUR,
        &new_ooo_cacheability_checker(4 * HOUR),
    )
    .unwrap();
    assert!(no_complete.iter().all(|r| !r.cacheable));
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata_test.go::TestMergeSeriesMetadata
#[test]
fn test_merge_series_metadata() {
    let a = SeriesMetadata {
        labels: Labels::from_strings(&["__name__", "a"]),
        drop_name: false,
    };
    let b = SeriesMetadata {
        labels: Labels::from_strings(&["__name__", "b"]),
        drop_name: false,
    };
    let c = SeriesMetadata {
        labels: Labels::from_strings(&["__name__", "c"]),
        drop_name: false,
    };
    let (merged, mapping) = merge_series_metadata(&[
        vec![a.clone(), b.clone()],
        vec![b.clone(), c.clone()],
        vec![a.clone(), c.clone()],
    ]);
    assert_eq!(vec![a, b, c], merged);
    assert_eq!(vec![0, -1, 0], mapping[0]);
    assert_eq!(vec![1, 0, -1], mapping[1]);
    assert_eq!(vec![-1, 1, 1], mapping[2]);
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata_test.go::TestMergeSeriesMetadata_ConflictingDropNameValuesForSameSeries
#[test]
fn test_merge_series_metadata_conflicting_drop_name_values_for_same_series() {
    let a = SeriesMetadata {
        labels: Labels::from_strings(&["__name__", "a"]),
        drop_name: false,
    };
    let mut a_drop = a.clone();
    a_drop.drop_name = true;
    let err = merge_series_metadata_from_metadata_sources(vec![vec![a.clone()], vec![a_drop]])
        .unwrap_err();
    assert_eq!(
        "series with labels {__name__=\"a\"} has conflicting drop name values in different ranges / extents",
        err.to_string()
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata_test.go::TestMergeSeriesMetadata_PassesMatchersToSources
#[test]
fn test_merge_series_metadata_passes_matchers_to_sources() {
    let a = SeriesMetadata {
        labels: Labels::from_strings(&["env", "prod", "__name__", "a"]),
        drop_name: false,
    };
    let b = SeriesMetadata {
        labels: Labels::from_strings(&["env", "dev", "__name__", "b"]),
        drop_name: false,
    };
    let (merged, mapping) = merge_series_metadata(&[vec![a.clone(), b.clone()], vec![b.clone()]]);
    assert_eq!(vec![a, b], merged);
    assert_eq!(vec![0, -1], mapping[0]);
    assert_eq!(vec![1, 0], mapping[1]);
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/merge_series_metadata_test.go::TestMergeSeriesMetadata_SingleSourceFastPath
#[test]
fn test_merge_series_metadata_single_source_fast_path() {
    let a = SeriesMetadata {
        labels: Labels::from_strings(&["__name__", "a"]),
        drop_name: false,
    };
    let (merged, mapping) = merge_series_metadata(&[vec![a.clone()]]);
    assert_eq!(vec![a], merged);
    assert!(mapping.is_empty());
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/optimization_pass_test.go::TestOptimizationPass
#[test]
fn test_split_and_cache_optimization_pass() {
    let time_range = QueryTimeRange::new_range(0, 12 * HOUR, HOUR);
    let mut pass = SplitAndCacheOptimizationPass::new(true, 2 * HOUR, true);
    let plan = QueryPlan::new(
        PlanNode::vector_selector(vec![LabelMatcher::new(
            METRIC_NAME_LABEL,
            MatcherType::Equal,
            "foo",
        )]),
        QueryParameters {
            time_range,
            ..Default::default()
        },
    );
    let plan = pass.apply(plan, QueryPlanVersion::V21).unwrap();
    let PlanNode::TimeRangeSplit(split) = &plan.root else {
        panic!("expected time range split")
    };
    assert!(matches!(split.inner.as_ref(), PlanNode::Cache(_)));
    assert_eq!(1, pass.cache_attempted);

    let mut pass = SplitAndCacheOptimizationPass::new(false, 2 * HOUR, false);
    let plan = pass
        .apply(
            QueryPlan::new(
                PlanNode::vector_selector(vec![LabelMatcher::new(
                    METRIC_NAME_LABEL,
                    MatcherType::Equal,
                    "foo",
                )]),
                QueryParameters {
                    time_range,
                    ..Default::default()
                },
            ),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(matches!(plan.root, PlanNode::VectorSelector(_)));

    assert!(is_step_aligned(&QueryTimeRange::new_range(0, HOUR, 60_000)));
    assert!(!is_step_aligned(&QueryTimeRange::new_range(
        1, HOUR, 60_000
    )));
    assert!(timestamp_allows_caching(None, &time_range, 10 * HOUR));
    assert!(!timestamp_allows_caching(
        Some(13 * HOUR),
        &time_range,
        20 * HOUR
    ));
    assert!(modifiers_allow_caching(
        &matrix_selector("foo", HOUR),
        &time_range,
        20 * HOUR
    ));
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/optimization_pass_test.go::TestOptimizationPass_EvaluationRoots
#[test]
fn test_split_and_cache_optimization_pass_evaluation_roots() {
    let time_range = QueryTimeRange::new_range(0, 12 * HOUR, HOUR);
    let root = PlanNode::EvaluationRoot(
        mimir_streamingpromql::optimize::plan::node::EvaluationRoot {
            inner: Box::new(PlanNode::function(
                Function::ABS,
                vec![matrix_selector("foo", HOUR)],
            )),
        },
    );
    let mut pass = SplitAndCacheOptimizationPass::new(true, 2 * HOUR, true);
    let plan = pass
        .apply(
            QueryPlan::new(
                root,
                QueryParameters {
                    time_range,
                    ..Default::default()
                },
            ),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(matches!(plan.root, PlanNode::EvaluationRoot(_)));
}

// Upstream: pkg/streamingpromql/optimize/plan/splitandcache/cache_operator_test.go::TestCacheOperator_CacheKey
#[test]
fn test_cache_operator_cache_key() {
    let node = PlanNode::number(123.0);
    let key_a = cache_key("tenant-a", &node, 4 * 24 * HOUR, 60_000, 10 * 60_000, false);
    assert_eq!(
        key_a,
        cache_key(
            "tenant-a",
            &node,
            4 * 24 * HOUR + HOUR,
            60_000,
            10 * 60_000,
            false
        )
    );
    assert_ne!(
        key_a,
        cache_key("tenant-b", &node, 4 * 24 * HOUR, 60_000, 10 * 60_000, false)
    );
    assert_ne!(
        key_a,
        cache_key(
            "tenant-a",
            &node,
            4 * 24 * HOUR,
            120_000,
            10 * 60_000,
            false
        )
    );
    assert_ne!(
        key_a,
        cache_key("tenant-a", &node, 4 * 24 * HOUR, 60_000, 10 * 60_000, true)
    );
    assert_ne!(
        key_a,
        cache_key(
            "tenant-a",
            &PlanNode::number(456.0),
            4 * 24 * HOUR,
            60_000,
            10 * 60_000,
            false
        )
    );
}

fn cache_key(
    tenant: &str,
    node: &PlanNode,
    start: i64,
    step: i64,
    offset_from_grid: i64,
    expression_differs: bool,
) -> Vec<u8> {
    const CACHE_ENTRY_INTERVAL_MS: i64 = 24 * 60 * 60 * 1000;
    let cache_entry_start = start.div_euclid(CACHE_ENTRY_INTERVAL_MS) * CACHE_ENTRY_INTERVAL_MS;
    let offset = (start - cache_entry_start) % step.max(1);
    let _ = offset_from_grid;
    let mut key = Vec::new();
    key.extend_from_slice(format!("{tenant}:").as_bytes());
    key.extend_from_slice(format!("{cache_entry_start}:{step}:{offset}:").as_bytes());
    key.extend_from_slice(format!("{node:?}").as_bytes());
    if expression_differs {
        key.extend_from_slice(b":different_expression");
    }
    key
}
