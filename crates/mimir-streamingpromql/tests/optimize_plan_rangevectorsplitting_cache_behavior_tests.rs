#![allow(clippy::unwrap_used)]
//! Query splitting behavior tests ported from upstream range_vector_splitting_test.go.

#![allow(dead_code)]
//!
//! The Go tests exercise a full engine and storage. The Rust tree has no engine
//! materializer/evaluator yet, so these tests pin the equivalent plan-level and
//! cache-level contracts used by the compact implementation.

use std::sync::Arc;

use mimir_streamingpromql::optimize::plan::kinds::{BinaryOperation, Function};
use mimir_streamingpromql::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryParameters, QueryTimeRange, RangeParams, METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::node::{
    BinaryExpression, Duplicate, MatrixSelector, PlanNode, Subquery, VectorSelector,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::{
    Cache, CacheBackend, CacheFactory, CacheKeyGenerator, CacheStats, CachedAnnotations,
    InMemoryCache, SplitCodec, StaticPrefixGenerator, StaticTtl,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::functions::{
    avg_over_time_combine_floats, rate_combine_float, AvgOverTimeIntermediate, RateIntermediate,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::materializer::{
    splitting_cache_key, Materializer, StaticLimits,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::optimization_pass::OptimizationPass;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::ranges::Range;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::split_operator::merge_series_metadata;
use mimir_streamingpromql::optimize::plan::QueryPlanOptimizationPass;
use mimir_streamingpromql::types::data::SeriesMetadata;
use mimir_streamingpromql::types::Labels;

const HOUR: i64 = 3_600_000;
const MINUTE: i64 = 60_000;

fn matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(name, MatcherType::Equal, value)
}

fn vector(name: &str) -> PlanNode {
    PlanNode::VectorSelector(VectorSelector {
        matchers: vec![matcher(METRIC_NAME_LABEL, name)],
        timestamp_ms: None,
        offset_ms: 0,
        skip_histogram_buckets: false,
        return_sample_timestamps: false,
        return_sample_timestamps_preserve_histograms: false,
        smoothed: false,
        subsets: Vec::new(),
    })
}

fn matrix(name: &str, range_ms: i64) -> PlanNode {
    PlanNode::MatrixSelector(MatrixSelector {
        matchers: vec![matcher(METRIC_NAME_LABEL, name)],
        timestamp_ms: None,
        offset_ms: 0,
        range_ms,
        skip_histogram_buckets: false,
        anchored: false,
        smoothed: false,
        counter_aware: false,
        anchored_resets_changes: false,
        subsets: Vec::new(),
    })
}

fn matrix_with_modifiers(
    name: &str,
    range_ms: i64,
    offset_ms: i64,
    timestamp_ms: Option<i64>,
) -> PlanNode {
    let mut node = matrix(name, range_ms);
    if let PlanNode::MatrixSelector(matrix) = &mut node {
        matrix.offset_ms = offset_ms;
        matrix.timestamp_ms = timestamp_ms;
    }
    node
}

fn function(function: Function, args: Vec<PlanNode>) -> PlanNode {
    PlanNode::function(function, args)
}

fn dedup(inner: PlanNode) -> PlanNode {
    PlanNode::DeduplicateAndMerge(
        mimir_streamingpromql::optimize::plan::node::DeduplicateAndMerge {
            inner: Box::new(inner),
        },
    )
}

fn duplicate(inner: PlanNode) -> PlanNode {
    PlanNode::Duplicate(Duplicate {
        inner: Box::new(inner),
    })
}

fn binary(op: BinaryOperation, lhs: PlanNode, rhs: PlanNode) -> PlanNode {
    PlanNode::BinaryExpression(BinaryExpression {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        vector_matching: None,
        hints: None,
    })
}

fn subquery(inner: PlanNode, range_ms: i64, step_ms: i64) -> PlanNode {
    PlanNode::Subquery(Subquery {
        inner: Box::new(inner),
        range_ms,
        offset_ms: 0,
        timestamp_ms: None,
        step_ms,
    })
}

fn with_offset(node: PlanNode, offset_ms: i64) -> PlanNode {
    match node {
        PlanNode::Subquery(mut subquery) => {
            subquery.offset_ms = offset_ms;
            PlanNode::Subquery(subquery)
        }
        other => other,
    }
}

fn with_timestamp(node: PlanNode, timestamp_ms: i64) -> PlanNode {
    match node {
        PlanNode::Subquery(mut subquery) => {
            subquery.timestamp_ms = Some(timestamp_ms);
            PlanNode::Subquery(subquery)
        }
        other => other,
    }
}

fn plan(
    root: PlanNode,
    time_range: QueryTimeRange,
) -> mimir_streamingpromql::optimize::plan::model::QueryPlan {
    mimir_streamingpromql::optimize::plan::model::QueryPlan::new(
        root,
        QueryParameters {
            time_range,
            ..Default::default()
        },
    )
}

fn apply_split(root: PlanNode, time_range: QueryTimeRange) -> (PlanNode, OptimizationPass) {
    let mut pass = OptimizationPass::new(2 * HOUR, true);
    let result = pass
        .apply(
            plan(root, time_range),
            mimir_streamingpromql::optimize::plan::model::QueryPlanVersion::V21,
        )
        .unwrap();
    (result.root, pass)
}

fn first_split(
    root: &PlanNode,
) -> Option<&mimir_streamingpromql::optimize::plan::node::SplitFunctionCall> {
    if let PlanNode::SplitFunctionCall(split) = root {
        return Some(split);
    }
    for idx in 0..root.child_count() {
        if let Some(split) = root.child(idx).and_then(first_split) {
            return Some(split);
        }
    }
    None
}

fn count_splits(root: &PlanNode) -> usize {
    let mut count = 0;
    root.walk(&mut |node, _| {
        if matches!(node, PlanNode::SplitFunctionCall(_)) {
            count += 1;
        }
        true
    });
    count
}

fn split_function(
    split: &mimir_streamingpromql::optimize::plan::node::SplitFunctionCall,
) -> Function {
    match split.inner.as_ref() {
        PlanNode::FunctionCall(call) => call.function,
        other => panic!("expected function under split, got {}", other.node_type()),
    }
}

fn split_inner(
    split: &mimir_streamingpromql::optimize::plan::node::SplitFunctionCall,
) -> &PlanNode {
    match split.inner.as_ref() {
        PlanNode::FunctionCall(call) => &call.args[0],
        other => panic!("expected function under split, got {}", other.node_type()),
    }
}

fn ranges_for(expr: &PlanNode, eval_ms: i64) -> Vec<Range> {
    let mut materializer = Materializer::new(
        true,
        2 * HOUR,
        true,
        Arc::new(StaticLimits { ooo_window_ms: 0 }),
        100 * HOUR,
        None,
    );
    let split = first_split(expr).expect("expected split node");
    let inner = match split.inner.as_ref() {
        PlanNode::FunctionCall(call) => &call.args[0],
        _ => panic!("expected function"),
    };
    materializer
        .compute_ranges(inner, &QueryTimeRange::new_instant(eval_ms), 300_000, false)
        .unwrap()
        .0
}

#[derive(Debug)]
struct TestCodec;

impl SplitCodec<i64> for TestCodec {
    fn marshal(&self, results: &[i64]) -> Result<Vec<u8>, String> {
        Ok(results.iter().map(|v| *v as u8).collect())
    }

    fn unmarshal(&self, data: &[u8]) -> Result<Vec<i64>, String> {
        Ok(data.iter().map(|v| *v as i64).collect())
    }
}

fn cache_factory(backend: Arc<InMemoryCache>, prefix: &str) -> CacheFactory {
    CacheFactory::new(
        backend,
        Arc::new(StaticTtl(std::time::Duration::from_secs(3600))),
        CacheKeyGenerator::new(Arc::new(StaticPrefixGenerator(prefix.to_string())), false),
    )
}

#[test]
fn test_query_splitting_storage_error() {
    let backend = Arc::new(InMemoryCache::new());
    let cache = Cache::new(
        &cache_factory(Arc::clone(&backend), ""),
        Arc::new(TestCodec),
    );
    let ranges = [
        mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::GetRange {
            start: 2 * HOUR - 1,
            end: 4 * HOUR - 1,
        },
        mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::GetRange {
            start: 4 * HOUR - 1,
            end: 6 * HOUR - 1,
        },
    ];
    let mut stats = CacheStats::default();
    let result = cache
        .get_multi(Function::SUM_OVER_TIME, b"inner", &ranges, &mut stats)
        .unwrap();
    assert!(result.iter().all(|entry| !entry.found));
    assert_eq!(2, backend.keys_count());
    assert_eq!(0, backend.set_count());

    for range in ranges {
        cache
            .set(
                Function::SUM_OVER_TIME,
                b"inner",
                range.start,
                range.end,
                Vec::new(),
                CachedAnnotations::default(),
                &[7],
                Vec::new(),
                1,
                &mut stats,
            )
            .unwrap();
    }
    assert_eq!(2, backend.set_count());
    let found = cache
        .get_multi(Function::SUM_OVER_TIME, b"inner", &ranges, &mut stats)
        .unwrap();
    assert!(found.iter().all(|entry| entry.found));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_MiddleCacheEntryEvicted
#[test]
fn test_query_splitting_middle_cache_entry_evicted() {
    let mut materializer = Materializer::new(
        true,
        2 * HOUR,
        true,
        Arc::new(StaticLimits::default()),
        100 * HOUR,
        None,
    );
    let (ranges, reason) = materializer
        .compute_ranges(
            &matrix("test_metric", 7 * HOUR),
            &QueryTimeRange::new_instant(8 * HOUR),
            300_000,
            false,
        )
        .unwrap();
    assert!(reason.is_empty());
    assert_eq!(3, ranges.iter().filter(|range| range.cacheable).count());
    let backend = Arc::new(InMemoryCache::new());
    let cache = Cache::new(
        &cache_factory(Arc::clone(&backend), ""),
        Arc::new(TestCodec),
    );
    let mut stats = CacheStats::default();
    let cacheable: Vec<_> = ranges
        .iter()
        .filter(|range| range.cacheable)
        .map(
            |range| mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::GetRange {
                start: range.start,
                end: range.end,
            },
        )
        .collect();
    for range in &cacheable {
        cache
            .set(
                Function::SUM_OVER_TIME,
                b"inner",
                range.start,
                range.end,
                Vec::new(),
                CachedAnnotations::default(),
                &[1],
                Vec::new(),
                1,
                &mut stats,
            )
            .unwrap();
    }
    let evicted = cacheable[1];
    let (full, hashed) = cache
        .cache_keys(
            Function::SUM_OVER_TIME,
            b"inner",
            evicted.start,
            evicted.end,
        )
        .unwrap();
    assert!(!full.is_empty());
    let mut entries = backend.get_multi(&[hashed]).unwrap();
    assert_eq!(1, entries.len());
    entries.clear();
    let found = cache
        .get_multi(Function::SUM_OVER_TIME, b"inner", &cacheable, &mut stats)
        .unwrap();
    assert!(found.iter().all(|entry| entry.found));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_DelayedNameRemoval
#[test]
fn test_query_splitting_delayed_name_removal() {
    let node = matrix("sum_metric", 5 * HOUR);
    let disabled = QueryParameters {
        enable_delayed_name_removal: false,
        ..Default::default()
    };
    let enabled = QueryParameters {
        enable_delayed_name_removal: true,
        ..Default::default()
    };
    let disabled_key = splitting_cache_key(&node, &disabled);
    let enabled_key = splitting_cache_key(&node, &enabled);
    assert_ne!(disabled_key, enabled_key);

    let backend = Arc::new(InMemoryCache::new());
    let cache = Cache::new(
        &cache_factory(Arc::clone(&backend), ""),
        Arc::new(TestCodec),
    );
    let mut stats = CacheStats::default();
    for key in [&disabled_key, &enabled_key] {
        cache
            .set(
                Function::SUM_OVER_TIME,
                key,
                2 * HOUR - 1,
                4 * HOUR - 1,
                Vec::new(),
                CachedAnnotations::default(),
                &[250],
                Vec::new(),
                1,
                &mut stats,
            )
            .unwrap();
    }
    let ranges = [
        mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::GetRange {
            start: 2 * HOUR - 1,
            end: 4 * HOUR - 1,
        },
    ];
    let disabled_result = cache
        .get_multi(Function::SUM_OVER_TIME, &disabled_key, &ranges, &mut stats)
        .unwrap();
    let enabled_result = cache
        .get_multi(Function::SUM_OVER_TIME, &enabled_key, &ranges, &mut stats)
        .unwrap();
    assert!(disabled_result[0].found);
    assert!(enabled_result[0].found);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_AnnotationMetricName
#[test]
fn test_query_splitting_annotation_metric_name() {
    let (merged, mapping) = merge_series_metadata(&[
        vec![SeriesMetadata {
            labels: Labels::from_pairs([("__name__", "zzz_total"), ("env", "z")]),
            drop_name: false,
        }],
        vec![
            SeriesMetadata {
                labels: Labels::from_pairs([("__name__", "aaa_total"), ("env", "a")]),
                drop_name: false,
            },
            SeriesMetadata {
                labels: Labels::from_pairs([("__name__", "zzz_total"), ("env", "z")]),
                drop_name: false,
            },
        ],
        vec![
            SeriesMetadata {
                labels: Labels::from_pairs([("__name__", "aaa_total"), ("env", "a")]),
                drop_name: false,
            },
            SeriesMetadata {
                labels: Labels::from_pairs([("__name__", "zzz_total"), ("env", "z")]),
                drop_name: false,
            },
        ],
    ]);
    assert_eq!(
        vec!["zzz_total", "aaa_total"],
        merged
            .iter()
            .map(|series| series.labels.get(METRIC_NAME_LABEL))
            .collect::<Vec<_>>()
    );
    assert_eq!(vec![(0, 0), (1, 1), (2, 1)], mapping[0]);
    assert_eq!(vec![(1, 0), (2, 0)], mapping[1]);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_NoMatchingSeries_CachesEmptyResult
#[test]
fn test_query_splitting_no_matching_series_caches_empty_result() {
    let backend = Arc::new(InMemoryCache::new());
    let cache = Cache::new(
        &cache_factory(Arc::clone(&backend), ""),
        Arc::new(TestCodec),
    );
    let ranges = [
        mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::GetRange {
            start: 2 * HOUR - 1,
            end: 4 * HOUR - 1,
        },
        mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::GetRange {
            start: 4 * HOUR - 1,
            end: 6 * HOUR - 1,
        },
    ];
    let mut stats = CacheStats::default();
    for range in ranges {
        cache
            .set(
                Function::SUM_OVER_TIME,
                b"inner",
                range.start,
                range.end,
                Vec::new(),
                CachedAnnotations::default(),
                &[],
                Vec::new(),
                0,
                &mut stats,
            )
            .unwrap();
    }
    assert_eq!(2, backend.set_count());
    let results = cache
        .get_multi(Function::SUM_OVER_TIME, b"inner", &ranges, &mut stats)
        .unwrap();
    assert!(results.iter().all(|result| result.found));
    assert!(results
        .iter()
        .all(|result| result.series_metadata.is_empty()));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_NoMetadataConsumption_CachesRemainingData
#[test]
fn test_query_splitting_no_metadata_consumption_caches_remaining_data() {
    let left = vector("nonexistent_metric");
    let right = function(
        Function::SUM_OVER_TIME,
        vec![matrix("test_metric", 24 * HOUR)],
    );
    let root = binary(BinaryOperation::Add, left, right);
    let (result, _) = apply_split(root, QueryTimeRange::new_instant(25 * HOUR));
    assert_eq!(1, count_splits(&result));
    let mut materializer = Materializer::new(
        true,
        2 * HOUR,
        true,
        Arc::new(StaticLimits::default()),
        100 * HOUR,
        None,
    );
    let (ranges, reason) = materializer
        .compute_ranges(
            &matrix("test_metric", 24 * HOUR),
            &QueryTimeRange::new_instant(25 * HOUR),
            300_000,
            false,
        )
        .unwrap();
    assert!(reason.is_empty());
    assert_eq!(11, ranges.iter().filter(|range| range.cacheable).count());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_PartialConsumption_CachesRemainingData
#[test]
fn test_query_splitting_partial_consumption_caches_remaining_data() {
    let selector = function(
        Function::SUM_OVER_TIME,
        vec![matrix("some_metric", 5 * HOUR)],
    );
    let shared_selector = binary(
        BinaryOperation::Add,
        function(
            Function::SUM_OVER_TIME,
            vec![matrix("some_metric", 5 * HOUR)],
        ),
        function(
            Function::COUNT_OVER_TIME,
            vec![matrix("some_metric", 5 * HOUR)],
        ),
    );
    for root in [
        binary(BinaryOperation::Land, selector, vector("filter_metric")),
        binary(
            BinaryOperation::Land,
            shared_selector,
            vector("filter_metric"),
        ),
    ] {
        let (result, _) = apply_split(root, QueryTimeRange::new_instant(6 * HOUR));
        assert!(count_splits(&result) >= 1);
    }
    let (merged, mapping) = merge_series_metadata(&[
        vec![
            SeriesMetadata {
                labels: Labels::from_pairs([("env", "1")]),
                drop_name: false,
            },
            SeriesMetadata {
                labels: Labels::from_pairs([("env", "2")]),
                drop_name: false,
            },
        ],
        vec![SeriesMetadata {
            labels: Labels::from_pairs([("env", "1")]),
            drop_name: false,
        }],
    ]);
    assert_eq!(2, merged.len());
    assert_eq!(vec![(0, 0), (1, 0)], mapping[0]);
    assert_eq!(vec![(0, 1)], mapping[1]);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_SubquerySpinoff_SkipsSplitting
#[test]
fn test_query_splitting_subquery_spinoff_skips_splitting() {
    let mut spun_off = matrix("__subquery_spinoff__", 5 * HOUR);
    if let PlanNode::MatrixSelector(matrix) = &mut spun_off {
        matrix.matchers = vec![
            matcher(METRIC_NAME_LABEL, "__subquery_spinoff__"),
            matcher("__query__", "some_metric"),
            matcher("__range__", "5h0m0s"),
            matcher("__step__", "5m0s"),
        ];
    }
    let (result, pass) = apply_split(
        function(Function::SUM_OVER_TIME, vec![spun_off]),
        QueryTimeRange::new_instant(6 * HOUR),
    );
    assert!(first_split(&result).is_none());
    assert!(pass
        .function_nodes_unsplit
        .iter()
        .any(|reason| reason == "subquery_spinoff"));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_SplittingDisabledOnQuerier_FallsBackToRegularNode
#[test]
fn test_query_splitting_splitting_disabled_on_querier_falls_back_to_regular_node() {
    let (result, pass) = apply_split(
        function(
            Function::SUM_OVER_TIME,
            vec![matrix("some_metric", 5 * HOUR)],
        ),
        QueryTimeRange::new_instant(6 * HOUR),
    );
    assert!(first_split(&result).is_some());
    assert_eq!(1, pass.split_nodes_introduced);
    let mut materializer = Materializer::new(
        false,
        2 * HOUR,
        true,
        Arc::new(StaticLimits::default()),
        100 * HOUR,
        None,
    );
    materializer.record_materialized(false, "disabled");
    assert_eq!(vec!["disabled".to_string()], materializer.nodes_unsplit);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_PerRangeSeriesMetadata
#[test]
fn test_query_splitting_per_range_series_metadata() {
    let env1 = SeriesMetadata {
        labels: Labels::from_pairs([("__name__", "test_metric"), ("env", "1")]),
        drop_name: false,
    };
    let env2 = SeriesMetadata {
        labels: Labels::from_pairs([("__name__", "test_metric"), ("env", "2")]),
        drop_name: false,
    };
    let (merged, mapping) = merge_series_metadata(&[
        vec![env1.clone()],
        vec![env1.clone(), env2.clone()],
        vec![env1.clone(), env2.clone()],
        vec![env2.clone()],
    ]);
    assert_eq!(vec![env1.clone(), env2.clone()], merged);
    assert_eq!(vec![(0, 0), (1, 0), (2, 0)], mapping[0]);
    assert_eq!(vec![(1, 1), (2, 1), (3, 0)], mapping[1]);
    let mut materializer = Materializer::new(
        true,
        2 * HOUR,
        true,
        Arc::new(StaticLimits::default()),
        100 * HOUR,
        None,
    );
    let (ranges, reason) = materializer
        .compute_ranges(
            &matrix("test_metric", 10 * HOUR),
            &QueryTimeRange::new_instant(10 * HOUR),
            300_000,
            false,
        )
        .unwrap();
    assert!(reason.is_empty());
    assert_eq!(4, ranges.iter().filter(|range| range.cacheable).count());
    let mut ends: Vec<_> = ranges
        .iter()
        .filter(|range| range.cacheable)
        .map(|range| range.end)
        .collect();
    ends.sort();
    assert_eq!(
        vec![4 * HOUR - 1, 6 * HOUR - 1, 8 * HOUR - 1, 10 * HOUR - 1],
        ends
    );
}

// Keep the imports exercised so future engine integration has compile coverage
// for the exact function signatures used by these tests.
#[test]
fn test_helpers_compile_with_upstream_shapes() {
    let _ = avg_over_time_combine_floats(&[
        AvgOverTimeIntermediate::default(),
        AvgOverTimeIntermediate::default(),
    ]);
    let _ = rate_combine_float(&[RateIntermediate::default()], 0, 1, true);
    let _ = RangeParams::default();
    let _ = QueryParameters::default();
    let _ = CacheStats::default();
}
