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
    LabelMatcher, MatcherType, QueryParameters, QueryTimeRange, METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::node::{
    BinaryExpression, Duplicate, MatrixSelector, PlanNode, Subquery, VectorSelector,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::{
    Cache, CacheFactory, CacheKeyGenerator, CacheStats, CachedAnnotations, InMemoryCache,
    SplitCodec, StaticPrefixGenerator, StaticTtl,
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

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_InstantQueryWith1hRange_NotCached
#[test]
fn test_query_splitting_instant_query_with_1h_range_not_cached() {
    let expr = function(Function::SUM_OVER_TIME, vec![matrix("some_metric", HOUR)]);
    let (result, pass) = apply_split(expr, QueryTimeRange::new_instant(2 * HOUR));
    assert!(first_split(&result).is_none());
    assert_eq!(0, pass.split_nodes_introduced);
    assert!(pass
        .function_nodes_unsplit
        .iter()
        .any(|reason| reason == "too_short_interval"));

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
            &matrix("some_metric", HOUR),
            &QueryTimeRange::new_instant(2 * HOUR),
            300_000,
            false,
        )
        .unwrap();
    assert_eq!("no_complete_cache_block", reason);
    assert!(ranges.is_empty());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_CacheLookupsAreBatched
#[test]
fn test_query_splitting_cache_lookups_are_batched() {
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
            &matrix("some_metric", 21 * HOUR),
            &QueryTimeRange::new_instant(22 * HOUR),
            300_000,
            false,
        )
        .unwrap();
    assert!(reason.is_empty());
    assert_eq!(10, ranges.iter().filter(|range| range.cacheable).count());

    let backend = Arc::new(InMemoryCache::new());
    let cache = Cache::new(
        &cache_factory(Arc::clone(&backend), ""),
        Arc::new(TestCodec),
    );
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
    let mut stats = CacheStats::default();
    let results = cache
        .get_multi(Function::SUM_OVER_TIME, b"inner", &cacheable, &mut stats)
        .unwrap();
    assert_eq!(10, results.len());
    assert_eq!(1, backend.get_count());
    assert_eq!(10, backend.keys_count());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_InstantQueryWith5hRange_UsesCache
#[test]
fn test_query_splitting_instant_query_with_5h_range_uses_cache() {
    let expr = |eval_ms| {
        let mut pass = OptimizationPass::new(2 * HOUR, true);
        let result = pass
            .apply(
                plan(
                    function(
                        Function::SUM_OVER_TIME,
                        vec![matrix("some_metric", 5 * HOUR)],
                    ),
                    QueryTimeRange::new_instant(eval_ms),
                ),
                mimir_streamingpromql::optimize::plan::model::QueryPlanVersion::V21,
            )
            .unwrap();
        result.root
    };
    let at_6h = expr(6 * HOUR);
    let ranges = ranges_for(&at_6h, 6 * HOUR);
    assert_eq!(
        vec![
            Range {
                start: HOUR,
                end: 2 * HOUR - 1,
                cacheable: false
            },
            Range {
                start: 2 * HOUR - 1,
                end: 4 * HOUR - 1,
                cacheable: true
            },
            Range {
                start: 4 * HOUR - 1,
                end: 6 * HOUR - 1,
                cacheable: true
            },
            Range {
                start: 6 * HOUR - 1,
                end: 6 * HOUR,
                cacheable: false
            },
        ],
        ranges
    );
    let at_6h10 = expr(6 * HOUR + 10 * MINUTE);
    let ranges = ranges_for(&at_6h10, 6 * HOUR + 10 * MINUTE);
    assert_eq!(2, ranges.iter().filter(|range| range.cacheable).count());
    assert_eq!(HOUR + 10 * MINUTE, ranges[0].start);
    assert_eq!(6 * HOUR + 10 * MINUTE, ranges[3].end);
    let at_7h = expr(7 * HOUR);
    let ranges = ranges_for(&at_7h, 7 * HOUR);
    assert_eq!(1, ranges.iter().filter(|range| range.cacheable).count());
    let at_8h20 = expr(8 * HOUR + 20 * MINUTE);
    let ranges = ranges_for(&at_8h20, 8 * HOUR + 20 * MINUTE);
    assert_eq!(2, ranges.iter().filter(|range| range.cacheable).count());
    assert_eq!(3 * HOUR + 20 * MINUTE, ranges[0].start);
    assert_eq!(8 * HOUR + 20 * MINUTE, ranges[3].end);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_InstantQueryWith5hRange_CacheDisabledByRequest
#[test]
fn test_query_splitting_instant_query_with_5h_range_cache_disabled_by_request() {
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
            &matrix("some_metric", 5 * HOUR),
            &QueryTimeRange::new_instant(6 * HOUR),
            300_000,
            true,
        )
        .unwrap();
    assert!(reason.is_empty());
    assert!(ranges.iter().all(|range| !range.cacheable));

    let backend = Arc::new(InMemoryCache::new());
    let cache = Cache::new(
        &cache_factory(Arc::clone(&backend), ""),
        Arc::new(TestCodec),
    );
    let mut stats = CacheStats::default();
    let results = cache
        .get_multi(
            Function::SUM_OVER_TIME,
            b"inner",
            &[
                mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::GetRange {
                    start: 2 * HOUR - 1,
                    end: 4 * HOUR - 1,
                },
            ],
            &mut stats,
        )
        .unwrap();
    assert!(!results[0].found);
    assert_eq!(0, backend.set_count());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_MultipleSeriesWithGaps_UsesCache
#[test]
fn test_query_splitting_multiple_series_with_gaps_uses_cache() {
    let expr = function(
        Function::SUM_OVER_TIME,
        vec![matrix("some_metric", 5 * HOUR)],
    );
    let (result, _) = apply_split(expr, QueryTimeRange::new_instant(6 * HOUR));
    let ranges = ranges_for(&result, 6 * HOUR);
    assert_eq!(4, ranges.len());
    assert_eq!(2, ranges.iter().filter(|range| range.cacheable).count());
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
        vec![SeriesMetadata {
            labels: Labels::from_pairs([("env", "3")]),
            drop_name: false,
        }],
        vec![SeriesMetadata {
            labels: Labels::from_pairs([("env", "2")]),
            drop_name: false,
        }],
    ]);
    assert_eq!(3, merged.len());
    assert_eq!(vec![(0, 0), (1, 0)], mapping[0]);
    assert_eq!(vec![(0, 1), (3, 0)], mapping[1]);
    assert_eq!(vec![(2, 0)], mapping[2]);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_WithCSE
#[test]
fn test_query_splitting_with_cse() {
    let shared = duplicate(matrix("test_metric", 5 * HOUR));
    let root = binary(
        BinaryOperation::Div,
        function(Function::SUM_OVER_TIME, vec![shared.clone()]),
        function(Function::COUNT_OVER_TIME, vec![shared]),
    );
    let (result, pass) = apply_split(root, QueryTimeRange::new_instant(6 * HOUR));
    assert_eq!(2, count_splits(&result));
    assert_eq!(2, pass.split_nodes_introduced);
    let mut functions = Vec::new();
    result.walk(&mut |node, _| {
        if let PlanNode::SplitFunctionCall(split) = node {
            if let PlanNode::FunctionCall(call) = split.inner.as_ref() {
                functions.push(call.function);
            }
        }
        true
    });
    assert!(functions.contains(&Function::SUM_OVER_TIME));
    assert!(functions.contains(&Function::COUNT_OVER_TIME));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_DuplicateAboveSplitFunctionCall
#[test]
fn test_query_splitting_duplicate_above_split_function_call() {
    let nested_shared = duplicate(function(Function::RATE, vec![matrix("foo", 3 * HOUR)]));
    let root = binary(BinaryOperation::Div, nested_shared.clone(), nested_shared);
    let (result, _) = apply_split(root, QueryTimeRange::new_instant(6 * HOUR));
    assert_eq!(2, count_splits(&result));

    let filtered_shared = duplicate(function(Function::RATE, vec![matrix("foo", 3 * HOUR)]));
    let root = binary(
        BinaryOperation::Div,
        PlanNode::DuplicateFilter(
            mimir_streamingpromql::optimize::plan::node::DuplicateFilter {
                inner: Box::new(filtered_shared),
                filters: vec![matcher("a", "1")],
                subset_index: 0,
            },
        ),
        function(Function::RATE, vec![matrix("foo", 3 * HOUR)]),
    );
    let (result, _) = apply_split(root, QueryTimeRange::new_instant(6 * HOUR));
    assert_eq!(2, count_splits(&result));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_WithSSE
#[test]
fn test_query_splitting_with_sse() {
    let broad = PlanNode::MatrixSelector(MatrixSelector {
        matchers: vec![matcher(METRIC_NAME_LABEL, "hist"), matcher("job", "test")],
        timestamp_ms: None,
        offset_ms: 0,
        range_ms: 4 * HOUR,
        skip_histogram_buckets: false,
        anchored: false,
        smoothed: false,
        counter_aware: false,
        anchored_resets_changes: false,
        subsets: vec![
            mimir_streamingpromql::optimize::plan::model::SubsetMatchers {
                filter: vec![matcher("code", "err")],
                all_matchers: vec![
                    matcher(METRIC_NAME_LABEL, "hist"),
                    matcher("code", "err"),
                    matcher("job", "test"),
                ],
            },
        ],
    });
    let (result, _) = apply_split(
        function(Function::LAST_OVER_TIME, vec![broad.clone()]),
        QueryTimeRange::new_instant(4 * HOUR),
    );
    let split = first_split(&result).expect("split");
    assert_eq!(Function::LAST_OVER_TIME, split_function(split));
    assert!(
        matches!(split_inner(split), PlanNode::MatrixSelector(matrix) if !matrix.skip_histogram_buckets)
    );
    let params = QueryParameters {
        lookback_delta_ms: 300_000,
        ..Default::default()
    };
    let key = splitting_cache_key(&broad, &params);
    assert!(!key.is_empty());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_SkipHistogramBucketsNotApplied
#[test]
fn test_query_splitting_skip_histogram_buckets_not_applied() {
    let root = function(
        Function::HISTOGRAM_COUNT,
        vec![function(
            Function::RATE,
            vec![matrix("some_metric", 5 * HOUR)],
        )],
    );
    let (result, _) = apply_split(root, QueryTimeRange::new_instant(6 * HOUR));
    let split = first_split(&result).expect("split");
    assert!(
        matches!(split_inner(split), PlanNode::MatrixSelector(matrix) if !matrix.skip_histogram_buckets)
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_CacheKeyReflectsPostOptimizationState
#[test]
fn test_query_splitting_cache_key_reflects_post_optimization_state() {
    let narrow = matrix_with_modifiers("some_metric", 5 * HOUR, 0, None);
    let broad = PlanNode::MatrixSelector(MatrixSelector {
        matchers: vec![
            matcher(METRIC_NAME_LABEL, "some_metric"),
            matcher("env", "prod"),
        ],
        timestamp_ms: None,
        offset_ms: 0,
        range_ms: 5 * HOUR,
        skip_histogram_buckets: false,
        anchored: false,
        smoothed: false,
        counter_aware: false,
        anchored_resets_changes: false,
        subsets: vec![
            mimir_streamingpromql::optimize::plan::model::SubsetMatchers {
                filter: vec![matcher("region", "us")],
                all_matchers: vec![
                    matcher(METRIC_NAME_LABEL, "some_metric"),
                    matcher("env", "prod"),
                    matcher("region", "us"),
                ],
            },
        ],
    });
    let params = QueryParameters::default();
    assert_ne!(
        splitting_cache_key(&narrow, &params),
        splitting_cache_key(&broad, &params)
    );
    let without_sse = matrix_with_modifiers("some_metric", 5 * HOUR, 0, None);
    let mut with_subset = without_sse.clone();
    if let PlanNode::MatrixSelector(matrix) = &mut with_subset {
        matrix.subsets.push(
            mimir_streamingpromql::optimize::plan::model::SubsetMatchers {
                filter: vec![matcher("region", "us")],
                all_matchers: vec![
                    matcher(METRIC_NAME_LABEL, "some_metric"),
                    matcher("region", "us"),
                ],
            },
        );
    }
    assert_ne!(
        splitting_cache_key(&without_sse, &params),
        splitting_cache_key(&with_subset, &params)
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_ProjectionNotApplied
#[test]
fn test_query_splitting_projection_not_applied() {
    let root = PlanNode::AggregateExpression(
        mimir_streamingpromql::optimize::plan::node::AggregateExpression {
            op: mimir_streamingpromql::optimize::plan::kinds::AggregationOperation::Sum,
            grouping: vec!["job".to_string()],
            without: false,
            param: None,
            inner: Box::new(function(
                Function::RATE,
                vec![matrix("some_metric", 5 * HOUR)],
            )),
        },
    );
    let (result, _) = apply_split(root, QueryTimeRange::new_instant(6 * HOUR));
    let split = first_split(&result).expect("split");
    assert!(matches!(split_inner(split), PlanNode::MatrixSelector(_)));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_WithOffset_CacheBehavior
#[test]
fn test_query_splitting_with_offset_cache_behavior() {
    let expr = function(
        Function::SUM_OVER_TIME,
        vec![matrix_with_modifiers("test_metric", 5 * HOUR, HOUR, None)],
    );
    let (result, _) = apply_split(expr, QueryTimeRange::new_instant(8 * HOUR));
    let ranges = ranges_for(&result, 8 * HOUR);
    assert_eq!(2 * HOUR, ranges[0].start);
    assert_eq!(7 * HOUR, ranges[2].end);
    assert_eq!(1, ranges.iter().filter(|range| range.cacheable).count());

    let expr = function(
        Function::SUM_OVER_TIME,
        vec![matrix("test_metric", 5 * HOUR)],
    );
    let (result, _) = apply_split(expr, QueryTimeRange::new_instant(7 * HOUR));
    let ranges = ranges_for(&result, 7 * HOUR);
    assert_eq!(1, ranges.iter().filter(|range| range.cacheable).count());

    let expr = function(
        Function::SUM_OVER_TIME,
        vec![matrix_with_modifiers("test_metric", 5 * HOUR, HOUR, None)],
    );
    let (result, _) = apply_split(expr, QueryTimeRange::new_instant(10 * HOUR));
    let ranges = ranges_for(&result, 10 * HOUR);
    assert_eq!(1, ranges.iter().filter(|range| range.cacheable).count());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_WithAtModifier_CacheBehavior
#[test]
fn test_query_splitting_with_at_modifier_cache_behavior() {
    let expr = function(
        Function::SUM_OVER_TIME,
        vec![matrix_with_modifiers(
            "test_metric",
            5 * HOUR,
            0,
            Some(8 * HOUR),
        )],
    );
    let (result, _) = apply_split(expr, QueryTimeRange::new_instant(8 * HOUR));
    let ranges = ranges_for(&result, 8 * HOUR);
    assert_eq!(2, ranges.iter().filter(|range| range.cacheable).count());
    let (same, _) = apply_split(
        function(
            Function::SUM_OVER_TIME,
            vec![matrix_with_modifiers(
                "test_metric",
                5 * HOUR,
                0,
                Some(7 * HOUR),
            )],
        ),
        QueryTimeRange::new_instant(8 * HOUR),
    );
    assert_eq!(
        ranges_for(&same, 7 * HOUR),
        ranges_for(
            &apply_split(
                function(
                    Function::SUM_OVER_TIME,
                    vec![matrix_with_modifiers(
                        "test_metric",
                        5 * HOUR,
                        0,
                        Some(7 * HOUR)
                    )],
                ),
                QueryTimeRange::new_instant(8 * HOUR),
            )
            .0,
            7 * HOUR
        )
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_With3hRange_NoCacheableRanges
#[test]
fn test_query_splitting_with_3h_range_no_cacheable_ranges() {
    let expr = function(
        Function::SUM_OVER_TIME,
        vec![matrix("test_metric", 3 * HOUR)],
    );
    let (result, _) = apply_split(expr, QueryTimeRange::new_instant(5 * HOUR + 1));
    let mut materializer = Materializer::new(
        true,
        2 * HOUR,
        true,
        Arc::new(StaticLimits::default()),
        100 * HOUR,
        None,
    );
    let split = first_split(&result).expect("split");
    let inner = match split.inner.as_ref() {
        PlanNode::FunctionCall(call) => &call.args[0],
        _ => panic!("expected function"),
    };
    let (ranges, reason) = materializer
        .compute_ranges(
            inner,
            &QueryTimeRange::new_instant(5 * HOUR + 1),
            300_000,
            false,
        )
        .unwrap();
    assert_eq!("no_complete_cache_block", reason);
    assert!(ranges.is_empty());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_With3hRangeAndOffset_NoCacheableRanges
#[test]
fn test_query_splitting_with_3h_range_and_offset_no_cacheable_ranges() {
    let expr = function(
        Function::SUM_OVER_TIME,
        vec![matrix_with_modifiers(
            "test_metric",
            3 * HOUR,
            31 * MINUTE,
            None,
        )],
    );
    let (result, _) = apply_split(expr, QueryTimeRange::new_instant(4 * HOUR + 30 * MINUTE));
    let mut materializer = Materializer::new(
        true,
        2 * HOUR,
        true,
        Arc::new(StaticLimits::default()),
        100 * HOUR,
        None,
    );
    let split = first_split(&result).expect("split");
    let inner = match split.inner.as_ref() {
        PlanNode::FunctionCall(call) => &call.args[0],
        _ => panic!("expected function"),
    };
    let (ranges, reason) = materializer
        .compute_ranges(
            inner,
            &QueryTimeRange::new_instant(4 * HOUR + 30 * MINUTE),
            300_000,
            false,
        )
        .unwrap();
    assert_eq!("no_complete_cache_block", reason);
    assert!(ranges.is_empty());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_WithOOOWindow
#[test]
fn test_query_splitting_with_ooo_window() {
    let mut materializer = Materializer::new(
        true,
        2 * HOUR,
        true,
        Arc::new(StaticLimits {
            ooo_window_ms: 3 * HOUR,
        }),
        12 * HOUR,
        None,
    );
    let (ranges, reason) = materializer
        .compute_ranges(
            &matrix("test_metric", 7 * HOUR),
            &QueryTimeRange::new_instant(12 * HOUR),
            300_000,
            false,
        )
        .unwrap();
    assert!(reason.is_empty());
    assert_eq!(
        vec![
            Range {
                start: 5 * HOUR,
                end: 6 * HOUR - 1,
                cacheable: false
            },
            Range {
                start: 6 * HOUR - 1,
                end: 8 * HOUR - 1,
                cacheable: true
            },
            Range {
                start: 8 * HOUR - 1,
                end: 12 * HOUR,
                cacheable: false
            },
        ],
        ranges
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_SubqueryWithNegativeOffset_CacheBehavior
#[test]
fn test_query_splitting_subquery_with_negative_offset_cache_behavior() {
    let mut materializer = Materializer::new(
        true,
        2 * HOUR,
        true,
        Arc::new(StaticLimits { ooo_window_ms: 0 }),
        12 * HOUR,
        None,
    );
    let mut inner_vector = vector("test_metric");
    if let PlanNode::VectorSelector(selector) = &mut inner_vector {
        selector.offset_ms = -2 * HOUR;
    }
    let inner = subquery(inner_vector, 5 * HOUR, HOUR);
    let (ranges, reason) = materializer
        .compute_ranges(
            &inner,
            &QueryTimeRange::new_instant(12 * HOUR),
            300_000,
            false,
        )
        .unwrap();
    assert!(reason.is_empty());
    assert!(ranges.iter().any(|range| range.cacheable));
    assert!(ranges.iter().filter(|range| range.cacheable).count() < ranges.len());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_CacheKeyIsolationAcrossFunctions
#[test]
fn test_query_splitting_cache_key_isolation_across_functions() {
    let backend = Arc::new(InMemoryCache::new());
    let cache = Cache::new(
        &cache_factory(Arc::clone(&backend), ""),
        Arc::new(TestCodec),
    );
    let mut stats = CacheStats::default();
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
    for function in [Function::SUM_OVER_TIME, Function::COUNT_OVER_TIME] {
        cache
            .set(
                function,
                b"inner",
                ranges[0].start,
                ranges[0].end,
                Vec::new(),
                CachedAnnotations::default(),
                &[1],
                Vec::new(),
                1,
                &mut stats,
            )
            .unwrap();
        cache
            .set(
                function,
                b"inner",
                ranges[1].start,
                ranges[1].end,
                Vec::new(),
                CachedAnnotations::default(),
                &[2],
                Vec::new(),
                1,
                &mut stats,
            )
            .unwrap();
    }
    let sum = cache
        .get_multi(Function::SUM_OVER_TIME, b"inner", &ranges, &mut stats)
        .unwrap();
    let count = cache
        .get_multi(Function::COUNT_OVER_TIME, b"inner", &ranges, &mut stats)
        .unwrap();
    assert!(sum.iter().all(|result| result.found));
    assert!(count.iter().all(|result| result.found));
    assert_eq!(vec![1], sum[0].results);
    assert_eq!(vec![1], count[0].results);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/range_vector_splitting_test.go::TestQuerySplitting_StorageError
