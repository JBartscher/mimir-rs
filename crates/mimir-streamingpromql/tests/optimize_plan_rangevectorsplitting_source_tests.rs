#![allow(clippy::unwrap_used)]
//! Ports of node, operator, rate and range-vector-splitting tests.

#![allow(dead_code, unused_imports, unused_mut)]

use std::sync::Arc;

use mimir_streamingpromql::optimize::plan::kinds::{
    AggregationOperation, BinaryOperation, Function,
};
use mimir_streamingpromql::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryParameters, QueryTimeRange, RangeParams, METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::node::{
    AggregateExpression, BinaryExpression, Duplicate, FunctionCall, PlanNode, SplitFunctionCall,
    Subquery, VectorSelector,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::{
    CacheBackend, CacheFactory, CacheKeyGenerator, CacheStats, CachedAnnotations, InMemoryCache,
    SplitCodec, StaticPrefixGenerator, StaticTtl,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::functions::{
    rate_combine_float, RateIntermediate,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::materializer::{
    splitting_cache_key, Materializer, StaticLimits,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::optimization_pass::OptimizationPass;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::ranges::Range;
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::split_operator::{
    merge_series_metadata, ResultGetter,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::{
    calculate_inner_time_range, compute_block_aligned_start, compute_split_ranges,
};
use mimir_streamingpromql::optimize::plan::QueryPlanOptimizationPass;
use mimir_streamingpromql::types::data::{QueryTimeRange as DataTimeRange, SeriesMetadata};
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
    PlanNode::matrix_selector(vec![matcher(METRIC_NAME_LABEL, name)], range_ms)
}

fn function(function: Function, args: Vec<PlanNode>) -> PlanNode {
    PlanNode::function(function, args)
}

fn split_function(function_kind: Function, inner: PlanNode, split_interval_ms: i64) -> PlanNode {
    PlanNode::SplitFunctionCall(SplitFunctionCall {
        inner: Box::new(function(function_kind, vec![inner])),
        ranges: Vec::new(),
        split_interval_ms,
        cache_key: Vec::new(),
    })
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

fn aggregate(op: AggregationOperation, inner: PlanNode) -> PlanNode {
    PlanNode::AggregateExpression(AggregateExpression {
        op,
        grouping: Vec::new(),
        without: false,
        param: None,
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

fn apply_pass(
    root: PlanNode,
    time_range: QueryTimeRange,
    split_interval_ms: i64,
    enable_subquery_splitting: bool,
    version: mimir_streamingpromql::optimize::plan::model::QueryPlanVersion,
) -> (PlanNode, OptimizationPass) {
    let mut pass = OptimizationPass::new(split_interval_ms, enable_subquery_splitting);
    let plan = mimir_streamingpromql::optimize::plan::model::QueryPlan::new(
        root,
        QueryParameters {
            time_range,
            ..Default::default()
        },
    );
    let result = pass.apply(plan, version).unwrap();
    (result.root, pass)
}

fn find_split(root: &PlanNode) -> Option<&SplitFunctionCall> {
    if let PlanNode::SplitFunctionCall(split) = root {
        return Some(split);
    }
    for idx in 0..root.child_count() {
        if let Some(found) = root.child(idx).and_then(find_split) {
            return Some(found);
        }
    }
    None
}

fn has_node(root: &PlanNode, predicate: &impl Fn(&PlanNode) -> bool) -> bool {
    let mut found = false;
    root.walk(&mut |node, _| {
        if predicate(node) {
            found = true;
            return false;
        }
        true
    });
    found
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/node_test.go::TestSplittingCacheKey_RoundTrip
#[test]
fn test_splitting_cache_key_round_trip() {
    let node = matrix("metric", HOUR);
    let mut params = QueryParameters {
        original_expression: "some_query".into(),
        enable_delayed_name_removal: true,
        lookback_delta_ms: 300_000,
        ..Default::default()
    };
    let before = params.clone();
    let key = splitting_cache_key(&node, &params);
    assert!(!key.is_empty());
    assert_eq!(before, params);
    assert_eq!(key, splitting_cache_key(&node, &params));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/node_test.go::TestSplittingCacheKey_FieldSensitivity
#[test]
fn test_splitting_cache_key_field_sensitivity() {
    let base_node = matrix("a", HOUR);
    let base_params = QueryParameters::default();
    let base = splitting_cache_key(&base_node, &base_params);
    assert_eq!(base, splitting_cache_key(&matrix("a", HOUR), &base_params));
    assert_ne!(base, splitting_cache_key(&matrix("b", HOUR), &base_params));
    assert_ne!(
        base,
        splitting_cache_key(&matrix("a", 2 * HOUR), &base_params)
    );
    assert_ne!(
        base,
        splitting_cache_key(
            &base_node,
            &QueryParameters {
                enable_delayed_name_removal: true,
                ..Default::default()
            }
        )
    );
    assert_ne!(
        base,
        splitting_cache_key(
            &base_node,
            &QueryParameters {
                lookback_delta_ms: 5 * MINUTE,
                ..Default::default()
            }
        )
    );
    let time_range = QueryParameters {
        time_range: DataTimeRange::new_range(1, 2, 1),
        ..Default::default()
    };
    assert_eq!(base, splitting_cache_key(&base_node, &time_range));
    let expression = QueryParameters {
        original_expression: "some_query".into(),
        ..Default::default()
    };
    assert_eq!(base, splitting_cache_key(&base_node, &expression));
    let disabled = QueryParameters {
        cache_disabled: true,
        ..Default::default()
    };
    assert_eq!(base, splitting_cache_key(&base_node, &disabled));
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/node_test.go::TestSplittingCacheKey_DoesNotMutateCallersQueryParameters
#[test]
fn test_splitting_cache_key_does_not_mutate_callers_query_parameters() {
    let node = matrix("a", HOUR);
    let params = QueryParameters {
        original_expression: "foo".into(),
        time_range: DataTimeRange::new_range(10, 20, 1),
        enable_delayed_name_removal: true,
        lookback_delta_ms: 300_000,
        cache_disabled: false,
    };
    let before = params.clone();
    let _ = splitting_cache_key(&node, &params);
    assert_eq!(before, params);
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/node_test.go::TestMaterializer_computeRanges
#[test]
fn test_materializer_compute_ranges() {
    let fixed_now = 100 * HOUR;
    let new_materializer = |ooo_window| {
        Materializer::new(
            true,
            2 * HOUR,
            true,
            Arc::new(StaticLimits {
                ooo_window_ms: ooo_window,
            }),
            fixed_now,
            None,
        )
    };
    let inner = |range_ms, offset_ms| {
        let mut node = matrix("metric", range_ms);
        if let PlanNode::MatrixSelector(matrix) = &mut node {
            matrix.offset_ms = offset_ms;
        }
        node
    };
    let instant_at = |eval_ms| QueryTimeRange::new_instant(eval_ms);

    let mut materializer = new_materializer(0);
    let (ranges, reason) = materializer
        .compute_ranges(&inner(5 * HOUR, 0), &instant_at(6 * HOUR), 0, false)
        .unwrap();
    assert!(reason.is_empty());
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

    let mut materializer = new_materializer(0);
    let (ranges, reason) = materializer
        .compute_ranges(
            &inner(3 * HOUR, 31 * MINUTE),
            &instant_at(4 * HOUR + 30 * MINUTE),
            0,
            false,
        )
        .unwrap();
    assert_eq!("no_complete_cache_block", reason);
    assert!(ranges.is_empty());

    let mut materializer = new_materializer(99 * HOUR);
    let (ranges, reason) = materializer
        .compute_ranges(&inner(5 * HOUR, 0), &instant_at(6 * HOUR), 0, false)
        .unwrap();
    assert_eq!("no_cacheable_blocks_after_ooo_filter", reason);
    assert!(ranges.is_empty());

    let mut materializer = new_materializer(0);
    let (ranges, reason) = materializer
        .compute_ranges(&inner(5 * HOUR, 0), &instant_at(6 * HOUR), 0, true)
        .unwrap();
    assert!(reason.is_empty());
    assert!(ranges.iter().all(|range| !range.cacheable));

    let subquery_with_selector = |offset_ms, timestamp_ms| {
        let mut selector = vector("metric");
        if let PlanNode::VectorSelector(vector) = &mut selector {
            vector.offset_ms = offset_ms;
            vector.timestamp_ms = timestamp_ms;
        }
        subquery(selector, 5 * HOUR, HOUR)
    };
    for (offset, timestamp, ooo) in [(-100 * HOUR, None, 0), (-2 * HOUR, None, 95 * HOUR)] {
        let mut materializer = new_materializer(ooo);
        let (ranges, reason) = materializer
            .compute_ranges(
                &subquery_with_selector(offset, timestamp),
                &instant_at(6 * HOUR),
                0,
                false,
            )
            .unwrap();
        assert_eq!("no_cacheable_blocks_after_subquery_range_filter", reason);
        assert!(ranges.is_empty());
    }
    for (offset, timestamp) in [(2 * HOUR, None), (0, Some(2 * HOUR))] {
        let mut materializer = new_materializer(95 * HOUR);
        let (ranges, reason) = materializer
            .compute_ranges(
                &subquery_with_selector(offset, timestamp),
                &instant_at(6 * HOUR),
                0,
                false,
            )
            .unwrap();
        assert!(reason.is_empty());
        assert_eq!(4, ranges.len());
        assert!(ranges[1].cacheable && ranges[2].cacheable);
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/operator_test.go::TestResultGetter_OutOfOrderAccess
#[test]
fn test_result_getter_out_of_order_access() {
    let mut call_count = 0;
    let mut getter = ResultGetter::new(move || {
        call_count += 1;
        if call_count > 3 {
            return Err("EOS".to_string());
        }
        Ok(vec![char::from(b'A' + call_count as u8 - 1).to_string()])
    });
    assert_eq!(vec!["C".to_string()], getter.get_results_at_idx(2).unwrap());
    assert_eq!(vec!["A".to_string()], getter.get_results_at_idx(0).unwrap());
    assert_eq!(vec!["B".to_string()], getter.get_results_at_idx(1).unwrap());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/operator_test.go::TestResultGetter_SequentialAccess
#[test]
fn test_result_getter_sequential_access() {
    let mut call_count = 0;
    let mut getter = ResultGetter::new(move || {
        call_count += 1;
        if call_count > 3 {
            return Err("EOS".to_string());
        }
        Ok(vec![char::from(b'A' + call_count as u8 - 1).to_string()])
    });
    assert_eq!(vec!["A".to_string()], getter.get_results_at_idx(0).unwrap());
    assert_eq!(vec!["B".to_string()], getter.get_results_at_idx(1).unwrap());
    assert_eq!(vec!["C".to_string()], getter.get_results_at_idx(2).unwrap());
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/rate_functions_test.go::TestRateCombineFloat_WithEmptySplits
#[test]
fn test_rate_combine_float_with_empty_splits() {
    let splits = vec![
        RateIntermediate {
            first_sample: Some(mimir_streamingpromql::optimize::plan::rangevectorsplitting::functions::FloatSample {
                timestamp_ms: 1000,
                value: 100.0,
            }),
            last_sample: Some(mimir_streamingpromql::optimize::plan::rangevectorsplitting::functions::FloatSample {
                timestamp_ms: 2000,
                value: 110.0,
            }),
            delta: 10.0,
            sample_count: 5,
            is_histogram: false,
            force_empty_result: false,
        },
        RateIntermediate::default(),
        RateIntermediate {
            first_sample: Some(mimir_streamingpromql::optimize::plan::rangevectorsplitting::functions::FloatSample {
                timestamp_ms: 6000,
                value: 120.0,
            }),
            last_sample: Some(mimir_streamingpromql::optimize::plan::rangevectorsplitting::functions::FloatSample {
                timestamp_ms: 7000,
                value: 130.0,
            }),
            delta: 10.0,
            sample_count: 5,
            is_histogram: false,
            force_empty_result: false,
        },
    ];
    let (result, has_result) = rate_combine_float(&splits, 0, 9000, true);
    assert!(has_result);
    assert_ne!(0.0, result);
    assert!(result.is_finite());
}
