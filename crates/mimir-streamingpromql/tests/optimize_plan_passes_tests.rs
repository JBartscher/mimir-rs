#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/{narrow_selectors_test.go,
//! skip_histogram_decoding_test.go, eliminate_deduplicate_and_merge_test.go,
//! remove_statically_empty_expressions_test.go}.

use mimir_streamingpromql::optimize::inspect::{self, InspectSelectorsResult};
use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::optimization_pass::{
    is_safe_to_apply_filtering_after, should_skip_child, SharedSelectorGroup,
};
use mimir_streamingpromql::optimize::plan::eliminate_deduplicate_and_merge::{
    can_eliminate, can_eliminate_delayed, has_exact_name_matcher,
    EliminateDeduplicateAndMergeOptimizationPass,
};
use mimir_streamingpromql::optimize::plan::kinds::{
    AggregationOperation, BinaryOperation, Function, UnaryOperation,
};
use mimir_streamingpromql::optimize::plan::model::{
    BinaryExpressionHints, LabelMatcher, MatcherType, QueryParameters, QueryPlan, QueryPlanVersion,
    METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::narrow_selectors::{
    created_labels, filter_labels_for_default_matching, include_from_lhs,
    NarrowSelectorsOptimizationPass,
};
use mimir_streamingpromql::optimize::plan::node::{
    AggregateExpression, BinaryExpression, DeduplicateAndMerge, DropName, FunctionCall,
    MatrixSelector, NoOp, PlanNode, Subquery, UnaryExpression, VectorMatchFillValues,
    VectorMatching, VectorSelector,
};
use mimir_streamingpromql::optimize::plan::remove_statically_empty_expressions::{
    constant_vector_comparison_empty, find_timestamp_call, has_conflicting_equals_matchers,
    is_always_empty, is_always_empty_selector, simplify, unwrap,
    RemoveStaticallyEmptyExpressionsOptimizationPass,
};
use mimir_streamingpromql::optimize::plan::skip_histogram_decoding::{
    can_skip_histogram_buckets_below, is_histogram_stats_safe_function,
    SkipHistogramDecodingOptimizationPass,
};
use mimir_streamingpromql::optimize::plan::QueryPlanOptimizationPass;

fn matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(name, MatcherType::Equal, value)
}

fn regex_matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(name, MatcherType::Regexp, value)
}

fn vector(name: &str) -> PlanNode {
    PlanNode::vector_selector(vec![matcher(METRIC_NAME_LABEL, name)])
}

fn binary(lhs: PlanNode, rhs: PlanNode) -> PlanNode {
    PlanNode::BinaryExpression(BinaryExpression {
        op: BinaryOperation::Add,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        vector_matching: Some(VectorMatching {
            card: "many-to-many".into(),
            matching_labels: Vec::new(),
            on: false,
            include: Vec::new(),
            fill_values: VectorMatchFillValues::default(),
        }),
        hints: None,
    })
}

fn aggregate(op: AggregationOperation, grouping: &[&str], inner: PlanNode) -> PlanNode {
    PlanNode::AggregateExpression(AggregateExpression {
        op,
        grouping: grouping.iter().map(|s| s.to_string()).collect(),
        without: false,
        param: None,
        inner: Box::new(inner),
    })
}

fn dedup(inner: PlanNode) -> PlanNode {
    PlanNode::DeduplicateAndMerge(DeduplicateAndMerge {
        inner: Box::new(inner),
    })
}

fn noop(matrix: bool) -> PlanNode {
    PlanNode::NoOp(NoOp {
        inner: Box::new(vector("foo")),
        matrix,
    })
}

fn plan_with(node: PlanNode) -> QueryPlan {
    let mut parameters = QueryParameters::default();
    parameters.time_range.start_t = 0;
    parameters.time_range.end_t = 3_600_000;
    parameters.time_range.interval_milliseconds = 60_000;
    parameters.time_range.step_count = 61;
    parameters.time_range.is_instant = false;
    QueryPlan::new(node, parameters)
}

fn binary_hints(node: &PlanNode) -> Option<&BinaryExpressionHints> {
    match node {
        PlanNode::BinaryExpression(b) => b.hints.as_ref(),
        _ => None,
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/narrow_selectors_test.go::TestNarrowSelectorsOptimizationPass
#[test]
fn test_narrow_selectors_optimization_pass() {
    let cases: Vec<(&str, PlanNode, Option<BinaryExpressionHints>, u64, u64)> = vec![
        ("raw vector selector", vector("some_metric"), None, 1, 0),
        (
            "binary expression raw vector selectors",
            binary(vector("some_metric"), vector("some_other_metric")),
            Some(BinaryExpressionHints {
                include: vec![],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression on raw vector selectors",
            {
                let mut b = binary(vector("some_metric"), vector("some_other_metric"));
                if let PlanNode::BinaryExpression(inner) = &mut b {
                    inner.vector_matching = Some(VectorMatching {
                        matching_labels: vec!["cluster".into()],
                        on: true,
                        ..Default::default()
                    });
                }
                b
            },
            Some(BinaryExpressionHints {
                include: vec!["cluster".into()],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression on metric name and other label",
            {
                let mut b = binary(vector("some_metric"), vector("some_other_metric"));
                if let PlanNode::BinaryExpression(inner) = &mut b {
                    inner.vector_matching = Some(VectorMatching {
                        matching_labels: vec![METRIC_NAME_LABEL.into(), "cluster".into()],
                        on: true,
                        ..Default::default()
                    });
                }
                b
            },
            Some(BinaryExpressionHints {
                include: vec!["cluster".into()],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression on metric name only",
            {
                let mut b = binary(vector("some_metric"), vector("some_other_metric"));
                if let PlanNode::BinaryExpression(inner) = &mut b {
                    inner.vector_matching = Some(VectorMatching {
                        matching_labels: vec![METRIC_NAME_LABEL.into()],
                        on: true,
                        ..Default::default()
                    });
                }
                b
            },
            None,
            1,
            0,
        ),
        (
            "nested binary expression on raw vector selectors",
            binary(
                vector("some_metric"),
                binary(vector("some_other_metric"), vector("some_third_metric")),
            ),
            Some(BinaryExpressionHints {
                include: vec![],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression aggregation LHS raw vector selector RHS",
            binary(
                aggregate(
                    AggregationOperation::Sum,
                    &["region"],
                    vector("some_metric"),
                ),
                vector("some_other_metric"),
            ),
            Some(BinaryExpressionHints {
                include: vec!["region".into()],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression aggregation with metric name grouping",
            binary(
                aggregate(
                    AggregationOperation::Sum,
                    &[METRIC_NAME_LABEL, "region"],
                    vector("some_metric"),
                ),
                vector("some_other_metric"),
            ),
            Some(BinaryExpressionHints {
                include: vec!["region".into()],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression nested grouped aggregation below ungrouped aggregation",
            binary(
                aggregate(
                    AggregationOperation::Sum,
                    &[],
                    aggregate(
                        AggregationOperation::Max,
                        &["region"],
                        vector("some_metric"),
                    ),
                ),
                vector("some_other_metric"),
            ),
            Some(BinaryExpressionHints {
                include: vec![],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression grouped aggregation below without aggregation",
            binary(
                PlanNode::AggregateExpression(AggregateExpression {
                    op: AggregationOperation::Sum,
                    grouping: vec!["instance".into()],
                    without: true,
                    param: None,
                    inner: Box::new(aggregate(
                        AggregationOperation::Max,
                        &["region", "instance"],
                        vector("some_metric"),
                    )),
                }),
                vector("some_other_metric"),
            ),
            Some(BinaryExpressionHints {
                include: vec![],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression grouped aggregation below unary expression",
            binary(
                dedup(PlanNode::UnaryExpression(UnaryExpression {
                    op: UnaryOperation::Sub,
                    inner: Box::new(aggregate(
                        AggregationOperation::Sum,
                        &["region"],
                        vector("some_metric"),
                    )),
                })),
                vector("some_other_metric"),
            ),
            Some(BinaryExpressionHints {
                include: vec!["region".into()],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression grouped aggregation below label-changing function",
            binary(
                PlanNode::function(
                    Function::ABSENT,
                    vec![aggregate(
                        AggregationOperation::Sum,
                        &["region"],
                        vector("some_metric"),
                    )],
                ),
                vector("some_other_metric"),
            ),
            Some(BinaryExpressionHints {
                include: vec![],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression aggregation LHS aggregation RHS",
            binary(
                aggregate(
                    AggregationOperation::Sum,
                    &["region"],
                    vector("some_metric"),
                ),
                aggregate(AggregationOperation::Sum, &[], vector("some_other_metric")),
            ),
            Some(BinaryExpressionHints {
                include: vec!["region".into()],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression multiple aggregation LHS aggregation RHS",
            binary(
                aggregate(
                    AggregationOperation::Sum,
                    &["region", "env"],
                    vector("some_metric"),
                ),
                aggregate(AggregationOperation::Sum, &[], vector("some_other_metric")),
            ),
            Some(BinaryExpressionHints {
                include: vec!["region".into(), "env".into()],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression LHS aggregation RHS aggregation",
            binary(
                aggregate(AggregationOperation::Sum, &[], vector("some_metric")),
                aggregate(
                    AggregationOperation::Sum,
                    &["cluster"],
                    vector("some_other_metric"),
                ),
            ),
            Some(BinaryExpressionHints {
                include: vec![],
                exclude: vec![],
            }),
            1,
            1,
        ),
        (
            "binary expression with no selectors",
            binary(
                PlanNode::function(Function::VECTOR, vec![PlanNode::number(1.0)]),
                PlanNode::function(Function::VECTOR, vec![PlanNode::number(0.0)]),
            ),
            None,
            0,
            0,
        ),
        (
            "binary expression with logical or",
            {
                let mut b = binary(vector("some_metric"), vector("some_other_metric"));
                if let PlanNode::BinaryExpression(inner) = &mut b {
                    inner.op = BinaryOperation::Lor;
                }
                b
            },
            None,
            1,
            0,
        ),
        (
            "binary expression with fill values",
            {
                let mut b = binary(vector("some_metric"), vector("some_other_metric"));
                if let PlanNode::BinaryExpression(inner) = &mut b {
                    if let Some(matching) = inner.vector_matching.as_mut() {
                        matching.fill_values.lhs_set = true;
                    }
                }
                b
            },
            None,
            1,
            0,
        ),
    ];

    for (name, node, expected_hints, expected_attempts, expected_modified) in cases {
        let mut pass = NarrowSelectorsOptimizationPass::new();
        let plan = pass.apply(plan_with(node), QueryPlanVersion::V21).unwrap();
        assert_eq!(expected_attempts, pass.attempts, "{name} attempts");
        assert_eq!(expected_modified, pass.modified, "{name} modified");
        assert_eq!(
            expected_hints.as_ref(),
            binary_hints(&plan.root),
            "{name} hints"
        );
    }

    let created = created_labels(&PlanNode::function(
        Function::LABEL_REPLACE,
        vec![vector("foo"), PlanNode::string("dst")],
    ));
    assert!(created.contains("dst"));
    assert_eq!(
        vec!["cluster".to_string()],
        filter_labels_for_default_matching(
            &[METRIC_NAME_LABEL.to_string(), "cluster".to_string()],
            &created
        )
    );
    assert_eq!(
        vec!["region".to_string()],
        include_from_lhs(
            &aggregate(AggregationOperation::Sum, &["region"], vector("foo")),
            &Default::default()
        )
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/skip_histogram_decoding_test.go::TestSkipHistogramDecodingOptimizationPass
#[test]
fn test_skip_histogram_decoding_optimization_pass() {
    let mut root = PlanNode::FunctionCall(FunctionCall {
        function: Function::HISTOGRAM_SUM,
        args: vec![PlanNode::MatrixSelector(MatrixSelector {
            matchers: vec![matcher(METRIC_NAME_LABEL, "foo")],
            timestamp_ms: None,
            offset_ms: 0,
            range_ms: 300_000,
            skip_histogram_buckets: false,
            anchored: false,
            smoothed: false,
            counter_aware: false,
            anchored_resets_changes: false,
            subsets: Vec::new(),
        })],
    });
    let mut pass = SkipHistogramDecodingOptimizationPass::new();
    let plan = pass
        .apply(plan_with(root.clone()), QueryPlanVersion::V21)
        .unwrap();
    match &plan.root {
        PlanNode::FunctionCall(f) => match &f.args[0] {
            PlanNode::MatrixSelector(m) => assert!(m.skip_histogram_buckets),
            _ => panic!("expected matrix selector"),
        },
        _ => panic!("expected function call"),
    }

    root = PlanNode::FunctionCall(FunctionCall {
        function: Function::HISTOGRAM_QUANTILE,
        args: vec![
            PlanNode::number(0.9),
            PlanNode::MatrixSelector(MatrixSelector {
                matchers: vec![matcher(METRIC_NAME_LABEL, "foo")],
                timestamp_ms: None,
                offset_ms: 0,
                range_ms: 300_000,
                skip_histogram_buckets: true,
                anchored: false,
                smoothed: false,
                counter_aware: false,
                anchored_resets_changes: false,
                subsets: Vec::new(),
            }),
        ],
    });
    let plan = pass.apply(plan_with(root), QueryPlanVersion::V21).unwrap();
    match &plan.root {
        PlanNode::FunctionCall(f) => match &f.args[1] {
            PlanNode::MatrixSelector(m) => assert!(!m.skip_histogram_buckets),
            _ => panic!("expected matrix selector"),
        },
        _ => panic!("expected function call"),
    }

    for function in [
        Function::RATE,
        Function::SUM_OVER_TIME,
        Function::AVG_OVER_TIME,
        Function::LABEL_REPLACE,
        Function::INFO,
        Function::SHARDING_CONCAT,
    ] {
        assert!(is_histogram_stats_safe_function(function), "{function:?}");
    }
    assert!(!is_histogram_stats_safe_function(
        Function::HISTOGRAM_QUANTILE
    ));
    assert!(can_skip_histogram_buckets_below(
        &aggregate(AggregationOperation::Sum, &[], vector("foo")),
        true
    ));
    assert!(!can_skip_histogram_buckets_below(
        &aggregate(AggregationOperation::CountValues, &[], vector("foo")),
        true
    ));
}

// Upstream: pkg/streamingpromql/optimize/plan/eliminate_deduplicate_and_merge_test.go::TestEliminateDeduplicateAndMergeOptimizationPassPlan
#[test]
fn test_eliminate_deduplicate_and_merge_optimization_pass_plan() {
    let exact = |node: PlanNode| dedup(node);
    let mut pass = EliminateDeduplicateAndMergeOptimizationPass::new();
    let plan = pass
        .apply(plan_with(exact(vector("foo"))), QueryPlanVersion::V21)
        .unwrap();
    assert!(matches!(plan.root, PlanNode::VectorSelector(_)));

    let mut pass = EliminateDeduplicateAndMergeOptimizationPass::new();
    let plan = pass
        .apply(
            plan_with(exact(PlanNode::BinaryExpression(BinaryExpression {
                op: BinaryOperation::Lor,
                lhs: Box::new(vector("foo")),
                rhs: Box::new(vector("bar")),
                vector_matching: None,
                hints: None,
            }))),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(matches!(plan.root, PlanNode::DeduplicateAndMerge(_)));
    assert!(has_exact_name_matcher(&[matcher(METRIC_NAME_LABEL, "foo")]));
    assert!(!has_exact_name_matcher(&[regex_matcher(
        METRIC_NAME_LABEL,
        "foo"
    )]));
}

// Upstream: pkg/streamingpromql/optimize/plan/eliminate_deduplicate_and_merge_test.go::TestEliminateDeduplicateAndMergeOptimizationPassCorrectness
#[test]
fn test_eliminate_deduplicate_and_merge_optimization_pass_correctness() {
    assert!(can_eliminate(&vector("foo")).unwrap());
    assert!(
        !can_eliminate(&PlanNode::vector_selector(vec![regex_matcher(
            METRIC_NAME_LABEL,
            "foo"
        )]))
        .unwrap()
    );
    assert!(can_eliminate(&aggregate(AggregationOperation::Sum, &[], vector("foo"))).unwrap());
    assert!(can_eliminate_delayed(&PlanNode::BinaryExpression(
        BinaryExpression {
            op: BinaryOperation::Add,
            lhs: Box::new(vector("foo")),
            rhs: Box::new(vector("bar")),
            vector_matching: None,
            hints: None,
        }
    )));
    assert!(!can_eliminate_delayed(&PlanNode::BinaryExpression(
        BinaryExpression {
            op: BinaryOperation::Lor,
            lhs: Box::new(vector("foo")),
            rhs: Box::new(vector("bar")),
            vector_matching: None,
            hints: None,
        }
    )));
}

// Upstream: pkg/streamingpromql/optimize/plan/eliminate_deduplicate_and_merge_test.go::TestEliminateDeduplicateAndMergeOptimizationWithDelayedNameRemovalDisabled
#[test]
fn test_eliminate_deduplicate_and_merge_optimization_with_delayed_name_removal_disabled() {
    let mut pass = EliminateDeduplicateAndMergeOptimizationPass::new();
    let params = QueryParameters {
        enable_delayed_name_removal: false,
        ..Default::default()
    };
    let plan = QueryPlan::new(
        dedup(PlanNode::DropName(DropName {
            inner: Box::new(PlanNode::function(Function::ABS, vec![vector("foo")])),
        })),
        params,
    );
    let plan = pass.apply(plan, QueryPlanVersion::V21).unwrap();
    assert!(matches!(plan.root, PlanNode::DeduplicateAndMerge(_)));

    let params = QueryParameters {
        enable_delayed_name_removal: true,
        ..Default::default()
    };
    let plan = QueryPlan::new(
        dedup(PlanNode::function(
            Function::LABEL_JOIN,
            vec![vector("foo"), PlanNode::string("dst")],
        )),
        params,
    );
    let plan = pass.apply(plan, QueryPlanVersion::V21).unwrap();
    assert!(matches!(plan.root, PlanNode::DeduplicateAndMerge(_)));
}

// Upstream: pkg/streamingpromql/optimize/plan/remove_statically_empty_expressions_test.go::TestRemoveStaticallyEmptyExpressionsOptimizationPass
#[test]
fn test_remove_statically_empty_expressions_optimization_pass() {
    let mut pass = RemoveStaticallyEmptyExpressionsOptimizationPass::new();
    let plan = pass
        .apply(
            plan_with(aggregate(
                AggregationOperation::Sum,
                &[],
                PlanNode::VectorSelector(VectorSelector {
                    matchers: vec![matcher("a", "1"), matcher("a", "2")],
                    timestamp_ms: None,
                    offset_ms: 0,
                    skip_histogram_buckets: false,
                    return_sample_timestamps: false,
                    return_sample_timestamps_preserve_histograms: false,
                    smoothed: false,
                    subsets: Vec::new(),
                }),
            )),
            QueryPlanVersion::V10,
        )
        .unwrap();
    assert!(matches!(plan.root, PlanNode::NoOp(_)));

    let mut pass = RemoveStaticallyEmptyExpressionsOptimizationPass::new();
    let plan = pass
        .apply(
            plan_with(dedup(PlanNode::BinaryExpression(BinaryExpression {
                op: BinaryOperation::Lor,
                lhs: Box::new(noop(false)),
                rhs: Box::new(vector("bar")),
                vector_matching: None,
                hints: None,
            }))),
            QueryPlanVersion::V10,
        )
        .unwrap();
    assert!(matches!(plan.root, PlanNode::VectorSelector(_)));
}

// Upstream: pkg/streamingpromql/optimize/plan/remove_statically_empty_expressions_test.go::TestRemoveStaticallyEmptyExpressions_AdaptiveMetrics
#[test]
fn test_remove_statically_empty_expressions_adaptive_metrics() {
    let adaptive = PlanNode::function(
        Function::ADAPTIVE_METRICS_RESERVED_1,
        vec![PlanNode::function(Function::TIMESTAMP, vec![vector("foo")])],
    );
    assert!(
        matches!(unwrap(&adaptive), PlanNode::FunctionCall(f) if f.function == Function::TIMESTAMP)
    );
    assert!(is_always_empty_selector(&adaptive).is_none());
    assert!(find_timestamp_call(&PlanNode::function(
        Function::TIMESTAMP,
        vec![vector("foo")]
    ))
    .is_some());
}

// Upstream: pkg/streamingpromql/optimize/plan/remove_statically_empty_expressions_test.go::TestRemoveStaticallyEmptyExpressions_DoesNotCollapseFilledBinop
#[test]
fn test_remove_statically_empty_expressions_does_not_collapse_filled_binop() {
    let filled = PlanNode::BinaryExpression(BinaryExpression {
        op: BinaryOperation::Add,
        lhs: Box::new(noop(false)),
        rhs: Box::new(vector("bar")),
        vector_matching: Some(VectorMatching {
            fill_values: VectorMatchFillValues {
                lhs_set: true,
                lhs: 0,
                rhs_set: false,
                rhs: 0,
            },
            ..Default::default()
        }),
        hints: None,
    });
    let params = QueryParameters::default();
    assert!(!is_always_empty(&filled, &params).unwrap());
}

// Upstream: pkg/streamingpromql/optimize/plan/remove_statically_empty_expressions_test.go::TestRemoveStaticallyEmptyExpressions_IsAlwaysEmptyFunctionCall_AllKnownFunctionsHandled
#[test]
fn test_remove_statically_empty_expressions_is_always_empty_function_call_all_known_functions_handled(
) {
    let all = [
        Function::ABS,
        Function::ABSENT,
        Function::ABSENT_OVER_TIME,
        Function::ACOS,
        Function::ACOSH,
        Function::ADAPTIVE_METRICS_RESERVED_1,
        Function::ADAPTIVE_METRICS_RESERVED_2,
        Function::ASIN,
        Function::ASINH,
        Function::ATAN,
        Function::ATANH,
        Function::AVG_OVER_TIME,
        Function::CEIL,
        Function::CHANGES,
        Function::CLAMP,
        Function::CLAMP_MAX,
        Function::CLAMP_MIN,
        Function::COS,
        Function::COSH,
        Function::COUNT_OVER_TIME,
        Function::DAYS_IN_MONTH,
        Function::DAY_OF_MONTH,
        Function::DAY_OF_WEEK,
        Function::DAY_OF_YEAR,
        Function::DEG,
        Function::DELTA,
        Function::DERIV,
        Function::DOUBLE_EXPONENTIAL_SMOOTHING,
        Function::EXP,
        Function::FIRST_OVER_TIME,
        Function::FLOOR,
        Function::HISTOGRAM_AVG,
        Function::HISTOGRAM_COUNT,
        Function::HISTOGRAM_FRACTION,
        Function::HISTOGRAM_QUANTILE,
        Function::HISTOGRAM_QUANTILES,
        Function::HISTOGRAM_STDDEV,
        Function::HISTOGRAM_STDVAR,
        Function::HISTOGRAM_SUM,
        Function::HOUR,
        Function::IDELTA,
        Function::INCREASE,
        Function::INFO,
        Function::IRATE,
        Function::LABEL_JOIN,
        Function::LABEL_REPLACE,
        Function::LAST_OVER_TIME,
        Function::LN,
        Function::LOG10,
        Function::LOG2,
        Function::MAD_OVER_TIME,
        Function::MAX_OF,
        Function::MAX_OVER_TIME,
        Function::MINUTE,
        Function::MIN_OF,
        Function::MIN_OVER_TIME,
        Function::MONTH,
        Function::PI,
        Function::PREDICT_LINEAR,
        Function::PRESENT_OVER_TIME,
        Function::QUANTILE_OVER_TIME,
        Function::RAD,
        Function::RATE,
        Function::RESETS,
        Function::ROUND,
        Function::SCALAR,
        Function::SGN,
        Function::SHARDING_AVG,
        Function::SHARDING_CONCAT,
        Function::SIN,
        Function::SINH,
        Function::SORT,
        Function::SORT_BY_LABEL,
        Function::SORT_BY_LABEL_DESC,
        Function::SORT_DESC,
        Function::SQRT,
        Function::STDDEV_OVER_TIME,
        Function::STDVAR_OVER_TIME,
        Function::SUM_OVER_TIME,
        Function::TAN,
        Function::TANH,
        Function::TIME,
        Function::TIMESTAMP,
        Function::TS_OF_FIRST_OVER_TIME,
        Function::TS_OF_LAST_OVER_TIME,
        Function::TS_OF_MAX_OVER_TIME,
        Function::TS_OF_MIN_OVER_TIME,
        Function::VECTOR,
        Function::YEAR,
    ];
    let params = QueryParameters::default();
    for function in all {
        let args = match function {
            Function::HISTOGRAM_QUANTILE | Function::QUANTILE_OVER_TIME => {
                vec![PlanNode::number(0.5), vector("foo")]
            }
            Function::HISTOGRAM_FRACTION => {
                vec![PlanNode::number(0.5), PlanNode::number(0.9), vector("foo")]
            }
            Function::HISTOGRAM_QUANTILES => {
                vec![
                    PlanNode::string("quantile"),
                    PlanNode::number(0.5),
                    vector("foo"),
                ]
            }
            _ => vec![vector("foo")],
        };
        let node = PlanNode::function(function, args);
        let _ = is_always_empty(&node, &params).unwrap();
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/remove_statically_empty_expressions_test.go::TestRemoveStaticallyEmptyExpressions_IsAlwaysEmptyFunctionCall_UnknownFunctionsHandled
#[test]
fn test_remove_statically_empty_expressions_is_always_empty_function_call_unknown_functions_handled(
) {
    let params = QueryParameters::default();
    let err = is_always_empty(
        &PlanNode::function(Function::UNKNOWN, vec![vector("foo")]),
        &params,
    )
    .unwrap_err();
    assert!(err.contains("unknown function"));
}

// Upstream: pkg/streamingpromql/optimize/plan/remove_statically_empty_expressions_test.go::TestRemoveStaticallyEmptyExpressions_Toggles_EndToEnd
#[test]
fn test_remove_statically_empty_expressions_toggles_end_to_end() {
    let toggle = |value: f64| {
        PlanNode::BinaryExpression(BinaryExpression {
            op: BinaryOperation::Eqlc,
            lhs: Box::new(PlanNode::function(
                Function::VECTOR,
                vec![PlanNode::number(0.0)],
            )),
            rhs: Box::new(PlanNode::number(value)),
            vector_matching: None,
            hints: None,
        })
    };
    assert_eq!(
        (false, true),
        constant_vector_comparison_empty(&toggle(0.0))
    );
    assert_eq!((true, true), constant_vector_comparison_empty(&toggle(1.0)));
    let mut pass = RemoveStaticallyEmptyExpressionsOptimizationPass::new();
    let node = PlanNode::BinaryExpression(BinaryExpression {
        op: BinaryOperation::Land,
        lhs: Box::new(vector("foo")),
        rhs: Box::new(toggle(0.0)),
        vector_matching: Some(VectorMatching {
            on: true,
            matching_labels: Vec::new(),
            ..Default::default()
        }),
        hints: None,
    });
    let plan = pass.apply(plan_with(node), QueryPlanVersion::V10).unwrap();
    assert!(matches!(plan.root, PlanNode::VectorSelector(_)));
    assert!(simplify(&PlanNode::BinaryExpression(BinaryExpression {
        op: BinaryOperation::Lunless,
        lhs: Box::new(vector("foo")),
        rhs: Box::new(noop(false)),
        vector_matching: None,
        hints: None,
    }))
    .is_some());
    assert!(has_conflicting_equals_matchers(&[
        matcher("a", "1"),
        matcher("a", "2")
    ]));
    assert_eq!(
        InspectSelectorsResult {
            has_selectors: true,
            is_rewritten_by_middleware: false,
        },
        inspect::inspect_selectors(&vector("foo"))
    );
    assert!(should_skip_child(
        &PlanNode::function(Function::INFO, vec![vector("foo"), vector("bar")]),
        1
    ));
    let group = SharedSelectorGroup::default();
    assert!(is_safe_to_apply_filtering_after(
        &PlanNode::function(Function::RATE, vec![vector("foo")]),
        &group,
        false
    )
    .unwrap());
    let _ = PlanNode::Subquery(Subquery {
        inner: Box::new(vector("foo")),
        range_ms: 1,
        offset_ms: 0,
        timestamp_ms: None,
        step_ms: 1,
    });
}

// Upstream: pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/optimization_pass_test.go::TestIsSafeToApplyFilteringAfter
#[test]
fn test_is_safe_to_apply_filtering_after() {
    let group = SharedSelectorGroup::default();
    assert!(is_safe_to_apply_filtering_after(
        &PlanNode::Subquery(Subquery {
            inner: Box::new(vector("foo")),
            range_ms: 1,
            offset_ms: 0,
            timestamp_ms: None,
            step_ms: 1,
        }),
        &group,
        false
    )
    .unwrap());
}
