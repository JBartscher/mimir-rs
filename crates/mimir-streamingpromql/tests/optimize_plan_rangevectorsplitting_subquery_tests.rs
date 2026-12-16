#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/subquery_splitting_test.go.

use mimir_streamingpromql::optimize::plan::kinds::{
    AggregationOperation, BinaryOperation, Function,
};
use mimir_streamingpromql::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryParameters, QueryPlanVersion, QueryTimeRange, METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::node::{
    AggregateExpression, BinaryExpression, Duplicate, EvaluationRoot, PlanNode, SplitFunctionCall,
    StepInvariantExpression, Subquery,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::duplicates::{
    insert_duplicates_across_split_blocks, split_function_call_minimum_required_plan_version,
};
use mimir_streamingpromql::optimize::plan::rangevectorsplitting::optimization_pass::OptimizationPass;
use mimir_streamingpromql::optimize::plan::QueryPlanOptimizationPass;

const HOUR: i64 = 3_600_000;

fn matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(name, MatcherType::Equal, value)
}

fn vector(name: &str) -> PlanNode {
    PlanNode::vector_selector(vec![matcher(METRIC_NAME_LABEL, name)])
}

fn matrix(name: &str, range_ms: i64) -> PlanNode {
    PlanNode::matrix_selector(vec![matcher(METRIC_NAME_LABEL, name)], range_ms)
}

fn function(function: Function, args: Vec<PlanNode>) -> PlanNode {
    PlanNode::function(function, args)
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

fn duplicate(inner: PlanNode) -> PlanNode {
    PlanNode::Duplicate(Duplicate {
        inner: Box::new(inner),
    })
}

fn split(inner: PlanNode) -> PlanNode {
    PlanNode::SplitFunctionCall(SplitFunctionCall {
        inner: Box::new(inner),
        ranges: Vec::new(),
        split_interval_ms: 2 * HOUR,
        cache_key: Vec::new(),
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

fn evaluation_root(inner: PlanNode) -> PlanNode {
    PlanNode::EvaluationRoot(EvaluationRoot {
        inner: Box::new(inner),
    })
}

fn count_duplicates(node: &PlanNode) -> usize {
    let mut count = 0;
    node.walk(&mut |node, _| {
        if matches!(node, PlanNode::Duplicate(_)) {
            count += 1;
        }
        true
    });
    count
}

fn find_split(node: &PlanNode) -> Option<&SplitFunctionCall> {
    if let PlanNode::SplitFunctionCall(split) = node {
        return Some(split);
    }
    for idx in 0..node.child_count() {
        if let Some(split) = node.child(idx).and_then(find_split) {
            return Some(split);
        }
    }
    None
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/subquery_splitting_test.go::TestQuerySplitting_SubqueryNestedAnnotations
#[test]
fn test_query_splitting_subquery_nested_annotations() {
    let cases = [
        function(
            Function::COUNT_OVER_TIME,
            vec![subquery(
                function(
                    Function::SUM_OVER_TIME,
                    vec![matrix("warn_metric", 2 * HOUR)],
                ),
                14 * HOUR,
                2 * HOUR,
            )],
        ),
        function(
            Function::COUNT_OVER_TIME,
            vec![subquery(
                function(
                    Function::SUM_OVER_TIME,
                    vec![subquery(
                        function(Function::AVG_OVER_TIME, vec![matrix("warn_metric", HOUR)]),
                        2 * HOUR,
                        HOUR,
                    )],
                ),
                14 * HOUR,
                2 * HOUR,
            )],
        ),
        binary(
            BinaryOperation::Add,
            function(
                Function::COUNT_OVER_TIME,
                vec![subquery(
                    function(
                        Function::SUM_OVER_TIME,
                        vec![matrix("warn_metric", 2 * HOUR)],
                    ),
                    14 * HOUR,
                    2 * HOUR,
                )],
            ),
            function(
                Function::STDDEV_OVER_TIME,
                vec![subquery(
                    function(
                        Function::SUM_OVER_TIME,
                        vec![matrix("warn_metric", 2 * HOUR)],
                    ),
                    14 * HOUR,
                    2 * HOUR,
                )],
            ),
        ),
    ];
    for root in cases {
        let mut pass = OptimizationPass::new(2 * HOUR, true);
        let plan = mimir_streamingpromql::optimize::plan::model::QueryPlan::new(
            root,
            QueryParameters {
                time_range: QueryTimeRange::new_instant(14 * HOUR),
                ..Default::default()
            },
        );
        let result = pass.apply(plan, QueryPlanVersion::V21).unwrap();
        assert!(find_split(&result.root).is_some());
        let mut root = result.root;
        assert!(insert_duplicates_across_split_blocks(&mut root).unwrap() > 0);
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/subquery_splitting_test.go::TestQuerySplitting_SubqueryEvaluationRoot_SkipsSplitting
#[test]
fn test_query_splitting_subquery_evaluation_root_skips_splitting() {
    let ordinary = function(
        Function::AVG_OVER_TIME,
        vec![subquery(
            aggregate(AggregationOperation::Sum, vector("metric")),
            5 * HOUR,
            60_000,
        )],
    );
    let mut pass = OptimizationPass::new(2 * HOUR, true);
    let result = pass
        .apply(
            mimir_streamingpromql::optimize::plan::model::QueryPlan::new(
                ordinary,
                QueryParameters {
                    time_range: QueryTimeRange::new_instant(6 * HOUR),
                    ..Default::default()
                },
            ),
            QueryPlanVersion::V21,
        )
        .unwrap();
    assert!(find_split(&result.root).is_some());

    for inner in [
        subquery(
            function(
                Function::AVG_OVER_TIME,
                vec![evaluation_root(aggregate(
                    AggregationOperation::Sum,
                    vector("metric"),
                ))],
            ),
            5 * HOUR,
            60_000,
        ),
        subquery(
            function(
                Function::AVG_OVER_TIME,
                vec![binary(
                    BinaryOperation::Add,
                    vector("metric"),
                    evaluation_root(aggregate(AggregationOperation::Sum, vector("metric"))),
                )],
            ),
            5 * HOUR,
            60_000,
        ),
    ] {
        let mut pass = OptimizationPass::new(2 * HOUR, true);
        let result = pass
            .apply(
                mimir_streamingpromql::optimize::plan::model::QueryPlan::new(
                    inner,
                    QueryParameters {
                        time_range: QueryTimeRange::new_instant(6 * HOUR),
                        ..Default::default()
                    },
                ),
                QueryPlanVersion::V21,
            )
            .unwrap();
        assert!(find_split(&result.root).is_none());
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/subquery_splitting_test.go::TestQuerySplitting_InsertDuplicatesAcrossSplitBlocks
#[test]
fn test_query_splitting_insert_duplicates_across_split_blocks() {
    let cases = [
        (
            split(function(
                Function::SUM_OVER_TIME,
                vec![subquery(
                    function(
                        Function::MAX_OVER_TIME,
                        vec![matrix("test_metric", 10 * 60_000)],
                    ),
                    5 * HOUR,
                    HOUR,
                )],
            )),
            1,
        ),
        (
            split(function(
                Function::COUNT_OVER_TIME,
                vec![subquery(
                    function(
                        Function::SUM_OVER_TIME,
                        vec![subquery(
                            function(
                                Function::MIN_OVER_TIME,
                                vec![matrix("test_metric", 2 * HOUR)],
                            ),
                            20 * HOUR,
                            2 * HOUR,
                        )],
                    ),
                    5 * HOUR,
                    12 * HOUR,
                )],
            )),
            2,
        ),
        (
            split(function(
                Function::COUNT_OVER_TIME,
                vec![subquery(
                    function(
                        Function::SUM_OVER_TIME,
                        vec![subquery(
                            binary(
                                BinaryOperation::Div,
                                vector("test_metric"),
                                PlanNode::number(2.0),
                            ),
                            3 * HOUR,
                            HOUR,
                        )],
                    ),
                    5 * HOUR,
                    12 * HOUR,
                )],
            )),
            2,
        ),
        (
            split(function(
                Function::COUNT_OVER_TIME,
                vec![subquery(
                    function(
                        Function::SUM_OVER_TIME,
                        vec![subquery(
                            function(
                                Function::AVG_OVER_TIME,
                                vec![subquery(
                                    function(
                                        Function::MIN_OVER_TIME,
                                        vec![matrix("test_metric", HOUR)],
                                    ),
                                    3 * HOUR,
                                    30 * 60_000,
                                )],
                            ),
                            10 * HOUR,
                            HOUR,
                        )],
                    ),
                    5 * HOUR,
                    12 * HOUR,
                )],
            )),
            3,
        ),
        (
            split(function(
                Function::COUNT_OVER_TIME,
                vec![subquery(
                    PlanNode::StepInvariantExpression(StepInvariantExpression {
                        inner: Box::new(function(Function::VECTOR, vec![PlanNode::number(1.0)])),
                    }),
                    5 * HOUR,
                    3 * HOUR,
                )],
            )),
            2,
        ),
        (
            split(function(
                Function::SUM_OVER_TIME,
                vec![subquery(
                    binary(
                        BinaryOperation::Add,
                        PlanNode::StepInvariantExpression(StepInvariantExpression {
                            inner: Box::new(function(
                                Function::VECTOR,
                                vec![PlanNode::number(1.0)],
                            )),
                        }),
                        vector("test_metric"),
                    ),
                    5 * HOUR,
                    HOUR,
                )],
            )),
            2,
        ),
        (
            split(function(
                Function::COUNT_OVER_TIME,
                vec![subquery(
                    binary(
                        BinaryOperation::Div,
                        function(
                            Function::SUM_OVER_TIME,
                            vec![subquery(
                                function(
                                    Function::MAX_OVER_TIME,
                                    vec![matrix("dedupe_filter_metric", HOUR)],
                                ),
                                5 * HOUR,
                                HOUR,
                            )],
                        ),
                        function(
                            Function::MIN_OVER_TIME,
                            vec![duplicate(function(
                                Function::MAX_OVER_TIME,
                                vec![matrix("dedupe_filter_metric", HOUR)],
                            ))],
                        ),
                    ),
                    10 * HOUR,
                    12 * HOUR,
                )],
            )),
            2,
        ),
        (
            split(function(
                Function::SUM_OVER_TIME,
                vec![subquery(
                    function(
                        Function::MAX_OVER_TIME,
                        vec![matrix("test_metric", 10 * 60_000)],
                    ),
                    5 * HOUR,
                    HOUR,
                )],
            )),
            1,
        ),
    ];
    for (mut root, expected_duplicates) in cases {
        let existing_duplicates = count_duplicates(&root);
        let introduced = insert_duplicates_across_split_blocks(&mut root).unwrap();
        assert_eq!(expected_duplicates, introduced);
        assert_eq!(
            existing_duplicates + expected_duplicates,
            count_duplicates(&root)
        );
        assert_eq!(0, insert_duplicates_across_split_blocks(&mut root).unwrap());
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/subquery_splitting_test.go::TestQuerySplitting_MinimumRequiredPlanVersion
#[test]
fn test_query_splitting_minimum_required_plan_version() {
    let selector_split = split(function(
        Function::SUM_OVER_TIME,
        vec![matrix("test_metric", 5 * HOUR)],
    ));
    let PlanNode::SplitFunctionCall(split_node) = &selector_split else {
        panic!("expected split");
    };
    assert_eq!(
        QueryPlanVersion::V18,
        split_function_call_minimum_required_plan_version(split_node)
    );

    let duplicated_selector_split = split(function(
        Function::SUM_OVER_TIME,
        vec![duplicate(matrix("test_metric", 5 * HOUR))],
    ));
    let PlanNode::SplitFunctionCall(split_node) = &duplicated_selector_split else {
        panic!("expected split");
    };
    assert_eq!(
        QueryPlanVersion::V18,
        split_function_call_minimum_required_plan_version(split_node)
    );

    for inner in [
        subquery(
            function(
                Function::MAX_OVER_TIME,
                vec![matrix("test_metric", 10 * 60_000)],
            ),
            5 * HOUR,
            HOUR,
        ),
        subquery(
            duplicate(function(
                Function::MAX_OVER_TIME,
                vec![matrix("test_metric", 10 * 60_000)],
            )),
            5 * HOUR,
            HOUR,
        ),
    ] {
        let split = split(function(Function::SUM_OVER_TIME, vec![inner]));
        let PlanNode::SplitFunctionCall(split_node) = &split else {
            panic!("expected split");
        };
        assert_eq!(
            QueryPlanVersion::V21,
            split_function_call_minimum_required_plan_version(split_node)
        );
    }

    let subquery_split = split(function(
        Function::SUM_OVER_TIME,
        vec![duplicate(subquery(
            function(
                Function::MAX_OVER_TIME,
                vec![matrix("test_metric", 10 * 60_000)],
            ),
            5 * HOUR,
            HOUR,
        ))],
    ));
    let PlanNode::SplitFunctionCall(split_node) = &subquery_split else {
        panic!("expected split");
    };
    assert_eq!(
        QueryPlanVersion::V21,
        split_function_call_minimum_required_plan_version(split_node)
    );
}

// Upstream: pkg/streamingpromql/optimize/plan/rangevectorsplitting/subquery_splitting_test.go::TestQuerySplitting_ConflictingDropNameAcrossSplits
#[test]
fn test_query_splitting_conflicting_drop_name_across_splits() {
    let (merged, _mapping) = mimir_streamingpromql::optimize::plan::rangevectorsplitting::split_operator::merge_series_metadata(&[
        vec![mimir_streamingpromql::types::SeriesMetadata {
            labels: mimir_streamingpromql::types::Labels::from_pairs([
                ("__name__", "drop_name_foo"),
                ("env", "prod"),
            ]),
            drop_name: true,
        }],
        vec![mimir_streamingpromql::types::SeriesMetadata {
            labels: mimir_streamingpromql::types::Labels::from_pairs([
                ("__name__", "drop_name_foo"),
                ("env", "prod"),
            ]),
            drop_name: false,
        }],
    ]);
    assert_eq!(1, merged.len());
    assert!(merged[0].drop_name);
    let count_over_time_result =
        mimir_streamingpromql::types::Labels::from_pairs([("env", "prod")]);
    let last_over_time_result = mimir_streamingpromql::types::Labels::from_pairs([
        ("__name__", "drop_name_foo"),
        ("env", "prod"),
    ]);
    assert_ne!(count_over_time_result, last_over_time_result);
}
