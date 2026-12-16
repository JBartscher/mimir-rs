#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/multiaggregation.

use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::operators::aggregations::Aggregator;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::optimize::plan::kinds::{AggregationOperation, BinaryOperation};
use mimir_streamingpromql::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryParameters, QueryPlan, QueryPlanVersion, METRIC_NAME_LABEL,
};
use mimir_streamingpromql::optimize::plan::multiaggregation::{
    is_supported_aggregation_operation, MultiAggregatorGroupEvaluator, OptimizationPass,
};
use mimir_streamingpromql::optimize::plan::node::{
    AggregateExpression, BinaryExpression, Duplicate, DuplicateFilter, PlanNode, VectorSelector,
};
use mimir_streamingpromql::optimize::plan::QueryPlanOptimizationPass;
use mimir_streamingpromql::types::data::{InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use mimir_streamingpromql::types::pool::{
    put_fpoint_slice, put_hpoint_slice, put_series_metadata_slice, LabelsMemoryAccounting,
};
use mimir_streamingpromql::types::{Annotations, FPoint, Labels, OperatorEvaluationStats};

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

fn duplicate(inner: PlanNode) -> PlanNode {
    PlanNode::Duplicate(Duplicate {
        inner: Box::new(inner),
    })
}

fn duplicate_filter(inner: PlanNode, filters: Vec<LabelMatcher>, subset_index: i64) -> PlanNode {
    PlanNode::DuplicateFilter(DuplicateFilter {
        inner: Box::new(inner),
        filters,
        subset_index,
    })
}

fn aggregate(op: AggregationOperation, grouping: &[&str], inner: PlanNode) -> PlanNode {
    PlanNode::AggregateExpression(AggregateExpression {
        op,
        grouping: grouping.iter().map(|g| (*g).to_string()).collect(),
        without: false,
        param: None,
        inner: Box::new(inner),
    })
}

fn aggregate_with_param(op: AggregationOperation, param: PlanNode, inner: PlanNode) -> PlanNode {
    PlanNode::AggregateExpression(AggregateExpression {
        op,
        grouping: Vec::new(),
        without: false,
        param: Some(Box::new(param)),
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

fn plan(root: PlanNode) -> QueryPlan {
    QueryPlan::new(root, QueryParameters::default())
}

fn apply(root: PlanNode, version: QueryPlanVersion) -> (QueryPlan, OptimizationPass) {
    let mut pass = OptimizationPass::new();
    let result = pass.apply(plan(root), version).unwrap();
    (result, pass)
}

fn assert_counts(pass: &OptimizationPass, aggregations: u64, examined: u64, replaced: u64) {
    assert_eq!(aggregations, pass.aggregation_nodes_replaced);
    assert_eq!(examined, pass.duplicate_nodes_examined);
    assert_eq!(replaced, pass.duplicate_nodes_replaced);
}

fn count_node(root: &PlanNode, predicate: &impl Fn(&PlanNode) -> bool) -> usize {
    let mut count = 0;
    root.walk(&mut |node, _| {
        if predicate(node) {
            count += 1;
        }
        true
    });
    count
}

fn is_instance(node: &PlanNode) -> bool {
    matches!(node, PlanNode::MultiAggregationInstance(_))
}

fn unique_groups(root: &PlanNode) -> usize {
    let mut groups: Vec<PlanNode> = Vec::new();
    root.walk(&mut |node, _| {
        if let PlanNode::MultiAggregationGroup(group) = node {
            if !groups
                .iter()
                .any(|existing| existing == group.inner.as_ref())
            {
                groups.push(group.inner.as_ref().clone());
            }
        }
        true
    });
    groups.len()
}

// Upstream: pkg/streamingpromql/optimize/plan/multiaggregation/optimization_pass_test.go::TestOptimizationPass
#[test]
fn test_optimization_pass() {
    let foo = vector("foo");
    let bar = vector("bar");

    let (result, pass) = apply(
        aggregate(AggregationOperation::Max, &[], foo.clone()),
        QueryPlanVersion::V21,
    );
    assert!(matches!(result.root, PlanNode::AggregateExpression(_)));
    assert_counts(&pass, 0, 0, 0);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            aggregate(AggregationOperation::Max, &[], duplicate(foo.clone())),
            aggregate(AggregationOperation::Min, &[], duplicate(foo.clone())),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_eq!(1, unique_groups(&result.root));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            aggregate(AggregationOperation::Max, &[], duplicate(foo.clone())),
            binary(
                BinaryOperation::Add,
                aggregate(AggregationOperation::Min, &[], duplicate(foo.clone())),
                aggregate(AggregationOperation::Count, &[], bar.clone()),
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            binary(
                BinaryOperation::Add,
                aggregate(AggregationOperation::Max, &["env"], duplicate(foo.clone())),
                aggregate(
                    AggregationOperation::Avg,
                    &["region"],
                    duplicate(foo.clone()),
                ),
            ),
            binary(
                BinaryOperation::Add,
                aggregate(
                    AggregationOperation::Count,
                    &["cluster"],
                    duplicate(foo.clone()),
                ),
                aggregate(AggregationOperation::Count, &[], bar.clone()),
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(3, count_node(&result.root, &is_instance));
    assert_counts(&pass, 3, 1, 1);

    let rate = |inner| {
        PlanNode::function(
            mimir_streamingpromql::optimize::plan::kinds::Function::RATE,
            vec![PlanNode::matrix_selector(
                vec![matcher(METRIC_NAME_LABEL, "foo")],
                300_000,
            )],
        )
        .pipe_duplicate_inner(inner)
    };
    let _ = rate;

    let shared_rate = duplicate(PlanNode::DeduplicateAndMerge(
        mimir_streamingpromql::optimize::plan::node::DeduplicateAndMerge {
            inner: Box::new(PlanNode::function(
                mimir_streamingpromql::optimize::plan::kinds::Function::RATE,
                vec![PlanNode::matrix_selector(
                    vec![matcher(METRIC_NAME_LABEL, "foo")],
                    300_000,
                )],
            )),
        },
    ));
    let (result, pass) = apply(
        binary(
            BinaryOperation::Add,
            binary(
                BinaryOperation::Div,
                aggregate(AggregationOperation::Max, &[], shared_rate.clone()),
                aggregate(AggregationOperation::Min, &[], shared_rate),
            ),
            aggregate(AggregationOperation::Count, &[], bar.clone()),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Add,
            binary(
                BinaryOperation::Div,
                aggregate(AggregationOperation::Max, &[], duplicate(foo.clone())),
                aggregate(AggregationOperation::Min, &[], duplicate(bar.clone())),
            ),
            binary(
                BinaryOperation::Mul,
                aggregate(AggregationOperation::Avg, &[], duplicate(bar.clone())),
                aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone())),
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(4, count_node(&result.root, &is_instance));
    assert_eq!(2, unique_groups(&result.root));
    assert_counts(&pass, 4, 2, 2);

    let plain_foo = duplicate(foo.clone());
    let summed_foo = duplicate(foo.clone());
    let (result, pass) = apply(
        binary(
            BinaryOperation::Add,
            plain_foo.clone(),
            PlanNode::function(
                mimir_streamingpromql::optimize::plan::kinds::Function::ABS,
                vec![plain_foo],
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(0, count_node(&result.root, &is_instance));
    assert_counts(&pass, 0, 1, 0);
    let _ = summed_foo;

    for left_aggregated in [true, false] {
        let lhs = if left_aggregated {
            aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone()))
        } else {
            duplicate(foo.clone())
        };
        let rhs = if left_aggregated {
            duplicate(foo.clone())
        } else {
            aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone()))
        };
        let (result, pass) = apply(
            binary(BinaryOperation::Add, lhs, rhs),
            QueryPlanVersion::V21,
        );
        assert_eq!(0, count_node(&result.root, &is_instance));
        assert_counts(&pass, 0, 1, 0);
    }

    let (result, pass) = apply(
        binary(
            BinaryOperation::Add,
            aggregate_with_param(
                AggregationOperation::Quantile,
                PlanNode::number(0.99),
                duplicate(foo.clone()),
            ),
            aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone())),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert!(matches!(
        &result.root.child(0).unwrap(),
        PlanNode::MultiAggregationInstance(instance) if instance.param.is_some()
    ));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Add,
            aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone())),
            aggregate_with_param(
                AggregationOperation::Quantile,
                PlanNode::number(0.99),
                duplicate(foo.clone()),
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert!(matches!(
        &result.root.child(1).unwrap(),
        PlanNode::MultiAggregationInstance(instance) if instance.param.is_some()
    ));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            binary(
                BinaryOperation::Add,
                duplicate(foo.clone()),
                aggregate(AggregationOperation::Sum, &[], duplicate(bar.clone())),
            ),
            aggregate(AggregationOperation::Count, &[], duplicate(bar.clone())),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            binary(
                BinaryOperation::Add,
                aggregate(AggregationOperation::Limitk, &[], duplicate(foo.clone())),
                aggregate(AggregationOperation::Sum, &[], duplicate(bar.clone())),
            ),
            aggregate(AggregationOperation::Count, &[], duplicate(bar.clone())),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            binary(
                BinaryOperation::Add,
                duplicate(foo.clone()),
                aggregate(AggregationOperation::Sum, &[], duplicate(bar.clone())),
            ),
            binary(
                BinaryOperation::Mul,
                aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone())),
                aggregate(AggregationOperation::Count, &[], duplicate(bar.clone())),
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 2, 1);

    let shared_selector = duplicate(foo.clone());
    let duplicated_sum = duplicate(aggregate(
        AggregationOperation::Sum,
        &[],
        shared_selector.clone(),
    ));
    let count_foo = aggregate(AggregationOperation::Count, &[], foo.clone());
    let (result, pass) = apply(
        binary(
            BinaryOperation::Add,
            binary(BinaryOperation::Add, duplicated_sum.clone(), duplicated_sum),
            count_foo,
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 2, 1);

    let duplicated_sum = duplicate(aggregate(AggregationOperation::Sum, &[], foo.clone()));
    let (result, pass) = apply(
        binary(
            BinaryOperation::Add,
            binary(
                BinaryOperation::Add,
                duplicated_sum.clone(),
                duplicated_sum.clone(),
            ),
            duplicated_sum,
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(0, count_node(&result.root, &is_instance));
    assert_counts(&pass, 0, 1, 0);

    for (left_op, right_op) in [
        (AggregationOperation::Sum, AggregationOperation::Count),
        (AggregationOperation::Min, AggregationOperation::Max),
        (AggregationOperation::Avg, AggregationOperation::Group),
        (AggregationOperation::Stddev, AggregationOperation::Stdvar),
    ] {
        let (result, pass) = apply(
            binary(
                BinaryOperation::Add,
                aggregate(left_op, &[], duplicate(foo.clone())),
                aggregate(right_op, &[], duplicate(foo.clone())),
            ),
            QueryPlanVersion::V21,
        );
        assert_eq!(2, count_node(&result.root, &is_instance));
        assert_counts(&pass, 2, 1, 1);
    }

    let (left_param, right_param) = (0.99, 0.5);
    let (result, pass) = apply(
        binary(
            BinaryOperation::Sub,
            aggregate_with_param(
                AggregationOperation::Quantile,
                PlanNode::number(left_param),
                duplicate(foo.clone()),
            ),
            aggregate_with_param(
                AggregationOperation::Quantile,
                PlanNode::number(right_param),
                duplicate(foo.clone()),
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Add,
            aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone())),
            aggregate_with_param(
                AggregationOperation::Quantile,
                PlanNode::number(0.99),
                duplicate(foo.clone()),
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);

    for op in [
        AggregationOperation::CountValues,
        AggregationOperation::Topk,
        AggregationOperation::Bottomk,
        AggregationOperation::Limitk,
        AggregationOperation::LimitRatio,
    ] {
        let (result, pass) = apply(
            binary(
                BinaryOperation::Add,
                aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone())),
                aggregate(op, &[], duplicate(foo.clone())),
            ),
            QueryPlanVersion::V21,
        );
        assert_eq!(0, count_node(&result.root, &is_instance));
        assert_counts(&pass, 0, 1, 0);
    }

    let success = vec![matcher("status", "success")];
    let errors = vec![matcher("status", "error")];
    let filtered_sum = || {
        aggregate(
            AggregationOperation::Sum,
            &[],
            duplicate_filter(duplicate(foo.clone()), success.clone(), 0),
        )
    };
    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            filtered_sum(),
            aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone())),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);
    if let PlanNode::MultiAggregationInstance(instance) = result.root.child(0).unwrap() {
        assert_eq!(success, instance.filters);
        assert_eq!(0, instance.subset_index);
    } else {
        panic!("expected filtered multi-aggregation instance");
    }

    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            aggregate(
                AggregationOperation::Sum,
                &["region"],
                duplicate_filter(duplicate(foo.clone()), success.clone(), 0),
            ),
            PlanNode::function(
                mimir_streamingpromql::optimize::plan::kinds::Function::SCALAR,
                vec![aggregate(
                    AggregationOperation::Sum,
                    &[],
                    duplicate(foo.clone()),
                )],
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            filtered_sum(),
            aggregate(AggregationOperation::Count, &[], duplicate(foo.clone())),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);

    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            binary(
                BinaryOperation::Div,
                filtered_sum(),
                aggregate(AggregationOperation::Sum, &[], duplicate(foo.clone())),
            ),
            aggregate(
                AggregationOperation::Count,
                &[],
                duplicate_filter(duplicate(foo.clone()), errors, 1),
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(3, count_node(&result.root, &is_instance));
    assert_counts(&pass, 3, 1, 1);

    let rate_matrix = |matchers| {
        PlanNode::function(
            mimir_streamingpromql::optimize::plan::kinds::Function::RATE,
            vec![PlanNode::matrix_selector(matchers, 300_000)],
        )
    };
    let (result, pass) = apply(
        binary(
            BinaryOperation::Div,
            aggregate(
                AggregationOperation::Sum,
                &[],
                duplicate_filter(
                    duplicate(rate_matrix(vec![matcher(METRIC_NAME_LABEL, "foo")])),
                    success,
                    0,
                ),
            ),
            aggregate(
                AggregationOperation::Sum,
                &[],
                duplicate(rate_matrix(vec![matcher(METRIC_NAME_LABEL, "foo")])),
            ),
        ),
        QueryPlanVersion::V21,
    );
    assert_eq!(2, count_node(&result.root, &is_instance));
    assert_counts(&pass, 2, 1, 1);
}

trait PipeDuplicateInner {
    fn pipe_duplicate_inner(self, inner: PlanNode) -> PlanNode;
}

impl PipeDuplicateInner for PlanNode {
    fn pipe_duplicate_inner(self, _inner: PlanNode) -> PlanNode {
        self
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/multiaggregation/optimization_pass_test.go::TestOptimizationPass_SupportedQueryPlanVersionTooLow_NoFiltering
#[test]
fn test_optimization_pass_supported_query_plan_version_too_low_no_filtering() {
    let root = binary(
        BinaryOperation::Div,
        aggregate(AggregationOperation::Max, &[], duplicate(vector("foo"))),
        aggregate(AggregationOperation::Min, &[], duplicate(vector("foo"))),
    );
    let (with, pass) = apply(root.clone(), QueryPlanVersion::V4);
    assert_eq!(root, with.root);
    assert_counts(&pass, 0, 0, 0);
}

// Upstream: pkg/streamingpromql/optimize/plan/multiaggregation/optimization_pass_test.go::TestOptimizationPass_SupportedQueryPlanVersionTooLow_Filtering
#[test]
fn test_optimization_pass_supported_query_plan_version_too_low_filtering() {
    let foo = vector("foo");
    let filters = vec![matcher("status", "success")];
    let root = binary(
        BinaryOperation::Div,
        aggregate(
            AggregationOperation::Sum,
            &[],
            duplicate_filter(duplicate(foo.clone()), filters, 0),
        ),
        aggregate(AggregationOperation::Min, &[], duplicate(foo)),
    );
    let (with, pass) = apply(root.clone(), QueryPlanVersion::V7);
    assert_eq!(root, with.root);
    assert!(matches!(
        with.root.child(0).unwrap(),
        PlanNode::AggregateExpression(_)
    ));
    assert_counts(&pass, 0, 1, 0);
}

// Upstream: pkg/streamingpromql/optimize/plan/multiaggregation/optimization_pass_test.go::TestOptimizationPass_SupportedQueryPlanVersionTooLow_Quantile
#[test]
fn test_optimization_pass_supported_query_plan_version_too_low_quantile() {
    let root = binary(
        BinaryOperation::Add,
        aggregate(AggregationOperation::Sum, &[], duplicate(vector("foo"))),
        aggregate_with_param(
            AggregationOperation::Quantile,
            PlanNode::number(0.99),
            duplicate(vector("foo")),
        ),
    );
    let (with, pass) = apply(root.clone(), QueryPlanVersion::V14);
    assert_eq!(root, with.root);
    assert_counts(&pass, 0, 1, 0);
}

// Upstream: pkg/streamingpromql/optimize/plan/multiaggregation/optimization_pass_test.go::TestIsSupportedAggregationOperation
#[test]
fn test_is_supported_aggregation_operation() {
    for op in [
        AggregationOperation::Sum,
        AggregationOperation::Avg,
        AggregationOperation::Count,
        AggregationOperation::Min,
        AggregationOperation::Max,
        AggregationOperation::Group,
        AggregationOperation::Stddev,
        AggregationOperation::Stdvar,
        AggregationOperation::Topk,
        AggregationOperation::Bottomk,
        AggregationOperation::CountValues,
        AggregationOperation::Quantile,
        AggregationOperation::Limitk,
        AggregationOperation::LimitRatio,
    ] {
        is_supported_aggregation_operation(op, QueryPlanVersion::V21).unwrap();
    }
    assert!(is_supported_aggregation_operation(
        AggregationOperation::Unknown,
        QueryPlanVersion::V21
    )
    .is_err());
}

fn test_tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn metadata(labels: Labels, tracker: &MemoryConsumptionTracker) -> Vec<SeriesMetadata> {
    let mut result =
        mimir_streamingpromql::types::pool::get_series_metadata_slice(1, tracker).unwrap();
    tracker
        .increase_memory_consumption_for_labels_compat(&labels)
        .unwrap();
    result.push(SeriesMetadata {
        labels,
        drop_name: false,
    });
    result
}

fn operator_with_stats(
    series: Vec<Labels>,
    stats: OperatorEvaluationStats,
    tracker: Arc<MemoryConsumptionTracker>,
) -> TestOperator {
    let data = (0..series.len())
        .map(|idx| {
            let mut floats = mimir_streamingpromql::types::pool::get_fpoint_slice(1, &tracker)
                .expect("float points");
            floats.push(FPoint::new(0, (idx + 1) as f64));
            InstantVectorSeriesData {
                floats,
                histograms: Vec::new(),
            }
        })
        .collect();
    let mut operator = TestOperator::new(series, data, tracker);
    operator.evaluation_stats = Some(stats);
    operator
}

// Upstream: pkg/streamingpromql/optimize/plan/multiaggregation/operator_test.go::TestOperator_FinishedReadingAndCloseBehaviour
#[test]
fn test_operator_finished_reading_and_close_behaviour() {
    let tracker = test_tracker();
    let inner = TestOperator::new(Vec::new(), Vec::new(), Arc::clone(&tracker));
    let mut group = MultiAggregatorGroupEvaluator::new(
        Box::new(inner),
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
    );
    let first = group.add_instance();
    group
        .instance_mut(first)
        .unwrap()
        .configure(
            ItemType::Sum,
            Vec::new(),
            false,
            Vec::new(),
            -1,
            Arc::clone(&tracker),
            QueryTimeRange::new_instant(0),
            Default::default(),
            None,
        )
        .unwrap();
    let second = group.add_instance();
    group
        .instance_mut(second)
        .unwrap()
        .configure(
            ItemType::Count,
            Vec::new(),
            false,
            Vec::new(),
            -1,
            Arc::clone(&tracker),
            QueryTimeRange::new_instant(0),
            Default::default(),
            None,
        )
        .unwrap();

    group.prepare_instance(first, &Default::default()).unwrap();
    group.after_prepare_instance(first).unwrap();
    group.finished_reading_instance(first).unwrap();
    assert!(!group.inner_finished_reading_called);
    group.finished_reading_instance(first).unwrap();
    assert!(!group.inner_finished_reading_called);
    group.finished_reading_instance(second).unwrap();
    assert!(group.inner_finished_reading_called);

    group.close_instance(first);
    assert!(!group.inner_closed);
    group.close_instance(first);
    assert!(!group.inner_closed);
    group.close_instance(second);
    assert!(group.inner_closed);
}

// Upstream: pkg/streamingpromql/optimize/plan/multiaggregation/operator_test.go::TestOperator_Finalize
#[test]
fn test_operator_finalize() {
    let tracker = test_tracker();
    let labels = vec![
        Labels::from_pairs([("__name__", "metric"), ("env", "prod"), ("idx", "0")]),
        Labels::from_pairs([("__name__", "metric"), ("env", "prod"), ("idx", "1")]),
        Labels::from_pairs([("__name__", "metric"), ("env", "test"), ("idx", "2")]),
    ];
    let mut stats = OperatorEvaluationStats::new_with_tracker(
        QueryTimeRange::new_instant(0),
        Arc::clone(&tracker),
        mimir_proto::statspb::SafeStats::new(),
        1,
    )
    .unwrap();
    for (idx, series) in labels.iter().enumerate() {
        stats
            .track_sample_for_instant_vector_selector(0, 1, &[idx == 2], 0)
            .unwrap();
        let _ = series;
    }
    let inner = operator_with_stats(labels, stats, Arc::clone(&tracker));
    let time_range = QueryTimeRange::new_instant(0);
    let mut group =
        MultiAggregatorGroupEvaluator::new(Box::new(inner), Arc::clone(&tracker), time_range);
    let first = group.add_instance();
    group
        .instance_mut(first)
        .unwrap()
        .configure(
            ItemType::Sum,
            Vec::new(),
            false,
            Vec::new(),
            -1,
            Arc::clone(&tracker),
            time_range,
            Default::default(),
            None,
        )
        .unwrap();
    let second = group.add_instance();
    group
        .instance_mut(second)
        .unwrap()
        .configure(
            ItemType::Sum,
            Vec::new(),
            false,
            vec![matcher("env", "test")],
            0,
            Arc::clone(&tracker),
            time_range,
            Default::default(),
            None,
        )
        .unwrap();

    group.prepare_instance(first, &Default::default()).unwrap();
    group.prepare_instance(second, &Default::default()).unwrap();
    let mut metadata1 = group.series_metadata_for_instance(first).unwrap();
    assert_eq!(
        vec![Labels::empty()],
        metadata1
            .iter()
            .map(|m| m.labels.clone())
            .collect::<Vec<_>>()
    );
    put_series_metadata_slice(&mut metadata1, &tracker);
    let mut data1 = group.next_series_for_instance(first).unwrap();
    assert_eq!(vec![FPoint { t: 0, f: 6.0 }], data1.floats);
    put_fpoint_slice(&mut data1.floats, &tracker);
    put_hpoint_slice(&mut data1.histograms, &tracker);

    let mut metadata2 = group.series_metadata_for_instance(second).unwrap();
    assert_eq!(
        vec![Labels::empty()],
        metadata2
            .iter()
            .map(|m| m.labels.clone())
            .collect::<Vec<_>>()
    );
    put_series_metadata_slice(&mut metadata2, &tracker);
    let mut data2 = group.next_series_for_instance(second).unwrap();
    assert_eq!(vec![FPoint { t: 0, f: 3.0 }], data2.floats);
    put_fpoint_slice(&mut data2.floats, &tracker);
    put_hpoint_slice(&mut data2.histograms, &tracker);

    group.finished_reading_instance(first).unwrap();
    group.finished_reading_instance(second).unwrap();
    let (mut stats1, _) = group.finalize_instance(first).unwrap();
    let samples1 = stats1.finalize_and_compute_prometheus_stats().0;
    assert_eq!(3, samples1.total_samples);
    assert_eq!(vec![3], samples1.total_samples_per_step);
    assert_eq!(3, samples1.samples_read);
    assert_eq!(vec![3], samples1.samples_read_per_step);
    stats1.close();
    let (mut stats2, _) = group.finalize_instance(second).unwrap();
    let samples2 = stats2.finalize_and_compute_prometheus_stats().0;
    assert_eq!(1, samples2.total_samples);
    assert_eq!(vec![1], samples2.total_samples_per_step);
    assert_eq!(1, samples2.samples_read);
    assert_eq!(vec![1], samples2.samples_read_per_step);
    stats2.close();
    group.close_instance(first);
    group.close_instance(second);
    assert_eq!(
        0,
        tracker.current_estimated_memory_consumption_bytes(),
        "{}",
        tracker.describe_current_memory_consumption()
    );
    let _: Option<Annotations> = None;
    let _ = Aggregator::new;
    let _ = metadata;
}
