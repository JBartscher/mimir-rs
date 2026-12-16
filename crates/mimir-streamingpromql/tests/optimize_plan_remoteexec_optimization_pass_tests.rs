//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass_test.go.
//!
//! The query-frontend tests in mimir-frontend cover the pass together with the sharding pass; this
//! covers the pass on its own. Go's pointer identity checks use the shared-node plan graph.

use std::sync::Arc;

use mimir_streamingpromql::engine::QueryPlanner;
use mimir_streamingpromql::optimize::plan::commonsubexpressionelimination::planning_nodes::Duplicate;
use mimir_streamingpromql::optimize::plan::remoteexec::{
    OptimizationPass, RemoteExecutionConsumer,
};
use mimir_streamingpromql::planning::core::{EvaluationRoot, MatrixSelector};
use mimir_streamingpromql::planning::graph::{NodeRef, PlanGraph};
use mimir_streamingpromql::planning::{
    children_iter, Node, QueryPlan, StaticQueryPlanVersionProvider, QUERY_PLAN_V10,
};
use mimir_streamingpromql::types::QueryTimeRange;
use mimir_streamingpromql::EngineOptions;

const DEFAULT_LOOKBACK_DELTA_MS: i64 = 5 * 60 * 1000;

/// Go `NewQueryPlannerWithoutOptimizationPasses(NewTestEngineOpts(), NewStaticQueryPlanVersionProvider(v))`.
fn planner_without_optimization_passes() -> QueryPlanner {
    let opts = EngineOptions {
        enable_common_subexpression_elimination: false,
        enable_subset_selector_elimination: false,
        enable_range_query_range_vector_cse: false,
        enable_multi_aggregation: false,
        enable_eliminate_deduplicate_and_merge: false,
        enable_remove_statically_empty_expressions: false,
        enable_reduce_matchers: false,
        enable_propagate_matchers: false,
        enable_narrow_binary_selectors: false,
        ..EngineOptions::default()
    };
    let mut planner = QueryPlanner::new(opts);
    planner
        .set_query_plan_version_provider(Arc::new(StaticQueryPlanVersionProvider(QUERY_PLAN_V10)));
    planner
}

/// Go `optimize.Walk` stopping at the first EvaluationRoot: replaces its inner node.
fn replace_evaluation_root_inner(node: &mut Box<dyn Node>, inner: &Duplicate) -> bool {
    if node.as_any().is::<EvaluationRoot>() {
        node.replace_child(0, Box::new(inner.clone())).unwrap();
        return true;
    }
    for idx in 0..node.child_count() {
        let mut child = node.child(idx).unwrap().clone_box();
        if replace_evaluation_root_inner(&mut child, inner) {
            node.replace_child(idx, child).unwrap();
            return true;
        }
    }
    false
}

fn find_evaluation_root(graph: &PlanGraph, node: NodeRef) -> Option<NodeRef> {
    if graph.node(node).as_any().is::<EvaluationRoot>() {
        return Some(node);
    }
    graph
        .children(node)
        .iter()
        .find_map(|child| find_evaluation_root(graph, *child))
}

fn count_matrix_selectors(node: &dyn Node) -> usize {
    usize::from(node.as_any().is::<MatrixSelector>())
        + children_iter(node)
            .map(count_matrix_selectors)
            .sum::<usize>()
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass_test.go::TestOptimizationPass_UsesAdjustedRangeForEvaluationRoots
#[test]
fn optimization_pass_uses_adjusted_range_for_evaluation_roots() {
    let now = 1_700_000_000_000;
    let planner = planner_without_optimization_passes();
    let mut plan = planner
        .new_query_plan(
            "max_over_time((__vector_evaluation_root__(source_metric))[2h:1m])",
            QueryTimeRange::new_instant(now),
            DEFAULT_LOOKBACK_DELTA_MS,
            false,
            Vec::new(),
        )
        .unwrap();

    let matrix_planner = planner_without_optimization_passes();
    let matrix_plan = matrix_planner
        .new_query_plan(
            "source_metric[5m]",
            plan.parameters.as_ref().unwrap().time_range,
            DEFAULT_LOOKBACK_DELTA_MS,
            false,
            Vec::new(),
        )
        .unwrap();
    let matrix_root = matrix_plan.root.unwrap();
    assert!(matrix_root.as_any().is::<MatrixSelector>());

    let duplicate = Duplicate::new(matrix_root.clone_box());
    let mut root = plan.root.take().unwrap();
    assert!(replace_evaluation_root_inner(&mut root, &duplicate));

    let plan = OptimizationPass::new()
        .apply_to_plan(
            QueryPlan {
                root: Some(root),
                parameters: plan.parameters,
                version: plan.version,
            },
            QUERY_PLAN_V10,
        )
        .unwrap();

    // The subquery's range query time range needs V11 for a Duplicate of a range vector, so the
    // Duplicate stays on the query-frontend and only its inner node is executed remotely.
    let root = plan.root.unwrap();
    let (graph, root_ref) = PlanGraph::from_tree(root.as_ref());
    let evaluation_root = find_evaluation_root(&graph, root_ref).expect("EvaluationRoot");
    let kept = graph.child(evaluation_root, 0);
    let kept_duplicate = graph
        .node(kept)
        .as_any()
        .downcast_ref::<Duplicate>()
        .expect("Duplicate kept as the EvaluationRoot's inner node");
    assert_eq!(duplicate.graph_id(), kept_duplicate.graph_id());

    let consumer_ref = graph.child(kept, 0);
    let consumer = graph
        .node(consumer_ref)
        .as_any()
        .downcast_ref::<RemoteExecutionConsumer>()
        .expect("Duplicate's inner node is a RemoteExecutionConsumer");
    let group_ref = graph.child(consumer_ref, 0);
    assert_eq!(
        consumer.group().unwrap().graph_id(),
        graph.node(group_ref).graph_id()
    );
    let evaluated = graph.child(group_ref, consumer.node_index() as usize);
    let evaluated_node = graph.node(evaluated);
    assert!(evaluated_node.as_any().is::<MatrixSelector>());
    assert_eq!(
        matrix_root.to_proto_details().unwrap(),
        evaluated_node.to_proto_details().unwrap()
    );
    assert_eq!(matrix_root.describe(), evaluated_node.describe());
    // The remotely evaluated node is the matrix selector itself, not a copy next to it.
    assert_eq!(1, count_matrix_selectors(root.as_ref()));
}
