#![allow(clippy::unwrap_used)]
//! Ports of upstream planning/core evaluation root planning tests.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/core.

use mimir_streamingpromql::expression::build_plan;
use mimir_streamingpromql::planning::core::{AggregateExpression, EvaluationRoot, FunctionCall};
use mimir_streamingpromql::types::QueryTimeRange;

fn plan(expression: &str) -> mimir_streamingpromql::planning::QueryPlan {
    build_plan(
        expression,
        QueryTimeRange::new_instant(1_640_995_200_000),
        300_000,
        false,
        Vec::new(),
    )
    .expect("query plan should be built")
}

// Upstream: pkg/streamingpromql/planning/core/evaluation_root_test.go::TestEvaluationRootNode_VectorResult_Planning
#[test]
fn upstream_planning_core_test_evaluation_root_node_vector_result_planning() {
    let plan = plan("__vector_evaluation_root__(sum(foo))");
    let root = plan
        .root
        .as_deref()
        .and_then(|node| node.as_any().downcast_ref::<EvaluationRoot>())
        .expect("root should be an EvaluationRoot");
    assert!(root
        .inner
        .as_deref()
        .and_then(|node| node.as_any().downcast_ref::<AggregateExpression>())
        .is_some());
}

// Upstream: pkg/streamingpromql/planning/core/evaluation_root_test.go::TestEvaluationRootNode_ScalarResult_Planning
#[test]
fn upstream_planning_core_test_evaluation_root_node_scalar_result_planning() {
    let plan = plan("__scalar_evaluation_root__(scalar(sum(foo)))");
    let root = plan
        .root
        .as_deref()
        .and_then(|node| node.as_any().downcast_ref::<EvaluationRoot>())
        .expect("root should be an EvaluationRoot");
    let function = root
        .inner
        .as_deref()
        .and_then(|node| node.as_any().downcast_ref::<FunctionCall>())
        .expect("child should be a FunctionCall");
    assert_eq!(
        "scalar",
        mimir_streamingpromql::planning::core::function_name(function.details.function)
    );
}
