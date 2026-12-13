//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/commonsubexpressionelimination/node.go.

use crate::optimize::plan::kinds::ValueType;
use crate::optimize::plan::model::{QueryPlanVersion, QueryTimeRange, RangeParams};
use crate::optimize::plan::node::PlanNode;

pub fn duplicate_minimum_required_plan_version(
    node: &PlanNode,
    time_range: &QueryTimeRange,
) -> Result<QueryPlanVersion, String> {
    let result_type = node.result_type()?;
    if !time_range.is_instant && result_type == ValueType::Matrix {
        return Ok(QueryPlanVersion::V11);
    }
    if result_type == ValueType::Scalar {
        return Ok(QueryPlanVersion::V19);
    }
    Ok(QueryPlanVersion::ZERO)
}

pub fn duplicate_filter_minimum_required_plan_version() -> QueryPlanVersion {
    QueryPlanVersion::V7
}

pub fn is_splittable(node: &PlanNode) -> bool {
    match node {
        PlanNode::MatrixSelector(m) => !m.smoothed && !m.anchored,
        PlanNode::Subquery(_) => true,
        PlanNode::Duplicate(d) => is_splittable(&d.inner),
        PlanNode::DuplicateFilter(f) => is_splittable(&f.inner),
        PlanNode::SplitFunctionCall(_) => true,
        _ => false,
    }
}

pub fn range_params(node: &PlanNode) -> RangeParams {
    crate::optimize::plan::node::range_params_from(node).unwrap_or_default()
}

pub fn merge_hints(retained: &PlanNode, eliminated: &PlanNode) -> Result<(), String> {
    if matches!(retained, PlanNode::Duplicate(_)) {
        return Ok(());
    }
    if !retained.equivalent_to_ignoring_hints_and_children(eliminated) {
        return Err(format!(
            "cannot merge hints from {} into {}",
            eliminated.node_type(),
            retained.node_type()
        ));
    }
    if retained.child_count() != eliminated.child_count() {
        return Err(format!(
            "retained and eliminated nodes have different number of children: {} vs {}",
            retained.child_count(),
            eliminated.child_count()
        ));
    }
    for idx in 0..retained.child_count() {
        if let (Some(a), Some(b)) = (retained.child(idx), eliminated.child(idx)) {
            merge_hints(a, b)?;
        }
    }
    Ok(())
}
