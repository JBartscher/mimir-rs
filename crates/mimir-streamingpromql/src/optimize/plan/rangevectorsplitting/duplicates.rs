//! Helpers for making split subqueries safe to materialize independently in multiple split blocks.
//!
//! Ported from commonsubexpressionelimination/optimization_pass.go
//! (insertSplitSubqueryDuplicates and insertDuplicatesAcrossSplitBlocks).

use crate::optimize::plan::kinds::ValueType;
use crate::optimize::plan::node::{Duplicate, PlanNode, SplitFunctionCall};

pub fn unwrap_duplicate(node: &PlanNode) -> &PlanNode {
    match node {
        PlanNode::Duplicate(duplicate) => unwrap_duplicate(&duplicate.inner),
        PlanNode::DuplicateFilter(filter) => unwrap_duplicate(&filter.inner),
        _ => node,
    }
}

pub fn insert_split_subquery_duplicates(node: &mut PlanNode) -> Result<usize, String> {
    let mut introduced = 0;
    if let PlanNode::SplitFunctionCall(split) = node {
        if split.inner.child_count() != 1 {
            return Err(format!(
                "expected SplitFunctionCall's inner function call to have exactly one child, got {}",
                split.inner.child_count()
            ));
        }
        if let Some(child) = split.inner.child_mut(0) {
            if matches!(unwrap_duplicate(child), PlanNode::Subquery(_)) {
                introduced += insert_duplicates_across_split_blocks(child)?;
            }
        }
    }
    for idx in 0..node.child_count() {
        if let Some(child) = node.child_mut(idx) {
            introduced += insert_split_subquery_duplicates(child)?;
        }
    }
    Ok(introduced)
}

pub fn insert_duplicates_across_split_blocks(node: &mut PlanNode) -> Result<usize, String> {
    if matches!(
        node,
        PlanNode::Subquery(_) | PlanNode::StepInvariantExpression(_)
    ) {
        if node.child_count() != 1 {
            return Err(format!(
                "expected node of type {} to have exactly one child, got {}",
                node.node_type(),
                node.child_count()
            ));
        }
        if matches!(
            node.child(0),
            Some(PlanNode::Duplicate(_) | PlanNode::DuplicateFilter(_))
        ) {
            // Keep recursing: a nested Subquery/StepInvariantExpression inside the
            // existing Duplicate may still need its own Duplicate.
            let child = node
                .child_mut(0)
                .ok_or_else(|| "missing child".to_string())?;
            return insert_duplicates_across_split_blocks(child);
        }
        let child_result_type = node
            .child(0)
            .ok_or_else(|| "missing child".to_string())?
            .result_type()?;
        if child_result_type != ValueType::Vector && child_result_type != ValueType::Scalar {
            return Err(format!(
                "cannot insert a Duplicate node for {} node ({}) across split blocks: unexpected result type {child_result_type:?}",
                node.node_type(),
                node.describe()
            ));
        }
        let mut child = node
            .child(0)
            .cloned()
            .ok_or_else(|| "missing child".to_string())?;
        let introduced = insert_duplicates_across_split_blocks(&mut child)?;
        node.replace_child(
            0,
            PlanNode::Duplicate(Duplicate {
                inner: Box::new(child),
            }),
        )?;
        return Ok(introduced + 1);
    }

    let mut introduced = 0;
    for idx in 0..node.child_count() {
        if let Some(child) = node.child_mut(idx) {
            introduced += insert_duplicates_across_split_blocks(child)?;
        }
    }
    Ok(introduced)
}

pub fn split_function_call_minimum_required_plan_version(
    split: &SplitFunctionCall,
) -> crate::optimize::plan::model::QueryPlanVersion {
    if contains_subquery(&split.inner) {
        crate::optimize::plan::model::QueryPlanVersion::V21
    } else {
        crate::optimize::plan::model::QueryPlanVersion::V18
    }
}

pub fn contains_subquery(node: &PlanNode) -> bool {
    if matches!(node, PlanNode::Subquery(_)) {
        return true;
    }
    (0..node.child_count()).any(|idx| node.child(idx).is_some_and(contains_subquery))
}
