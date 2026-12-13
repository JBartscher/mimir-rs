//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/eliminate_deduplicate_and_merge.go.

use crate::optimize::inspect;
use crate::optimize::plan::kinds::{BinaryOperation, Function};
use crate::optimize::plan::model::{
    LabelMatcher, MatcherType, QueryPlan, QueryPlanVersion, METRIC_NAME_LABEL,
};
use crate::optimize::plan::node::PlanNode;
use crate::optimize::plan::QueryPlanOptimizationPass;

#[derive(Default)]
pub struct EliminateDeduplicateAndMergeOptimizationPass {
    pub attempts: u64,
    pub modified: u64,
}

impl EliminateDeduplicateAndMergeOptimizationPass {
    pub fn new() -> Self {
        Self::default()
    }

    fn apply_node(
        node: &mut PlanNode,
        delayed_name_removal: bool,
    ) -> Result<(Option<PlanNode>, usize), String> {
        let mut eliminated = 0;
        for idx in 0..node.child_count() {
            let child = node.child(idx).cloned();
            if let Some(mut child) = child {
                let (replacement, child_eliminated) =
                    Self::apply_node(&mut child, delayed_name_removal)?;
                eliminated += child_eliminated;
                let replacement = replacement.unwrap_or(child);
                node.replace_child(idx, replacement)?;
            }
        }

        if let PlanNode::DeduplicateAndMerge(d) = node {
            let ok = if delayed_name_removal {
                can_eliminate_delayed(&d.inner)
            } else {
                can_eliminate(&d.inner)?
            };
            if ok {
                return Ok((Some((*d.inner).clone()), eliminated + 1));
            }
        }
        Ok((None, eliminated))
    }
}

impl QueryPlanOptimizationPass for EliminateDeduplicateAndMergeOptimizationPass {
    fn name(&self) -> &str {
        "Eliminate DeduplicateAndMerge"
    }

    fn apply(
        &mut self,
        mut plan: QueryPlan,
        _maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        self.attempts += 1;
        let delayed = plan.parameters.enable_delayed_name_removal;
        let (replacement, eliminated) = Self::apply_node(&mut plan.root, delayed)?;
        if let Some(replacement) = replacement {
            plan.root = replacement;
        }
        if eliminated > 0 {
            self.modified += 1;
        }
        Ok(plan)
    }
}

pub fn can_eliminate_delayed(node: &PlanNode) -> bool {
    match node {
        PlanNode::BinaryExpression(n) => n.op != BinaryOperation::Lor,
        PlanNode::DropName(n) => are_series_unique_drop_name(n),
        PlanNode::FunctionCall(n) => {
            if is_label_modifying_function(n.function) {
                return false;
            }
            n.args.iter().all(can_eliminate_delayed)
        }
        _ => true,
    }
}

pub fn can_eliminate(node: &PlanNode) -> Result<bool, String> {
    match node {
        PlanNode::VectorSelector(n) => Ok(has_exact_name_matcher(&n.matchers)),
        PlanNode::MatrixSelector(n) => Ok(has_exact_name_matcher(&n.matchers)),
        PlanNode::FunctionCall(n) => {
            if is_label_modifying_function(n.function) {
                return Ok(false);
            }
            for child in &n.args {
                if !can_eliminate(child)? {
                    return Ok(false);
                }
            }
            Ok(are_series_unique_function_call(n))
        }
        PlanNode::Subquery(n) => can_eliminate(&n.inner),
        PlanNode::UnaryExpression(n) => can_eliminate(&n.inner),
        PlanNode::DeduplicateAndMerge(_) | PlanNode::AggregateExpression(_) => Ok(true),
        PlanNode::BinaryExpression(n) => {
            if n.op == BinaryOperation::Lor {
                return Ok(false);
            }
            let lhs = n.lhs.result_type()?;
            let rhs = n.rhs.result_type()?;
            let is_vector_scalar = lhs != rhs
                && (lhs == crate::optimize::plan::kinds::ValueType::Scalar
                    || rhs == crate::optimize::plan::kinds::ValueType::Scalar);
            Ok(!is_vector_scalar)
        }
        _ => Ok(false),
    }
}

pub fn are_series_unique_function_call(node: &crate::optimize::plan::node::FunctionCall) -> bool {
    walk_to_selectors(
        &PlanNode::FunctionCall(node.clone()),
        |mut dedupe_needed, path| {
            for item in path.iter().rev() {
                match item {
                    PlanNode::FunctionCall(f) => {
                        if is_label_modifying_function(f.function) {
                            if dedupe_needed == 0 {
                                dedupe_needed += 2;
                            } else {
                                dedupe_needed += 1;
                            }
                        }
                    }
                    PlanNode::BinaryExpression(b) => {
                        if b.op == BinaryOperation::Lor {
                            dedupe_needed += 1;
                        }
                    }
                    PlanNode::DeduplicateAndMerge(_) => dedupe_needed -= 1,
                    _ => {}
                }
            }
            dedupe_needed <= 0
        },
    )
}

pub fn are_series_unique_drop_name(node: &crate::optimize::plan::node::DropName) -> bool {
    let root = PlanNode::DropName(node.clone());
    walk_to_selectors(&root, |mut dedupe_needed, path| {
        for item in path.iter().rev() {
            match item {
                PlanNode::FunctionCall(f) => {
                    if is_label_modifying_function(f.function) {
                        dedupe_needed += 1;
                    }
                }
                PlanNode::BinaryExpression(_) => dedupe_needed += 1,
                PlanNode::DeduplicateAndMerge(_) => dedupe_needed -= 1,
                _ => {}
            }
        }
        dedupe_needed <= 0
    })
}

fn walk_to_selectors(root: &PlanNode, mut examine: impl FnMut(i32, &[PlanNode]) -> bool) -> bool {
    let mut unique = true;
    let _ = inspect::walk(root, &mut |node: &PlanNode, path: &[PlanNode]| {
        match node {
            PlanNode::VectorSelector(v) => {
                let dedupe_needed = if has_exact_name_matcher(&v.matchers) {
                    0
                } else {
                    1
                };
                unique &= examine(dedupe_needed, path);
            }
            PlanNode::MatrixSelector(m) => {
                let dedupe_needed = if has_exact_name_matcher(&m.matchers) {
                    0
                } else {
                    1
                };
                unique &= examine(dedupe_needed, path);
            }
            _ => {}
        }
        Ok(true)
    });
    unique
}

pub fn is_label_modifying_function(function: Function) -> bool {
    matches!(
        function,
        Function::LABEL_REPLACE | Function::LABEL_JOIN | Function::HISTOGRAM_QUANTILES
    )
}

pub fn has_exact_name_matcher(matchers: &[LabelMatcher]) -> bool {
    matchers
        .iter()
        .any(|m| m.name == METRIC_NAME_LABEL && m.match_type == MatcherType::Equal)
}
