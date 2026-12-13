//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/narrow_selectors.go.

use std::collections::BTreeSet;

use crate::optimize::inspect::{self, InspectSelectorsResult};
use crate::optimize::plan::kinds::{BinaryOperation, Function};
use crate::optimize::plan::model::{QueryPlan, QueryPlanVersion, METRIC_NAME_LABEL};
use crate::optimize::plan::node::{format_matchers, BinaryExpressionHints, PlanNode};
use crate::optimize::plan::QueryPlanOptimizationPass;

pub fn disallowed_operation(op: BinaryOperation) -> bool {
    op == BinaryOperation::Lor
}

#[derive(Default)]
pub struct NarrowSelectorsOptimizationPass {
    pub attempts: u64,
    pub modified: u64,
}

impl NarrowSelectorsOptimizationPass {
    pub fn new() -> Self {
        Self::default()
    }

    fn hints_for_on(&self, node: &mut PlanNode, created: &BTreeSet<String>) -> bool {
        let PlanNode::BinaryExpression(e) = node else {
            return false;
        };
        let Some(matching) = e.vector_matching.as_ref() else {
            return false;
        };
        if matching.matching_labels.is_empty() {
            return false;
        }
        let include = filter_labels_for_default_matching(&matching.matching_labels, created);
        if include.is_empty() {
            return false;
        }
        let hints = e.hints.get_or_insert_with(BinaryExpressionHints::default);
        hints.include = include;
        true
    }

    fn hints_for_ignoring(&self, node: &mut PlanNode, created: &BTreeSet<String>) -> bool {
        let PlanNode::BinaryExpression(e) = node else {
            return false;
        };
        let mut include = include_from_lhs(&e.lhs, created);
        if let Some(matching) = e.vector_matching.as_ref() {
            if !include.is_empty() && !matching.matching_labels.is_empty() {
                include.retain(|label| !matching.matching_labels.contains(label));
            }
        }

        if !include.is_empty() {
            let hints = e.hints.get_or_insert_with(BinaryExpressionHints::default);
            hints.include = include;
            return true;
        }

        let mut exclude = e
            .vector_matching
            .as_ref()
            .map(|m| m.matching_labels.clone())
            .unwrap_or_default();
        for label in created {
            if !exclude.contains(label) {
                exclude.push(label.clone());
            }
        }
        exclude.sort();
        let hints = e.hints.get_or_insert_with(BinaryExpressionHints::default);
        hints.exclude = exclude;
        true
    }
}

impl QueryPlanOptimizationPass for NarrowSelectorsOptimizationPass {
    fn name(&self) -> &str {
        "Narrow selectors"
    }

    fn apply(
        &mut self,
        mut plan: QueryPlan,
        _maximum_supported_query_plan_version: QueryPlanVersion,
    ) -> Result<QueryPlan, String> {
        let InspectSelectorsResult {
            has_selectors,
            is_rewritten_by_middleware,
        } = inspect::inspect_selectors(&plan.root);
        if !has_selectors || is_rewritten_by_middleware {
            return Ok(plan);
        }
        self.attempts += 1;
        let mut added_hint = false;
        plan.root.walk_mut(&mut |node: &mut PlanNode| {
            let PlanNode::BinaryExpression(_) = node else {
                return true;
            };
            let created = created_labels(node);
            let PlanNode::BinaryExpression(e) = node else {
                return true;
            };
            if disallowed_operation(e.op) {
                return true;
            }
            let Some(matching) = e.vector_matching.as_ref() else {
                return true;
            };
            if matching.fill_values.lhs_set || matching.fill_values.rhs_set {
                return true;
            }
            if matching.on {
                added_hint |= self.hints_for_on(node, &created);
            } else {
                added_hint |= self.hints_for_ignoring(node, &created);
            }
            true
        });
        if added_hint {
            self.modified += 1;
        }
        Ok(plan)
    }
}

pub fn include_from_lhs(node: &PlanNode, created: &BTreeSet<String>) -> Vec<String> {
    match node {
        PlanNode::AggregateExpression(e) => {
            if e.without || e.grouping.is_empty() {
                return Vec::new();
            }
            filter_labels_for_default_matching(&e.grouping, created)
        }
        PlanNode::DeduplicateAndMerge(n) => include_from_lhs(&n.inner, created),
        PlanNode::StepInvariantExpression(n) => include_from_lhs(&n.inner, created),
        PlanNode::UnaryExpression(n) => include_from_lhs(&n.inner, created),
        _ => Vec::new(),
    }
}

pub fn filter_labels_for_default_matching(
    labels: &[String],
    created: &BTreeSet<String>,
) -> Vec<String> {
    labels
        .iter()
        .filter(|label| label.as_str() != METRIC_NAME_LABEL && !created.contains(*label))
        .cloned()
        .collect()
}

pub fn created_labels(node: &PlanNode) -> BTreeSet<String> {
    let mut created = BTreeSet::new();
    let mut visit = |n: &PlanNode, _: &[PlanNode]| {
        if let PlanNode::FunctionCall(f) = n {
            if matches!(
                f.function,
                Function::LABEL_REPLACE | Function::LABEL_JOIN | Function::HISTOGRAM_QUANTILES
            ) {
                if let Some(PlanNode::StringLiteral(label)) = f.args.get(1) {
                    created.insert(label.value.clone());
                }
            }
        }
        Ok(true)
    };
    let _ = inspect::walk(node, &mut visit);
    created
}

pub fn describe_hints(node: &PlanNode) -> String {
    match node {
        PlanNode::BinaryExpression(b) => format!(
            "{} {}",
            b.op.name(),
            b.hints
                .as_ref()
                .map(|h| format!("include={:?} exclude={:?}", h.include, h.exclude))
                .unwrap_or_else(|| format_matchers(&[]))
        ),
        _ => String::new(),
    }
}
