//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/inspect.go.

use crate::optimize::plan::model::{MatcherType, METRIC_NAME_LABEL};
use crate::optimize::plan::node::{is_sharded, is_spun_off, PlanNode};

pub trait Visitor {
    fn visit(&mut self, node: &PlanNode, path: &[PlanNode]) -> Result<bool, String>;
}

impl<F> Visitor for F
where
    F: FnMut(&PlanNode, &[PlanNode]) -> Result<bool, String>,
{
    fn visit(&mut self, node: &PlanNode, path: &[PlanNode]) -> Result<bool, String> {
        self(node, path)
    }
}

pub fn walk(node: &PlanNode, visitor: &mut dyn Visitor) -> Result<(), String> {
    // Upstream uses a 4-element stack array to avoid allocations for simple plans.
    let mut path: Vec<PlanNode> = Vec::with_capacity(4);
    walk_inner(node, &mut path, visitor)
}

fn walk_inner(
    node: &PlanNode,
    path: &mut Vec<PlanNode>,
    visitor: &mut dyn Visitor,
) -> Result<(), String> {
    if !visitor.visit(node, path)? {
        return Ok(());
    }

    let mut pushed = false;
    for idx in 0..node.child_count() {
        let Some(child) = node.child(idx) else {
            continue;
        };
        if !pushed {
            path.push(node.clone());
            pushed = true;
        }
        walk_inner(child, path, visitor)?;
    }
    if pushed {
        path.pop();
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InspectSelectorsResult {
    pub has_selectors: bool,
    pub is_rewritten_by_middleware: bool,
}

pub fn inspect_selectors(node: &PlanNode) -> InspectSelectorsResult {
    let mut result = InspectSelectorsResult::default();
    let _ = walk(node, &mut |n: &PlanNode, _: &[PlanNode]| {
        match n {
            PlanNode::MatrixSelector(_) => {
                result.has_selectors = true;
                result.is_rewritten_by_middleware |= is_spun_off(n);
            }
            PlanNode::VectorSelector(_) => {
                result.has_selectors = true;
                result.is_rewritten_by_middleware |= is_sharded(n);
            }
            _ => {}
        }
        Ok(true)
    });
    result
}

pub fn is_spun_off_matcher(name: &str, match_type: MatcherType, value: &str) -> bool {
    name == METRIC_NAME_LABEL && match_type == MatcherType::Equal && value == "__subquery_spinoff__"
}

pub fn is_sharded_matcher(name: &str, match_type: MatcherType, value: &str) -> bool {
    name == METRIC_NAME_LABEL && match_type == MatcherType::Equal && value == "__embedded_queries__"
}

fn proto_matchers_contain_metric_name(
    matchers: &[mimir_proto::streamingpromqlpb::core::LabelMatcher],
    metric_name: &str,
) -> bool {
    matchers
        .iter()
        .any(|m| m.name == METRIC_NAME_LABEL && m.r#type == 0 && m.value == metric_name)
}

/// Go `InspectSelectors` over the query plan nodes the engine plans with.
pub fn inspect_node_selectors(node: &dyn crate::planning::Node) -> InspectSelectorsResult {
    fn visit(node: &dyn crate::planning::Node, result: &mut InspectSelectorsResult) {
        if let Some(selector) = node
            .as_any()
            .downcast_ref::<crate::planning::core::MatrixSelector>()
        {
            result.has_selectors = true;
            result.is_rewritten_by_middleware |= proto_matchers_contain_metric_name(
                &selector.details.matchers,
                "__subquery_spinoff__",
            );
        } else if let Some(selector) = node
            .as_any()
            .downcast_ref::<crate::planning::core::VectorSelector>()
        {
            result.has_selectors = true;
            result.is_rewritten_by_middleware |= proto_matchers_contain_metric_name(
                &selector.details.matchers,
                "__embedded_queries__",
            );
        }
        for child in crate::planning::children_iter(node) {
            visit(child, result);
        }
    }
    let mut result = InspectSelectorsResult::default();
    visit(node, &mut result);
    result
}
