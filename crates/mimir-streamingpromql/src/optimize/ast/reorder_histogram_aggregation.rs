//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/reorder_histogram_aggregation.go

use mimir_promql::labels::{MatchType, METRIC_NAME};
use mimir_promql::{Expr, ItemType};

use super::propagate_matchers::vector_selector_argument_index;

pub struct ReorderHistogramAggregation {
    changed: bool,
}

impl Default for ReorderHistogramAggregation {
    fn default() -> Self {
        Self::new()
    }
}

impl ReorderHistogramAggregation {
    pub fn new() -> Self {
        Self { changed: false }
    }

    pub fn name(&self) -> &str {
        "Reorder histogram aggregation"
    }

    pub fn has_changed(&self) -> bool {
        self.changed
    }

    pub fn apply_expr(&mut self, expr: &mut Expr) -> Result<(), String> {
        self.map_expr(expr);
        Ok(())
    }

    fn map_expr(&mut self, expr: &mut Expr) {
        let replacement = match expr {
            Expr::Call(call) => self.map_call(call),
            _ => None,
        };

        if let Some(new_expr) = replacement {
            *expr = new_expr;
            // Upstream returns finished=false, so mapping continues into the new expression.
            self.map_expr(expr);
            return;
        }

        for child in node_children_mut(expr) {
            self.map_expr(child);
        }
    }

    fn map_call(&mut self, call: &mut mimir_promql::Call) -> Option<Expr> {
        if call.args.0.len() != 1 {
            return None;
        }
        if !is_switchable_call(&call.func.name) {
            return None;
        }
        let Expr::Aggregate(agg) = &call.args.0[0] else {
            return None;
        };
        if !is_switchable_agg(agg.op) {
            return None;
        }
        if agg.grouping.iter().any(|label| label == METRIC_NAME) {
            return None;
        }
        if vector_selector_contains_non_exact_metric_name_matcher(agg.expr.as_deref()) {
            return None;
        }

        self.changed = true;
        let inner = agg.expr.clone()?;
        let new_call = mimir_promql::Call {
            func: call.func.clone(),
            args: mimir_promql::Expressions(vec![*inner]),
            pos_range: call.pos_range,
        };
        let new_agg = mimir_promql::AggregateExpr {
            unquoted_utf8_names: agg.unquoted_utf8_names,
            op: agg.op,
            expr: Some(Box::new(Expr::Call(Box::new(new_call)))),
            param: agg.param.clone(),
            grouping: agg.grouping.clone(),
            without: agg.without,
            pos_range: agg.pos_range,
        };
        Some(Expr::Aggregate(Box::new(new_agg)))
    }
}

fn is_switchable_call(name: &str) -> bool {
    name == "histogram_sum" || name == "histogram_count"
}

fn is_switchable_agg(op: ItemType) -> bool {
    op == ItemType::Sum || op == ItemType::Avg
}

fn vector_selector_contains_non_exact_metric_name_matcher(expr: Option<&Expr>) -> bool {
    let Some(expr) = expr else {
        return true;
    };
    match expr {
        Expr::VectorSelector(vs) => vs
            .label_matchers
            .iter()
            .any(|m| m.name == METRIC_NAME && m.match_type != MatchType::Equal),
        Expr::MatrixSelector(ms) => {
            vector_selector_contains_non_exact_metric_name_matcher(Some(&ms.vector_selector))
        }
        Expr::StepInvariant(s) => {
            vector_selector_contains_non_exact_metric_name_matcher(Some(&s.expr))
        }
        Expr::Paren(p) => vector_selector_contains_non_exact_metric_name_matcher(Some(&p.expr)),
        Expr::Unary(u) => vector_selector_contains_non_exact_metric_name_matcher(Some(&u.expr)),
        Expr::Call(c) => {
            if let Some(index) = vector_selector_argument_index(&c.func.name) {
                if index < 0 {
                    return true;
                }
                return vector_selector_contains_non_exact_metric_name_matcher(
                    c.args.0.get(index as usize),
                );
            }
            true
        }
        Expr::Aggregate(a) => {
            vector_selector_contains_non_exact_metric_name_matcher(a.expr.as_deref())
        }
        Expr::Binary(b) => {
            vector_selector_contains_non_exact_metric_name_matcher(Some(&b.lhs))
                || vector_selector_contains_non_exact_metric_name_matcher(Some(&b.rhs))
        }
        _ => true,
    }
}

fn node_children_mut(node: &mut Expr) -> Vec<&mut Expr> {
    match node {
        Expr::Aggregate(a) => {
            let mut out = Vec::new();
            if let Some(expr) = &mut a.expr {
                out.push(expr.as_mut());
            }
            if let Some(param) = &mut a.param {
                out.push(param.as_mut());
            }
            out
        }
        Expr::Binary(b) => vec![b.lhs.as_mut(), b.rhs.as_mut()],
        Expr::Call(c) => c.args.0.iter_mut().collect(),
        Expr::MatrixSelector(ms) => vec![ms.vector_selector.as_mut()],
        Expr::Subquery(s) => vec![s.expr.as_mut()],
        Expr::Paren(p) => vec![p.expr.as_mut()],
        Expr::Unary(u) => vec![u.expr.as_mut()],
        Expr::StepInvariant(s) => vec![s.expr.as_mut()],
        Expr::Duration(d) => {
            let mut out = Vec::new();
            if let Some(lhs) = &mut d.lhs {
                out.push(lhs.as_mut());
            }
            if let Some(rhs) = &mut d.rhs {
                out.push(rhs.as_mut());
            }
            out
        }
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => Vec::new(),
    }
}

impl crate::optimize::AstOptimizationPass for ReorderHistogramAggregation {
    fn name(&self) -> &str {
        "Reorder histogram aggregation"
    }

    fn apply(&mut self, expression: String) -> Result<String, String> {
        let mut expr = crate::expression::parse_expression(&expression)?;
        self.apply_expr(&mut expr)?;
        Ok(expr.to_string())
    }
}
