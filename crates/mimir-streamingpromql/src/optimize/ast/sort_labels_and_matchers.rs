//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sort_labels_and_matchers.go

use mimir_promql::Expr;

use crate::planning::core::compare_matchers;
use crate::types::LabelMatcher;

pub struct SortLabelsAndMatchers;

impl SortLabelsAndMatchers {
    pub fn name(&self) -> &str {
        "Sort labels and matchers"
    }

    pub fn apply_expr(&self, expr: &mut Expr) -> Result<(), String> {
        self.visit(expr)
    }

    fn visit(&self, expr: &mut Expr) -> Result<(), String> {
        match expr {
            Expr::VectorSelector(vs) => {
                vs.label_matchers.sort_by(compare_matcher);
            }
            Expr::MatrixSelector(ms) => {
                if let Expr::VectorSelector(vs) = ms.vector_selector.as_mut() {
                    vs.label_matchers.sort_by(compare_matcher);
                }
            }
            Expr::Binary(b) => {
                if let Some(vm) = &mut b.vector_matching {
                    vm.matching_labels.sort();
                    vm.include.sort();
                }
                self.visit(&mut b.lhs)?;
                self.visit(&mut b.rhs)?;
            }
            Expr::Aggregate(a) => {
                a.grouping.sort();
                if let Some(expr) = &mut a.expr {
                    self.visit(expr)?;
                }
                if let Some(param) = &mut a.param {
                    self.visit(param)?;
                }
            }
            Expr::Call(c) => {
                for arg in &mut c.args.0 {
                    self.visit(arg)?;
                }
            }
            Expr::Subquery(s) => self.visit(&mut s.expr)?,
            Expr::Paren(p) => self.visit(&mut p.expr)?,
            Expr::Unary(u) => self.visit(&mut u.expr)?,
            Expr::StepInvariant(s) => self.visit(&mut s.expr)?,
            Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Duration(_) => {}
        }
        Ok(())
    }
}

fn compare_matcher(a: &LabelMatcher, b: &LabelMatcher) -> std::cmp::Ordering {
    compare_matchers(
        &a.name,
        &b.name,
        a.match_type,
        b.match_type,
        &a.value,
        &b.value,
    )
}

impl crate::optimize::AstOptimizationPass for SortLabelsAndMatchers {
    fn name(&self) -> &str {
        "Sort labels and matchers"
    }

    fn apply(&mut self, expression: String) -> Result<String, String> {
        let mut expr = crate::expression::parse_expression(&expression)?;
        self.apply_expr(&mut expr)?;
        Ok(expr.to_string())
    }
}
