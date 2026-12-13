//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/insert_omitted_target_info_selector.go

use mimir_promql::labels::{LabelMatcher, MatchType, METRIC_NAME};
use mimir_promql::{Expr, PositionRange, VectorSelector};

const TARGET_INFO_NAME: &str = "target_info";

pub struct InsertOmittedTargetInfoSelector;

impl InsertOmittedTargetInfoSelector {
    pub fn name(&self) -> &str {
        "Insert omitted target info selector"
    }

    pub fn apply_expr(&self, expr: &mut Expr) -> Result<(), String> {
        match expr {
            Expr::Call(call) => {
                if call.func.name == "info" {
                    match call.args.0.len() {
                        1 => {
                            call.args.0.push(Expr::VectorSelector(Box::new(
                                default_target_info_selector(call.pos_range),
                            )));
                        }
                        2 => {
                            let Expr::VectorSelector(vs) = &mut call.args.0[1] else {
                                return Err(format!(
                                    "expected second argument to 'info' function to be a VectorSelector, got {}",
                                    call.args.0[1].value_type()
                                ));
                            };
                            if !vs
                                .label_matchers
                                .iter()
                                .any(|matcher| matcher.name == METRIC_NAME)
                            {
                                vs.label_matchers.push(
                                    LabelMatcher::new(
                                        MatchType::Equal,
                                        METRIC_NAME,
                                        TARGET_INFO_NAME,
                                    )
                                    .map_err(|e| e.to_string())?,
                                );
                            }
                        }
                        len => {
                            return Err(format!(
                                "expected 'info' function to have 1 or 2 arguments, got {len}"
                            ));
                        }
                    }
                }
                for arg in &mut call.args.0 {
                    self.apply_expr(arg)?;
                }
            }
            Expr::Aggregate(a) => {
                if let Some(expr) = &mut a.expr {
                    self.apply_expr(expr)?;
                }
                if let Some(param) = &mut a.param {
                    self.apply_expr(param)?;
                }
            }
            Expr::Binary(b) => {
                self.apply_expr(&mut b.lhs)?;
                self.apply_expr(&mut b.rhs)?;
            }
            Expr::MatrixSelector(ms) => self.apply_expr(&mut ms.vector_selector)?,
            Expr::Subquery(s) => self.apply_expr(&mut s.expr)?,
            Expr::Paren(p) => self.apply_expr(&mut p.expr)?,
            Expr::Unary(u) => self.apply_expr(&mut u.expr)?,
            Expr::StepInvariant(s) => self.apply_expr(&mut s.expr)?,
            Expr::Duration(d) => {
                if let Some(lhs) = &mut d.lhs {
                    self.apply_expr(lhs)?;
                }
                if let Some(rhs) = &mut d.rhs {
                    self.apply_expr(rhs)?;
                }
            }
            Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => {}
        }
        Ok(())
    }
}

fn default_target_info_selector(info_pos: PositionRange) -> VectorSelector {
    // target_info is a valid metric name, so constructing this matcher cannot fail.
    let label_matchers = match LabelMatcher::new(MatchType::Equal, METRIC_NAME, TARGET_INFO_NAME) {
        Ok(matcher) => vec![matcher],
        Err(_) => Vec::new(),
    };
    VectorSelector {
        unquoted_utf8_names: false,
        name: TARGET_INFO_NAME.to_string(),
        original_offset_ns: 0,
        original_offset_expr: None,
        offset_ns: 0,
        timestamp: None,
        skip_histogram_buckets: false,
        start_or_end: mimir_promql::ItemType::Eof,
        label_matchers,
        bypass_empty_matcher_check: false,
        anchored: false,
        smoothed: false,
        pos_range: info_pos,
    }
}

impl crate::optimize::AstOptimizationPass for InsertOmittedTargetInfoSelector {
    fn name(&self) -> &str {
        "Insert omitted target info selector"
    }

    fn apply(&mut self, expression: String) -> Result<String, String> {
        let mut expr = crate::expression::parse_expression(&expression)?;
        self.apply_expr(&mut expr)?;
        Ok(expr.to_string())
    }
}
