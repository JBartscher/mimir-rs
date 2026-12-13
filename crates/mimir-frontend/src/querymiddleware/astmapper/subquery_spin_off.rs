//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/subquery_spin_off.go.

use std::time::Duration;

use mimir_promql::{Expr, ItemType, NumberLiteral, PositionRange};

use super::astmapper::{clone_expr, ASTExprMapper};
use super::parallel::can_parallelize;
use super::subquery_spin_off_stats::SubquerySpinOffMapperStats;
use super::subquery_spin_off_wrapper::SubquerySpinOffWrapper;

pub const SUBQUERY_METRIC_NAME: &str = "__subquery_spinoff__";
pub const SUBQUERY_QUERY_LABEL_NAME: &str = "__query__";
pub const SUBQUERY_RANGE_LABEL_NAME: &str = "__range__";
pub const SUBQUERY_STEP_LABEL_NAME: &str = "__step__";
pub const SUBQUERY_OFFSET_LABEL_NAME: &str = "__offset__";

pub const DOWNSTREAM_QUERY_METRIC_NAME: &str = "__downstream_query__";
pub const DOWNSTREAM_QUERY_LABEL_NAME: &str = "__query__";

pub struct SubquerySpinOffMapper<'a> {
    pub wrapper: &'a dyn SubquerySpinOffWrapper,
    pub default_step_func: Option<&'a dyn Fn(i64) -> i64>,
    pub spin_off_simple_subqueries: bool,
    pub stats: SubquerySpinOffMapperStats,
}

impl<'a> SubquerySpinOffMapper<'a> {
    pub fn new(
        wrapper: &'a dyn SubquerySpinOffWrapper,
        default_step_func: Option<&'a dyn Fn(i64) -> i64>,
        stats: SubquerySpinOffMapperStats,
        spin_off_simple_subqueries: bool,
    ) -> ASTExprMapper<Self> {
        ASTExprMapper::new(Self {
            wrapper,
            default_step_func,
            spin_off_simple_subqueries,
            stats,
        })
    }

    fn downstream_query(&self, expr: Expr) -> Result<(Expr, bool), String> {
        if count_selectors(&expr) == 0 {
            return Ok((expr, true));
        }
        self.stats.add_downstream_query();
        Ok((self.wrapper.wrap_downstream_query(&expr)?, true))
    }

    fn subquery_can_be_spun_off(&self, sq: &mimir_promql::SubqueryExpr) -> (bool, bool) {
        if sq.start_or_end != ItemType::Eof || sq.timestamp.is_some() {
            return (false, false);
        }
        if sq.range_ns < 3_600_000_000_000 {
            return (false, false);
        }
        let selectors = count_selectors(&sq.expr);
        if selectors == 0 {
            return (false, true);
        }
        if selectors == 1 && !is_complex_expr(&sq.expr) && !self.spin_off_simple_subqueries {
            return (false, false);
        }
        (true, false)
    }

    fn has_subquery_in_children(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Subquery(sq) => self.subquery_can_be_spun_off(sq).0,
            _ => expr
                .children()
                .iter()
                .any(|child| self.has_subquery_in_children(child)),
        }
    }
}

impl super::astmapper::ExprMapper for SubquerySpinOffMapper<'_> {
    fn map_expr(&mut self, expr: Expr) -> Result<(Expr, bool), String> {
        let expr = clone_expr(&expr)?;
        match expr {
            Expr::Call(mut call) => {
                if call.args.0.is_empty() {
                    return Ok((Expr::Call(call), false));
                }
                let last_idx = call.args.0.len() - 1;
                if let Expr::Subquery(sq) = &call.args.0[last_idx] {
                    let (can_spin, constant) = self.subquery_can_be_spun_off(sq);
                    if constant {
                        return Ok((Expr::Call(call), true));
                    }
                    if !can_spin {
                        return self.downstream_query(Expr::Call(call));
                    }
                    let mut step = Duration::from_nanos(sq.step_ns.max(0) as u64);
                    if sq.step_ns == 0 {
                        let Some(default_step) = self.default_step_func else {
                            return Err("defaultStepFunc is not set".to_string());
                        };
                        step = Duration::from_millis(
                            default_step(sq.range_ns / 1_000_000).max(0) as u64
                        );
                    }
                    let step_ns = step.as_nanos() as i64;
                    if step_ns <= 0 || sq.range_ns / step_ns < 10 {
                        return self.downstream_query(Expr::Call(call));
                    }
                    let wrapped = self.wrapper.wrap_subquery(sq, step)?;
                    call.args.0[last_idx] = wrapped;
                    self.stats.add_spun_off_subquery();
                    return Ok((Expr::Call(call), true));
                }
                self.downstream_query(Expr::Call(call))
            }
            other => {
                if can_parallelize(&other) {
                    return self.downstream_query(other);
                }
                if !self.has_subquery_in_children(&other) {
                    return self.downstream_query(other);
                }
                Ok((other, false))
            }
        }
    }
}

fn is_complex_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery(_) => true,
        Expr::Aggregate(a) => a.expr.as_deref().is_some_and(|e| count_selectors(e) > 0),
        Expr::Call(call) => call
            .args
            .0
            .iter()
            .any(|arg| matches!(arg, Expr::MatrixSelector(_)) || is_complex_expr(arg)),
        _ => expr.children().iter().any(is_complex_expr),
    }
}

pub fn count_selectors(expr: &Expr) -> i64 {
    match expr {
        Expr::VectorSelector(_) | Expr::MatrixSelector(_) => 1,
        _ => expr.children().iter().map(count_selectors).sum(),
    }
}

pub fn is_subquery_constant_expr(expr: &Expr) -> bool {
    count_selectors(expr) == 0
}

#[allow(dead_code)]
fn unused_number() -> NumberLiteral {
    NumberLiteral {
        val: 0.0,
        duration: false,
        pos_range: PositionRange::default(),
    }
}
