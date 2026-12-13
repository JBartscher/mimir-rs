//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/subqueryspinoff/optimization_pass.go
//!
//! Includes the mapping logic from
//! pkg/frontend/querymiddleware/astmapper/subquery_spin_off.go and the Map()
//! orchestration from pkg/frontend/querymiddleware/subqueryspinoff/spinoff.go.

use mimir_promql::{Expr, ItemType};

use crate::optimize::ast::sharding::astmapper::{can_parallelize, count_selectors};

use super::wrapper::EvaluationRootWrapper;

pub const SKIPPED_REASON_PARSING_FAILED: &str = "parsing-failed";
pub const SKIPPED_REASON_MAPPING_FAILED: &str = "mapping-failed";
pub const SKIPPED_REASON_NO_SUBQUERIES: &str = "no-subqueries";
pub const SKIPPED_REASON_DOWNSTREAM_QUERIES: &str = "too-many-downstream-queries";

pub trait Limits {
    fn subquery_spin_off_enabled(&self, tenant: &str) -> bool;
}

#[derive(Clone, Debug, Default)]
pub struct SpinOffOptions {
    pub spin_off_simple_subqueries: bool,
    pub spin_off_with_excess_downstream_queries: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Metrics {
    pub attempts: u64,
    pub successes: u64,
    pub skipped_parsing_failed: u64,
    pub skipped_mapping_failed: u64,
    pub skipped_no_subqueries: u64,
    pub skipped_too_many_downstream_queries: u64,
}

#[derive(Clone, Debug, Default)]
struct MapperStats {
    spun_off_subqueries: usize,
    downstream_queries: usize,
}

pub struct OptimizationPass<L: Limits, W: EvaluationRootWrapper> {
    pub limits: L,
    pub default_step_func: Box<dyn Fn(i64) -> i64 + Send + Sync>,
    pub options: SpinOffOptions,
    pub wrapper: W,
    pub metrics: Metrics,
}

impl<L: Limits, W: EvaluationRootWrapper> OptimizationPass<L, W> {
    pub fn new(
        limits: L,
        default_step_func: Box<dyn Fn(i64) -> i64 + Send + Sync>,
        options: SpinOffOptions,
        wrapper: W,
    ) -> Self {
        Self {
            limits,
            default_step_func,
            options,
            wrapper,
            metrics: Metrics::default(),
        }
    }

    pub fn name(&self) -> &str {
        "Subquery spin-off"
    }

    pub fn apply(
        &mut self,
        expr: &mut Expr,
        time_range: crate::types::QueryTimeRange,
        tenant: &str,
    ) -> Result<bool, String> {
        if !time_range.is_instant {
            return Ok(false);
        }
        if !self.limits.subquery_spin_off_enabled(tenant) {
            return Ok(false);
        }

        self.metrics.attempts += 1;

        let mut stats = MapperStats::default();
        let mut mapper = SpinOffMapper {
            wrapper: &self.wrapper,
            default_step_func: self.default_step_func.as_ref(),
            options: &self.options,
            stats: &mut stats,
        };

        let mut spin_off_query = expr.clone();
        if mapper.map(&mut spin_off_query).is_err() {
            self.metrics.skipped_mapping_failed += 1;
            return Ok(false);
        }

        if stats.spun_off_subqueries == 0 {
            self.metrics.skipped_no_subqueries += 1;
            return Ok(false);
        }

        if !self.options.spin_off_with_excess_downstream_queries
            && stats.downstream_queries > stats.spun_off_subqueries
        {
            self.metrics.skipped_too_many_downstream_queries += 1;
            return Ok(false);
        }

        self.metrics.successes += 1;
        *expr = spin_off_query;
        Ok(true)
    }
}

struct SpinOffMapper<'a, W: EvaluationRootWrapper> {
    wrapper: &'a W,
    default_step_func: &'a dyn Fn(i64) -> i64,
    options: &'a SpinOffOptions,
    stats: &'a mut MapperStats,
}

impl<W: EvaluationRootWrapper> SpinOffMapper<'_, W> {
    fn map(&mut self, expr: &mut Expr) -> Result<bool, String> {
        let (mapped, finished) = self.map_expr(expr)?;
        if finished {
            return Ok(true);
        }
        self.map_children(expr)?;
        Ok(mapped)
    }

    fn map_children(&mut self, expr: &mut Expr) -> Result<(), String> {
        match expr {
            Expr::Aggregate(a) => {
                if let Some(inner) = &mut a.expr {
                    self.map(inner)?;
                }
                if let Some(param) = &mut a.param {
                    self.map(param)?;
                }
            }
            Expr::Binary(b) => {
                self.map(&mut b.lhs)?;
                self.map(&mut b.rhs)?;
            }
            Expr::Call(c) => {
                for arg in &mut c.args.0 {
                    self.map(arg)?;
                }
            }
            Expr::Subquery(s) => {
                self.map(&mut s.expr)?;
            }
            Expr::Paren(p) => {
                self.map(&mut p.expr)?;
            }
            Expr::Unary(u) => {
                self.map(&mut u.expr)?;
            }
            Expr::StepInvariant(s) => {
                self.map(&mut s.expr)?;
            }
            Expr::MatrixSelector(ms) => {
                self.map(&mut ms.vector_selector)?;
            }
            Expr::Duration(d) => {
                if let Some(lhs) = &mut d.lhs {
                    self.map(lhs)?;
                }
                if let Some(rhs) = &mut d.rhs {
                    self.map(rhs)?;
                }
            }
            Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => {}
        }
        Ok(())
    }

    fn map_expr(&mut self, expr: &mut Expr) -> Result<(bool, bool), String> {
        if let Expr::Call(call) = expr {
            if !call.args.0.is_empty() {
                let last_arg_idx = call.args.0.len() - 1;
                if let Expr::Subquery(sq) = &mut call.args.0[last_arg_idx] {
                    let (can_be_spun_off, is_constant) = self.subquery_can_be_spun_off(sq);
                    if is_constant {
                        return Ok((true, true));
                    }
                    if !can_be_spun_off {
                        let (changed, _) = self.downstream_query(expr)?;
                        return Ok((changed, true));
                    }

                    let mut step = sq.step_ns;
                    if step == 0 {
                        let range_ms = sq.range_ns / 1_000_000;
                        step = (self.default_step_func)(range_ms) * 1_000_000;
                    }
                    let number_of_steps = sq.range_ns / step;
                    if number_of_steps < 10 {
                        let (changed, _) = self.downstream_query(expr)?;
                        return Ok((changed, true));
                    }

                    let wrapped = self.wrapper.wrap_subquery(sq)?;
                    call.args.0[last_arg_idx] = wrapped;
                    self.stats.spun_off_subqueries += 1;
                    return Ok((true, true));
                }
            }
            let (changed, _) = self.downstream_query(expr)?;
            return Ok((changed, true));
        }

        if can_parallelize(expr) {
            let (changed, _) = self.downstream_query(expr)?;
            return Ok((changed, true));
        }
        if !self.has_subquery_in_children(expr) {
            let (changed, _) = self.downstream_query(expr)?;
            return Ok((changed, true));
        }
        Ok((false, false))
    }

    fn downstream_query(&mut self, expr: &mut Expr) -> Result<(bool, bool), String> {
        if count_selectors(expr) == 0 {
            return Ok((true, true));
        }
        self.stats.downstream_queries += 1;
        let original = expr.clone();
        let wrapped = self.wrapper.wrap_downstream_query(original)?;
        *expr = wrapped;
        Ok((true, true))
    }

    fn has_subquery_in_children(&self, expr: &Expr) -> bool {
        if let Expr::Subquery(s) = expr {
            return self.subquery_can_be_spun_off(s).0;
        }
        for child in expr.children() {
            if self.has_subquery_in_children(&child) {
                return true;
            }
        }
        false
    }

    fn subquery_can_be_spun_off(&self, sq: &mimir_promql::SubqueryExpr) -> (bool, bool) {
        if sq.start_or_end != ItemType::Eof || sq.timestamp.is_some() {
            return (false, false);
        }
        if sq.range_ns < 3_600_000_000_000 {
            return (false, false);
        }
        let selectors_count = count_selectors(&sq.expr);
        if selectors_count == 0 {
            return (false, true);
        }
        if selectors_count == 1
            && !self.is_complex_expr(&sq.expr)
            && !self.options.spin_off_simple_subqueries
        {
            return (false, false);
        }
        (true, false)
    }

    fn is_complex_expr(&self, expr: &Expr) -> bool {
        match expr {
            Expr::Subquery(_) => true,
            Expr::Aggregate(a) => a
                .expr
                .as_deref()
                .is_some_and(|inner| count_selectors(inner) > 0),
            Expr::Call(c) => c
                .args
                .0
                .iter()
                .any(|arg| matches!(arg, Expr::MatrixSelector(_)) || self.is_complex_expr(arg)),
            _ => expr
                .children()
                .iter()
                .any(|child| self.is_complex_expr(child)),
        }
    }
}
