//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/astmapper.go.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_common::errors::ContextError;
use mimir_promql::{
    AggregateExpr, BinaryExpr, Call, DurationExpr, Expr, MatrixSelector, NumberLiteral, ParenExpr,
    PositionRange, StepInvariantExpr, StringLiteral, SubqueryExpr, UnaryExpr,
    VectorMatchCardinality, VectorMatchFillValues, VectorMatching, VectorSelector,
};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

/// Cooperative stand-in for Go's context.Context.
#[derive(Clone, Debug, Default)]
pub struct MapContext {
    cancelled: Arc<AtomicBool>,
    deadline: Option<Instant>,
}

impl MapContext {
    pub fn background() -> Self {
        Self::default()
    }

    pub fn cancelled() -> Self {
        let ctx = Self::default();
        ctx.cancelled.store(true, Ordering::SeqCst);
        ctx
    }

    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            deadline: Some(Instant::now() + timeout),
        }
    }

    pub fn with_relative_timeout(&self, timeout: Duration) -> Self {
        Self {
            cancelled: self.cancelled.clone(),
            deadline: Some(Instant::now() + timeout),
        }
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    pub fn err(&self) -> Option<ContextError> {
        if self.cancelled.load(Ordering::SeqCst) {
            return Some(ContextError::Canceled);
        }
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            return Some(ContextError::DeadlineExceeded);
        }
        None
    }

    fn check(&self) -> Result<(), String> {
        self.err().map_or(Ok(()), |e| Err(e.to_string()))
    }
}

/// ASTMapper maps one expression tree to another.
pub trait ASTMapper {
    fn map(&mut self, expr: Expr) -> Result<Expr, String>;
}

/// ExprMapper maps a single expression, returning finished=true when no further
/// recursion into its children is required.
pub trait ExprMapper {
    fn map_expr(&mut self, expr: Expr) -> Result<(Expr, bool), String>;
}

pub trait ExprMapperWithState: ExprMapper {
    fn has_changed(&self) -> bool;
}

/// Composition of mappers, applied in registration order.
pub struct MultiMapper {
    pub mappers: Vec<Box<dyn ASTMapper>>,
}

impl MultiMapper {
    pub fn new(mappers: Vec<Box<dyn ASTMapper>>) -> Self {
        Self { mappers }
    }

    pub fn register(&mut self, mapper: Box<dyn ASTMapper>) {
        self.mappers.push(mapper);
    }
}

impl ASTMapper for MultiMapper {
    fn map(&mut self, expr: Expr) -> Result<Expr, String> {
        if self.mappers.is_empty() {
            return Err("MultiMapper: No mappers registered".to_string());
        }
        let mut result = expr;
        for mapper in &mut self.mappers {
            result = mapper.map(result)?;
        }
        Ok(result)
    }
}

/// ASTMapper adapter for an ExprMapper.
pub struct ASTExprMapper<M: ExprMapper> {
    pub mapper: M,
}

impl<M: ExprMapper> ASTExprMapper<M> {
    pub fn new(mapper: M) -> Self {
        Self { mapper }
    }

    pub fn map(&mut self, expr: Expr) -> Result<Expr, String> {
        self.map_with_ctx(&MapContext::background(), expr)
    }

    pub fn map_with_ctx(&mut self, ctx: &MapContext, expr: Expr) -> Result<Expr, String> {
        map_expr_recursive_with_ctx(&mut self.mapper, ctx, expr)
    }
}

impl<M: ExprMapper> ASTMapper for ASTExprMapper<M> {
    fn map(&mut self, expr: Expr) -> Result<Expr, String> {
        ASTExprMapper::map(self, expr)
    }
}

pub struct ASTExprMapperWithState<M: ExprMapperWithState> {
    pub mapper: M,
}

impl<M: ExprMapperWithState> ASTExprMapperWithState<M> {
    pub fn new(mapper: M) -> Self {
        Self { mapper }
    }

    pub fn map(&mut self, expr: Expr) -> Result<Expr, String> {
        map_expr_recursive_with_ctx(&mut self.mapper, &MapContext::background(), expr)
    }

    pub fn has_changed(&self) -> bool {
        self.mapper.has_changed()
    }
}

/// Recursive ASTExprMapper.Map implementation.
pub fn map_expr_recursive_with_ctx<M: ExprMapper + ?Sized>(
    mapper: &mut M,
    ctx: &MapContext,
    expr: Expr,
) -> Result<Expr, String> {
    ctx.check()?;
    let (expr, finished) = mapper.map_expr(expr)?;
    if finished {
        return Ok(expr);
    }
    map_children(mapper, ctx, expr)
}

fn map_children<M: ExprMapper + ?Sized>(
    mapper: &mut M,
    ctx: &MapContext,
    expr: Expr,
) -> Result<Expr, String> {
    match expr {
        Expr::Aggregate(mut e) => {
            e.expr = map_opt(mapper, ctx, e.expr)?;
            if e.param.is_some() {
                e.param = map_opt(mapper, ctx, e.param)?;
            }
            Ok(Expr::Aggregate(e))
        }
        Expr::Binary(mut e) => {
            e.lhs = Box::new(map_expr_recursive_with_ctx(mapper, ctx, *e.lhs)?);
            e.rhs = Box::new(map_expr_recursive_with_ctx(mapper, ctx, *e.rhs)?);
            Ok(Expr::Binary(e))
        }
        Expr::Call(mut e) => {
            for arg in &mut e.args.0 {
                let current = std::mem::replace(
                    arg,
                    Expr::NumberLiteral(NumberLiteral {
                        val: 0.0,
                        duration: false,
                        pos_range: PositionRange::default(),
                    }),
                );
                *arg = map_expr_recursive_with_ctx(mapper, ctx, current)?;
            }
            Ok(Expr::Call(e))
        }
        Expr::Subquery(mut e) => {
            e.expr = Box::new(map_expr_recursive_with_ctx(mapper, ctx, *e.expr)?);
            Ok(Expr::Subquery(e))
        }
        Expr::Paren(mut e) => {
            e.expr = Box::new(map_expr_recursive_with_ctx(mapper, ctx, *e.expr)?);
            Ok(Expr::Paren(e))
        }
        Expr::Unary(mut e) => {
            e.expr = Box::new(map_expr_recursive_with_ctx(mapper, ctx, *e.expr)?);
            Ok(Expr::Unary(e))
        }
        Expr::StepInvariant(mut e) => {
            e.expr = Box::new(map_expr_recursive_with_ctx(mapper, ctx, *e.expr)?);
            Ok(Expr::StepInvariant(e))
        }
        Expr::MatrixSelector(mut e) => {
            e.vector_selector = Box::new(map_expr_recursive_with_ctx(
                mapper,
                ctx,
                *e.vector_selector,
            )?);
            Ok(Expr::MatrixSelector(e))
        }
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::VectorSelector(_) => Ok(expr),
        Expr::Duration(_) => {
            Err("ASTExprMapper: unhandled expr type *parser.DurationExpr".to_string())
        }
    }
}

fn map_opt<M: ExprMapper + ?Sized>(
    mapper: &mut M,
    ctx: &MapContext,
    expr: Option<Box<Expr>>,
) -> Result<Option<Box<Expr>>, String> {
    match expr {
        Some(e) => Ok(Some(Box::new(map_expr_recursive_with_ctx(
            mapper, ctx, *e,
        )?))),
        None => Ok(None),
    }
}

pub fn clone_and_map<M: ExprMapper + ?Sized>(mapper: &mut M, expr: &Expr) -> Result<Expr, String> {
    let cloned = clone_expr(expr)?;
    map_expr_recursive_with_ctx(mapper, &MapContext::background(), cloned)
}

pub fn clone_timestamp(ts: Option<i64>) -> Option<i64> {
    ts
}

pub fn clone_duration_expr(expr: Option<Box<Expr>>) -> Result<Option<Box<Expr>>, String> {
    match expr {
        None => Ok(None),
        Some(e) => match *e {
            Expr::Duration(d) => Ok(Some(Box::new(Expr::Duration(Box::new(DurationExpr {
                op: d.op,
                lhs: clone_duration_expr(d.lhs)?,
                rhs: clone_duration_expr(d.rhs)?,
                wrapped: d.wrapped,
                start_pos: d.start_pos,
                end_pos: d.end_pos,
            }))))),
            other => Ok(Some(Box::new(clone_expr(&other)?))),
        },
    }
}

/// Deep clone matching astmapper.CloneExpr.
pub fn clone_expr(expr: &Expr) -> Result<Expr, String> {
    match expr {
        Expr::Binary(e) => {
            let lhs = clone_expr(&e.lhs)?;
            let rhs = clone_expr(&e.rhs)?;
            let vm = e.vector_matching.as_ref().map(|vm| VectorMatching {
                card: vm.card,
                matching_labels: vm.matching_labels.clone(),
                on: vm.on,
                include: vm.include.clone(),
                fill_values: VectorMatchFillValues {
                    lhs: vm.fill_values.lhs,
                    rhs: vm.fill_values.rhs,
                },
            });
            let mut cloned = (**e).clone();
            cloned.lhs = Box::new(lhs);
            cloned.rhs = Box::new(rhs);
            cloned.vector_matching = vm;
            Ok(Expr::Binary(Box::new(cloned)))
        }
        Expr::Call(e) => {
            let mut args = Vec::with_capacity(e.args.0.len());
            for arg in &e.args.0 {
                args.push(clone_expr(arg)?);
            }
            Ok(Expr::Call(Box::new(Call {
                func: e.func.clone(),
                args: mimir_promql::Expressions(args),
                pos_range: e.pos_range,
            })))
        }
        Expr::VectorSelector(e) => {
            let mut matchers = Vec::with_capacity(e.label_matchers.len());
            for m in &e.label_matchers {
                matchers.push(
                    LabelMatcher::new(m.match_type, m.name.clone(), m.value.clone())
                        .map_err(|err| err.to_string())?,
                );
            }
            let mut cloned = (**e).clone();
            cloned.label_matchers = matchers;
            cloned.original_offset_expr = clone_duration_expr(e.original_offset_expr.clone())?;
            Ok(Expr::VectorSelector(Box::new(cloned)))
        }
        Expr::MatrixSelector(e) => Ok(Expr::MatrixSelector(Box::new(MatrixSelector {
            vector_selector: Box::new(clone_expr(&e.vector_selector)?),
            range_ns: e.range_ns,
            range_expr: clone_duration_expr(e.range_expr.clone())?,
            end_pos: e.end_pos,
        }))),
        Expr::Subquery(e) => Ok(Expr::Subquery(Box::new(SubqueryExpr {
            expr: Box::new(clone_expr(&e.expr)?),
            range_ns: e.range_ns,
            range_expr: clone_duration_expr(e.range_expr.clone())?,
            original_offset_ns: e.original_offset_ns,
            original_offset_expr: clone_duration_expr(e.original_offset_expr.clone())?,
            offset_ns: e.offset_ns,
            timestamp: e.timestamp,
            start_or_end: e.start_or_end,
            step_ns: e.step_ns,
            step_expr: clone_duration_expr(e.step_expr.clone())?,
            end_pos: e.end_pos,
        }))),
        Expr::Aggregate(e) => {
            let mut cloned = (**e).clone();
            cloned.expr = clone_opt(e.expr.as_deref())?;
            cloned.param = clone_opt(e.param.as_deref())?;
            cloned.grouping = e.grouping.clone();
            Ok(Expr::Aggregate(Box::new(cloned)))
        }
        Expr::NumberLiteral(e) => Ok(Expr::NumberLiteral(NumberLiteral {
            val: e.val,
            duration: e.duration,
            pos_range: e.pos_range,
        })),
        Expr::StringLiteral(e) => Ok(Expr::StringLiteral(StringLiteral {
            val: e.val.clone(),
            raw: e.raw.clone(),
            pos_range: e.pos_range,
        })),
        Expr::Unary(e) => Ok(Expr::Unary(Box::new(UnaryExpr {
            op: e.op,
            expr: Box::new(clone_expr(&e.expr)?),
            start_pos: e.start_pos,
        }))),
        Expr::Paren(e) => Ok(Expr::Paren(Box::new(ParenExpr {
            expr: Box::new(clone_expr(&e.expr)?),
            pos_range: e.pos_range,
        }))),
        Expr::StepInvariant(e) => Ok(Expr::StepInvariant(Box::new(StepInvariantExpr {
            expr: Box::new(clone_expr(&e.expr)?),
        }))),
        Expr::Duration(e) => clone_duration_expr(Some(Box::new(Expr::Duration(e.clone()))))
            .map(|opt| *opt.unwrap_or_else(|| Box::new(Expr::Duration(e.clone())))),
    }
}

fn clone_opt(expr: Option<&Expr>) -> Result<Option<Box<Expr>>, String> {
    match expr {
        Some(e) => Ok(Some(Box::new(clone_expr(e)?))),
        None => Ok(None),
    }
}

pub fn clone_vector_selector(selector: &VectorSelector) -> Result<VectorSelector, String> {
    match clone_expr(&Expr::VectorSelector(Box::new(selector.clone())))? {
        Expr::VectorSelector(v) => Ok(*v),
        _ => Err("cloneExpr: expected VectorSelector".to_string()),
    }
}

pub fn matcher(name: &str, value: &str) -> Result<LabelMatcher, String> {
    LabelMatcher::new(MatchType::Equal, name, value).map_err(|e| e.to_string())
}

pub const VECTOR_MATCH_CARD_ONE_TO_ONE: VectorMatchCardinality = VectorMatchCardinality::OneToOne;

#[allow(dead_code)]
fn aggregate_expr_ref(expr: &AggregateExpr) -> &AggregateExpr {
    expr
}

#[allow(dead_code)]
fn binary_expr_ref(expr: &BinaryExpr) -> &BinaryExpr {
    expr
}

#[allow(dead_code)]
fn matrix_selector_ref(expr: &MatrixSelector) -> &MatrixSelector {
    expr
}

#[allow(dead_code)]
fn subquery_expr_ref(expr: &SubqueryExpr) -> &SubqueryExpr {
    expr
}
