//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/subqueryspinoff/optimization_pass.go
//! and wrapper.go.
//!
//! The pass reuses the query-frontend's subquery spin-off mapper like Go does, so it lives with
//! it in this crate.

use std::sync::Arc;
use std::time::Duration;

use mimir_promql::{Call, Expr, Expressions, Function, SubqueryExpr, ValueType};
use mimir_streamingpromql::planning::core::{
    SCALAR_EVALUATION_ROOT_FUNCTION_NAME, VECTOR_EVALUATION_ROOT_FUNCTION_NAME,
};
use mimir_streamingpromql::planning::{AstOptimizationPass, QueryContext, QueryParameters};

use super::astmapper::astmapper::MapContext;
use super::astmapper::subquery_spin_off_wrapper::SubquerySpinOffWrapper;
use super::mqe_sharding::tenant_ids_or_bad_data;
use super::subqueryspinoff::metrics::Metrics;
use super::subqueryspinoff::{map, Options};
use crate::v2::remoteexec::RemoteExecutionQueryContext;

/// Go `mapTimeout`, the timeout of the subquery spin-off middleware.
const MAP_TIMEOUT: Duration = Duration::from_secs(10);

pub trait SubquerySpinOffLimits: Send + Sync {
    fn subquery_spin_off_enabled(&self, user_id: &str) -> bool;
}

impl<T: super::limits::Limits + ?Sized> SubquerySpinOffLimits for T {
    fn subquery_spin_off_enabled(&self, user_id: &str) -> bool {
        super::limits::Limits::subquery_spin_off_enabled(self, user_id)
    }
}

/// Go `evaluationRootWrapper`: marks downstream queries and spun-off subqueries with the
/// `__vector_evaluation_root__` / `__scalar_evaluation_root__` functions.
#[derive(Clone, Copy, Debug, Default)]
pub struct EvaluationRootWrapper;

fn evaluation_root_function(name: &str, return_type: ValueType) -> Function {
    Function {
        name: name.to_string(),
        arg_types: vec![return_type],
        variadic: 0,
        return_type,
        experimental: false,
    }
}

fn wrap_in_vector_evaluation_root(expr: Expr) -> Expr {
    Expr::Call(Box::new(Call {
        func: evaluation_root_function(VECTOR_EVALUATION_ROOT_FUNCTION_NAME, ValueType::Vector),
        args: Expressions(vec![expr]),
        pos_range: Default::default(),
    }))
}

fn wrap_in_scalar_evaluation_root(expr: Expr) -> Expr {
    Expr::Call(Box::new(Call {
        func: evaluation_root_function(SCALAR_EVALUATION_ROOT_FUNCTION_NAME, ValueType::Scalar),
        args: Expressions(vec![expr]),
        pos_range: Default::default(),
    }))
}

impl SubquerySpinOffWrapper for EvaluationRootWrapper {
    fn wrap_downstream_query(&self, expr: &Expr) -> Result<Expr, String> {
        match expr.value_type() {
            ValueType::Vector => Ok(wrap_in_vector_evaluation_root(expr.clone())),
            ValueType::Scalar => Ok(wrap_in_scalar_evaluation_root(expr.clone())),
            // Matrices and strings can only be the whole query and contain no subquery to spin
            // off, so they stay unchanged.
            ValueType::Matrix | ValueType::String => Ok(expr.clone()),
            other => Err(format!(
                "evaluationRootWrapper: unsupported expression type {other}"
            )),
        }
    }

    fn wrap_subquery(&self, subquery: &SubqueryExpr, step: Duration) -> Result<Expr, String> {
        let mut subquery = subquery.clone();
        subquery.expr = Box::new(wrap_in_vector_evaluation_root(*subquery.expr));
        subquery.step_ns = i64::try_from(step.as_nanos()).unwrap_or(i64::MAX);
        Ok(Expr::Subquery(Box::new(subquery)))
    }
}

pub struct SubquerySpinOffOptimizationPass {
    limits: Arc<dyn SubquerySpinOffLimits>,
    default_step_func: Arc<dyn Fn(i64) -> i64 + Send + Sync>,
    metrics: Metrics,
    opts: Options,
}

impl SubquerySpinOffOptimizationPass {
    pub fn new(
        limits: Arc<dyn SubquerySpinOffLimits>,
        default_step_func: Arc<dyn Fn(i64) -> i64 + Send + Sync>,
        opts: Options,
        metrics: Metrics,
    ) -> Self {
        Self {
            limits,
            default_step_func,
            metrics,
            opts,
        }
    }
}

impl AstOptimizationPass for SubquerySpinOffOptimizationPass {
    fn name(&self) -> &str {
        "Subquery spin-off"
    }

    fn apply(
        &self,
        ctx: Option<&QueryContext>,
        expr: Expr,
        params: &QueryParameters,
    ) -> Result<Expr, String> {
        // Only instant queries spin off subqueries.
        if !params.time_range.is_instant {
            return Ok(expr);
        }
        let Some(qctx) = RemoteExecutionQueryContext::from_query_context(ctx) else {
            return Err(
                "subquery spin-off optimization pass requires the query-frontend request context"
                    .into(),
            );
        };
        let tenant_ids = tenant_ids_or_bad_data(qctx)?;
        // Opt-in, and only when enabled for every tenant of the query.
        if !tenant_ids
            .iter()
            .all(|tenant| self.limits.subquery_spin_off_enabled(tenant))
        {
            return Ok(expr);
        }

        self.metrics.spin_off_attempts.inc();
        let default_step = Arc::clone(&self.default_step_func);
        let outcome = map(
            &MapContext::background(),
            &expr,
            &EvaluationRootWrapper,
            &self.metrics,
            &move |range_ms| default_step(range_ms),
            MAP_TIMEOUT,
            self.opts,
        );
        let Some(spun_off) = outcome.expr else {
            return Ok(expr);
        };
        if let Some(stats) = qctx.request.stats() {
            stats.add_spun_off_subqueries(outcome.spun_off as u32);
        }
        Ok(spun_off)
    }
}
