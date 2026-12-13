//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/subqueryspinoff/wrapper.go

use mimir_promql::{Expr, Function, ValueType};

use crate::planning::core::{
    SCALAR_EVALUATION_ROOT_FUNCTION_NAME, VECTOR_EVALUATION_ROOT_FUNCTION_NAME,
};

pub trait EvaluationRootWrapper {
    fn wrap_downstream_query(&self, expr: Expr) -> Result<Expr, String>;
    fn wrap_subquery(&self, subquery: &mut mimir_promql::SubqueryExpr) -> Result<Expr, String>;
}

pub fn evaluation_root_wrapper() -> EvaluationRootWrapperImpl {
    EvaluationRootWrapperImpl
}

pub struct EvaluationRootWrapperImpl;

impl EvaluationRootWrapper for EvaluationRootWrapperImpl {
    fn wrap_downstream_query(&self, expr: Expr) -> Result<Expr, String> {
        match expr.value_type() {
            ValueType::Vector => Ok(wrap_in_vector_evaluation_root(expr)),
            ValueType::Scalar => Ok(wrap_in_scalar_evaluation_root(expr)),
            ValueType::Matrix | ValueType::String => Ok(expr),
            other => Err(format!(
                "evaluationRootWrapper: unsupported expression type {other:?}"
            )),
        }
    }

    fn wrap_subquery(&self, subquery: &mut mimir_promql::SubqueryExpr) -> Result<Expr, String> {
        *subquery.expr = wrap_in_vector_evaluation_root((*subquery.expr).clone());
        Ok(Expr::Subquery(Box::new(subquery.clone())))
    }
}

fn evaluation_root_function(name: &str) -> Function {
    Function {
        name: name.to_string(),
        arg_types: vec![ValueType::Vector],
        variadic: 0,
        return_type: if name == VECTOR_EVALUATION_ROOT_FUNCTION_NAME {
            ValueType::Vector
        } else {
            ValueType::Scalar
        },
        experimental: false,
    }
}

fn wrap_in_vector_evaluation_root(expr: Expr) -> Expr {
    Expr::Call(Box::new(mimir_promql::Call {
        func: evaluation_root_function(VECTOR_EVALUATION_ROOT_FUNCTION_NAME),
        args: mimir_promql::Expressions(vec![expr]),
        pos_range: Default::default(),
    }))
}

fn wrap_in_scalar_evaluation_root(expr: Expr) -> Expr {
    Expr::Call(Box::new(mimir_promql::Call {
        func: evaluation_root_function(SCALAR_EVALUATION_ROOT_FUNCTION_NAME),
        args: mimir_promql::Expressions(vec![expr]),
        pos_range: Default::default(),
    }))
}
