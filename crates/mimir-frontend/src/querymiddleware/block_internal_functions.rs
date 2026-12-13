//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/block_internal_functions.go.

use std::collections::BTreeSet;
use std::sync::Arc;

use mimir_promql::Expr;

use crate::querymiddleware::results_cache::Response;

pub const ERR_REQUEST_NO_QUERY: &str = "request does not contain a query";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiError {
    pub error_type: String,
    pub message: String,
}

impl ApiError {
    pub fn new(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
        }
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

pub trait BlockableRequest {
    fn parsed_query(&self) -> Option<&Expr>;
}

impl BlockableRequest for crate::querymiddleware::model_extra::PrometheusInstantQueryRequest {
    fn parsed_query(&self) -> Option<&Expr> {
        self.query_expr.as_ref()
    }
}

impl BlockableRequest for crate::querymiddleware::model_extra::PrometheusRangeQueryRequest {
    fn parsed_query(&self) -> Option<&Expr> {
        self.query_expr.as_ref()
    }
}

#[derive(Clone, Debug, Default)]
pub struct FunctionNamesSet {
    names: BTreeSet<String>,
}

impl FunctionNamesSet {
    pub fn add(&mut self, name: impl Into<String>) {
        self.names.insert(name.into());
    }

    pub fn contains(&self, name: &str) -> bool {
        self.names.contains(name)
    }
}

pub trait MetricsQueryHandler<R> {
    fn do_request(&self, request: R) -> Result<Response, ApiError>;
}

impl<R, F> MetricsQueryHandler<R> for F
where
    F: Fn(R) -> Result<Response, ApiError>,
{
    fn do_request(&self, request: R) -> Result<Response, ApiError> {
        self(request)
    }
}

#[derive(Clone)]
pub struct BlockInternalFunctionsMiddleware<R> {
    functions_to_block: Arc<FunctionNamesSet>,
    next: Arc<dyn Fn(R) -> Result<Response, ApiError> + Send + Sync>,
}

impl<R> BlockInternalFunctionsMiddleware<R> {
    pub fn new(
        functions_to_block: FunctionNamesSet,
        next: impl Fn(R) -> Result<Response, ApiError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            functions_to_block: Arc::new(functions_to_block),
            next: Arc::new(next),
        }
    }

    pub fn do_request(&self, request: R) -> Result<Response, ApiError>
    where
        R: BlockableRequest,
    {
        let expr = request
            .parsed_query()
            .ok_or_else(|| ApiError::new("internal", ERR_REQUEST_NO_QUERY))?;
        let mut forbidden = None;
        walk(expr, &mut |node| {
            if let Expr::Call(call) = node {
                if self.functions_to_block.contains(&call.func.name) {
                    forbidden = Some(call.func.name.clone());
                    return true;
                }
            }
            false
        });
        if let Some(name) = forbidden {
            return Err(ApiError::new(
                "bad_data",
                format!(
                    "expression contains internal function '{}' not permitted in queries",
                    name
                ),
            ));
        }
        (self.next)(request)
    }
}

pub fn walk<F>(expr: &Expr, f: &mut F) -> bool
where
    F: FnMut(&Expr) -> bool,
{
    if f(expr) {
        return true;
    }
    for child in expr.children() {
        if walk(&child, f) {
            return true;
        }
    }
    false
}

pub fn new_block_internal_functions_middleware<R>(
    functions_to_block: FunctionNamesSet,
    next: impl Fn(R) -> Result<Response, ApiError> + Send + Sync + 'static,
) -> BlockInternalFunctionsMiddleware<R> {
    BlockInternalFunctionsMiddleware::new(functions_to_block, next)
}
