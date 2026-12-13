//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/prom2_range_compat.go.

use mimir_promql::Expr;

use crate::querymiddleware::astmapper::astmapper::ASTMapper;
use crate::querymiddleware::astmapper::prom2_range_compat::new_prom2_range_compat;
use crate::querymiddleware::block_internal_functions::{ApiError, BlockableRequest};
use crate::querymiddleware::results_cache::Response;

pub trait Prom2RangeCompatLimits {
    fn prom2_range_compat(&self, tenant_id: &str) -> bool;
}

pub fn rewrite_query(query: &str) -> Result<Expr, ApiError> {
    let (expr, result) = mimir_promql::promqlext::parse_expr(query);
    result
        .map_err(|err| ApiError::new("bad_data", format!("invalid parameter \"query\": {err}")))?;
    let expr = expr.ok_or_else(|| {
        ApiError::new(
            "bad_data",
            "invalid parameter \"query\": missing expression",
        )
    })?;
    new_prom2_range_compat()
        .map(expr)
        .map_err(|err| ApiError::new("bad_data", format!("invalid parameter \"query\": {err}")))
}

pub fn prom2_range_compat_do<R>(
    tenant_ids: &[String],
    limits: &dyn Prom2RangeCompatLimits,
    request: R,
    next: impl FnOnce(R) -> Result<Response, ApiError>,
) -> Result<Response, ApiError>
where
    R: Prom2RangeCompatRequest,
{
    if let Some(rewritten) = rewritten_expr(tenant_ids, limits, || request.query()) {
        next(request.with_expr(rewritten)?)
    } else {
        next(request)
    }
}

pub(super) fn rewritten_expr(
    tenant_ids: &[String],
    limits: &dyn Prom2RangeCompatLimits,
    query: impl FnOnce() -> String,
) -> Option<Expr> {
    if tenant_ids.is_empty()
        || !tenant_ids
            .iter()
            .all(|tenant| limits.prom2_range_compat(tenant))
    {
        return None;
    }
    let original = query();
    let rewritten = rewrite_query(&original).ok()?;
    (original != rewritten.to_string()).then_some(rewritten)
}

pub trait Prom2RangeCompatRequest: BlockableRequest + Sized {
    fn query(&self) -> String;
    fn with_expr(self, expr: Expr) -> Result<Self, ApiError>;
}

impl Prom2RangeCompatRequest for crate::querymiddleware::model_extra::PrometheusRangeQueryRequest {
    fn query(&self) -> String {
        self.get_query()
    }

    fn with_expr(self, expr: Expr) -> Result<Self, ApiError> {
        Ok(
            crate::querymiddleware::model_extra::PrometheusRangeQueryRequest::with_expr(
                &self, expr,
            ),
        )
    }
}

impl Prom2RangeCompatRequest
    for crate::querymiddleware::model_extra::PrometheusInstantQueryRequest
{
    fn query(&self) -> String {
        self.get_query()
    }

    fn with_expr(self, expr: Expr) -> Result<Self, ApiError> {
        Ok(
            crate::querymiddleware::model_extra::PrometheusInstantQueryRequest::with_expr(
                &self, expr,
            ),
        )
    }
}
