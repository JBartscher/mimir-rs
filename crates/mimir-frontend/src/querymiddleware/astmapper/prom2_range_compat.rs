//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/prom2_range_compat.go.

use mimir_promql::Expr;

use super::astmapper::{ASTExprMapper, ASTMapper, MapContext};

pub struct Prom2RangeCompat;

impl Prom2RangeCompat {
    pub fn new() -> ASTExprMapper<Prom2RangeCompat> {
        ASTExprMapper::new(Self)
    }

    pub fn map_expr_with_ctx(&mut self, ctx: &MapContext, expr: Expr) -> Result<Expr, String> {
        let _ = ctx;
        let mut mapper = Self;
        let mut ast = ASTExprMapper::new(Prom2RangeCompat);
        ast.map_with_ctx(ctx, expr).inspect(|mapped| {
            let _ = (&mut mapper, mapped);
        })
    }
}

impl super::astmapper::ExprMapper for Prom2RangeCompat {
    fn map_expr(&mut self, expr: Expr) -> Result<(Expr, bool), String> {
        let Expr::Subquery(mut sq) = expr else {
            return Ok((expr, false));
        };
        if sq.range_ns == sq.step_ns {
            sq.range_ns += 1_000_000;
        }
        Ok((Expr::Subquery(sq), false))
    }
}

pub fn new_prom2_range_compat() -> impl ASTMapper {
    Prom2RangeCompat::new()
}
