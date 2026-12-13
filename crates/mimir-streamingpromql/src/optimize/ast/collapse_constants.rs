//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/collapse_constants.go

use mimir_promql::{Expr, ItemType, NumberLiteral};

pub struct CollapseConstants;

impl CollapseConstants {
    pub fn name(&self) -> &str {
        "Collapse constants"
    }

    pub fn apply_expr(&self, expr: Expr) -> Expr {
        match expr {
            Expr::Binary(mut b) => {
                b.lhs = Box::new(self.apply_expr(*b.lhs));
                b.rhs = Box::new(self.apply_expr(*b.rhs));

                let Expr::NumberLiteral(lhs) = b.lhs.as_ref() else {
                    return Expr::Binary(b);
                };
                let Expr::NumberLiteral(rhs) = b.rhs.as_ref() else {
                    return Expr::Binary(b);
                };

                let Some(value) = self.convert_to_constant(lhs.val, rhs.val, b.op) else {
                    return Expr::Binary(b);
                };

                Expr::NumberLiteral(NumberLiteral {
                    val: value,
                    duration: false,
                    pos_range: b.position_range(),
                })
            }
            Expr::Aggregate(mut a) => {
                if let Some(expr) = a.expr.take() {
                    a.expr = Some(Box::new(self.apply_expr(*expr)));
                }
                if let Some(param) = a.param.take() {
                    a.param = Some(Box::new(self.apply_expr(*param)));
                }
                Expr::Aggregate(a)
            }
            Expr::Call(mut c) => {
                c.args.0 = c
                    .args
                    .0
                    .into_iter()
                    .map(|arg| self.apply_expr(arg))
                    .collect();
                Expr::Call(c)
            }
            Expr::Subquery(mut s) => {
                s.expr = Box::new(self.apply_expr(*s.expr));
                Expr::Subquery(s)
            }
            Expr::Unary(mut u) => {
                let inner = self.apply_expr(*u.expr);
                if let Expr::NumberLiteral(mut n) = inner {
                    match u.op {
                        ItemType::Sub => {
                            n.val = -n.val;
                            return Expr::NumberLiteral(n);
                        }
                        ItemType::Add => return Expr::NumberLiteral(n),
                        _ => {
                            u.expr = Box::new(Expr::NumberLiteral(n));
                            return Expr::Unary(u);
                        }
                    }
                }
                u.expr = Box::new(inner);
                Expr::Unary(u)
            }
            Expr::Paren(mut p) => {
                p.expr = Box::new(self.apply_expr(*p.expr));
                if matches!(p.expr.as_ref(), Expr::NumberLiteral(_)) {
                    return *p.expr;
                }
                Expr::Paren(p)
            }
            Expr::StepInvariant(mut s) => {
                s.expr = Box::new(self.apply_expr(*s.expr));
                if matches!(s.expr.as_ref(), Expr::NumberLiteral(_)) {
                    return *s.expr;
                }
                Expr::StepInvariant(s)
            }
            Expr::VectorSelector(_)
            | Expr::MatrixSelector(_)
            | Expr::StringLiteral(_)
            | Expr::NumberLiteral(_)
            | Expr::Duration(_) => expr,
        }
    }

    fn convert_to_constant(&self, lhs: f64, rhs: f64, op: ItemType) -> Option<f64> {
        match op {
            ItemType::Add => Some(lhs + rhs),
            ItemType::Sub => Some(lhs - rhs),
            ItemType::Mul => Some(lhs * rhs),
            ItemType::Div => Some(lhs / rhs),
            ItemType::Mod => Some(lhs % rhs),
            ItemType::Pow => Some(mimir_common::math_util::pow(lhs, rhs)),
            ItemType::Atan2 => Some(mimir_common::math_util::atan2(lhs, rhs)),
            _ => None,
        }
    }
}

impl crate::optimize::AstOptimizationPass for CollapseConstants {
    fn name(&self) -> &str {
        "Collapse constants"
    }

    fn apply(&mut self, expression: String) -> Result<String, String> {
        let expr = crate::expression::parse_expression(&expression)?;
        Ok(self.apply_expr(expr).to_string())
    }
}
