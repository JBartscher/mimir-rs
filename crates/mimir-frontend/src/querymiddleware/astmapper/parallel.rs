//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/parallel.go.

use mimir_promql::{Expr, ItemType};

/// Functions that are not safe to parallelize.
pub const NON_PARALLEL_FUNCS: &[&str] = &[
    "absent",
    "absent_over_time",
    "histogram_quantile",
    "histogram_quantiles",
    "limitk",
    "limit_ratio",
    "sort_desc",
    "sort_by_label",
    "sort_by_label_desc",
    "sort",
    "time",
    "vector",
];

/// Functions with an optional argument defaulting to time().
pub const FUNCS_WITH_DEFAULT_TIME_ARG: &[&str] = &[
    "day_of_month",
    "day_of_week",
    "day_of_year",
    "days_in_month",
    "hour",
    "minute",
    "month",
    "year",
];

pub fn parallelizable_func(name: &str) -> bool {
    !NON_PARALLEL_FUNCS.contains(&name)
}

pub fn any_node<F: FnMut(&Expr) -> bool>(expr: &Expr, predicate: &mut F) -> bool {
    if predicate(expr) {
        return true;
    }
    for child in expr.children() {
        if any_node(&child, predicate) {
            return true;
        }
    }
    false
}

pub fn is_aggregate_expr(expr: &Expr) -> bool {
    matches!(expr, Expr::Aggregate(_))
}

pub fn contains_aggregate_expr(expr: &Expr) -> bool {
    any_node(expr, &mut |e| is_aggregate_expr(e))
}

pub fn is_vector_selector(expr: &Expr) -> bool {
    matches!(expr, Expr::VectorSelector(_))
}

pub fn count_vector_selectors(expr: &Expr) -> usize {
    let mut count = 0;
    let mut visit = |node: &Expr| {
        if is_vector_selector(node) {
            count += 1;
        }
        false
    };
    any_node(expr, &mut visit);
    count
}

fn summable_aggregate(op: ItemType) -> bool {
    matches!(
        op,
        ItemType::Group
            | ItemType::Sum
            | ItemType::Min
            | ItemType::Max
            | ItemType::Count
            | ItemType::Avg
            | ItemType::TopK
            | ItemType::BottomK
    )
}

pub fn is_constant_scalar(expr: &Expr) -> bool {
    !any_node(expr, &mut is_not_constant_number)
}

fn is_not_constant_number(expr: &Expr) -> bool {
    match expr {
        Expr::NumberLiteral(_) | Expr::Unary(_) | Expr::Paren(_) | Expr::StepInvariant(_) => false,
        Expr::Binary(b) => b.return_bool,
        Expr::Call(c) => c.func.name != "time",
        _ => true,
    }
}

pub fn args_with_defaults(call: &mimir_promql::Call) -> Vec<Expr> {
    if call.args.0.is_empty() && FUNCS_WITH_DEFAULT_TIME_ARG.contains(&call.func.name.as_str()) {
        if let Some(time) = mimir_promql::FUNCTIONS.get("time") {
            return vec![Expr::Call(Box::new(mimir_promql::Call {
                func: time.clone(),
                args: mimir_promql::Expressions(Vec::new()),
                pos_range: mimir_promql::PositionRange::default(),
            }))];
        }
    }
    call.args.0.clone()
}

/// CanParallelize reports whether an entire expression subtree can be sharded.
pub fn can_parallelize(expr: &Expr) -> bool {
    match expr {
        Expr::Aggregate(e) => {
            if !summable_aggregate(e.op) {
                return false;
            }
            if matches!(e.op, ItemType::TopK | ItemType::BottomK)
                && !e.param.as_deref().is_some_and(is_constant_scalar)
            {
                return false;
            }
            let no_nested = e
                .expr
                .as_deref()
                .is_none_or(|inner| !contains_aggregate_expr(inner));
            no_nested && e.expr.as_deref().is_none_or(can_parallelize)
        }
        Expr::Binary(e) => {
            let parallelisable = |a: &Expr, b: &Expr| {
                can_parallelize(a)
                    && !contains_aggregate_expr(a)
                    && !is_constant_scalar(a)
                    && is_constant_scalar(b)
            };
            e.vector_matching.is_none()
                && !e.return_bool
                && (parallelisable(&e.lhs, &e.rhs) || parallelisable(&e.rhs, &e.lhs))
        }
        Expr::Call(e) => {
            if !parallelizable_func(&e.func.name) {
                return false;
            }
            args_with_defaults(e).iter().all(can_parallelize)
        }
        Expr::Subquery(e) => !contains_aggregate_expr(expr) && can_parallelize(&e.expr),
        Expr::Paren(e) => can_parallelize(&e.expr),
        Expr::StepInvariant(e) => can_parallelize(&e.expr),
        Expr::Unary(e) => can_parallelize(&e.expr),
        Expr::MatrixSelector(_)
        | Expr::NumberLiteral(_)
        | Expr::StringLiteral(_)
        | Expr::VectorSelector(_) => true,
        Expr::Duration(_) => false,
    }
}
