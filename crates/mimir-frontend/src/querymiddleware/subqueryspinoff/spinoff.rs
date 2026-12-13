//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/subqueryspinoff/spinoff.go.

use std::time::Duration;

use crate::querymiddleware::astmapper::astmapper::MapContext;
use crate::querymiddleware::astmapper::subquery_spin_off::SubquerySpinOffMapper;
use crate::querymiddleware::astmapper::subquery_spin_off_stats::SubquerySpinOffMapperStats;
use crate::querymiddleware::astmapper::subquery_spin_off_wrapper::SubquerySpinOffWrapper;

use super::metrics::{
    Metrics, SKIPPED_REASON_DOWNSTREAM_QUERIES, SKIPPED_REASON_MAPPING_FAILED,
    SKIPPED_REASON_NO_SUBQUERIES,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Options {
    pub spin_off_simple_subqueries: bool,
    pub spin_off_with_excess_downstream_queries: bool,
}

/// Result of mapping a query for subquery spin-off.
pub struct MapOutcome {
    pub expr: Option<mimir_promql::Expr>,
    pub spun_off: i64,
}

/// Rewrite expr to spin off its subqueries, returning Ok(Some(expr)) when the
/// rewrite should be executed and Ok(None) when the caller should fall back to
/// the regular downstream path.
pub fn map(
    ctx: &MapContext,
    expr: &mimir_promql::Expr,
    wrapper: &dyn SubquerySpinOffWrapper,
    metrics: &Metrics,
    default_step_func: &dyn Fn(i64) -> i64,
    timeout: Duration,
    opts: Options,
) -> MapOutcome {
    let stats = SubquerySpinOffMapperStats::new();
    let mapper_ctx = if timeout.is_zero() {
        ctx.clone()
    } else {
        ctx.with_relative_timeout(timeout)
    };
    let mut mapper = SubquerySpinOffMapper::new(
        wrapper,
        Some(default_step_func),
        stats.clone(),
        opts.spin_off_simple_subqueries,
    );
    let spin_off_query = match mapper.map_with_ctx(&mapper_ctx, expr.clone()) {
        Ok(expr) => expr,
        Err(_) => {
            metrics
                .spin_off_skipped
                .with_label_values(&[SKIPPED_REASON_MAPPING_FAILED])
                .inc();
            return MapOutcome {
                expr: None,
                spun_off: 0,
            };
        }
    };

    if stats.spun_off_subqueries() == 0 {
        metrics
            .spin_off_skipped
            .with_label_values(&[SKIPPED_REASON_NO_SUBQUERIES])
            .inc();
        return MapOutcome {
            expr: None,
            spun_off: 0,
        };
    }

    if !opts.spin_off_with_excess_downstream_queries
        && stats.downstream_queries() > stats.spun_off_subqueries()
    {
        metrics
            .spin_off_skipped
            .with_label_values(&[SKIPPED_REASON_DOWNSTREAM_QUERIES])
            .inc();
        return MapOutcome {
            expr: None,
            spun_off: 0,
        };
    }

    metrics.spin_off_successes.inc();
    metrics
        .spun_off_subqueries
        .inc_by(stats.spun_off_subqueries() as f64);
    metrics
        .spun_off_subqueries_per_query
        .observe(stats.spun_off_subqueries() as f64);

    MapOutcome {
        expr: Some(spin_off_query),
        spun_off: stats.spun_off_subqueries(),
    }
}
