//! Prometheus query stats renderer integration.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/stats_renderer.go

use crate::stats::StatsContext;
use mimir_promql::engine::QueryStats;

/// Mimir collects sample counts in its own stats context, so Prometheus's
/// per-query stats are intentionally not exposed in the HTTP response.
pub fn stats_renderer(ctx: &StatsContext, stats: Option<&QueryStats>) -> Option<QueryStats> {
    if let (Some(mimir_stats), Some(stats)) = (ctx.stats(), stats) {
        mimir_stats.add_samples_processed(stats.total_samples.max(0) as u64);
    }
    None
}
