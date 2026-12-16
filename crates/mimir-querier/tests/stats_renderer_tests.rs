#![allow(clippy::unwrap_used)]
#![allow(warnings)]

//! Tests for pkg/querier/stats_renderer.go.

use mimir_promql::engine::QueryStats;
use mimir_querier::stats::StatsContext;
use mimir_querier::stats_renderer::stats_renderer;

// Upstream: pkg/querier/stats_renderer_test.go::TestStatsRenderer
#[test]
fn test_stats_renderer() {
    let cases = [
        ("zero_series", 0_u64),
        ("dense_series", 11),
        ("start_series", 6),
        ("end_series", 6),
        ("sparse_series", 9),
    ];
    for (expr, expected) in cases {
        let (stats, ctx) = StatsContext::with_empty_stats();
        let engine_stats = QueryStats {
            total_samples: expected as i64,
            ..Default::default()
        };
        let rendered = stats_renderer(&ctx, Some(&engine_stats));
        assert!(
            rendered.is_none(),
            "Mimir must not expose Prometheus stats for {expr}"
        );
        assert_eq!(stats.load_samples_processed(), expected, "{expr}");
    }

    let (stats, ctx) = StatsContext::with_empty_stats();
    assert!(stats_renderer(&ctx, None).is_none());
    assert_eq!(stats.load_samples_processed(), 0);
}
