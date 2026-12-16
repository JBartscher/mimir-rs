#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/sharding_test.go.

use mimir_streamingpromql::expression::parse_expression;
use mimir_streamingpromql::optimize::ast::sharding::{OptimizationPass, ShardingLimits};
use mimir_streamingpromql::types::QueryTimeRange;

struct Limits {
    total_shards: i64,
}

impl ShardingLimits for Limits {
    fn query_sharding_total_shards(&self, _tenant: &str) -> i64 {
        self.total_shards
    }
}

fn shard(expr: &str) -> String {
    let mut expr = parse_expression(expr).unwrap();
    let pass = OptimizationPass::new(Box::new(Limits { total_shards: 4 }), 1000, None);
    pass.apply(
        &mut expr,
        QueryTimeRange::new_instant(0),
        300_000,
        "tenant-1",
        0,
        0,
        false,
        "",
        None,
    )
    .unwrap();
    expr.to_string()
}

fn assert_sharded(expr: &str) {
    let output = shard(expr);
    for shard in 1..=4 {
        assert!(
            output.contains(&format!("__query_shard__=\"{shard}_of_4\"")),
            "expected shard {shard} in {expr}: {output}"
        );
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/sharding_test.go::TestQuerySharding_Correctness
#[test]
fn test_query_sharding_correctness() {
    for expr in [
        "sum(metric_counter)",
        "sum by (group_1) (metric_counter)",
        "sum without (unique) (metric_counter)",
        "sum(rate(metric_counter[1m]))",
        "sum by (group_1) (rate(metric_counter[1m]))",
        "count(metric_counter)",
        "min(metric_counter)",
        "max(metric_counter)",
        "group by (group_1) (metric_counter)",
        "histogram_quantile(0.5, sum by (group_1, le) (rate(metric_histogram_bucket[1m])))",
    ] {
        assert_sharded(expr);
    }

    let mut unshardable = parse_expression("metric_counter").unwrap();
    let pass = OptimizationPass::new(Box::new(Limits { total_shards: 4 }), 1000, None);
    pass.apply(
        &mut unshardable,
        QueryTimeRange::new_instant(0),
        300_000,
        "tenant-1",
        0,
        0,
        false,
        "",
        None,
    )
    .unwrap();
    assert_eq!("metric_counter", unshardable.to_string());
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/sharding_test.go::TestQuerySharding_FunctionCorrectness
#[test]
fn test_query_sharding_function_correctness() {
    for expr in [
        "sum(rate(metric_counter[1m]))",
        "sum(increase(metric_counter[1m]))",
        "sum(delta(metric_counter[1m]))",
        "sum(count_over_time(metric_counter[1m]))",
        "sum(sum_over_time(metric_counter[1m]))",
        "sum(avg_over_time(metric_counter[1m]))",
        "sum(min_over_time(metric_counter[1m]))",
        "sum(max_over_time(metric_counter[1m]))",
        "sum(stddev_over_time(metric_counter[1m]))",
        "sum(stdvar_over_time(metric_counter[1m]))",
        "sum(quantile_over_time(0.9, metric_counter[1m]))",
        "sum(first_over_time(metric_counter[1m]))",
        "sum(last_over_time(metric_counter[1m]))",
        "sum(present_over_time(metric_counter[1m]))",
        "sum(deriv(metric_counter[1m]))",
        "sum(predict_linear(metric_counter[1m], 60))",
        "sum(resets(metric_counter[1m]))",
        "sum(changes(metric_counter[1m]))",
        "sum(abs(metric_counter))",
        "sum(ceil(metric_counter))",
        "sum(floor(metric_counter))",
        "sum(round(metric_counter, 20))",
        "sum(clamp(metric_counter, 5, 10))",
        "sum(label_replace(metric_counter, \"fuzz\", \"$1\", \"foo\", \"b(.*)\"))",
        "sum(label_join(metric_counter, \"fuzz\", \",\", \"foo\", \"bar\"))",
        "sum(timestamp(metric_counter))",
        "sum(info(metric_counter))",
        "sum(histogram_count(metric_histogram))",
        "sum(histogram_sum(metric_histogram))",
        "sum(histogram_avg(metric_histogram))",
    ] {
        assert_sharded(expr);
    }
}
