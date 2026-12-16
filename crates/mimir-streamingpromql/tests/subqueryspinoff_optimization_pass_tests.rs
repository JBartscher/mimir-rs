#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/subqueryspinoff/optimization_pass_test.go

use mimir_promql::{Expr, Function, ValueType};
use mimir_streamingpromql::optimize::ast::subqueryspinoff::{
    evaluation_root_wrapper, Limits, OptimizationPass, SpinOffOptions,
};
use mimir_streamingpromql::types::QueryTimeRange;

fn parse(input: &str) -> Expr {
    let mut functions = mimir_promql::FUNCTIONS.clone();
    functions.insert(
        "__vector_evaluation_root__",
        Function {
            name: "__vector_evaluation_root__".to_string(),
            arg_types: vec![ValueType::Vector],
            variadic: 0,
            return_type: ValueType::Vector,
            experimental: false,
        },
    );
    functions.insert(
        "__scalar_evaluation_root__",
        Function {
            name: "__scalar_evaluation_root__".to_string(),
            arg_types: vec![ValueType::Scalar],
            variadic: 0,
            return_type: ValueType::Scalar,
            experimental: false,
        },
    );
    let mut options = mimir_promql::promqlext::new_promql_parser_options();
    options.functions = Some(functions);
    let parser = mimir_promql::new_parser(options);
    use mimir_promql::Parser;
    let (expr, errors) = parser.parse_expr(input);
    assert!(errors.is_ok(), "{errors:?}");
    expr.unwrap_or_else(|| panic!("empty expression"))
}

struct MockLimits {
    enabled: bool,
}

impl Limits for MockLimits {
    fn subquery_spin_off_enabled(&self, _tenant: &str) -> bool {
        self.enabled
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/subqueryspinoff/optimization_pass_test.go::TestOptimizationPass
#[test]
fn test_optimization_pass() {
    let cases = [
        (
            "spin off a single subquery",
            "max_over_time(rate(metric_counter[1m])[2h:1m])",
            false,
            false,
            "max_over_time(__vector_evaluation_root__(rate(metric_counter[1m]))[2h:1m])",
            1,
            1,
            "",
        ),
        (
            "spin off multiple subqueries",
            "avg_over_time((foo * bar)[3d:1m]) * max_over_time((foo * bar)[2d:2m])",
            false,
            false,
            "avg_over_time(__vector_evaluation_root__((foo * bar))[3d:1m]) * max_over_time(__vector_evaluation_root__((foo * bar))[2d:2m])",
            1,
            1,
            "",
        ),
        (
            "spin off a subquery alongside a downstream query",
            "avg_over_time((foo * bar)[3d:1m]) * avg_over_time(foo[3d])",
            false,
            false,
            "avg_over_time(__vector_evaluation_root__((foo * bar))[3d:1m]) * __vector_evaluation_root__(avg_over_time(foo[3d]))",
            1,
            1,
            "",
        ),
        (
            "subquery too simple to spin off",
            "avg_over_time(foo[3d:1m])",
            false,
            false,
            "",
            1,
            0,
            "no-subqueries",
        ),
        (
            "subquery range too short to spin off",
            "avg_over_time((foo * bar)[30m:1m])",
            false,
            false,
            "",
            1,
            0,
            "no-subqueries",
        ),
        (
            "subquery inside topk() is left for query sharding",
            "topk(5, avg_over_time(rate(hello[3d])[1d:1m]))",
            false,
            false,
            "",
            1,
            0,
            "no-subqueries",
        ),
        (
            "range query is left unchanged even when it contains a spinnable subquery",
            "max_over_time(rate(metric_counter[1m])[2h:1m])",
            true,
            false,
            "",
            0,
            0,
            "",
        ),
        (
            "instant query is left unchanged when spin-off is disabled for a tenant",
            "max_over_time(rate(metric_counter[1m])[2h:1m])",
            false,
            true,
            "",
            0,
            0,
            "",
        ),
    ];

    for (
        name,
        input,
        range_query,
        disabled,
        expected_output,
        expected_attempts,
        expected_successes,
        expected_skipped,
    ) in cases
    {
        let mut pass = OptimizationPass::new(
            MockLimits { enabled: !disabled },
            Box::new(|_| 1000),
            SpinOffOptions::default(),
            evaluation_root_wrapper(),
        );
        let mut expr = parse(input);
        let time_range = if range_query {
            QueryTimeRange::new_range(0, 3_600_000, 60_000)
        } else {
            QueryTimeRange::new_instant(0)
        };
        let result = pass
            .apply(&mut expr, time_range, "tenant-1")
            .unwrap_or_else(|e| panic!("{e}"));

        let expected = if expected_output.is_empty() {
            input
        } else {
            expected_output
        };
        assert_eq!(expected, expr.to_string(), "{name}");
        assert_eq!(expected_successes > 0, result, "{name}");
        assert_eq!(expected_attempts, pass.metrics.attempts, "{name}");
        assert_eq!(expected_successes, pass.metrics.successes, "{name}");

        let skipped = |reason: &str| u64::from(reason == expected_skipped);
        assert_eq!(
            skipped("mapping-failed"),
            pass.metrics.skipped_mapping_failed,
            "{name}"
        );
        assert_eq!(
            skipped("no-subqueries"),
            pass.metrics.skipped_no_subqueries,
            "{name}"
        );
        assert_eq!(
            skipped("parsing-failed"),
            pass.metrics.skipped_parsing_failed,
            "{name}"
        );
        assert_eq!(
            skipped("too-many-downstream-queries"),
            pass.metrics.skipped_too_many_downstream_queries,
            "{name}"
        );
    }
}
