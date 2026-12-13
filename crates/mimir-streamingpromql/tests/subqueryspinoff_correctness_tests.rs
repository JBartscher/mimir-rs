//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/subqueryspinoff/subquery_spinoff_test.go.

use mimir_promql::{Expr, Function, Parser, ValueType};
use mimir_streamingpromql::optimize::ast::subqueryspinoff::{
    evaluation_root_wrapper, Limits, OptimizationPass, SpinOffOptions,
};
use mimir_streamingpromql::types::QueryTimeRange;

struct Enabled;

impl Limits for Enabled {
    fn subquery_spin_off_enabled(&self, _tenant: &str) -> bool {
        true
    }
}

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
    let (expr, errors) = parser.parse_expr(input);
    assert!(errors.is_ok(), "{errors:?}");
    expr.unwrap_or_else(|| panic!("empty expression"))
}

fn spin_off(expr: &str) -> (Expr, bool) {
    let mut expr = parse(expr);
    let mut pass = OptimizationPass::new(
        Enabled,
        Box::new(|_| 1000),
        SpinOffOptions::default(),
        evaluation_root_wrapper(),
    );
    let result = pass
        .apply(&mut expr, QueryTimeRange::new_instant(0), "tenant-1")
        .unwrap();
    (expr, result)
}

fn contains_scalar_evaluation_root(expr: &Expr) -> bool {
    if let Expr::Call(call) = expr {
        if call.func.name == "__scalar_evaluation_root__" {
            assert_eq!(ValueType::Scalar, call.func.return_type);
            assert_eq!(ValueType::Scalar, call.args.0.first().unwrap().value_type());
            return true;
        }
    }
    expr.children().iter().any(contains_scalar_evaluation_root)
}

// Upstream: pkg/streamingpromql/optimize/ast/subqueryspinoff/subquery_spinoff_test.go::TestSubquerySpinOff_Correctness
#[test]
fn test_subquery_spin_off_correctness() {
    for (expr, expected) in [
        ("max_over_time(rate(metric_a[1m])[2h:1m])", true),
        ("sum_over_time(rate(metric_a[5m])[2h:1m])", true),
        ("quantile_over_time(0.9, rate(metric_a[1m])[90m:30s])", true),
        ("max_over_time(sum(rate(metric_a[1m]))[2h:1m])", true),
        ("min_over_time((metric_b + metric_b)[2h:1m])", true),
        ("max_over_time(rate(metric_a[1m])[2h:1m]) + on (env, instance) avg_over_time(metric_b[1h])", true),
        ("min_over_time((metric_b * 2)[2h:1m])", false),
        ("max_over_time(metric_b[2h:1m])", false),
        ("sum(metric_b)", false),
        ("metric_b", false),
        ("\"foo\"", false),
        ("metric[5m]", false),
    ] {
        let original = parse(expr);
        let original_type = original.value_type();
        let (rewritten, result) = spin_off(expr);
        assert_eq!(expected, result, "{expr}");
        assert_eq!(original_type, rewritten.value_type(), "{expr}");
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/subqueryspinoff/subquery_spinoff_test.go::TestSubquerySpinOff_ScalarDownstreamPreservesType
#[test]
fn test_subquery_spin_off_scalar_downstream_preserves_type() {
    let expr = "last_over_time(({__name__=~\"metric_a|metric_b\", instance=\"x\"} unless metric_missing)[2h:1m]) + scalar(metric_c)";
    let (rewritten, result) = spin_off(expr);
    assert!(result);
    assert_eq!(ValueType::Vector, rewritten.value_type());
    assert!(contains_scalar_evaluation_root(&rewritten));
}
