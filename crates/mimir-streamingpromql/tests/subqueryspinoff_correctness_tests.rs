//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/subqueryspinoff/subquery_spinoff_test.go.

use std::sync::{Arc, Mutex};

use mimir_promql::{Expr, Function, Parser, ValueType};
use mimir_streamingpromql::engine::{Engine, EngineOptions, QueryLimits, QueryPlanner};
use mimir_streamingpromql::optimize::ast::subqueryspinoff::optimization_pass::Metrics;
use mimir_streamingpromql::optimize::ast::subqueryspinoff::{
    evaluation_root_wrapper, Limits, OptimizationPass, SpinOffOptions,
};
use mimir_streamingpromql::planning::{AstOptimizationPass, QueryContext, QueryParameters};
use mimir_streamingpromql::result::QueryResult;
use mimir_streamingpromql::test_engine::load;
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

type SpinOffPass = OptimizationPass<
    Enabled,
    mimir_streamingpromql::optimize::ast::subqueryspinoff::wrapper::EvaluationRootWrapperImpl,
>;

/// Registers the spin-off pass on a planner like Go's `planner.RegisterASTOptimizationPass`.
struct RegisteredSpinOff(Arc<Mutex<SpinOffPass>>);

impl AstOptimizationPass for RegisteredSpinOff {
    fn name(&self) -> &str {
        "Subquery spin-off"
    }

    fn apply(
        &self,
        _ctx: Option<&QueryContext>,
        mut expr: Expr,
        params: &QueryParameters,
    ) -> Result<Expr, String> {
        self.0
            .lock()
            .unwrap()
            .apply(&mut expr, params.time_range, "tenant-1")?;
        Ok(expr)
    }
}

fn engine(spin_off: Option<Arc<Mutex<SpinOffPass>>>) -> Engine {
    let options = EngineOptions::default();
    let mut planner = QueryPlanner::try_new(options.clone()).unwrap();
    if let Some(pass) = spin_off {
        planner.register_ast_optimization_pass(Arc::new(RegisteredSpinOff(pass)));
    }
    Engine::new_with_planner(options, QueryLimits::default(), planner).unwrap()
}

fn spin_off_pass() -> Arc<Mutex<SpinOffPass>> {
    Arc::new(Mutex::new(OptimizationPass::new(
        Enabled,
        Box::new(|_| 60_000),
        SpinOffOptions::default(),
        evaluation_root_wrapper(),
    )))
}

fn exec(
    engine: &Engine,
    storage: &mimir_streamingpromql::operators::selectors::MemoryStorage,
    expr: &str,
    at_ms: i64,
) -> QueryResult {
    let storage: Arc<dyn mimir_streamingpromql::operators::selectors::Storage> =
        Arc::new(storage.clone());
    mimir_streamingpromql::test_engine::eval_instant(engine, storage, expr, at_ms)
}

fn assert_same_outcome(expr: &str, baseline: &QueryResult, spun_off: &QueryResult) {
    assert_eq!(baseline.error, spun_off.error, "{expr}: error");
    assert_eq!(
        baseline.value, spun_off.value,
        "{expr}: values and timestamps"
    );
    assert_eq!(baseline.warnings, spun_off.warnings, "{expr}: warnings");
    assert_eq!(baseline.infos, spun_off.infos, "{expr}: infos");
}

const CORRECTNESS_DATA: &str = "
    load 1m
        metric_a{env=\"prod\", instance=\"a\"} 0+5x300
        metric_a{env=\"prod\", instance=\"b\"} 0+7x300
        metric_a{env=\"dev\", instance=\"a\"}  0+11x300
        metric_b{env=\"prod\", instance=\"a\"}   0+3x300
        metric_b{env=\"prod\", instance=\"b\"}   0+2x300
        metric_b{env=\"dev\", instance=\"a\"}    0+4x300
";

// Upstream: pkg/streamingpromql/optimize/ast/subqueryspinoff/subquery_spinoff_test.go::TestSubquerySpinOff_Correctness (evaluation)
#[test]
fn spun_off_queries_evaluate_to_the_baseline_results() {
    let storage = load(CORRECTNESS_DATA).unwrap();
    let eval_ms = 250 * 60_000;
    let baseline_engine = engine(None);
    for (expr, expect_success) in [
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
    ] {
        let pass = spin_off_pass();
        let spin_off_engine = engine(Some(pass.clone()));

        let baseline = exec(&baseline_engine, &storage, expr, eval_ms);
        let spun_off = exec(&spin_off_engine, &storage, expr, eval_ms);

        assert!(baseline.error.is_none(), "{expr}: {:?}", baseline.error);
        assert_same_outcome(expr, &baseline, &spun_off);
        let Metrics { attempts, successes, skipped_no_subqueries, .. } = pass.lock().unwrap().metrics.clone();
        assert_eq!(1, attempts, "{expr}");
        assert_eq!(u64::from(expect_success), successes, "{expr}");
        assert_eq!(u64::from(!expect_success), skipped_no_subqueries, "{expr}");
    }

    // A range-only selector is not an instant query result.
    let spun_off = exec(
        &engine(Some(spin_off_pass())),
        &storage,
        "metric_a[5m]",
        eval_ms,
    );
    let baseline = exec(&baseline_engine, &storage, "metric_a[5m]", eval_ms);
    assert_same_outcome("metric_a[5m]", &baseline, &spun_off);
}

// Upstream: pkg/streamingpromql/optimize/ast/subqueryspinoff/subquery_spinoff_test.go::TestSubquerySpinOff_ScalarDownstreamPreservesType (evaluation)
#[test]
fn scalar_downstream_keeps_the_duplicate_labelset_error() {
    let storage = load(
        "
        load 1m
            metric_a{instance=\"x\"} 0+5x300
            metric_b{instance=\"x\"} 0+7x300
            metric_c               0+1x300
    ",
    )
    .unwrap();
    let expr = "last_over_time(({__name__=~\"metric_a|metric_b\", instance=\"x\"} unless metric_missing)[2h:1m]) + scalar(metric_c)";
    let eval_ms = 250 * 60_000;
    let pass = spin_off_pass();

    let baseline = exec(&engine(None), &storage, expr, eval_ms);
    let spun_off = exec(&engine(Some(pass.clone())), &storage, expr, eval_ms);

    assert_eq!(
        Some("vector cannot contain metrics with the same labelset".to_string()),
        baseline.error
    );
    assert_eq!(
        baseline.error, spun_off.error,
        "spin-off changed the query outcome"
    );
    assert_eq!(
        1,
        pass.lock().unwrap().metrics.successes,
        "the subquery must have been spun off"
    );
}
