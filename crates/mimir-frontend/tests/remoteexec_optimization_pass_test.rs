//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass_test.go.
//!
//! The pass is exercised with the query-frontend's MQE sharding pass, so the tests live with it.
//! The Rust planner always sorts label matchers, so middleware-rewritten selectors list __name__
//! first.
//! Like Go's, the planner runs common subexpression elimination. Go's splitting and caching inside
//! MQE variants are not ported here (TimeRangeSplit and Cache nodes).

use std::sync::Arc;

use mimir_frontend::querymiddleware::astmapper::astmapper::MapContext;
use mimir_frontend::querymiddleware::astmapper::sharding::QueryShardSummer;
use mimir_frontend::querymiddleware::astmapper::stats::MapperStats;
use mimir_frontend::querymiddleware::astmapper::subquery_spin_off::SubquerySpinOffMapper;
use mimir_frontend::querymiddleware::astmapper::subquery_spin_off_stats::SubquerySpinOffMapperStats;
use mimir_frontend::querymiddleware::astmapper::subquery_spin_off_wrapper::SelectorSubquerySpinOffWrapper;
use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::mqe_sharding::{
    CardinalityEstimator, ShardingOptimizationPass,
};
use mimir_frontend::querymiddleware::querysharding::QuerySharder;
use mimir_frontend::querymiddleware::roundtrip::Context;
use mimir_frontend::v2::frontend::{context_with_user, RequestContext};
use mimir_frontend::v2::remoteexec::RemoteExecutionQueryContext;
use mimir_streamingpromql::engine::QueryPlanner;
use mimir_streamingpromql::optimize::plan::remoteexec::{
    OptimizationPass, RemoteExecutionConsumer,
};
use mimir_streamingpromql::planning::core::{BinaryExpression, FunctionCall};
use mimir_streamingpromql::planning::{
    children_iter, minimum_required_plan_version, Node, QueryContext, QueryPlanVersion,
    StaticQueryPlanVersionProvider, MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION, QUERY_PLAN_V19,
    QUERY_PLAN_V2, QUERY_PLAN_V20, QUERY_PLAN_V3,
};
use mimir_streamingpromql::types::QueryTimeRange;
use mimir_streamingpromql::EngineOptions;

fn trim_indent(s: &str) -> String {
    let lines: Vec<&str> = s.lines().filter(|l| !l.trim().is_empty()).collect();
    let indent = lines
        .iter()
        .map(|l| l.len() - l.trim_start_matches('\t').len())
        .min()
        .unwrap_or(0);
    lines
        .iter()
        .map(|l| &l[indent..])
        .collect::<Vec<_>>()
        .join("\n")
}

fn planner(version: QueryPlanVersion, sharding: bool) -> QueryPlanner {
    let opts = EngineOptions {
        enable_multi_aggregation: false,
        enable_eliminate_deduplicate_and_merge: false,
        enable_remove_statically_empty_expressions: false,
        enable_reduce_matchers: false,
        ..EngineOptions::default()
    };
    let mut planner = QueryPlanner::new(opts);
    planner.set_query_plan_version_provider(Arc::new(StaticQueryPlanVersionProvider(version)));
    if sharding {
        let limits = Arc::new(MockLimits {
            total_shards: 2,
            ..MockLimits::default()
        });
        planner.register_ast_optimization_pass(Arc::new(ShardingOptimizationPass::new(
            QuerySharder::new(limits, 0, Default::default()),
            CardinalityEstimator::None,
        )));
    }
    planner.register_query_plan_optimization_pass(Arc::new(OptimizationPass::new()));
    planner
}

fn query_context() -> QueryContext {
    let request = context_with_user(&RequestContext::background(), "tenant-1");
    Arc::new(RemoteExecutionQueryContext::new(
        request,
        Context::background().with_tenant("tenant-1"),
        Default::default(),
        None,
    ))
}

fn instant() -> QueryTimeRange {
    QueryTimeRange::new_instant(1_700_000_000_000)
}

fn range() -> QueryTimeRange {
    let now = 1_700_000_000_000i64 / 60_000 * 60_000;
    QueryTimeRange::new_range(now - 48 * 3_600_000, now - 3_600_000, 60_000)
}

fn plan(planner: &QueryPlanner, expr: &str, time_range: QueryTimeRange) -> String {
    let ctx = query_context();
    planner
        .new_query_plan_with_context(expr, time_range, 5 * 60_000, false, Vec::new(), Some(&ctx))
        .unwrap()
        .to_string()
}

fn rewrite_for_query_sharding(expr: &str) -> String {
    let ast = mimir_frontend::querymiddleware::parse_query(expr).unwrap();
    QueryShardSummer::new_with_embedded_squasher(2, MapperStats::new())
        .map_with_ctx(&MapContext::background(), ast)
        .unwrap()
        .to_string()
}

fn rewrite_for_subquery_spinoff(expr: &str) -> String {
    let ast = mimir_frontend::querymiddleware::parse_query(expr).unwrap();
    let stats = SubquerySpinOffMapperStats::new();
    let step = |_: i64| 1000;
    let mut mapper = SubquerySpinOffMapper::new(
        &SelectorSubquerySpinOffWrapper,
        Some(&step),
        stats.clone(),
        false,
    );
    let rewritten = mapper.map_with_ctx(&MapContext::background(), ast).unwrap();
    if stats.spun_off_subqueries() == 0 {
        return expr.to_string();
    }
    rewritten.to_string()
}

struct Case {
    name: &'static str,
    expr: &'static str,
    instant: bool,
    expected: &'static str,
    expected_middleware: Option<&'static str>,
}

const SHARDED_SUM: &str = r#"
- AggregateExpression: sum
	- FunctionCall: __sharded_concat__(...)
		- param 0: RemoteExecutionConsumer: node 0
			- RemoteExecutionGroup: eager load
				- node 0: AggregateExpression: sum
					- VectorSelector: {__query_shard__="1_of_2", __name__="my_metric"}
		- param 1: RemoteExecutionConsumer: node 0
			- RemoteExecutionGroup: eager load
				- node 0: AggregateExpression: sum
					- VectorSelector: {__query_shard__="2_of_2", __name__="my_metric"}
"#;

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "string expression",
            expr: r#""the string""#,
            instant: true,
            expected: r#"
			- StringLiteral: "the string"
		"#,
            expected_middleware: None,
        },
        Case {
            name: "scalar expression without selectors",
            expr: "123",
            instant: false,
            expected: "
			- NumberLiteral: 123
		",
            expected_middleware: None,
        },
        Case {
            name: "scalar expression with selector",
            expr: "scalar(my_metric)",
            instant: false,
            expected: r#"
			- RemoteExecutionConsumer: node 0
				- RemoteExecutionGroup
					- node 0: FunctionCall: scalar(...)
						- VectorSelector: {__name__="my_metric"}
		"#,
            expected_middleware: None,
        },
        Case {
            name: "range vector expression",
            expr: "my_metric[5m]",
            instant: true,
            expected: r#"
			- RemoteExecutionConsumer: node 0
				- RemoteExecutionGroup
					- node 0: MatrixSelector: {__name__="my_metric"}[5m0s]
		"#,
            expected_middleware: None,
        },
        Case {
            name: "unshardable instant vector expression run as range query",
            expr: "my_metric",
            instant: false,
            expected: r#"
			- RemoteExecutionConsumer: node 0
				- RemoteExecutionGroup
					- node 0: VectorSelector: {__name__="my_metric"}
		"#,
            expected_middleware: None,
        },
        Case {
            name: "unshardable instant vector expression run as instant query",
            expr: "my_metric",
            instant: true,
            expected: r#"
			- RemoteExecutionConsumer: node 0
				- RemoteExecutionGroup
					- node 0: VectorSelector: {__name__="my_metric"}
		"#,
            expected_middleware: None,
        },
        Case {
            name:
                "unshardable instant vector expression with a function call with multiple arguments",
            expr: "clamp(my_metric, 0, 1)",
            instant: false,
            expected: r#"
			- RemoteExecutionConsumer: node 0
				- RemoteExecutionGroup
					- node 0: DeduplicateAndMerge
						- FunctionCall: clamp(...)
							- param 0: VectorSelector: {__name__="my_metric"}
							- param 1: NumberLiteral: 0
							- param 2: NumberLiteral: 1
		"#,
            expected_middleware: None,
        },
        Case {
            name:
                "unshardable instant vector expression with an aggregation with multiple arguments",
            expr: "quantile(0.5, my_metric)",
            instant: false,
            expected: r#"
			- RemoteExecutionConsumer: node 0
				- RemoteExecutionGroup
					- node 0: AggregateExpression: quantile
						- expression: VectorSelector: {__name__="my_metric"}
						- parameter: NumberLiteral: 0.5
		"#,
            expected_middleware: None,
        },
        Case {
            name: "shardable instant vector expression",
            expr: "sum(my_metric)",
            instant: false,
            expected: SHARDED_SUM,
            expected_middleware: Some(
                r#"
			- AggregateExpression: sum
				- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"sum(my_metric{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"sum(my_metric{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
		"#,
            ),
        },
        Case {
            name: "multiple shardable expressions",
            expr: "sum(my_metric) + count(my_other_metric)",
            instant: false,
            expected: r#"
			- BinaryExpression: LHS + RHS
				- LHS: AggregateExpression: sum
					- FunctionCall: __sharded_concat__(...)
						- param 0: RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: AggregateExpression: sum
									- VectorSelector: {__query_shard__="1_of_2", __name__="my_metric"}
						- param 1: RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: AggregateExpression: sum
									- VectorSelector: {__query_shard__="2_of_2", __name__="my_metric"}
				- RHS: AggregateExpression: sum
					- FunctionCall: __sharded_concat__(...)
						- param 0: RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: AggregateExpression: count
									- VectorSelector: {__query_shard__="1_of_2", __name__="my_other_metric"}
						- param 1: RemoteExecutionConsumer: node 0
							- RemoteExecutionGroup: eager load
								- node 0: AggregateExpression: count
									- VectorSelector: {__query_shard__="2_of_2", __name__="my_other_metric"}
		"#,
            expected_middleware: Some(
                r#"
			- BinaryExpression: LHS + RHS
				- LHS: AggregateExpression: sum
					- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"sum(my_metric{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"sum(my_metric{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
				- RHS: AggregateExpression: sum
					- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"count(my_other_metric{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"count(my_other_metric{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
		"#,
            ),
        },
        Case {
            name: "subquery with spin-off",
            expr: "sum_over_time(sum(my_metric)[6h:5m])",
            instant: false,
            expected: r#"
			- DeduplicateAndMerge
				- FunctionCall: sum_over_time(...)
					- MatrixSelector: {__name__="__subquery_spinoff__", __query__="sum(my_metric)", __range__="6h0m0s", __step__="5m0s"}[6h0m0s]
		"#,
            expected_middleware: None,
        },
        Case {
            name: "instant vector expression not eligible for caching",
            expr: "my_metric offset -5m",
            instant: false,
            expected: r#"
			- RemoteExecutionConsumer: node 0
				- RemoteExecutionGroup
					- node 0: VectorSelector: {__name__="my_metric"} offset -5m0s
		"#,
            expected_middleware: None,
        },
    ]
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass_test.go::TestOptimizationPass
#[test]
fn test_optimization_pass() {
    for case in cases() {
        let time_range = if case.instant { instant() } else { range() };
        let expected = trim_indent(case.expected);
        for (variant, version) in [
            (
                "MQE sharding: multi-node remote execution not supported by querier",
                QUERY_PLAN_V2,
            ),
            (
                "MQE sharding: multi-node remote execution supported by querier",
                QUERY_PLAN_V3,
            ),
        ] {
            let expr = rewrite_for_subquery_spinoff(case.expr);
            assert_eq!(
                plan(&planner(version, true), &expr, time_range),
                expected,
                "{} / {variant}",
                case.name
            );
        }
        let expr = rewrite_for_subquery_spinoff(&rewrite_for_query_sharding(case.expr));
        let expected = case
            .expected_middleware
            .map(trim_indent)
            .unwrap_or_else(|| expected.clone());
        assert_eq!(
            plan(
                &planner(MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION, false),
                &expr,
                time_range
            ),
            expected,
            "{} / middleware sharding",
            case.name
        );
    }
}

struct CseCase {
    name: &'static str,
    expr: &'static str,
    instant: bool,
    expected: &'static str,
    expected_multi_node: Option<&'static str>,
    expected_middleware: Option<&'static str>,
}

#[rustfmt::skip]
fn cse_cases() -> Vec<CseCase> {
    vec![
        CseCase { name: "expression with common sharded subexpression", expr: "sum(foo) + sum(foo)", instant: false, expected: r#"
				- BinaryExpression: LHS + RHS
					- LHS: ref#1 Duplicate
						- AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
					- RHS: ref#1 Duplicate ...
			"#, expected_multi_node: None, expected_middleware: Some(r#"
				- BinaryExpression: LHS + RHS
					- LHS: ref#1 Duplicate
						- AggregateExpression: sum
							- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"sum(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"sum(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
					- RHS: ref#1 Duplicate ...
			"#) },
        CseCase { name: "expression with common subexpression that is not sharded", expr: "foo + foo", instant: false, expected: r#"
				- RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: BinaryExpression: LHS + RHS
							- LHS: ref#1 Duplicate
								- VectorSelector: {__name__="foo"}
							- RHS: ref#1 Duplicate ...
			"#, expected_multi_node: None, expected_middleware: None },
        CseCase { name: "expression with common instant vector selector but aggregation is different", expr: "sum(foo) + max(foo)", instant: false, expected: r#"
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- ref#1 Duplicate
											- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- ref#2 Duplicate
											- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
					- RHS: AggregateExpression: max
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: max
										- ref#1 Duplicate ...
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: max
										- ref#2 Duplicate ...
			"#, expected_multi_node: Some(r#"
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- ref#3 RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- ref#1 Duplicate
											- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
									- node 1: AggregateExpression: max
										- ref#1 Duplicate ...
							- param 1: RemoteExecutionConsumer: node 0
								- ref#4 RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- ref#2 Duplicate
											- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
									- node 1: AggregateExpression: max
										- ref#2 Duplicate ...
					- RHS: AggregateExpression: max
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 1
								- ref#3 RemoteExecutionGroup ...
							- param 1: RemoteExecutionConsumer: node 1
								- ref#4 RemoteExecutionGroup ...
			"#), expected_middleware: Some(r#"
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"sum(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"sum(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
					- RHS: AggregateExpression: max
						- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"max(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"max(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
			"#) },
        CseCase { name: "expression with common instant vector selectors and some common aggregations", expr: "sum(foo) + max(foo) + sum(foo)", instant: false, expected: r#"
				- BinaryExpression: LHS + RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: ref#3 Duplicate
							- AggregateExpression: sum
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 0
										- RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: sum
												- ref#1 Duplicate
													- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
									- param 1: RemoteExecutionConsumer: node 0
										- RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: sum
												- ref#2 Duplicate
													- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
						- RHS: AggregateExpression: max
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: max
											- ref#1 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: max
											- ref#2 Duplicate ...
					- RHS: ref#3 Duplicate ...
			"#, expected_multi_node: Some(r#"
				- BinaryExpression: LHS + RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: ref#5 Duplicate
							- AggregateExpression: sum
								- FunctionCall: __sharded_concat__(...)
									- param 0: RemoteExecutionConsumer: node 0
										- ref#3 RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: sum
												- ref#1 Duplicate
													- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
											- node 1: AggregateExpression: max
												- ref#1 Duplicate ...
									- param 1: RemoteExecutionConsumer: node 0
										- ref#4 RemoteExecutionGroup: eager load
											- node 0: AggregateExpression: sum
												- ref#2 Duplicate
													- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
											- node 1: AggregateExpression: max
												- ref#2 Duplicate ...
						- RHS: AggregateExpression: max
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 1
									- ref#3 RemoteExecutionGroup ...
								- param 1: RemoteExecutionConsumer: node 1
									- ref#4 RemoteExecutionGroup ...
					- RHS: ref#5 Duplicate ...
			"#), expected_middleware: Some(r#"
				- BinaryExpression: LHS + RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: ref#1 Duplicate
							- AggregateExpression: sum
								- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"sum(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"sum(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
						- RHS: AggregateExpression: max
							- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"max(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"max(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
					- RHS: ref#1 Duplicate ...
			"#) },
        CseCase { name: "expression with multiple common instant vector selectors", expr: "(sum(foo) + max(foo)) * (sum(bar) - min(bar))", instant: false, expected: r#"
				- BinaryExpression: LHS * RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- ref#1 Duplicate
												- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- ref#2 Duplicate
												- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
						- RHS: AggregateExpression: max
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: max
											- ref#1 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: max
											- ref#2 Duplicate ...
					- RHS: BinaryExpression: LHS - RHS
						- LHS: AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- ref#3 Duplicate
												- VectorSelector: {__query_shard__="1_of_2", __name__="bar"}
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- ref#4 Duplicate
												- VectorSelector: {__query_shard__="2_of_2", __name__="bar"}
						- RHS: AggregateExpression: min
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: min
											- ref#3 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: min
											- ref#4 Duplicate ...
			"#, expected_multi_node: Some(r#"
				- BinaryExpression: LHS * RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- ref#3 RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- ref#1 Duplicate
												- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
										- node 1: AggregateExpression: max
											- ref#1 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- ref#4 RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- ref#2 Duplicate
												- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
										- node 1: AggregateExpression: max
											- ref#2 Duplicate ...
						- RHS: AggregateExpression: max
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 1
									- ref#3 RemoteExecutionGroup ...
								- param 1: RemoteExecutionConsumer: node 1
									- ref#4 RemoteExecutionGroup ...
					- RHS: BinaryExpression: LHS - RHS
						- LHS: AggregateExpression: sum
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 0
									- ref#7 RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- ref#5 Duplicate
												- VectorSelector: {__query_shard__="1_of_2", __name__="bar"}
										- node 1: AggregateExpression: min
											- ref#5 Duplicate ...
								- param 1: RemoteExecutionConsumer: node 0
									- ref#8 RemoteExecutionGroup: eager load
										- node 0: AggregateExpression: sum
											- ref#6 Duplicate
												- VectorSelector: {__query_shard__="2_of_2", __name__="bar"}
										- node 1: AggregateExpression: min
											- ref#6 Duplicate ...
						- RHS: AggregateExpression: min
							- FunctionCall: __sharded_concat__(...)
								- param 0: RemoteExecutionConsumer: node 1
									- ref#7 RemoteExecutionGroup ...
								- param 1: RemoteExecutionConsumer: node 1
									- ref#8 RemoteExecutionGroup ...
			"#), expected_middleware: Some(r#"
				- BinaryExpression: LHS * RHS
					- LHS: BinaryExpression: LHS + RHS
						- LHS: AggregateExpression: sum
							- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"sum(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"sum(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
						- RHS: AggregateExpression: max
							- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"max(foo{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"max(foo{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
					- RHS: BinaryExpression: LHS - RHS
						- LHS: AggregateExpression: sum
							- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"sum(bar{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"sum(bar{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
						- RHS: AggregateExpression: min
							- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"min(bar{__query_shard__=\\\"1_of_2\\\"})\"},{\"Expr\":\"min(bar{__query_shard__=\\\"2_of_2\\\"})\"}]}"}
			"#) },
        CseCase { name: "expression with common range vector selector but aggregation is different", expr: "sum(rate(foo[5m])) + max(rate(foo[5m]))", instant: false, expected: r#"
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- ref#1 Duplicate
											- DeduplicateAndMerge
												- FunctionCall: rate(...)
													- MatrixSelector: {__query_shard__="1_of_2", __name__="foo"}[5m0s]
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- ref#2 Duplicate
											- DeduplicateAndMerge
												- FunctionCall: rate(...)
													- MatrixSelector: {__query_shard__="2_of_2", __name__="foo"}[5m0s]
					- RHS: AggregateExpression: max
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: max
										- ref#1 Duplicate ...
							- param 1: RemoteExecutionConsumer: node 0
								- RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: max
										- ref#2 Duplicate ...
			"#, expected_multi_node: Some(r#"
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 0
								- ref#3 RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- ref#1 Duplicate
											- DeduplicateAndMerge
												- FunctionCall: rate(...)
													- MatrixSelector: {__query_shard__="1_of_2", __name__="foo"}[5m0s]
									- node 1: AggregateExpression: max
										- ref#1 Duplicate ...
							- param 1: RemoteExecutionConsumer: node 0
								- ref#4 RemoteExecutionGroup: eager load
									- node 0: AggregateExpression: sum
										- ref#2 Duplicate
											- DeduplicateAndMerge
												- FunctionCall: rate(...)
													- MatrixSelector: {__query_shard__="2_of_2", __name__="foo"}[5m0s]
									- node 1: AggregateExpression: max
										- ref#2 Duplicate ...
					- RHS: AggregateExpression: max
						- FunctionCall: __sharded_concat__(...)
							- param 0: RemoteExecutionConsumer: node 1
								- ref#3 RemoteExecutionGroup ...
							- param 1: RemoteExecutionConsumer: node 1
								- ref#4 RemoteExecutionGroup ...
			"#), expected_middleware: Some(r#"
				- BinaryExpression: LHS + RHS
					- LHS: AggregateExpression: sum
						- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"sum(rate(foo{__query_shard__=\\\"1_of_2\\\"}[5m]))\"},{\"Expr\":\"sum(rate(foo{__query_shard__=\\\"2_of_2\\\"}[5m]))\"}]}"}
					- RHS: AggregateExpression: max
						- VectorSelector: {__name__="__embedded_queries__", __queries__="{\"Concat\":[{\"Expr\":\"max(rate(foo{__query_shard__=\\\"1_of_2\\\"}[5m]))\"},{\"Expr\":\"max(rate(foo{__query_shard__=\\\"2_of_2\\\"}[5m]))\"}]}"}
			"#) },
    ]
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass_test.go::TestOptimizationPass
// (the cases with common subexpressions)
#[test]
fn test_optimization_pass_common_subexpressions() {
    for case in cse_cases() {
        let time_range = if case.instant { instant() } else { range() };
        let expected = trim_indent(case.expected);
        let expected_multi_node = case
            .expected_multi_node
            .map(trim_indent)
            .unwrap_or_else(|| expected.clone());
        for (variant, version, expected) in [
            (
                "MQE sharding: multi-node remote execution not supported by querier",
                QUERY_PLAN_V2,
                &expected,
            ),
            (
                "MQE sharding: multi-node remote execution supported by querier",
                QUERY_PLAN_V3,
                &expected_multi_node,
            ),
        ] {
            let expr = rewrite_for_subquery_spinoff(case.expr);
            assert_eq!(
                &plan(&planner(version, true), &expr, time_range),
                expected,
                "{} / {variant}",
                case.name
            );
        }
        let expr = rewrite_for_subquery_spinoff(&rewrite_for_query_sharding(case.expr));
        let expected = case
            .expected_middleware
            .map(trim_indent)
            .unwrap_or_else(|| expected.clone());
        assert_eq!(
            plan(
                &planner(MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION, false),
                &expr,
                time_range
            ),
            expected,
            "{} / middleware sharding",
            case.name
        );
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass_test.go::TestOptimizationPass_KeepsUnsupportedNodesLocal
#[test]
fn test_optimization_pass_keeps_unsupported_nodes_local() {
    for (name, version, expected) in [
        (
            "V19 queriers",
            QUERY_PLAN_V19,
            r#"
			- BinaryExpression: LHS + fill_right (0) RHS
				- LHS: RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: VectorSelector: {__name__="left_metric"}
				- RHS: RemoteExecutionConsumer: node 0
					- RemoteExecutionGroup
						- node 0: VectorSelector: {__name__="right_metric"}
		"#,
        ),
        (
            "V20 queriers",
            QUERY_PLAN_V20,
            r#"
			- RemoteExecutionConsumer: node 0
				- RemoteExecutionGroup
					- node 0: BinaryExpression: LHS + fill_right (0) RHS
						- LHS: VectorSelector: {__name__="left_metric"}
						- RHS: VectorSelector: {__name__="right_metric"}
		"#,
        ),
    ] {
        assert_eq!(
            plan(
                &planner(version, false),
                "left_metric + fill_right(0) right_metric",
                instant()
            ),
            trim_indent(expected),
            "{name}"
        );
    }
}

fn walk<'a>(node: &'a dyn Node, f: &mut dyn FnMut(&'a dyn Node) -> bool) {
    if !f(node) {
        return;
    }
    for child in children_iter(node) {
        walk(child, f);
    }
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass_test.go::TestOptimizationPass_EagerLoadsCompatibleDescendantsInUnsupportedShardedLegs
#[test]
fn test_optimization_pass_eager_loads_compatible_descendants_in_unsupported_sharded_legs() {
    let ctx = query_context();
    let mut sharding_planner = QueryPlanner::new(EngineOptions {
        enable_eliminate_deduplicate_and_merge: false,
        enable_remove_statically_empty_expressions: false,
        enable_reduce_matchers: false,
        ..EngineOptions::default()
    });
    sharding_planner
        .set_query_plan_version_provider(Arc::new(StaticQueryPlanVersionProvider(QUERY_PLAN_V19)));
    sharding_planner.register_ast_optimization_pass(Arc::new(ShardingOptimizationPass::new(
        QuerySharder::new(
            Arc::new(MockLimits {
                total_shards: 2,
                ..MockLimits::default()
            }),
            0,
            Default::default(),
        ),
        CardinalityEstimator::None,
    )));
    let mut plan = sharding_planner
        .new_query_plan_with_context(
            "sum(source_metric)",
            instant(),
            5 * 60_000,
            false,
            Vec::new(),
            Some(&ctx),
        )
        .unwrap();
    let fill_planner = QueryPlanner::new(EngineOptions {
        enable_eliminate_deduplicate_and_merge: false,
        enable_remove_statically_empty_expressions: false,
        enable_reduce_matchers: false,
        ..EngineOptions::default()
    });

    // Replace each sharded leg with "<leg> + fill_right(0) right_metric", which V19 queriers
    // can't evaluate.
    fn rewrite(node: &mut dyn Node, fill_planner: &QueryPlanner) -> bool {
        let is_concat = node
            .as_any()
            .downcast_ref::<FunctionCall>()
            .is_some_and(|c| {
                c.details.function
                    == mimir_proto::streamingpromqlpb::functions::Function::FUNCTION_SHARDING_CONCAT
                        as i32
            });
        if is_concat {
            for idx in 0..node.child_count() {
                let leg = node.child(idx).unwrap().clone_box();
                let fill = fill_planner
                    .new_query_plan(
                        "left_metric + fill_right(0) right_metric",
                        instant(),
                        5 * 60_000,
                        false,
                        Vec::new(),
                    )
                    .unwrap();
                let mut binary = fill.root.unwrap();
                binary.replace_child(0, leg).unwrap();
                node.replace_child(idx, binary).unwrap();
            }
            return true;
        }
        for idx in 0..node.child_count() {
            let mut child = node.child(idx).unwrap().clone_box();
            if rewrite(child.as_mut(), fill_planner) {
                node.replace_child(idx, child).unwrap();
                return true;
            }
        }
        false
    }
    let mut root = plan.root.take().unwrap();
    assert!(rewrite(root.as_mut(), &fill_planner));
    plan.root = Some(root);
    plan = OptimizationPass::new()
        .apply_to_plan(plan, QUERY_PLAN_V19)
        .unwrap();

    let time_range = plan.parameters.as_ref().unwrap().time_range;
    let mut remote_consumers = 0;
    let mut local_fill_expressions = 0;
    walk(plan.root.as_deref().unwrap(), &mut |node| {
        if let Some(consumer) = node.as_any().downcast_ref::<RemoteExecutionConsumer>() {
            remote_consumers += 1;
            let group = consumer.group().unwrap();
            assert!(group.eager_load());
            let remote = group.nodes[consumer.node_index() as usize].as_ref();
            assert!(minimum_required_plan_version(remote, time_range).unwrap() <= QUERY_PLAN_V19);
            return false;
        }
        if let Some(binary) = node.as_any().downcast_ref::<BinaryExpression>() {
            if binary
                .details
                .vector_matching
                .as_ref()
                .is_some_and(|m| m.fill_values.rhs_set)
            {
                local_fill_expressions += 1;
            }
        }
        true
    });
    assert!(remote_consumers > 0);
    assert!(local_fill_expressions > 0);
}

// Upstream: pkg/streamingpromql/optimize/plan/remoteexec/optimization_pass_test.go::TestOptimizationPass_EvaluationRoots ("instant query EvaluationRoot with shardable subtree")
#[test]
fn test_optimization_pass_evaluation_roots() {
    let expected = r#"
		- EvaluationRoot
			- AggregateExpression: sum
				- FunctionCall: __sharded_concat__(...)
					- param 0: RemoteExecutionConsumer: node 0
						- RemoteExecutionGroup: eager load
							- node 0: AggregateExpression: sum
								- VectorSelector: {__query_shard__="1_of_2", __name__="foo"}
					- param 1: RemoteExecutionConsumer: node 0
						- RemoteExecutionGroup: eager load
							- node 0: AggregateExpression: sum
								- VectorSelector: {__query_shard__="2_of_2", __name__="foo"}
	"#;
    assert_eq!(
        plan(
            &planner(MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION, true),
            "__vector_evaluation_root__(sum(foo))",
            QueryTimeRange::new_instant(30 * 3_600_000)
        ),
        trim_indent(expected)
    );
}
