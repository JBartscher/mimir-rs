#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sharding/optimization_pass_test.go

use mimir_promql::{Expr, Function, ValueType};
use mimir_streamingpromql::optimize::ast::sharding::astmapper::{
    concat_function, AVG_FUNCTION_NAME,
};
use mimir_streamingpromql::optimize::ast::sharding::{
    EstimatedSeriesCount, OptimizationPass, ShardingLimits,
};
use mimir_streamingpromql::types::QueryTimeRange;

fn parse(input: &str) -> Expr {
    let mut functions = mimir_promql::FUNCTIONS.clone();
    functions.insert("__sharded_concat__", concat_function());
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
    functions.insert(
        "__sharded_avg__",
        Function {
            name: AVG_FUNCTION_NAME.to_string(),
            arg_types: vec![ValueType::Vector],
            variadic: 0,
            return_type: ValueType::Vector,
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

struct Limits {
    total_shards: i64,
    max_sharded_queries: i64,
}

impl ShardingLimits for Limits {
    fn query_sharding_total_shards(&self, _tenant: &str) -> i64 {
        self.total_shards
    }

    fn query_sharding_max_sharded_queries(&self, _tenant: &str) -> i64 {
        self.max_sharded_queries
    }
}

fn new_pass(total_shards: i64) -> OptimizationPass {
    OptimizationPass::new(
        Box::new(Limits {
            total_shards,
            max_sharded_queries: 6,
        }),
        1000,
        None,
    )
}

#[derive(Default)]
struct Options {
    total_shards: i64,
    total_queries: i64,
    sharding_disabled: bool,
    hints: Option<EstimatedSeriesCount>,
}

fn shard(input: &Expr, pass: &OptimizationPass, options: &Options) -> String {
    let mut expr = input.clone();
    let time_range = QueryTimeRange::new_instant(0);
    pass.apply(
        &mut expr,
        time_range,
        300_000,
        "tenant-1",
        options.total_shards,
        options.total_queries,
        options.sharding_disabled,
        "",
        options.hints.as_ref(),
    )
    .unwrap_or_else(|e| panic!("{e}"));
    expr.to_string()
}

fn expected_shards(expr: &str, count: usize) -> String {
    let shards = (1..=count)
        .map(|i| {
            expr.replace(
                "__query_shard__=\"x_of_y\"",
                &format!("__query_shard__=\"{i}_of_{count}\""),
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("__sharded_concat__({shards})")
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/optimization_pass_test.go::TestOptimizationPass
#[test]
fn test_optimization_pass() {
    let unshardable = "foo";
    assert_eq!(
        unshardable,
        shard(&parse(unshardable), &new_pass(4), &Options::default())
    );

    let shardable = "sum(foo)";
    let expected = format!(
        "sum({})",
        expected_shards("sum(foo{__query_shard__=\"x_of_y\"})", 4)
    );
    assert_eq!(
        expected,
        shard(&parse(shardable), &new_pass(4), &Options::default())
    );

    let options = Options {
        sharding_disabled: true,
        ..Options::default()
    };
    assert_eq!(
        "sum(foo)",
        shard(&parse("sum(foo)"), &new_pass(4), &options)
    );

    let options = Options {
        total_shards: 3,
        ..Options::default()
    };
    assert_eq!(expected, shard(&parse("sum(foo)"), &new_pass(4), &options));

    let options = Options {
        hints: Some(EstimatedSeriesCount {
            estimated_series_count: 1500,
        }),
        ..Options::default()
    };
    let expected_1500 = format!(
        "sum({})",
        expected_shards("sum(foo{__query_shard__=\"x_of_y\"})", 2)
    );
    assert_eq!(
        expected_1500,
        shard(&parse("sum(foo)"), &new_pass(4), &options)
    );

    let options = Options {
        total_queries: 3,
        ..Options::default()
    };
    assert_eq!(
        expected_1500,
        shard(&parse("sum(foo)"), &new_pass(4), &options)
    );

    let spinoff = concat!(
        "sum(sum_over_time(__subquery_spinoff__{",
        "__query__=\"sum(foo)\",__range__=\"5h0m0s\",__step__=\"30s\"}[5h]))"
    );
    assert_eq!(
        spinoff,
        shard(&parse(spinoff), &new_pass(4), &Options::default())
    );
}

// Upstream: pkg/streamingpromql/optimize/ast/sharding/optimization_pass_test.go::TestOptimizationPass_EvaluationRoots
#[test]
fn test_optimization_pass_evaluation_roots() {
    let concat = expected_shards("sum(foo{__query_shard__=\"x_of_y\"})", 4);

    let cases = [
        (
            "__vector_evaluation_root__(sum(foo))",
            format!("__vector_evaluation_root__(sum({concat}))"),
        ),
        (
            "__scalar_evaluation_root__(scalar(sum(foo)))",
            format!("__scalar_evaluation_root__(scalar(sum({concat})))"),
        ),
        (
            "__vector_evaluation_root__(foo)",
            "__vector_evaluation_root__(foo)".to_string(),
        ),
        (
            "__vector_evaluation_root__(sum(foo)) + __vector_evaluation_root__(bar)",
            format!("__vector_evaluation_root__(sum({concat})) + __vector_evaluation_root__(bar)"),
        ),
        (
            "max_over_time((__vector_evaluation_root__(sum(foo)))[2h:1m])",
            format!("max_over_time((__vector_evaluation_root__(sum({concat})))[2h:1m])"),
        ),
    ];

    for (input, expected) in cases {
        assert_eq!(
            expected,
            shard(&parse(input), &new_pass(4), &Options::default()),
            "input: {input}"
        );
    }

    let options = Options {
        sharding_disabled: true,
        ..Options::default()
    };
    assert_eq!(
        "__vector_evaluation_root__(sum(foo))",
        shard(
            &parse("__vector_evaluation_root__(sum(foo))"),
            &new_pass(4),
            &options
        )
    );
}
