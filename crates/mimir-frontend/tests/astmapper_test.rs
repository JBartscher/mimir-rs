//! Ports github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/astmapper_test.go.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mimir_frontend::querymiddleware::astmapper::astmapper::{
    clone_expr, ASTExprMapper, ExprMapper, MapContext,
};
use mimir_frontend::querymiddleware::astmapper::embedded::EMBEDDED_QUERIES_SQUASHER;
use mimir_frontend::querymiddleware::astmapper::sharding::QueryShardSummer;
use mimir_frontend::querymiddleware::astmapper::stats::MapperStats;
use mimir_promql::promqlext::new_promql_parser;
use mimir_promql::{Expr, Parser, PositionRange, VectorMatchCardinality};

fn parse(expr: &str) -> Expr {
    let parser = new_promql_parser();
    let (parsed, err) = parser.parse_expr(expr);
    assert!(err.is_ok(), "parse error for {expr:?}: {err:?}");
    parsed.unwrap_or_else(|| panic!("no expression for {expr:?}"))
}

fn parse_with_options(expr: &str, utf8: bool, fill: bool) -> Expr {
    let mut opts = mimir_promql::promqlext::new_promql_parser_options();
    opts.functions = Some(mimir_promql::promqlext::extend_promql());
    opts.enable_unquoted_utf8_names = utf8;
    opts.enable_binop_fill_modifiers = fill;
    let parser = mimir_promql::new_parser(opts);
    let (parsed, err) = parser.parse_expr(expr);
    assert!(err.is_ok(), "parse error for {expr:?}: {err:?}");
    parsed.unwrap_or_else(|| panic!("no expression for {expr:?}"))
}

// Upstream: pkg/frontend/querymiddleware/astmapper/astmapper_test.go::TestCloneExpr_ExplicitTestCases
#[test]
fn test_clone_expr_explicit_test_cases() {
    let cases = vec![
        Expr::Binary(Box::new(mimir_promql::BinaryExpr {
            unquoted_utf8_names: false,
            op: mimir_promql::ItemType::Add,
            lhs: Box::new(Expr::NumberLiteral(mimir_promql::NumberLiteral {
                val: 1.0,
                duration: false,
                pos_range: PositionRange::new(10, 11),
            })),
            rhs: Box::new(Expr::NumberLiteral(mimir_promql::NumberLiteral {
                val: 1.0,
                duration: false,
                pos_range: PositionRange::new(14, 15),
            })),
            vector_matching: None,
            return_bool: false,
        })),
        Expr::Aggregate(Box::new(mimir_promql::AggregateExpr {
            unquoted_utf8_names: false,
            op: mimir_promql::ItemType::Sum,
            expr: Some(Box::new(Expr::VectorSelector(Box::new(
                mimir_promql::VectorSelector {
                    name: "some_metric".to_string(),
                    label_matchers: vec![mimir_tsdb::matcher::LabelMatcher::new(
                        mimir_tsdb::matcher::MatchType::Equal,
                        "__name__",
                        "some_metric",
                    )
                    .unwrap()],
                    pos_range: PositionRange::new(119, 130),
                    ..test_vector_selector()
                },
            )))),
            param: None,
            grouping: vec!["foo".to_string()],
            without: true,
            pos_range: PositionRange::new(100, 131),
        })),
        Expr::StepInvariant(Box::new(mimir_promql::StepInvariantExpr {
            expr: Box::new(Expr::NumberLiteral(mimir_promql::NumberLiteral {
                val: 123.0,
                duration: false,
                pos_range: PositionRange::new(10, 14),
            })),
        })),
    ];

    for (i, original) in cases.into_iter().enumerate() {
        let cloned = clone_expr(&original).unwrap_or_else(|e| panic!("clone failed: {e}"));
        assert_eq!(format!("{original}"), format!("{cloned}"), "case {i}");
        assert_ne!(
            format!("{:?}", original),
            String::new(),
            "sanity check for case {i}"
        );
    }
}

fn test_vector_selector() -> mimir_promql::VectorSelector {
    mimir_promql::VectorSelector {
        unquoted_utf8_names: false,
        name: String::new(),
        original_offset_ns: 0,
        original_offset_expr: None,
        offset_ns: 0,
        timestamp: None,
        skip_histogram_buckets: false,
        start_or_end: mimir_promql::ItemType::Eof,
        label_matchers: Vec::new(),
        bypass_empty_matcher_check: false,
        anchored: false,
        smoothed: false,
        pos_range: PositionRange::default(),
    }
}

// Upstream: pkg/frontend/querymiddleware/astmapper/astmapper_test.go::TestCloneExpr
#[test]
fn test_clone_expr() {
    let test_cases = [
        // Vector selectors
        "foo",
        r#"foo{env="bar"}"#,
        r#"foo{env="bar"} offset 3m"#,
        r#"foo{env="bar"} offset (3m+5m)"#,
        r#"foo{env="bar"} @ start()"#,
        r#"foo{env="bar"} @ end()"#,
        r#"foo{env="bar"} @ 1234"#,
        // Matrix selector
        "foo[1m]",
        r#"foo{env="bar"}[1m]"#,
        r#"foo{env="bar"}[1m] offset 3m"#,
        r#"foo{env="bar"}[1m] offset (3m+5m)"#,
        r#"foo{env="bar"}[1m] @ start()"#,
        r#"foo{env="bar"}[1m] @ end()"#,
        r#"foo{env="bar"}[1m] @ 1234"#,
        r#"foo{env="bar"}[1m+3m]"#,
        r#"foo{env="bar"}[step()+1]"#,
        // Literals
        "123",
        "-123",
        r#""foo""#,
        // Unary expressions
        "-foo",
        "+foo",
        // Parentheses
        "(foo)",
        "(((foo)))",
        "(1)",
        // Aggregations
        "sum(foo)",
        "sum by (env, region) (foo)",
        "sum without (cluster, pod) (foo)",
        "topk(10, foo)",
        // Functions
        "abs(foo)",
        r#"label_replace(foo, "bar", "$1", "foo", "(.*)")"#,
        "day_of_month()",
        r#"info(foo, {env="prod"})"#,
        // Subqueries
        "foo[1m:10s]",
        "foo[1m+2m:10s]",
        "foo[1m:10s+3s]",
        "foo[1m:10s] offset 3m",
        "foo[1m:10s] offset (3m+5m)",
        "foo[1m:10s] @ start()",
        "foo[1m:10s] @ end()",
        "foo[1m:10s] @ 1234",
        // Binary expressions
        "1 + 2",
        "foo + bar",
        "foo + on (env, region) bar",
        "foo + ignoring (cluster, pod) bar",
        "foo + on (env, region) group_left(version) bar",
        "foo + on (env, region) group_right(version) bar",
        "foo and bar",
        "foo == bar",
        "foo == bool bar",
        // Range modifiers
        "metric[1m] anchored",
        "metric[1m] smoothed",
        "rate(metric[1m] anchored)",
        "increase(metric[1m] smoothed)",
        // Unquoted UTF-8 names.
        r#"metric.name{label.name="value"}"#,
        "sum by (label.name) (metric.name)",
        "metric.name + on (label.name) group_left (other.label) other.metric",
    ];

    for (i, tc) in test_cases.iter().enumerate() {
        let original = parse_with_options(tc, true, false);
        let cloned = clone_expr(&original).unwrap_or_else(|e| panic!("clone failed for {tc}: {e}"));
        assert_eq!(format!("{original}"), format!("{cloned}"), "case {i}: {tc}");
        assert_eq!(cloned.to_string(), original.to_string(), "case {i}: {tc}");
    }
}

// Upstream: pkg/frontend/querymiddleware/astmapper/astmapper_test.go::TestCloneExpr_EngineTestCases
#[test]
fn test_clone_expr_engine_test_cases() {
    let test_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../mimir-streamingpromql/tests/testdata");
    let test_dir = test_dir.as_path();
    assert!(
        test_dir.is_dir(),
        "missing streaming PromQL test data {}",
        test_dir.display()
    );
    let pattern = regex::Regex::new(
        r"(?m)^eval.*(instant at [^ ]+|range from [^ ]+ to [^ ]+ step [^ ]+) (?P<expression>.*)$",
    )
    .unwrap();
    let mut expressions = BTreeSet::new();
    for entry in walkdir(test_dir) {
        if entry.is_dir() || entry.extension().is_none_or(|e| e != "test") {
            continue;
        }
        let suite = entry
            .strip_prefix(test_dir)
            .ok()
            .and_then(|p| p.components().next())
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .unwrap_or_default();
        if !["upstream", "ours", "ours-only"].contains(&suite.as_str()) {
            continue;
        }
        let contents = std::fs::read_to_string(&entry).unwrap();
        for caps in pattern.captures_iter(&contents) {
            let expr = caps.name("expression").unwrap().as_str().to_string();
            if expr.contains("=~") || expr.contains("!~") {
                continue;
            }
            if expr.to_lowercase().contains("nan") {
                continue;
            }
            expressions.insert(expr);
        }
    }
    assert!(
        expressions.len() > 100,
        "expected a real corpus, found {} expressions",
        expressions.len()
    );
    for tc in expressions {
        let original = parse_with_options(&tc, true, true);
        let cloned = clone_expr(&original).unwrap_or_else(|e| panic!("clone failed for {tc}: {e}"));
        assert_eq!(format!("{original}"), format!("{cloned}"), "expr: {tc}");
        assert_eq!(cloned.to_string(), original.to_string(), "expr: {tc}");
    }
}

fn walkdir(path: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(path) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(walkdir(&path));
        } else {
            out.push(path);
        }
    }
    out
}

// Upstream: pkg/frontend/querymiddleware/astmapper/astmapper_test.go::TestSharding_BinaryExpressionsDontTakeExponentialTime
#[test]
fn test_sharding_binary_expressions_dont_take_exponential_time() {
    let mut query = "vector(1)".to_string();
    for i in 2..=30 {
        query.push_str(&format!(" or vector({i})"));
    }
    let expr = parse(&query);
    let stats = MapperStats::new();
    let mut summer = QueryShardSummer::new(2, Box::new(EMBEDDED_QUERIES_SQUASHER), stats.clone());
    let _ = summer
        .map(expr)
        .unwrap_or_else(|e| panic!("map failed: {e}"));
}

// Upstream: pkg/frontend/querymiddleware/astmapper/astmapper_test.go::TestASTMapperContextCancellation
#[test]
fn test_ast_mapper_context_cancellation() {
    struct TestMapper {
        called: Arc<AtomicUsize>,
    }
    impl ExprMapper for TestMapper {
        fn map_expr(&mut self, expr: Expr) -> Result<(Expr, bool), String> {
            self.called.fetch_add(1, Ordering::SeqCst);
            Ok((expr, false))
        }
    }

    let called = Arc::new(AtomicUsize::new(0));
    let mut mapper = ASTExprMapper::new(TestMapper {
        called: called.clone(),
    });
    let ctx = MapContext::cancelled();
    let expr = parse(r#"test{label="value"}"#);
    let result = mapper.map_with_ctx(&ctx, expr);
    assert_eq!(
        result.err().as_deref(),
        Some("context canceled"),
        "mapping should detect cancellation"
    );
    assert_eq!(called.load(Ordering::SeqCst), 0);
}

// Upstream: pkg/frontend/querymiddleware/astmapper/astmapper_test.go::TestCloneExpr (no-shared-pointer variant)
#[test]
fn test_clone_expr_does_not_share_mutable_children() {
    let original =
        parse(r#"sum by (foo) (rate(bar{baz="qux"}[5m])) + on (x) group_left(y) max(quux)"#);
    let cloned = clone_expr(&original).unwrap();
    let mut mapped = clone_expr(&cloned).unwrap();
    if let Expr::Binary(b) = &mut mapped {
        if let Expr::Aggregate(a) = b.lhs.as_mut() {
            a.grouping.push("injected".to_string());
        }
    }
    assert_ne!(format!("{original}"), format!("{mapped}"));
    assert_eq!(format!("{original}"), format!("{cloned}"));

    // Verify card/matching labels are cloned independently.
    if let Expr::Binary(b) = &cloned {
        let vm = b.vector_matching.as_ref().unwrap();
        assert_eq!(vm.card, VectorMatchCardinality::ManyToOne);
        assert_eq!(vm.matching_labels, vec!["x".to_string()]);
    }
}

// Upstream: pkg/frontend/querymiddleware/astmapper/sharding_test.go::TestSharding
#[test]
fn test_sharding() {
    let cases = [
        ("sum(rate(foo[1m]))", 1, true),
        ("count(up)", 1, true),
        ("avg(rate(foo[1m]))", 2, true),
        ("sum(rate(bar1[1m])) or rate(bar2[1m])", 0, false),
        ("sum(bar1) or sum(bar2)", 2, true),
        ("foo > bar", 0, false),
        ("foo > 0", 1, true),
        ("histogram_avg(foo)", 0, false),
        ("max_over_time(topk(2, foo)[5m:1m])", 0, false),
        ("topk(2, max_over_time(rate(foo[1m])[5m:1m]))", 1, true),
        ("sum(topk(10, foo))", 1, true),
        ("sum(rate(metric[1m])) > avg(rate(metric[1m]))", 3, true),
    ];

    for (query, expected_sharded, expected_all) in cases {
        let expr = parse(query);
        let stats = MapperStats::new();
        let mut summer =
            QueryShardSummer::new(3, Box::new(EMBEDDED_QUERIES_SQUASHER), stats.clone());
        let mapped = summer
            .map(expr.clone())
            .unwrap_or_else(|err| panic!("map {query:?}: {err}"));
        assert_eq!(
            stats.get_sharded_queries(),
            expected_sharded * 3,
            "unexpected shard count for {query:?}: {mapped}"
        );
        assert_eq!(
            mapped.to_string().contains("__embedded_queries__"),
            expected_sharded > 0,
            "unexpected mapping for {query:?}: {mapped}"
        );

        let mut analyzer =
            mimir_frontend::querymiddleware::astmapper::sharding::ShardingAnalyzer::new();
        let analysis = analyzer
            .analyze(&expr)
            .unwrap_or_else(|err| panic!("analyze {query:?}: {err}"));
        let has_selector =
            mimir_frontend::querymiddleware::astmapper::sharding::count_selectors(&expr) > 0;
        if has_selector {
            assert_eq!(
                analysis.will_shard_all_selectors, expected_all,
                "analyzer for {query:?}"
            );
            assert_eq!(
                analysis.sharded_selectors, expected_sharded,
                "analyzer for {query:?}"
            );
        } else {
            assert!(analysis.will_shard_all_selectors);
            assert_eq!(analysis.sharded_selectors, 0);
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/astmapper/sharding_test.go::TestShardSummerWithEncoding
#[test]
fn test_shard_summer_with_encoding() {
    let stats = MapperStats::new();
    let mut summer = QueryShardSummer::new(3, Box::new(EMBEDDED_QUERIES_SQUASHER), stats.clone());
    let mapped = summer
        .map(parse(r#"sum(rate(bar1{baz="blip"}[1m]))"#))
        .expect("map");
    assert_eq!(stats.get_sharded_queries(), 3);
    let expected = parse(
        r#"sum(__embedded_queries__{__queries__="{\"Concat\":[{\"Expr\":\"sum(rate(bar1{__query_shard__=\\\"1_of_3\\\",baz=\\\"blip\\\"}[1m]))\"},{\"Expr\":\"sum(rate(bar1{__query_shard__=\\\"2_of_3\\\",baz=\\\"blip\\\"}[1m]))\"},{\"Expr\":\"sum(rate(bar1{__query_shard__=\\\"3_of_3\\\",baz=\\\"blip\\\"}[1m]))\"}]}"})"#,
    );
    assert_eq!(expected.to_string(), mapped.to_string());
}

// Upstream: pkg/frontend/querymiddleware/astmapper/sharding_test.go::TestIsSubqueryCall
#[test]
fn test_is_subquery_call() {
    use mimir_frontend::querymiddleware::astmapper::sharding::is_subquery_call;

    for (query, expected) in [
        ("time()", false),
        ("rate(metric[1m])", false),
        ("rate(metric[1h:5m])", true),
        ("quantile_over_time(1, metric[1h:5m])", true),
        ("sum_over_time((metric_counter[30m:5s]))", true),
        ("sum_over_time((((metric_counter[30m:5s]))))", true),
    ] {
        let expr = parse(query);
        let Expr::Call(call) = expr else {
            panic!("expected call for {query:?}");
        };
        assert_eq!(is_subquery_call(&call), expected, "{query:?}");
    }
}

// Upstream: pkg/frontend/querymiddleware/astmapper/subquery_spin_off_test.go::TestSubquerySpinOffMapper
#[test]
fn test_subquery_spin_off_mapper() {
    use mimir_frontend::querymiddleware::astmapper::subquery_spin_off::SubquerySpinOffMapper;
    use mimir_frontend::querymiddleware::astmapper::subquery_spin_off_stats::SubquerySpinOffMapperStats;
    use mimir_frontend::querymiddleware::astmapper::subquery_spin_off_wrapper::SelectorSubquerySpinOffWrapper;

    let default_step = |_: i64| 60_000;
    for (query, simple, expected_spinoffs, expected_downstream, expected_fragments) in [
        (
            "avg_over_time(foo[3d:1m])",
            false,
            0,
            1,
            vec!["__downstream_query__"],
        ),
        (
            "avg_over_time((foo * bar)[3d:1m])",
            false,
            1,
            0,
            vec![
                "__subquery_spinoff__",
                "__query__=\"(foo * bar)\"",
                "__range__=\"72h0m0s\"",
                "__step__=\"1m0s\"",
            ],
        ),
        (
            "avg_over_time((foo * bar)[3d:1m] @ end())",
            false,
            0,
            1,
            vec!["__downstream_query__"],
        ),
        (
            "avg_over_time((foo * bar)[3d:1m] offset 3d) * 2",
            false,
            1,
            0,
            vec!["__offset__=\"72h0m0s\"", "offset 3d"],
        ),
        (
            "sum(avg_over_time((foo * bar)[3d:1m]) * avg_over_time(foo[3d]))",
            false,
            1,
            1,
            vec!["__subquery_spinoff__", "__downstream_query__"],
        ),
        (
            "avg_over_time(foo[3d:1m])",
            true,
            1,
            0,
            vec!["__subquery_spinoff__"],
        ),
    ] {
        let stats = SubquerySpinOffMapperStats::new();
        let wrapper = SelectorSubquerySpinOffWrapper::new();
        let mut mapper =
            SubquerySpinOffMapper::new(&wrapper, Some(&default_step), stats.clone(), simple);
        let mapped = mapper
            .map_with_ctx(&MapContext::background(), parse(query))
            .unwrap_or_else(|err| panic!("map {query:?}: {err}"));
        let rendered = mapped.to_string();
        assert_eq!(
            stats.spun_off_subqueries(),
            expected_spinoffs,
            "{query:?}: {rendered}"
        );
        assert_eq!(
            stats.downstream_queries(),
            expected_downstream,
            "{query:?}: {rendered}"
        );
        for fragment in expected_fragments {
            assert!(
                rendered.contains(fragment),
                "expected {rendered:?} to contain {fragment:?}"
            );
        }
    }
}
