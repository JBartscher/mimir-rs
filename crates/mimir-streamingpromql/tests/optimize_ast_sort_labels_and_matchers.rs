#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/sort_labels_and_matchers_test.go

use mimir_promql::labels::{LabelMatcher, MatchType, METRIC_NAME};
use mimir_promql::Expr;
use mimir_streamingpromql::optimize::ast::SortLabelsAndMatchers;

fn parse(input: &str) -> Expr {
    mimir_streamingpromql::expression::parse_expression(input).unwrap_or_else(|e| panic!("{e}"))
}

fn matcher(match_type: MatchType, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(match_type, name, value).unwrap_or_else(|e| panic!("{e}"))
}

fn format_selector(expr: &Expr) -> String {
    match expr {
        Expr::VectorSelector(vs) => format!(
            "{:?}, name={:?}, position={:?}",
            vs.label_matchers, vs.name, vs.pos_range
        ),
        Expr::MatrixSelector(ms) => {
            let Expr::VectorSelector(vs) = ms.vector_selector.as_ref() else {
                panic!("expected vector selector")
            };
            format!(
                "{:?}, name={:?}, range={:?}, position={:?}",
                vs.label_matchers,
                vs.name,
                ms.range_ns,
                expr.position_range()
            )
        }
        _ => panic!("unexpected expression type"),
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/sort_labels_and_matchers_test.go::TestSortLabelsAndMatchers_AggregateAndBinaryExpressions
#[test]
fn test_sort_labels_and_matchers_aggregate_and_binary_expressions() {
    let test_cases = [
        (r#"sum(foo)"#, r#"sum(foo)"#),
        (r#"sum by (blah) (foo)"#, r#"sum by (blah) (foo)"#),
        (r#"sum by (blah, baz) (foo)"#, r#"sum by (baz, blah) (foo)"#),
        (r#"sum by (baz, blah) (foo)"#, r#"sum by (baz, blah) (foo)"#),
        (
            r#"sum without (blah, baz) (foo)"#,
            r#"sum without (baz, blah) (foo)"#,
        ),
        (r#"2 * 3"#, r#"2 * 3"#),
        (r#"2 * bar"#, r#"2 * bar"#),
        (r#"foo * 3"#, r#"foo * 3"#),
        (r#"foo * bar"#, r#"foo * bar"#),
        (r#"foo * on (blah) bar"#, r#"foo * on (blah) bar"#),
        (r#"foo * on (blah, baz) bar"#, r#"foo * on (baz, blah) bar"#),
        (r#"foo * on (baz, blah) bar"#, r#"foo * on (baz, blah) bar"#),
        (
            r#"foo * ignoring (blah, baz) bar"#,
            r#"foo * ignoring (baz, blah) bar"#,
        ),
        (
            r#"foo * on (g) group_left (blah) bar"#,
            r#"foo * on (g) group_left (blah) bar"#,
        ),
        (
            r#"foo * on (g) group_left (blah, baz) bar"#,
            r#"foo * on (g) group_left (baz, blah) bar"#,
        ),
        (
            r#"foo * on (g) group_left (baz, blah) bar"#,
            r#"foo * on (g) group_left (baz, blah) bar"#,
        ),
        (
            r#"foo * on (g) group_right (blah, baz) bar"#,
            r#"foo * on (g) group_right (baz, blah) bar"#,
        ),
        (
            r#"abs(sum by (blah, baz) (foo))"#,
            r#"abs(sum by (baz, blah) (foo))"#,
        ),
        (
            r#"abs(foo * on (blah, baz) bar)"#,
            r#"abs(foo * on (baz, blah) bar)"#,
        ),
        (
            r#"(sum by (blah, baz) (foo))[1m:1m]"#,
            r#"(sum by (baz, blah) (foo))[1m:1m]"#,
        ),
        (
            r#"(foo * on (blah, baz) bar)[1m:1m]"#,
            r#"(foo * on (baz, blah) bar)[1m:1m]"#,
        ),
        (
            r#"-(sum by (blah, baz) (foo))"#,
            r#"-(sum by (baz, blah) (foo))"#,
        ),
        (
            r#"-(foo * on (blah, baz) bar)"#,
            r#"-(foo * on (baz, blah) bar)"#,
        ),
        (
            r#"(sum by (blah, baz) (foo))"#,
            r#"(sum by (baz, blah) (foo))"#,
        ),
        (
            r#"(foo * on (blah, baz) bar)"#,
            r#"(foo * on (baz, blah) bar)"#,
        ),
        (r#"abs(foo)"#, r#"abs(foo)"#),
        (r#"foo[1m:1m]"#, r#"foo[1m:1m]"#),
        (r#"-foo"#, r#"-foo"#),
        (r#"-(foo)"#, r#"-(foo)"#),
        (r#""abc""#, r#""abc""#),
        (r#"2"#, r#"2"#),
    ];

    let pass = SortLabelsAndMatchers;
    for (input, expected) in test_cases {
        let mut expr = parse(input);
        pass.apply_expr(&mut expr).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(expected, expr.to_string(), "input: {input}");
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/sort_labels_and_matchers_test.go::TestSortLabelsAndMatchers_Selectors
#[test]
fn test_sort_labels_and_matchers_selectors() {
    let metric = matcher(MatchType::Equal, METRIC_NAME, "metric");
    let env_blah = matcher(MatchType::Equal, "env", "blah");
    let dunder_env = matcher(MatchType::Equal, "__env__", "blah");
    let namespace = |match_type, value: &str| matcher(match_type, "namespace", value);

    let test_cases: Vec<(&str, String, Vec<LabelMatcher>, &str)> = vec![
        ("metric", "metric".into(), vec![metric.clone()], "metric"),
        (
            r#"metric{env="blah"}"#,
            "metric".into(),
            vec![metric.clone(), env_blah.clone()],
            "metric",
        ),
        (
            r#"metric{__env__="blah"}"#,
            "metric".into(),
            vec![dunder_env.clone(), metric.clone()],
            "metric",
        ),
        (
            r#"{__name__="metric", __env__="blah"}"#,
            String::new(),
            vec![dunder_env.clone(), metric.clone()],
            "",
        ),
        (
            r#"{__env__="blah", __name__="metric"}"#,
            String::new(),
            vec![dunder_env.clone(), metric.clone()],
            "",
        ),
        (
            r#"metric{env="blah", namespace="foo"}"#,
            "metric".into(),
            vec![
                metric.clone(),
                env_blah.clone(),
                matcher(MatchType::Equal, "namespace", "foo"),
            ],
            "metric",
        ),
        (
            r#"metric{namespace="foo", env="blah"}"#,
            "metric".into(),
            vec![
                metric.clone(),
                env_blah.clone(),
                matcher(MatchType::Equal, "namespace", "foo"),
            ],
            "metric",
        ),
        (
            r#"metric{namespace="1", namespace!="2", namespace=~"3", namespace!~"5", namespace!~"4", namespace=~"6", namespace!="7", namespace="8"}"#,
            "metric".into(),
            vec![
                metric.clone(),
                namespace(MatchType::Equal, "1"),
                namespace(MatchType::Equal, "8"),
                namespace(MatchType::NotEqual, "2"),
                namespace(MatchType::NotEqual, "7"),
                namespace(MatchType::RegexMatch, "3"),
                namespace(MatchType::RegexMatch, "6"),
                namespace(MatchType::RegexNotMatch, "4"),
                namespace(MatchType::RegexNotMatch, "5"),
            ],
            "metric",
        ),
        (
            r#"metric{namespace="3", namespace="4", namespace="1", namespace="2"}"#,
            "metric".into(),
            vec![
                metric.clone(),
                namespace(MatchType::Equal, "1"),
                namespace(MatchType::Equal, "2"),
                namespace(MatchType::Equal, "3"),
                namespace(MatchType::Equal, "4"),
            ],
            "metric",
        ),
    ];

    let pass = SortLabelsAndMatchers;
    for (input, name, matchers, _) in test_cases {
        let mut expr = parse(input);
        pass.apply_expr(&mut expr).unwrap_or_else(|e| panic!("{e}"));
        let Expr::VectorSelector(vs) = &expr else {
            panic!("expected vector selector")
        };
        assert_eq!(name, vs.name, "input: {input}");
        assert_eq!(matchers, vs.label_matchers, "input: {input}");

        let mut matrix_expr = parse(&format!("{input}[1m]"));
        pass.apply_expr(&mut matrix_expr)
            .unwrap_or_else(|e| panic!("{e}"));
        let Expr::MatrixSelector(ms) = &matrix_expr else {
            panic!("expected matrix selector")
        };
        let Expr::VectorSelector(matrix_vs) = ms.vector_selector.as_ref() else {
            panic!("expected vector selector")
        };
        assert_eq!(matchers, matrix_vs.label_matchers, "matrix input: {input}");
    }
}

#[allow(dead_code)]
fn _keep_format_selector(expr: &Expr) -> String {
    format_selector(expr)
}
