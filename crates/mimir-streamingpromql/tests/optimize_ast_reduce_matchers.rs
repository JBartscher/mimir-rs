#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/reduce_matchers_test.go

use mimir_streamingpromql::expression::parse_expression;
use mimir_streamingpromql::optimize::ast::ReduceMatchers;

fn run(input: &str) -> String {
    let mut expr = parse_expression(input).unwrap_or_else(|e| panic!("{e}"));
    ReduceMatchers
        .apply_expr(&mut expr)
        .unwrap_or_else(|e| panic!("{e}"));
    expr.to_string()
}

// Upstream: pkg/streamingpromql/optimize/ast/reduce_matchers_test.go::TestReduceMatchers_Apply_Vectors
#[test]
fn test_reduce_matchers_apply_vectors() {
    let tests = [
        (r#"only name matcher"#, r#"test_series"#, r#"test_series"#),
        (
            r#"deduplicate matchers"#,
            r#"test_series{foo="bar",foo="bar",foo="bar",foo=~".*baz.*",foo=~".*baz.*"}"#,
            r#"test_series{foo="bar",foo=~".*baz.*"}"#,
        ),
        (
            r#"multiple unique equals matchers should only return equals matchers"#,
            r#"test_series{foo="bar",foo=~".*bananas.*",foo="baz"}"#,
            r#"test_series{foo="bar",foo="baz"}"#,
        ),
        (
            r#"should remove a regex matcher if it is a superset of an equals matcher"#,
            r#"test_series{foo="bar",foo=~".*bar.*"}"#,
            r#"test_series{foo="bar"}"#,
        ),
        (
            r#"should preserve a regex matcher if it is not a superset of an equals matcher"#,
            r#"test_series{foo="bar",foo="bar",foo=~".*baz.*"}"#,
            r#"test_series{foo="bar",foo=~".*baz.*"}"#,
        ),
        (
            r#"do not drop wildcard negative regex matcher"#,
            r#"test_series{foo!~".*"}"#,
            r#"test_series{foo!~".*"}"#,
        ),
        (
            r#"single non-wildcard matcher should not be dropped"#,
            r#"test_series{foo!=""}"#,
            r#"test_series{foo!=""}"#,
        ),
        (
            r#"drop all matchers that match supersets of an equals matcher"#,
            r#"test_series{foo=~".*bar.*",foo="bar",foo!="",foo!~"",foo!="baz"}"#,
            r#"test_series{foo="bar"}"#,
        ),
        (
            r#"keep one matcher of ones that reduce the set size equivalently"#,
            r#"test_series{foo=~".*",foo!~"",foo!=""}"#,
            r#"test_series{foo!~""}"#,
        ),
        (
            r#"keep at least one matcher for each label name"#,
            r#"test_series{foo=~".*",baz!="",foo!~"",foo!=""}"#,
            r#"test_series{baz!="",foo!~""}"#,
        ),
        (
            r#"keep matcher that excludes empty strings if no other matcher does so"#,
            r#"test_series{foo!="",foo!="bar"}"#,
            r#"test_series{foo!="",foo!="bar"}"#,
        ),
        (
            r#"not equals matcher should not be removed if it doesn't match equals matcher value"#,
            r#"test_series{foo!="bar",foo="bar"}"#,
            r#"test_series{foo!="bar",foo="bar"}"#,
        ),
        (
            r#"not equals matcher should be removed if it does match equals matcher value"#,
            r#"test_series{foo!="bar",foo="baz"}"#,
            r#"test_series{foo="baz"}"#,
        ),
        (
            r#"not equals empty string matcher should be removed if a positive regex matcher already excludes its value"#,
            r#"test_series{foo!="",foo=~".+baz.+"}"#,
            r#"test_series{foo=~".+baz.+"}"#,
        ),
        (
            r#"not equals matcher should be removed if a positive regex matcher already excludes its value"#,
            r#"test_series{foo!="host99", foo=~"(?i:(host1|host2|host3|host4|host5))"}"#,
            r#"test_series{foo=~"(?i:(host1|host2|host3|host4|host5))"}"#,
        ),
        (
            r#"not equals matcher should not be removed if a positive regex matcher doesn't exclude its value"#,
            r#"test_series{foo!="bad",foo=~"b.+"}"#,
            r#"test_series{foo!="bad",foo=~"b.+"}"#,
        ),
    ];
    for (name, input, expected) in tests {
        let expected_expr = parse_expression(expected).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(expected_expr.to_string(), run(input), "{name}");
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/reduce_matchers_test.go::TestReduceMatchers_Apply_ComplexQueries
#[test]
fn test_reduce_matchers_apply_complex_queries() {
    let tests = [
        (r#"no matchers"#, r#"vector(1)"#, r#"vector(1)"#),
        (
            r#"deduplicate matchers for aggregation"#,
            r#"sum(rate(test_series{foo="bar",foo="bar"}[5m]))"#,
            r#"sum(rate(test_series{foo="bar"}[5m]))"#,
        ),
        (
            r#"deduplicate matchers for binary expression of aggregations"#,
            r#"sum(rate(test_sum{foo="bar",foo="bar"}[5m])) / sum(rate(test_count{foo="bar",foo="bar"}[5m]))"#,
            r#"sum(rate(test_sum{foo="bar"}[5m])) / sum(rate(test_count{foo="bar"}[5m]))"#,
        ),
        (
            r#"should remove a regex matcher if it is a superset of an equals matcher for subquery"#,
            r#"max_over_time(rate(test_series{foo="bar",foo=~"bar|baz|bing"}[5m])[1d:5m])"#,
            r#"max_over_time(rate(test_series{foo="bar"}[5m])[1d:5m])"#,
        ),
        (
            r#"keep .* matchers but reduce the rest for 2nd argument to info function"#,
            r#"info(test_series{foo="bar",foo="bar",foo2="bar",foo2!="baz",foo3="bar",foo3=~".*bar.*",data=~".+",yet_another_data=~".*"}, {__name__="test_info",foo="bar",foo="bar",foo2="bar",foo2!="baz",foo3="bar",foo3=~".*bar.*",data=~".+",yet_another_data=~".*"})"#,
            r#"info(test_series{foo="bar",foo2="bar",foo3="bar",data=~".+"}, {__name__="test_info",foo="bar",foo2="bar",foo3="bar",data=~".+",yet_another_data=~".*"})"#,
        ),
    ];
    for (name, input, expected) in tests {
        let expected_expr = parse_expression(expected).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(expected_expr.to_string(), run(input), "{name}");
    }
}
