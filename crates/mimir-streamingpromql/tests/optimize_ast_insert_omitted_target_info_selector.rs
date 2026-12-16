#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/insert_omitted_target_info_selector_test.go

use mimir_streamingpromql::expression::parse_expression;
use mimir_streamingpromql::optimize::ast::InsertOmittedTargetInfoSelector;

fn run(input: &str) -> String {
    let mut expr = parse_expression(input).unwrap_or_else(|e| panic!("{e}"));
    InsertOmittedTargetInfoSelector
        .apply_expr(&mut expr)
        .unwrap_or_else(|e| panic!("{e}"));
    expr.to_string()
}

// Upstream: pkg/streamingpromql/optimize/ast/insert_omitted_target_info_selector_test.go::TestInsertOmittedTargetInfoSelector
#[test]
fn test_insert_omitted_target_info_selector() {
    let test_cases = [
        (r#"info(metric)"#, r#"info(metric, target_info)"#),
        (
            r#"info(metric @ 60)"#,
            r#"info(metric @ 60.000, target_info)"#,
        ),
        (r#"1 + info(metric)"#, r#"1 + info(metric, target_info)"#),
        (r#"info(metric + 1)"#, r#"info(metric + 1, target_info)"#),
        (
            r#"info(metric, {env="prod"})"#,
            r#"info(metric, {__name__="target_info",env="prod"})"#,
        ),
    ];

    for (input, expected) in test_cases {
        assert_eq!(expected, run(input), "input: {input}");
    }
}
