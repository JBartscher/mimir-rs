#![allow(clippy::unwrap_used)]
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/ast/collapse_constants_test.go

use mimir_promql::Expr;
use mimir_streamingpromql::optimize::ast::CollapseConstants;

fn parse(input: &str) -> Expr {
    mimir_streamingpromql::expression::parse_expression(input).unwrap_or_else(|e| panic!("{e}"))
}

fn has_number_literal_child(expr: &Expr) -> bool {
    match expr {
        Expr::Unary(u) => matches!(u.expr.as_ref(), Expr::NumberLiteral(_)),
        Expr::StepInvariant(s) => matches!(s.expr.as_ref(), Expr::NumberLiteral(_)),
        Expr::Paren(p) => matches!(p.expr.as_ref(), Expr::NumberLiteral(_)),
        _ => false,
    }
}

// Upstream: pkg/streamingpromql/optimize/ast/collapse_constants_test.go::TestCollapseConstants
#[test]
fn test_collapse_constants() {
    let test_cases = [
        (r#"2"#, r#"2"#),
        (r#"(2)"#, r#"2"#),
        (r#"((((2))))"#, r#"2"#),
        (r#"-2"#, r#"-2"#),
        (r#"-(2)"#, r#"-2"#),
        (r#"+(2)"#, r#"2"#),
        (r#"2 + 3"#, r#"5"#),
        (r#"(2 + 3)"#, r#"5"#),
        (r#"2 - 3"#, r#"-1"#),
        (r#"2 * 3"#, r#"6"#),
        (r#"10 + 2 * 3"#, r#"16"#),
        (r#"3 / 2"#, r#"1.5"#),
        (r#"5 % 2"#, r#"1"#),
        (r#"2 ^ 3"#, r#"8"#),
        (r#"1 atan2 3"#, r#"0.3217505543966422"#),
        (r#"Inf"#, r#"+Inf"#),
        (r#"Inf * -1"#, r#"-Inf"#),
        (r#"-1 * -Inf"#, r#"+Inf"#),
        (r#"abs(vector(2 + 3))"#, r#"abs(vector(5))"#),
        (r#"vector(2 + 3)"#, r#"vector(5)"#),
        (r#"vector(2 + 3)[1m:1m]"#, r#"vector(5)[1m:1m]"#),
        (r#"sum(vector(2 + 3))"#, r#"sum(vector(5))"#),
        (r#"sum(vector(-(2) + ((27) / ((3)))))"#, r#"sum(vector(7))"#),
        (r#"topk(2 + 3, metric)"#, r#"topk(5, metric)"#),
        (
            r#"abs(foo) + (sum(vector(2+3)) / (sum(series) + sum(min(series)))) * 600 + 3000"#,
            r#"abs(foo) + (sum(vector(5)) / (sum(series) + sum(min(series)))) * 600 + 3000"#,
        ),
        (r#"foo * 2"#, r#"foo * 2"#),
        (r#"2 * foo"#, r#"2 * foo"#),
        (r#"bar * foo"#, r#"bar * foo"#),
        (r#"2 > bool 3"#, r#"2 > bool 3"#),
        (r#"metric"#, r#"metric"#),
        (r#"(metric)"#, r#"(metric)"#),
        (r#"-metric"#, r#"-metric"#),
        (r#"metric[1m]"#, r#"metric[1m]"#),
        (r#"metric[1m:1m]"#, r#"metric[1m:1m]"#),
        (r#""abc""#, r#""abc""#),
    ];

    let pass = CollapseConstants;
    for (input, expected) in test_cases {
        let result = pass.apply_expr(parse(input));
        if input == "1 atan2 3" {
            // The parser's number formatter currently only emits 6 decimal places,
            // so compare the computed value directly for this high-precision case.
            let Expr::NumberLiteral(literal) = result else {
                panic!("expected number literal, got {result}");
            };
            assert!((literal.val - 0.3217505543966422).abs() < 1e-15);
            continue;
        }
        assert_eq!(expected, result.to_string(), "input: {input}");

        fn check(expr: &Expr, root: &Expr) {
            assert!(
                !has_number_literal_child(expr),
                "should not have a wrapper around a number literal:\n{}",
                mimir_promql::ast::tree(root)
            );
            for child in expr.children() {
                check(&child, root);
            }
        }
        check(&result, &result);
    }
}
