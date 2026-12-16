#![allow(clippy::unwrap_used)]
//! Ported from github.com/prometheus/prometheus/promql/durations_test.go

use std::time::Duration;

use mimir_promql::engine::durations::{calculate_duration, DurationVisitor};
use mimir_promql::{Expr, ItemType, Parser, PromQLParser};

fn number(value: f64) -> Expr {
    Expr::NumberLiteral(mimir_promql::NumberLiteral {
        val: value,
        duration: false,
        pos_range: Default::default(),
    })
}

fn dur(op: ItemType, lhs: Option<Expr>, rhs: Option<Expr>) -> Expr {
    Expr::Duration(Box::new(mimir_promql::DurationExpr {
        op,
        lhs: lhs.map(Box::new),
        rhs: rhs.map(Box::new),
        wrapped: false,
        start_pos: 0,
        end_pos: 0,
    }))
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/durations_test.go::TestCalculateDuration
fn test_calculate_duration() {
    let second = 1_000_000_000i64;
    let cases: Vec<(&str, Expr, i64, &str, bool)> = vec![
        (
            "addition",
            dur(ItemType::Add, Some(number(5.0)), Some(number(10.0))),
            15 * second,
            "",
            false,
        ),
        (
            "subtraction",
            dur(ItemType::Sub, Some(number(15.0)), Some(number(5.0))),
            10 * second,
            "",
            false,
        ),
        (
            "subtraction with negative",
            dur(ItemType::Sub, Some(number(5.0)), Some(number(10.0))),
            0,
            "duration must be greater than 0",
            false,
        ),
        (
            "multiplication",
            dur(ItemType::Mul, Some(number(5.0)), Some(number(3.0))),
            15 * second,
            "",
            false,
        ),
        (
            "division",
            dur(ItemType::Div, Some(number(15.0)), Some(number(3.0))),
            5 * second,
            "",
            false,
        ),
        (
            "modulo with numbers",
            dur(ItemType::Mod, Some(number(17.0)), Some(number(5.0))),
            2 * second,
            "",
            false,
        ),
        (
            "power",
            dur(ItemType::Pow, Some(number(2.0)), Some(number(3.0))),
            8 * second,
            "",
            false,
        ),
        (
            "complex expression",
            dur(
                ItemType::Sub,
                Some(dur(
                    ItemType::Mul,
                    Some(number(2.0)),
                    Some(dur(ItemType::Add, Some(number(3.0)), Some(number(4.0)))),
                )),
                Some(number(1.0)),
            ),
            13 * second,
            "",
            false,
        ),
        (
            "unary negative",
            dur(ItemType::Sub, None, Some(number(5.0))),
            -5 * second,
            "",
            true,
        ),
        ("step", dur(ItemType::Step, None, None), second, "", false),
        (
            "step multiplication",
            dur(
                ItemType::Mul,
                Some(dur(ItemType::Step, None, None)),
                Some(number(3.0)),
            ),
            3 * second,
            "",
            false,
        ),
        (
            "range",
            dur(ItemType::Range, None, None),
            300 * second,
            "",
            false,
        ),
        (
            "range division",
            dur(
                ItemType::Div,
                Some(dur(ItemType::Range, None, None)),
                Some(number(2.0)),
            ),
            150 * second,
            "",
            false,
        ),
        (
            "max_of of step and range",
            dur(
                ItemType::MaxOf,
                Some(dur(ItemType::Step, None, None)),
                Some(dur(ItemType::Range, None, None)),
            ),
            300 * second,
            "",
            false,
        ),
        (
            "division by zero",
            dur(
                ItemType::Div,
                Some(number(5.0)),
                Some(dur(ItemType::Sub, Some(number(5.0)), Some(number(5.0)))),
            ),
            0,
            "division by zero",
            false,
        ),
        (
            "modulo by zero",
            dur(
                ItemType::Mod,
                Some(number(5.0)),
                Some(dur(ItemType::Sub, Some(number(5.0)), Some(number(5.0)))),
            ),
            0,
            "modulo by zero",
            false,
        ),
        (
            "NaN from negative base raised to fractional power",
            dur(ItemType::Pow, Some(number(-1.0)), Some(number(0.5))),
            0,
            "duration is NaN or infinite",
            true,
        ),
        (
            "infinity from huge power",
            dur(ItemType::Pow, Some(number(2.0)), Some(number(1e10))),
            0,
            "duration is NaN or infinite",
            false,
        ),
        (
            "duration exceeds time.Duration range",
            number(1e10),
            0,
            "duration is out of range",
            false,
        ),
        (
            "duration just below the upper bound is accepted",
            number(1e9),
            1_000_000_000 * second,
            "",
            false,
        ),
    ];

    for (name, expr, expected, error, allowed_negative) in cases {
        let visitor = DurationVisitor::new(Duration::from_secs(1), Duration::from_secs(300));
        let result = visitor.calculate_duration(&expr, allowed_negative);
        if !error.is_empty() {
            let err = result.expect_err(name);
            assert!(err.contains(error), "{name}: {err}");
            continue;
        }
        assert_eq!(
            expected,
            result.unwrap_or_else(|e| panic!("{name}: {e}")),
            "{name}"
        );
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/durations_test.go::TestDurationVisitor
fn test_duration_visitor() {
    let parser = PromQLParser::new(mimir_promql::Options::default());
    let (expr, result) = parser.parse_expr(
        "sum_over_time(\n         rate(metric[5m] offset 1h)[10m:30s] offset 2h\n         ) + \n         avg_over_time(\n         metric[1h + 30m] offset -1h\n         ) * \n         count_over_time(\n         metric[2h * 0.5]\n         )",
    );
    result.unwrap_or_else(|e| panic!("{}", e.error_string()));
    let mut expr = expr.unwrap_or_else(|| panic!("no expression"));

    let mut visitor = DurationVisitor::new(Duration::from_secs(0), Duration::from_secs(0));
    visitor.visit(&mut expr).unwrap_or_else(|e| panic!("{e}"));

    let Expr::Binary(top) = &expr else {
        panic!("expected binary expression at top level");
    };
    let Expr::Call(left_call) = top.lhs.as_ref() else {
        panic!("expected call expression on left side");
    };
    assert_eq!("sum_over_time", left_call.func.name);
    let Expr::Subquery(sum_subquery) = &left_call.args.0[0] else {
        panic!("expected subquery in sum_over_time");
    };
    assert_eq!(10 * 60 * 1_000_000_000, sum_subquery.range_ns);
    assert_eq!(30 * 1_000_000_000, sum_subquery.step_ns);
    assert_eq!(2 * 3600 * 1_000_000_000, sum_subquery.original_offset_ns);

    let Expr::Call(rate_call) = sum_subquery.expr.as_ref() else {
        panic!("expected rate call in subquery");
    };
    assert_eq!("rate", rate_call.func.name);
    let Expr::MatrixSelector(rate_matrix) = &rate_call.args.0[0] else {
        panic!("expected matrix selector in rate");
    };
    assert_eq!(5 * 60 * 1_000_000_000, rate_matrix.range_ns);
    let Expr::VectorSelector(rate_vs) = rate_matrix.vector_selector.as_ref() else {
        panic!("expected vector selector");
    };
    assert_eq!(3600 * 1_000_000_000, rate_vs.original_offset_ns);

    let Expr::Binary(right_bin) = top.rhs.as_ref() else {
        panic!("expected binary expression on right side");
    };
    let Expr::Call(avg_call) = right_bin.lhs.as_ref() else {
        panic!("expected avg_over_time call");
    };
    let Expr::MatrixSelector(avg_matrix) = &avg_call.args.0[0] else {
        panic!("expected matrix selector");
    };
    assert_eq!(90 * 60 * 1_000_000_000, avg_matrix.range_ns);
    let Expr::VectorSelector(avg_vs) = avg_matrix.vector_selector.as_ref() else {
        panic!("expected vector selector");
    };
    assert_eq!(-3600 * 1_000_000_000, avg_vs.original_offset_ns);

    let Expr::Call(count_call) = right_bin.rhs.as_ref() else {
        panic!("expected count_over_time call");
    };
    let Expr::MatrixSelector(count_matrix) = &count_call.args.0[0] else {
        panic!("expected matrix selector");
    };
    assert_eq!(3600 * 1_000_000_000, count_matrix.range_ns);
}

#[test]
fn test_calculate_duration_helper_matches_visitor() {
    let expr = dur(
        ItemType::MaxOf,
        Some(dur(ItemType::Step, None, None)),
        Some(dur(ItemType::Range, None, None)),
    );
    assert_eq!(
        300 * 1_000_000_000,
        calculate_duration(
            Duration::from_secs(1),
            Duration::from_secs(300),
            &expr,
            false
        )
        .unwrap_or_else(|e| panic!("{e}"))
    );
}
