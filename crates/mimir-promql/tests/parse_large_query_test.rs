//! Ported from github.com/prometheus/prometheus/promql/parser/{lex,parse}.go: lexing and parsing
//! are linear in the query size, so megabyte queries sent by a query-frontend parse in
//! milliseconds like in Go.

use std::time::{Duration, Instant};

use mimir_promql::parse::parse_expr;

/// Quadratic lexing or parsing took 1.2 s to 2.2 s for 300 KB queries in debug builds and
/// would take well over this bound at 1 MB; linear code takes under 300 ms.
const BOUND: Duration = Duration::from_secs(5);

fn timed(q: &str) -> (Duration, Option<mimir_promql::Expr>, bool) {
    let start = Instant::now();
    let (expr, res) = parse_expr(q);
    (start.elapsed(), expr, res.is_ok())
}

#[test]
fn megabyte_string_literal_parses_in_linear_time() {
    let value = "x".repeat(1 << 20);
    let q = format!("count(up{{job!=\"{value}\"}})");
    let (took, expr, ok) = timed(&q);
    assert!(ok);
    assert!(took < BOUND, "{took:?}");
    let expr = expr.unwrap();
    assert_eq!(expr.position_range().end as usize, q.len());
    assert_eq!(expr.to_string(), q);
}

#[test]
fn many_binary_operations_parse_in_linear_time() {
    let q = (0..100_000)
        .map(|i| format!("m{i:06}"))
        .collect::<Vec<_>>()
        .join(" + ");
    let (took, expr, ok) = timed(&q);
    assert!(ok);
    assert!(took < BOUND, "{took:?}");
    assert!(expr.is_some());
}

#[test]
fn many_label_matchers_parse_in_linear_time() {
    let q = format!(
        "up{{{}}}",
        (0..50_000)
            .map(|i| format!("l{i:06}=\"v\""))
            .collect::<Vec<_>>()
            .join(",")
    );
    let (took, expr, ok) = timed(&q);
    assert!(ok);
    assert!(took < BOUND, "{took:?}");
    assert_eq!(expr.unwrap().position_range().end as usize, q.len());
}

#[test]
fn multibyte_runes_in_long_strings_keep_byte_positions() {
    let value: String = "é😀a€".repeat(100_000);
    let q = format!("up{{job=\"{value}\"}} + on() bogus_fn(1)");
    let (_, _, ok) = timed(&q);
    assert!(!ok);
    let (_, res) = parse_expr(&q);
    let err = res.unwrap_err().to_string();
    let at = q.find("bogus_fn").unwrap();
    assert!(
        err.contains("unknown function with name \"bogus_fn\""),
        "{}",
        &err[..err.len().min(200)]
    );
    assert!(
        err.contains(&format!("1:{}", at + 1)),
        "{}",
        &err[..err.len().min(200)]
    );
}
