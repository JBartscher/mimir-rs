#![allow(clippy::unwrap_used)]
//! Ports github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/prom2_range_compat_test.go.

use mimir_frontend::querymiddleware::astmapper::astmapper::{ASTMapper, MapContext};
use mimir_frontend::querymiddleware::astmapper::prom2_range_compat::new_prom2_range_compat;
use mimir_promql::promqlext::new_promql_parser;
use mimir_promql::{Expr, Parser};

fn parse(expr: &str) -> Expr {
    let (parsed, err) = new_promql_parser().parse_expr(expr);
    assert!(err.is_ok(), "parse error for {expr:?}: {err:?}");
    parsed.unwrap_or_else(|| panic!("no expression for {expr:?}"))
}

// Upstream: pkg/frontend/querymiddleware/astmapper/prom2_range_compat_test.go::TestProm2RangeCompat_Cancellation
#[test]
fn test_prom2_range_compat_cancellation() {
    let expr = parse(r#"up{foo="bar"}"#);
    let mut mapper =
        mimir_frontend::querymiddleware::astmapper::prom2_range_compat::Prom2RangeCompat;
    let err = mimir_frontend::querymiddleware::astmapper::astmapper::map_expr_recursive_with_ctx(
        &mut mapper,
        &MapContext::cancelled(),
        expr,
    )
    .err()
    .unwrap_or_default();
    assert!(err.contains("context canceled"), "unexpected error: {err}");
}

// Upstream: pkg/frontend/querymiddleware/astmapper/prom2_range_compat_test.go::TestProm2RangeCompat_Queries
#[test]
fn test_prom2_range_compat_queries() {
    let cases = [
        (
            r#"sum(rate(some_series{job="foo"}[1m]))"#,
            r#"sum(rate(some_series{job="foo"}[1m]))"#,
        ),
        (
            r#"sum(rate(some_series{job="foo"}[1m:1m]))"#,
            r#"sum(rate(some_series{job="foo"}[1m1ms:1m]))"#,
        ),
        (
            r#"sum(rate(some_series{job="foo"}[1h]))"#,
            r#"sum(rate(some_series{job="foo"}[1h]))"#,
        ),
        (
            r#"sum(rate(some_series{job="foo"}[1h:1h]))"#,
            r#"sum(rate(some_series{job="foo"}[1h1ms:1h]))"#,
        ),
        (
            r#"sum(rate(some_series{job="foo"}[1h:1h])) / sum(rate(other_series{job="foo"}[1m:1m]))"#,
            r#"sum(rate(some_series{job="foo"}[1h1ms:1h])) / sum(rate(other_series{job="foo"}[1m1ms:1m]))"#,
        ),
    ];
    for (query, expected) in cases {
        let mut mapper = new_prom2_range_compat();
        let mapped = mapper
            .map(parse(query))
            .unwrap_or_else(|e| panic!("map failed for {query}: {e}"));
        assert_eq!(mapped.to_string(), expected, "query: {query}");
    }
}
