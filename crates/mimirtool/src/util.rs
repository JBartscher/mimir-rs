//! Ported from github.com/grafana/mimir/pkg/mimirtool/util/parser.go.

use mimir_promql::{new_parser, Options, Parser, PromQLParser};

pub fn create_promql_parser(enable_experimental_functions: bool) -> PromQLParser {
    new_parser(Options {
        enable_unquoted_utf8_names: false,
        enable_experimental_functions,
        enable_binop_fill_modifiers: false,
        functions: None,
    })
}

pub fn parse_expr_string(input: &str) -> Result<String, String> {
    let parser = create_promql_parser(false);
    match parser.parse_expr(input) {
        (Some(expr), Ok(())) => Ok(expr.to_string()),
        (_, Err(err)) => Err(format!("{err}")),
        (None, Ok(())) => Err("empty expression".to_string()),
    }
}
