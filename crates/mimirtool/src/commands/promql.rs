//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/promql.go.

use anyhow::{anyhow, Result};
use mimir_promql::Parser;

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    match ctx.command.as_slice() {
        [_, command] if command == "format" => {
            let parser =
                crate::util::create_promql_parser(ctx.bool("enable-experimental-functions"));
            let query = ctx.arg("query");
            let (expr, result) = parser.parse_expr(query);
            result.map_err(anyhow::Error::msg)?;
            let expr = expr.ok_or_else(|| anyhow!("empty expression"))?;
            if ctx.bool("pretty") {
                println!("{}", expr.pretty(0));
            } else {
                println!("{expr}");
            }
            Ok(())
        }
        [_, command, ..] => Err(anyhow!("unknown promql command: {command}")),
        _ => Err(anyhow!("promql requires a subcommand")),
    }
}
