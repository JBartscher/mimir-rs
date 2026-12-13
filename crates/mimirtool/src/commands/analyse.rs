//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/analyse.go.

use anyhow::{anyhow, Result};

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

pub fn run(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    match ctx.command.as_slice() {
        [_, command] if command == "prometheus" => super::analyse_prometheus::run(ctx, env),
        [_, command] if command == "grafana" => super::analyse_grafana::run(ctx, env),
        [_, command] if command == "ruler" => super::analyse_ruler::run(ctx, env),
        [_, command] if command == "dashboard" => super::analyse_dashboards::run(ctx, env),
        [_, command] if command == "rule-file" => super::analyse_rulefiles::run(ctx, env),
        [] => Err(anyhow!("analyze requires a subcommand")),
        [_, command, ..] => Err(anyhow!("unknown analyze command: {command}")),
        _ => Err(anyhow!("unknown analyze command")),
    }
}

pub fn print_help(_args: &[String]) {
    println!(
        "usage: mimirtool analyze [<flags>] <command> [<args> ...]\n\nRun analysis against your Prometheus, Grafana, and Grafana Mimir to see which metrics are being used and exported."
    );
}
