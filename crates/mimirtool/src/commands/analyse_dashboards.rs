//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/analyse_dashboards.go.

use anyhow::{anyhow, Result};

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let output = analyze_dashboards(ctx.args("files"), ctx.bool("enable-experimental-functions"))?;
    let output_file = if ctx.flag("output").is_empty() {
        "metrics-in-grafana.json"
    } else {
        ctx.flag("output")
    };
    let bytes = serde_json::to_vec_pretty(&output)?;
    std::fs::write(output_file, bytes).map_err(Into::into)
}

pub fn analyze_dashboards(
    files: &[String],
    experimental: bool,
) -> Result<crate::analyze::MetricsInGrafana> {
    let parser = crate::util::create_promql_parser(experimental);
    let mut output = crate::analyze::MetricsInGrafana::default();
    for path in files {
        let content = match std::fs::read_to_string(path) {
            Ok(content) => content,
            Err(err) => return Err(anyhow!(err)),
        };
        match serde_json::from_str::<crate::minisdk::Board>(&content) {
            Ok(board) => crate::analyze::parse_metrics_in_board(&mut output, &board, &parser),
            Err(err) => {
                eprintln!("{err} for {path}");
            }
        }
    }
    output.metrics_used = output.overall_metrics.iter().cloned().collect();
    Ok(output)
}
