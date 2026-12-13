//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/analyse_grafana.go.

use anyhow::{anyhow, Result};

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let address = ctx.flag("address").to_string();
    let api_key = ctx.flag("key").to_string();
    let output_file = if ctx.flag("output").is_empty() {
        "metrics-in-grafana.json"
    } else {
        ctx.flag("output")
    };
    let client = crate::minisdk::Client::new(address, api_key, String::new(), String::new())
        .map_err(anyhow::Error::msg)?;
    let output = analyze_grafana(
        &client,
        ctx.flags("folder-title"),
        ctx.bool("enable-experimental-functions"),
    )?;
    let bytes = serde_json::to_vec_pretty(&output)?;
    std::fs::write(output_file, bytes).map_err(Into::into)
}

pub fn analyze_grafana(
    client: &crate::minisdk::Client,
    folder_titles: &[String],
    experimental: bool,
) -> Result<crate::analyze::MetricsInGrafana> {
    let parser = crate::util::create_promql_parser(experimental);
    let mut output = crate::analyze::MetricsInGrafana::default();
    let mut page = 1u64;
    loop {
        let boards = client.search_page(page).map_err(anyhow::Error::msg)?;
        if boards.is_empty() {
            break;
        }
        for link in boards {
            if !folder_titles.is_empty() && !folder_titles.contains(&link.folder_title) {
                continue;
            }
            match client.get_dashboard(&link.uid) {
                Ok(board) => crate::analyze::parse_metrics_in_board(&mut output, &board, &parser),
                Err(err) => eprintln!("{err} for {} {}", link.uid, link.title),
            }
        }
        page += 1;
    }
    output.metrics_used = output.overall_metrics.iter().cloned().collect();
    Ok(output)
}

#[allow(dead_code)]
fn parse_dashboard(bytes: &[u8]) -> Result<crate::minisdk::Board> {
    serde_json::from_slice(bytes).map_err(|err| anyhow!(err))
}
