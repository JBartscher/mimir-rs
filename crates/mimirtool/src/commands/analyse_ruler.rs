//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/analyse_ruler.go.

use anyhow::{anyhow, Result};
use mimir_promql::Parser;

use crate::analyze::parse_metrics_in_rule_group;
use crate::analyze::MetricsInRuler;
use crate::client::client::{Config, MimirClient};
use crate::env_var::EnvVarNames;
use crate::kingpin::Context;
use crate::rules::rwrulefmt::RuleGroup;

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let config = Config {
        address: ctx.flag("address").to_string(),
        id: ctx.flag("id").to_string(),
        user: ctx.flag("user").to_string(),
        key: ctx.flag("key").to_string(),
        auth_token: ctx.flag("auth-token").to_string(),
        sigv4: super::sigv4::sigv4_config(ctx),
        extra_headers: ctx
            .flags("extra-headers")
            .iter()
            .filter_map(|entry| entry.split_once('='))
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        ..Default::default()
    };
    let output = analyze_ruler(
        config,
        ctx.bool("enable-experimental-functions"),
        logger(ctx),
    )?;
    let output_file = if ctx.flag("output").is_empty() {
        "metrics-in-ruler.json"
    } else {
        ctx.flag("output")
    };
    write_out_rule_metrics(&output, output_file)
}

pub fn analyze_ruler(
    config: Config,
    experimental: bool,
    logger: crate::log::Logger,
) -> Result<MetricsInRuler> {
    let parser = crate::util::create_promql_parser(experimental);
    let client = MimirClient::new_with_logger(config, logger).map_err(anyhow::Error::msg)?;
    let rules = client
        .list_rules("")
        .map_err(|err| anyhow!("Unable to read rules from Grafana Mimir: {err}"))?;
    let mut output = MetricsInRuler::default();
    for (namespace, groups) in &rules {
        for group in groups {
            parse_metrics_in_rule_group(&mut output, group, namespace, &parser)
                .map_err(|err| anyhow!("metrics parse error: {err}"))?;
        }
    }
    output.metrics_used = output.overall_metrics.iter().cloned().collect();
    Ok(output)
}

pub fn write_out_rule_metrics(output: &MetricsInRuler, output_file: &str) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(output)?;
    std::fs::write(output_file, bytes).map_err(Into::into)
}

pub fn analyze_ruler_groups(
    groups: &[(String, Vec<RuleGroup>)],
    experimental: bool,
) -> Result<MetricsInRuler> {
    let parser = crate::util::create_promql_parser(experimental);
    let mut output = MetricsInRuler::default();
    for (namespace, groups) in groups {
        for group in groups {
            parse_metrics_in_rule_group(&mut output, group, namespace, &parser)
                .map_err(anyhow::Error::msg)?;
        }
    }
    output.metrics_used = output.overall_metrics.iter().cloned().collect();
    Ok(output)
}

fn logger(ctx: &Context) -> crate::log::Logger {
    let level = match ctx.flag("log.level") {
        "" => "info",
        level => level,
    };
    crate::log::Logger::new(level).unwrap_or_default()
}

#[allow(dead_code)]
fn parse_expr(
    parser: &mimir_promql::PromQLParser,
    query: &str,
) -> Result<mimir_promql::Expr, String> {
    let (expr, result) = parser.parse_expr(query);
    result.map_err(|err| err.to_string())?;
    expr.ok_or_else(|| "empty expression".to_string())
}
