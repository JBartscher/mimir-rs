//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/analyse_rulefiles.go.

use anyhow::{anyhow, Result};

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let output = analyze_rule_files(ctx.args("files"), ctx.bool("enable-experimental-functions"))?;
    let output_file = if ctx.flag("output").is_empty() {
        "metrics-in-ruler.json"
    } else {
        ctx.flag("output")
    };
    write_json(output_file, &output)
}

pub fn analyze_rule_files(
    files: &[String],
    experimental: bool,
) -> Result<crate::analyze::MetricsInRuler> {
    let parser = crate::util::create_promql_parser(experimental);
    let namespaces = crate::rules::parser::parse_files_with_parser("mimir", files, &parser)
        .map_err(|err| {
            anyhow!("analyze operation unsuccessful, unable to parse rules files: {err}")
        })?;
    let mut output = crate::analyze::MetricsInRuler::default();
    for namespace in namespaces.values() {
        for group in &namespace.groups {
            crate::analyze::parse_metrics_in_rule_group(
                &mut output,
                group,
                &namespace.namespace,
                &parser,
            )
            .map_err(anyhow::Error::msg)?;
        }
    }
    output.metrics_used = output.overall_metrics.iter().cloned().collect();
    Ok(output)
}

pub fn write_json<T: serde::Serialize>(path: &str, value: &T) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(value)?;
    std::fs::write(path, bytes).map_err(Into::into)
}
