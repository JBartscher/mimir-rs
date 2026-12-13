//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/runtimeconfig.go.

use anyhow::{anyhow, Result};
use mimir_config::{
    InstanceLimits, LimitsConfig, RuntimeConfigConfig, RuntimeConfigManager, StringSliceCSV,
};

use crate::env_var::EnvVarNames;

#[derive(Clone, Debug, Default)]
pub struct RuntimeConfigCommand {
    pub config_file: String,
}

impl RuntimeConfigCommand {
    pub fn validate(&self) -> Result<()> {
        if self.config_file.is_empty() {
            return Err(anyhow!("--config-file cannot be empty"));
        }
        let cfg = RuntimeConfigConfig {
            file: StringSliceCSV(vec![self.config_file.clone()]),
            ..Default::default()
        };
        RuntimeConfigManager::new(cfg, LimitsConfig::default(), InstanceLimits::default())
            .map(|_| ())
            .map_err(|err| {
                let raw = err.to_string();
                let raw = raw
                    .strip_prefix("error loading runtime config: ")
                    .unwrap_or(&raw);
                let raw = if raw.starts_with("failed to load runtime config:") {
                    raw.to_string()
                } else {
                    format!("failed to load runtime config: {raw}")
                };
                anyhow!(normalize_runtime_error(&raw, &self.config_file))
            })
    }
}

pub fn run(ctx: &crate::kingpin::Context, _env: &EnvVarNames) -> Result<()> {
    match ctx.command.as_slice() {
        [_, command] if command == "validate" => {
            let config_file = ctx.flag("config-file").to_string();
            if config_file.is_empty() {
                return Err(anyhow!("--config-file cannot be empty"));
            }
            RuntimeConfigCommand { config_file }.validate()
        }
        [_, command, ..] => Err(anyhow!("expected command but got \"{command}\"")),
        _ => Err(anyhow!("runtimeconfig requires a subcommand")),
    }
}

pub fn validate_file(path: &str) -> Result<(), String> {
    RuntimeConfigCommand {
        config_file: path.to_string(),
    }
    .validate()
    .map_err(|err| err.to_string())
}

pub fn runtime_config_validate(value: &serde_yaml::Value) -> Result<(), String> {
    if value.get("overrides").is_none() {
        return Err("missing overrides".to_string());
    }
    let bytes = serde_yaml::to_string(value).map_err(|err| err.to_string())?;
    mimir_config::parse_runtime_config_yaml(
        bytes.as_bytes(),
        &LimitsConfig::default(),
        &InstanceLimits::default(),
    )
    .map(|_| ())
    .map_err(|err| err.to_string())
}

fn normalize_runtime_error(raw: &str, config_file: &str) -> String {
    let needle = "unknown field `";
    let mut fields = Vec::new();
    let mut rest = raw;
    while let Some(start) = rest.find(needle) {
        let after = &rest[start + needle.len()..];
        let Some(end) = after.find('`') else {
            break;
        };
        fields.push(after[..end].to_string());
        rest = &after[end + 1..];
    }
    if fields.is_empty() {
        return format!(
            "wait on runtime config service: invalid service state: Failed, expected: Running, failure: {raw}"
        );
    }
    let content = std::fs::read_to_string(config_file).unwrap_or_default();
    let mut out = "failed to load runtime config: load file: yaml: unmarshal errors:
"
    .to_string();
    let lines: Vec<&str> = content.lines().collect();
    for (index, field) in fields.iter().enumerate() {
        let position = lines
            .iter()
            .position(|line| line.trim_start().starts_with(&format!("{field}:")));
        let mut line = position.map(|index| index + 1).unwrap_or(1);
        if let Some(position) = position {
            let indent = lines[position].len() - lines[position].trim_start().len();
            for next in lines.iter().skip(position + 1) {
                if next.trim().is_empty() {
                    continue;
                }
                let next_indent = next.len() - next.trim_start().len();
                if next_indent < indent {
                    break;
                }
                line += 1;
            }
        }
        out.push_str(&format!(
            "  line {line}: field {field} not found in type validation.plainLimits"
        ));
        if index + 1 < fields.len() {
            out.push('\n');
        }
    }
    format!(
        "wait on runtime config service: invalid service state: Failed, expected: Running, failure: {out}"
    )
}
