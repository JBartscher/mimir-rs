//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/config.go.

use std::io::Write;

use crate::env_var::EnvVarNames;
use anyhow::{anyhow, Result};

pub fn run(ctx: &crate::kingpin::Context, _env: &EnvVarNames) -> Result<()> {
    match ctx.command.as_slice() {
        [_, command] if command == "convert" => convert(ctx),
        [_, command, ..] => Err(anyhow!("unknown config command: {command}")),
        _ => Err(anyhow!("config requires a subcommand")),
    }
}

fn convert(ctx: &crate::kingpin::Context) -> Result<()> {
    let yaml_file = ctx.flag("yaml-file");
    let flags_file = ctx.flag("flags-file");
    if yaml_file.is_empty() && flags_file.is_empty() {
        return Err(anyhow!(
            "provide at least one of --yaml-file or --flags-file"
        ));
    }
    let yaml_contents = match std::fs::read(yaml_file) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(err) => return Err(anyhow!("could not read yaml-file: {err}")),
    };
    let flags_contents = match std::fs::read_to_string(flags_file) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(err) => return Err(anyhow!("could not read flags-file: {err}")),
    };
    let flags = if flags_contents.len() > 1 {
        flags_contents
            .split('\n')
            .map(str::trim)
            .filter(|flag| !flag.is_empty())
            .map(str::to_string)
            .collect()
    } else {
        Vec::new()
    };
    let (yaml, mut out_flags, notices) = crate::config::convert::convert_bytes(
        &yaml_contents,
        &flags,
        ctx.bool("gem"),
        ctx.bool("update-defaults"),
        ctx.bool("include-defaults"),
    )
    .map_err(|err| anyhow!("could not convert configuration: {err}"))?;
    out_flags.sort();
    write_output(
        ctx.flag("yaml-out"),
        &format!(
            "{yaml}
"
        ),
    )?;
    write_output(
        ctx.flag("flags-out"),
        &format!(
            "{}
",
            out_flags.join(
                "
"
            )
        ),
    )?;
    if ctx.bool("verbose") {
        let mut notices_out = String::new();
        for param in notices.removed_parameters {
            notices_out.push_str(&format!("field is no longer supported: {param}\n"));
        }
        for flag in notices.removed_cli_flags {
            notices_out.push_str(&format!("flag is no longer supported: -{flag} \n"));
        }
        for changed in notices.changed_defaults {
            notices_out.push_str(&format!(
                "using a new default for {}: {} (used to be {})\n",
                changed.path,
                placeholder_if_empty(&changed.new_default),
                placeholder_if_empty(&changed.old_default)
            ));
        }
        for changed in notices.skipped_changed_defaults {
            notices_out.push_str(&format!(
                "default value for {} changed: {} (used to be {}); not updating\n",
                changed.path,
                placeholder_if_empty(&changed.new_default),
                placeholder_if_empty(&changed.old_default)
            ));
        }
        for pruned in notices.pruned_defaults {
            notices_out.push_str(&format!(
                "removed default value {}: {}\n",
                pruned.path,
                placeholder_if_empty(&pruned.value)
            ));
        }
        eprint!("{notices_out}");
    }
    Ok(())
}

fn write_output(path: &str, contents: &str) -> Result<()> {
    if path.is_empty() {
        print!("{contents}");
        return Ok(());
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)
        .map_err(|err| anyhow!("could not open {path}: {err}"))?;
    file.write_all(contents.as_bytes())?;
    Ok(())
}

fn placeholder_if_empty(value: &str) -> String {
    if value.is_empty() {
        "\"\"".to_string()
    } else {
        value.to_string()
    }
}

pub fn print_help(_args: &[String]) {
    println!(
        "usage: mimirtool config <command> [<args> ...]\n\nWork with Grafana Mimir configuration."
    );
}
