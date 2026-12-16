//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/access_control.go.

use crate::env_var::EnvVarNames;
use anyhow::{anyhow, Result};
use mimir_promql::Parser;

pub fn run(ctx: &crate::kingpin::Context, _env: &EnvVarNames) -> Result<()> {
    match ctx.command.as_slice() {
        [_, command] if command == "generate-header" => {
            let instance_id = ctx.flag("id");
            let acls = ctx.flags("rule");
            let parser = crate::util::create_promql_parser(false);
            for acl in acls {
                let (_, result) = parser.parse_metric_selector(acl);
                result.map_err(|err| anyhow!("cant parse metric selector for: {acl}: {err}"))?;
            }
            let header_values: Vec<String> = acls
                .iter()
                .map(|acl| format!("{instance_id}:{}", path_escape(acl)))
                .collect();
            println!("The header to set:");
            println!("X-Prom-Label-Policy: {}", header_values.join(","));
            Ok(())
        }
        [_, command, ..] => Err(anyhow!("expected command but got {command:?}")),
        _ => Err(anyhow!("must select a subcommand of 'acl'")),
    }
}

/// Go `url.PathEscape` (`encodePathSegment`).
fn path_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        let keep = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'_' | b'.' | b'~' | b'$' | b'&' | b'+' | b':' | b'=' | b'@'
            );
        if keep {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
