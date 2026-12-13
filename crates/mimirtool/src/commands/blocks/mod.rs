//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/blocks.

pub mod bucket_config;
pub mod copy;
pub mod list;
pub mod mark;
pub mod s3_versions;
pub mod split;
pub mod undelete;

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;
use anyhow::{anyhow, Result};

pub fn run(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    match ctx.command.get(1).map(String::as_str).unwrap_or("") {
        "copy" => copy::run(ctx, env),
        "list" => list::run(ctx, env),
        "mark" => mark::run(ctx, env),
        "split" => split::run(ctx, env),
        "undelete" => undelete::run(ctx, env),
        other => Err(anyhow!("unknown blocks command: {other}")),
    }
}
