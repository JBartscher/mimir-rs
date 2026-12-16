//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands.

pub mod access_control;
pub mod alerts;
pub mod analyse;
pub mod analyse_dashboards;
pub mod analyse_grafana;
pub mod analyse_prometheus;
pub mod analyse_rulefiles;
pub mod analyse_ruler;
pub mod backfill;
pub mod blocks;
pub mod bucket_validation;
pub mod config;
pub mod env_var;
pub mod loadgen;
pub mod logger;
pub mod migrate;
pub mod partition_ring;
pub mod promql;
pub mod push_gateway;
pub mod remote_read;
pub mod rules;
pub mod runtimeconfig;
pub mod sigv4;
pub mod template_render;
pub mod validate;

use anyhow::{anyhow, Result};

/// `cmd/mimirtool/main.go`: `kingpin.MustParse(app.Parse(os.Args[1:]))` then `pushGateway.Stop()`.
/// Returns the process exit code.
pub fn main(argv0: &str, args: &[String]) -> i32 {
    let program = std::path::Path::new(argv0)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "mimirtool".to_string());
    let mut hooks = MainHooks;
    match crate::kingpin::parse_command_line(&program, args, &mut hooks) {
        crate::kingpin::Outcome::Exit {
            code,
            stdout,
            stderr,
        } => {
            use std::io::Write;
            let _ = std::io::stdout().write_all(stdout.as_bytes());
            let _ = std::io::stderr().write_all(stderr.as_bytes());
            code
        }
        crate::kingpin::Outcome::Run(ctx) => {
            let env = env_var::EnvVarNames::new("MIMIR");
            let code = match dispatch(&ctx, &env) {
                Ok(()) => 0,
                Err(err) => {
                    eprintln!("{program}: error: {err:#}, try --help");
                    1
                }
            };
            // main.go: pushGateway.Stop() after a successful kingpin.MustParse.
            if code == 0 {
                push_gateway::stop(&ctx);
            }
            code
        }
    }
}

struct MainHooks;

impl crate::kingpin::Hooks for MainHooks {
    fn pre_action(
        &mut self,
        action: crate::kingpin::PreAction<'_>,
        ctx: &crate::kingpin::Context,
    ) -> Result<(), String> {
        match action {
            // PushGatewayConfig.setup (app.PreAction registered by pushGateway.Register).
            crate::kingpin::PreAction::App => {
                push_gateway::start(ctx).map_err(|e| format!("{e:#}"))
            }
            crate::kingpin::PreAction::LogLevel(level) => {
                // LoggerConfig.registerLogLevel.
                let logger = crate::log::Logger::new(level)
                    .map_err(|e| format!("log level {level} is not valid: {e}"))?;
                logger.info(&format!("log level set to {level}"), &[]);
                Ok(())
            }
            crate::kingpin::PreAction::Command(_) => Ok(()),
        }
    }
}

fn dispatch(ctx: &crate::kingpin::Context, env: &env_var::EnvVarNames) -> Result<()> {
    match ctx.command.first().map(String::as_str).unwrap_or("") {
        "version" => {
            println!("{}", crate::version::print());
            if !crate::version::version().is_empty() {
                print!("checking latest version... ");
                use std::io::Write;
                let _ = std::io::stdout().flush();
                let result = check_latest_github();
                println!(
                    "{}",
                    crate::version::check_latest(crate::version::version(), || result)
                );
            }
            Ok(())
        }
        "rules" => rules::run(ctx, env),
        "alerts" => alerts::run(ctx, env),
        "alertmanager" => alerts::run_alertmanager(ctx, env),
        "config" => config::run(ctx, env),
        "analyze" => analyse::run(ctx, env),
        "backfill" => backfill::run(ctx, env),
        "blocks" => blocks::run(ctx, env),
        "bucket-validation" => bucket_validation::run(ctx, env),
        "loadgen" => loadgen::run(ctx, env),
        "partition-ring" => partition_ring::run(ctx, env),
        "promql" => promql::run(ctx, env),
        "remote-read" => remote_read::run(ctx, env),
        "runtime-config" => runtimeconfig::run(ctx, env),
        "validate" => validate::run(ctx, env),
        "acl" => access_control::run(ctx, env),
        other => Err(anyhow!(
            "command {other:?} is not implemented by mimir-rs mimirtool"
        )),
    }
}

fn github_latest_request(client: &reqwest::blocking::Client) -> reqwest::blocking::RequestBuilder {
    client
        .get("https://api.github.com/repos/grafana/mimir/releases/latest")
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", crate::client::client::user_agent())
}

fn check_latest_github() -> Result<crate::version::LatestRelease, String> {
    let response = github_latest_request(&reqwest::blocking::Client::new())
        .send()
        .map_err(|_| crate::version::ERR_UNABLE_TO_RETRIEVE_LATEST_VERSION.to_string())?;
    if !response.status().is_success() {
        return Err(crate::version::ERR_UNABLE_TO_RETRIEVE_LATEST_VERSION.to_string());
    }
    let bytes = response
        .bytes()
        .map_err(|_| crate::version::ERR_UNABLE_TO_RETRIEVE_LATEST_VERSION.to_string())?;
    crate::version::parse_latest_release(&bytes)
}

#[cfg(test)]
mod github_request_tests {
    #[test]
    fn latest_release_request_sets_user_agent() {
        let request = super::github_latest_request(&reqwest::blocking::Client::new())
            .build()
            .unwrap();
        let agent = request
            .headers()
            .get("User-Agent")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(agent.starts_with("mimirtool/"), "{agent}");
    }
}
