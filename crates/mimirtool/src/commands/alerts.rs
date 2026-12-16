//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/alerts.go.

use std::collections::{BTreeMap, BTreeSet};
use std::io::IsTerminal;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

pub const DEFAULT_CHUNKED_READ_LIMIT: u64 = 50_000_000;

#[derive(Clone, Debug, Default)]
pub struct AlertmanagerCommand {
    pub client_config: crate::client::client::Config,
    pub alertmanager_url: String,
    pub alertmanager_config_file: String,
    pub template_files: Vec<String>,
    pub disable_color: bool,
    pub force_color: bool,
    pub validate_only: bool,
    pub output_dir: String,
    pub utf8_strict_mode: bool,
}

impl AlertmanagerCommand {
    pub fn read_alertmanager_config_templates(&self) -> Result<BTreeMap<String, String>, String> {
        read_alertmanager_config_templates(&self.template_files)
    }

    pub fn read_alertmanager_config(&self) -> Result<(String, BTreeMap<String, String>), String> {
        if self.alertmanager_config_file.is_empty() {
            return Err("unable to load config file: ".to_string());
        }
        let cfg = std::fs::read_to_string(&self.alertmanager_config_file).map_err(|err| {
            format!(
                "unable to load config file: {}: {}",
                self.alertmanager_config_file,
                mimir_config::error::go_path_error("open", &self.alertmanager_config_file, &err)
            )
        })?;
        matcher_compat::check_config(&cfg, self.utf8_strict_mode, &mut std::io::stdout())?;
        mimir_alertmanager::config::Config::load(&cfg)
            .map_err(|err| normalize_alertmanager_error(&cfg, &err))?;
        let templates = self.read_alertmanager_config_templates()?;
        Ok((cfg, templates))
    }

    pub fn output_alertmanager_config_templates(
        &self,
        config: &str,
        templates: &BTreeMap<String, String>,
    ) -> Result<(), String> {
        let base_dir = absolute(&self.output_dir)?;
        write_private_file(&base_dir.join("config.yaml"), config).map_err(|err| err.to_string())?;
        for (name, content) in templates {
            write_private_file(&base_dir.join(name), content).map_err(|err| err.to_string())?;
        }
        Ok(())
    }
}

pub fn run(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    run_alerts(ctx, env)
}

pub fn run_alerts(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let _ = env;
    match ctx.command.get(1).map(String::as_str) {
        Some("verify") => verify_alerts(ctx),
        _ => Err(anyhow!("alerts requires a subcommand")),
    }
}

pub fn run_alertmanager(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    if ctx.bool("utf8-strict-mode") {
        matcher_compat::warn_strict_mode(&mut std::io::stdout());
    }
    match ctx.command.get(1).map(String::as_str) {
        Some("get") => get_config(ctx, env),
        Some("load") => load_config(ctx, env),
        Some("delete") => delete_config(ctx, env),
        Some("render") => render(ctx),
        Some("migrate-utf8") => migrate_utf8(ctx),
        Some("verify") => verify_alertmanager(ctx),
        _ => Err(anyhow!("alertmanager requires a subcommand")),
    }
}

fn logger(ctx: &Context) -> crate::log::Logger {
    let level = match ctx.flag("log.level") {
        "" => "info",
        level => level,
    };
    crate::log::Logger::new(level).unwrap_or_default()
}

fn client(ctx: &Context, env: &EnvVarNames) -> Result<crate::client::client::MimirClient> {
    let mut extra_headers = BTreeMap::new();
    for header in ctx.flags("extra-headers") {
        if let Some((key, value)) = header.split_once('=') {
            extra_headers.insert(key.to_string(), value.to_string());
        }
    }
    let _ = env;
    let config = crate::client::client::Config {
        address: ctx.flag("address").to_string(),
        id: ctx.flag("id").to_string(),
        user: ctx.flag("user").to_string(),
        key: ctx.flag("key").to_string(),
        auth_token: ctx.flag("auth-token").to_string(),
        extra_headers,
        tls: crate::client::client::TlsConfig {
            ca_path: ctx.flag("tls-ca-path").to_string(),
            cert_path: ctx.flag("tls-cert-path").to_string(),
            key_path: ctx.flag("tls-key-path").to_string(),
            insecure_skip_verify: ctx.bool("tls-insecure-skip-verify"),
            ..Default::default()
        },
        sigv4: crate::client::sigv4::SigV4Config {
            region: ctx.flag("sigv4-region").to_string(),
            access_key: ctx.flag("sigv4-access-key").to_string(),
            secret_key: ctx.flag("sigv4-secret-key").to_string(),
            profile: ctx.flag("sigv4-profile").to_string(),
            assume_role_arn: ctx.flag("sigv4-assume-role-arn").to_string(),
            external_id: ctx.flag("sigv4-external-id").to_string(),
            use_fips_sts_endpoint: ctx.bool("sigv4-use-fips-sts-endpoint"),
            service_name: ctx.flag("sigv4-service-name").to_string(),
        },
        ..Default::default()
    };
    crate::client::client::MimirClient::new_with_logger(config, logger(ctx))
        .map_err(|err| anyhow!(err))
}

fn absolute(path: &str) -> Result<PathBuf, String> {
    if Path::new(path).is_absolute() {
        Ok(PathBuf::from(path))
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .map_err(|err| err.to_string())
    }
}

pub fn read_alertmanager_config_templates(
    paths: &[String],
) -> Result<BTreeMap<String, String>, String> {
    let mut templates = BTreeMap::new();
    let mut original_paths = BTreeMap::new();
    for path in paths {
        let content = std::fs::read_to_string(path)
            .map_err(|err| format!("unable to load template file: {path}: {err}"))?;
        let name = Path::new(path)
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(path)
            .to_string();
        if templates.contains_key(&name) {
            return Err(format!(
                "cannot have multiple templates with same file names but different paths: {path} collides with {}",
                original_paths[&name]
            ));
        }
        templates.insert(name.clone(), content);
        original_paths.insert(name, path.clone());
    }
    Ok(templates)
}

pub fn read_alertmanager_valid_config_file(path: &str) -> Result<String, String> {
    let content = std::fs::read_to_string(path).map_err(|err| {
        format!(
            "unable to load config file: {}: {}",
            path,
            mimir_config::error::go_path_error("open", path, &err)
        )
    })?;
    mimir_alertmanager::config::Config::load(&content)
        .map_err(|err| normalize_alertmanager_error(&content, &err))?;
    Ok(content)
}

fn normalize_alertmanager_error(content: &str, err: &str) -> String {
    if err == "no route provided in config" {
        let value: Result<serde_yaml::Value, _> = serde_yaml::from_str(content);
        if let Ok(serde_yaml::Value::Mapping(map)) = &value {
            if map.is_empty() {
                return "no routes provided".to_string();
            }
        }
        return err.to_string();
    }
    let needle = "unknown field `";
    if let Some(start) = err.find(needle) {
        let rest = &err[start + needle.len()..];
        if let Some(end) = rest.find('`') {
            let field = &rest[..end];
            let line = content
                .lines()
                .position(|line| line.trim_start().starts_with(&format!("{field}:")))
                .map(|index| index + 1)
                .unwrap_or(1);
            return format!(
                "yaml: unmarshal errors:\n  line {line}: field {field} not found in type config.plain"
            );
        }
    }
    err.to_string()
}

pub fn load_alertmanager_config_and_template_file(
    config_path: &str,
    template_paths: &[String],
) -> Result<(String, BTreeMap<String, String>), String> {
    let config = read_alertmanager_valid_config_file(config_path)?;
    let templates = read_alertmanager_config_templates(template_paths)?;
    Ok((config, templates))
}

#[derive(Clone, Debug, Default)]
pub struct AlertCommand {
    pub cortex_url: String,
    pub ignore_string: String,
    pub ignore_alerts: BTreeMap<String, String>,
    pub source_label: String,
    pub num_sources: usize,
    pub grace_period: i64,
    pub check_frequency: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct QueryResult {
    pub status: String,
    pub data: QueryData,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct QueryData {
    #[serde(rename = "resultType")]
    pub result_type: String,
    pub result: Vec<QueryMetric>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct QueryMetric {
    pub metric: BTreeMap<String, String>,
}

fn alertmanager_command(ctx: &Context) -> AlertmanagerCommand {
    AlertmanagerCommand {
        alertmanager_config_file: ctx.arg("config").to_string(),
        template_files: ctx.args("template-files").to_vec(),
        disable_color: ctx.bool("disable-color"),
        force_color: ctx.bool("force-color"),
        output_dir: ctx.flag("output-dir").to_string(),
        utf8_strict_mode: ctx.bool("utf8-strict-mode"),
        ..Default::default()
    }
}

fn read_alertmanager_config(ctx: &Context) -> Result<(String, BTreeMap<String, String>)> {
    alertmanager_command(ctx)
        .read_alertmanager_config()
        .map_err(|err| anyhow!(err))
}

fn get_config(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let client = client(ctx, env)?;
    let (config, templates) = match client.get_alertmanager_config() {
        Ok(result) => result,
        Err(err) if err.is_not_found() => {
            logger(ctx).info("no Alertmanager config currently exists for this user", &[]);
            return Ok(());
        }
        Err(err) => return Err(anyhow!(err)),
    };
    let cmd = alertmanager_command(ctx);
    if cmd.output_dir.is_empty() {
        crate::printer::Printer::new(
            cmd.disable_color,
            cmd.force_color,
            std::io::stdout().is_terminal(),
        )
        .print_alertmanager_config(&config, &templates)
        .map_err(|err| anyhow!(err))
    } else {
        output_alertmanager_config(ctx, &config, &templates)
    }
}

fn output_alertmanager_config(
    ctx: &Context,
    config: &str,
    templates: &BTreeMap<String, String>,
) -> Result<()> {
    let base_dir = absolute(ctx.flag("output-dir")).map_err(|err| anyhow!(err))?;
    let file = base_dir.join("config.yaml");
    logger(ctx).debug(
        "writing config file",
        &[("path", file.to_string_lossy().into_owned())],
    );
    write_file(&file, config)?;
    for (name, template) in templates {
        let file = base_dir.join(name);
        logger(ctx).debug(
            "writing template file",
            &[("path", file.to_string_lossy().into_owned())],
        );
        write_file(&file, template)?;
    }
    Ok(())
}

fn write_file(path: &Path, contents: &str) -> Result<()> {
    write_private_file(path, contents).map_err(|err| anyhow!(err))
}

pub fn write_private_file(path: &Path, contents: &str) -> Result<(), String> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let go_err = |err: std::io::Error| {
        mimir_config::error::go_path_error("open", &path.to_string_lossy(), &err)
    };
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .map_err(go_err)?;
    file.write_all(contents.as_bytes())
        .map_err(|err| mimir_config::error::go_path_error("write", &path.to_string_lossy(), &err))
}

fn load_config(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let (config, templates) = read_alertmanager_config(ctx)?;
    let client = client(ctx, env)?;
    client
        .create_alertmanager_config(&config, &templates)
        .map_err(|err| anyhow!(err))
}

fn delete_config(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let client = client(ctx, env)?;
    match client.delete_alertmanager_config() {
        Ok(()) => Ok(()),
        Err(err) if err.is_not_found() => Ok(()),
        Err(err) => Err(anyhow!(err)),
    }
}

fn verify_alertmanager(ctx: &Context) -> Result<()> {
    read_alertmanager_config(ctx).map(|_| ())
}

fn migrate_utf8(ctx: &Context) -> Result<()> {
    let (config, templates) = read_alertmanager_config(ctx)?;
    matcher_compat::check_config(
        &config,
        ctx.bool("utf8-strict-mode"),
        &mut std::io::stdout(),
    )
    .map_err(|err| anyhow!("failed to migrate cfg: failed to load config from YAML: {err}"))?;
    let config = crate::commands::migrate::migrate_cfg(&config)
        .map_err(|err| anyhow!("failed to migrate cfg: {err}"))?;
    let cmd = alertmanager_command(ctx);
    if cmd.output_dir.is_empty() {
        crate::printer::Printer::new(
            cmd.disable_color,
            cmd.force_color,
            std::io::stdout().is_terminal(),
        )
        .print_alertmanager_config(&config, &templates)
        .map_err(|err| anyhow!(err))
    } else {
        output_alertmanager_config(ctx, &config, &templates)
    }
}

fn render(ctx: &Context) -> Result<()> {
    let cmd = crate::commands::template_render::TemplateRenderCmd {
        template_files_globs: ctx.flags("template.glob").to_vec(),
        template_type: ctx.flag("template.type").to_string(),
        template_text: ctx.flag("template.text").to_string(),
        template_data: if ctx.has("template.data") {
            Some(std::fs::read(ctx.flag("template.data"))?)
        } else {
            None
        },
        tenant_id: ctx.flag("id").to_string(),
    };
    print!(
        "{}",
        crate::commands::template_render::TemplateRender(&cmd).map_err(|err| anyhow!(err))?
    );
    Ok(())
}

fn verify_alerts(ctx: &Context) -> Result<()> {
    let mut ignore = BTreeSet::new();
    let ignore_string = ctx.flag("ignore-alerts");
    if !ignore_string.is_empty() {
        for name in ignore_string.split(',') {
            ignore.insert(name.to_string());
            logger(ctx).info("Ignoring alerts with name", &[("name", name.to_string())]);
        }
    }
    let source_label = ctx.flag("source-label");
    let grace_period = ctx.int("grace-period");
    let frequency = ctx.int("frequency");
    let lhs = format!(
        "ALERTS{{source!=\"{source_label}\", alertstate=\"firing\"}} offset {grace_period}m unless ignoring(source) ALERTS{{source=\"{source_label}\", alertstate=\"firing\"}}"
    );
    let rhs = format!(
        "ALERTS{{source=\"{source_label}\", alertstate=\"firing\"}} offset {grace_period}m unless ignoring(source) ALERTS{{source!=\"{source_label}\", alertstate=\"firing\"}}"
    );
    let query = format!("{lhs} or {rhs}");
    let gauge = new_non_duplicate_alerts_gauge();
    let _ = prometheus::default_registry().register(Box::new(gauge.clone()));
    if frequency <= 0 {
        run_verify_query(ctx, &query, &ignore).map(|_| ())
    } else {
        run_verify_loop(ctx, &query, &ignore, frequency, gauge)
    }
}

pub const NON_DUPLICATE_ALERTS_NAME: &str = "mimirtool_alerts_single_source";
const NON_DUPLICATE_ALERTS_HELP: &str = "Alerts found by the alerts verify command that are coming from a single source rather than multiple sources..";

pub fn new_non_duplicate_alerts_gauge() -> prometheus::Gauge {
    prometheus::Gauge::new(NON_DUPLICATE_ALERTS_NAME, NON_DUPLICATE_ALERTS_HELP)
        .expect("valid gauge definition")
}

pub fn apply_verify_result(gauge: &prometheus::Gauge, result: Result<usize>) -> Result<()> {
    match result {
        Ok(count) => {
            gauge.set(count as f64);
            Ok(())
        }
        Err(err) => {
            gauge.set(0.0);
            Err(err)
        }
    }
}

pub fn metrics_http_response(request_head: &str, registry: &prometheus::Registry) -> Vec<u8> {
    use prometheus::Encoder;
    let target = request_head
        .lines()
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .unwrap_or("");
    let path = target.split('?').next().unwrap_or("");
    if path != "/metrics" {
        let body = "404 page not found\n";
        return format!(
            "HTTP/1.1 404 Not Found\r\nContent-Type: text/plain; charset=utf-8\r\nX-Content-Type-Options: nosniff\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes();
    }
    let encoder = prometheus::TextEncoder::new();
    let mut body = Vec::new();
    let _ = encoder.encode(&registry.gather(), &mut body);
    let mut response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        encoder.format_type(),
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(&body);
    response
}

fn run_verify_loop(
    ctx: &Context,
    query: &str,
    ignore: &BTreeSet<String>,
    frequency: i64,
    gauge: prometheus::Gauge,
) -> Result<()> {
    let runtime = tokio::runtime::Runtime::new().map_err(|err| anyhow!(err))?;
    runtime.block_on(async {
        let registry = prometheus::Registry::new();
        let _ = registry.register(Box::new(gauge.clone()));
        let logger = logger(ctx);
        tokio::spawn(async move {
            let listener = match tokio::net::TcpListener::bind("0.0.0.0:9090").await {
                Ok(listener) => listener,
                Err(err) => {
                    logger.error("metrics listener failed", &[("err", err.to_string())]);
                    std::process::exit(1);
                }
            };
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    continue;
                };
                let registry = registry.clone();
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut head = Vec::new();
                    let mut chunk = [0u8; 1024];
                    let read_head = async {
                        while !head.windows(4).any(|w| w == b"\r\n\r\n") && head.len() < 65536 {
                            match stream.read(&mut chunk).await {
                                Ok(0) | Err(_) => break,
                                Ok(n) => head.extend_from_slice(&chunk[..n]),
                            }
                        }
                    };
                    if tokio::time::timeout(std::time::Duration::from_secs(10), read_head)
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let response =
                        metrics_http_response(&String::from_utf8_lossy(&head), &registry);
                    let _ = stream.write_all(&response).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        loop {
            let last_result = apply_verify_result(&gauge, run_verify_query(ctx, query, ignore));
            tokio::select! {
                _ = tokio::signal::ctrl_c() => return last_result,
                _ = tokio::time::sleep(std::time::Duration::from_secs(frequency.max(1) as u64 * 60)) => {}
            }
        }
    })
}

fn run_verify_query(ctx: &Context, query: &str, ignore: &BTreeSet<String>) -> Result<usize> {
    let client = client(ctx, &EnvVarNames::default())?;
    let response = client.query(query).map_err(|err| anyhow!(err))?;
    let body = response.bytes().map_err(|err| anyhow!(err))?;
    let data: QueryResult = serde_json::from_slice(&body).map_err(|err| anyhow!(err))?;
    for metric in &data.data.result {
        let alertname = metric.metric.get("alertname").cloned().unwrap_or_default();
        if !ignore.contains(&alertname) {
            logger(ctx).info(
                "alert found that was not in both sources",
                &[
                    ("alertname", alertname),
                    (
                        "state",
                        format!(
                            "map[{}]",
                            metric
                                .metric
                                .iter()
                                .map(|(key, value)| format!("{key}:{value}"))
                                .collect::<Vec<_>>()
                                .join(" ")
                        ),
                    ),
                ],
            );
        }
    }
    logger(ctx).info(
        "found mismatching alerts",
        &[("count", data.data.result.len().to_string())],
    );
    Ok(data.data.result.len())
}

pub mod matcher_compat {
    use std::io::Write;

    use mimir_promql::ast::go_quote;

    const WARN_INCOMPATIBLE: &str = "Alertmanager is moving to a new parser for labels and matchers, and this input is incompatible. Alertmanager has instead parsed the input using the classic matchers parser as a fallback. To make this input compatible with the UTF-8 matchers parser please make sure all regular expressions and values are double-quoted and backslashes are escaped. If you are still seeing this message please open an issue.";

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Ty {
        Equal,
        NotEqual,
        Regexp,
        NotRegexp,
    }

    impl Ty {
        fn as_str(self) -> &'static str {
            match self {
                Ty::Equal => "=",
                Ty::NotEqual => "!=",
                Ty::Regexp => "=~",
                Ty::NotRegexp => "!~",
            }
        }
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Matcher {
        ty: Ty,
        name: String,
        value: String,
    }

    impl Matcher {
        fn new(ty: Ty, name: String, value: String) -> Result<Self, String> {
            if matches!(ty, Ty::Regexp | Ty::NotRegexp) {
                if let Err(err) = regex::Regex::new(&format!("^(?:{value})$")) {
                    let text = err.to_string();
                    let detail = text
                        .lines()
                        .rev()
                        .find_map(|line| line.strip_prefix("error: "))
                        .unwrap_or(&text);
                    return Err(format!("error parsing regexp: {detail}"));
                }
            }
            Ok(Self { ty, name, value })
        }

        fn render(&self) -> String {
            if self.name.chars().any(is_reserved) {
                return format!(
                    "{}{}{}",
                    go_quote(&self.name),
                    self.ty.as_str(),
                    go_quote(&self.value)
                );
            }
            let mut escaped = String::new();
            for c in self.value.chars() {
                match c {
                    '\\' => escaped.push_str("\\\\"),
                    '\n' => escaped.push_str("\\n"),
                    '"' => escaped.push_str("\\\""),
                    c => escaped.push(c),
                }
            }
            format!("{}{}\"{}\"", self.name, self.ty.as_str(), escaped)
        }
    }

    fn is_reserved(c: char) -> bool {
        c.is_whitespace() || "{}!=~,\\\"'`".contains(c)
    }

    fn is_re2_space(c: char) -> bool {
        matches!(c, '\t' | '\n' | '\u{c}' | '\r' | ' ')
    }

    fn classic_matcher(s: &str) -> Result<Matcher, String> {
        let bad = || format!("bad matcher format: {s}");
        let rest = s.trim_start_matches(is_re2_space);
        let name_end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == ':'))
            .unwrap_or(rest.len());
        let name = &rest[..name_end];
        if name.is_empty() || name.as_bytes()[0].is_ascii_digit() {
            return Err(bad());
        }
        let rest = rest[name_end..].trim_start_matches(is_re2_space);
        let (ty, op_len) = if rest.starts_with("=~") {
            (Ty::Regexp, 2)
        } else if rest.starts_with('=') {
            (Ty::Equal, 1)
        } else if rest.starts_with("!=") {
            (Ty::NotEqual, 2)
        } else if rest.starts_with("!~") {
            (Ty::NotRegexp, 2)
        } else {
            return Err(bad());
        };
        let ms3 = rest[op_len..]
            .trim_start_matches(is_re2_space)
            .trim_end_matches(is_re2_space);
        let mut raw = ms3;
        let mut expect_trailing_quote = false;
        if let Some(after) = raw.strip_prefix('"') {
            raw = after;
            expect_trailing_quote = true;
        }
        let unescaped_quote = || format!("matcher value contains unescaped double quote: {ms3}");
        let mut value = String::new();
        let mut escaped = false;
        for (i, r) in raw.char_indices() {
            if escaped {
                escaped = false;
                match r {
                    'n' => value.push('\n'),
                    '"' | '\\' => value.push(r),
                    _ => {
                        value.push('\\');
                        value.push(r);
                    }
                }
                continue;
            }
            match r {
                '\\' => {
                    if i + 1 < raw.len() {
                        escaped = true;
                        continue;
                    }
                    value.push('\\');
                }
                '"' => {
                    if !expect_trailing_quote || i + 1 < raw.len() {
                        return Err(unescaped_quote());
                    }
                    expect_trailing_quote = false;
                }
                _ => value.push(r),
            }
        }
        if expect_trailing_quote {
            return Err(unescaped_quote());
        }
        Matcher::new(ty, name.to_string(), value)
    }

    fn classic_matchers(input: &str) -> Result<Vec<Matcher>, String> {
        let s = input.strip_prefix('{').unwrap_or(input);
        let s = s.strip_suffix('}').unwrap_or(s);
        let mut inside_quotes = false;
        let mut escaped = false;
        let mut token = String::new();
        let mut tokens: Vec<String> = Vec::new();
        for r in s.chars() {
            match r {
                ',' => {
                    if !inside_quotes {
                        tokens.push(std::mem::take(&mut token));
                        continue;
                    }
                }
                '"' => {
                    if !escaped {
                        inside_quotes = !inside_quotes;
                    } else {
                        escaped = false;
                    }
                }
                '\\' => escaped = !escaped,
                _ => escaped = false,
            }
            token.push(r);
        }
        let last = token.trim_matches(|c: char| c.is_whitespace());
        if !last.is_empty() {
            tokens.push(last.to_string());
        }
        tokens.iter().map(|t| classic_matcher(t)).collect()
    }

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Kind {
        Eof,
        OpenBrace,
        CloseBrace,
        Comma,
        Equals,
        NotEquals,
        Matches,
        NotMatches,
        Quoted,
        Unquoted,
    }

    #[derive(Clone, Copy, Debug)]
    struct Token<'a> {
        kind: Kind,
        value: &'a str,
        column_start: usize,
        column_end: usize,
    }

    #[derive(Clone, Debug)]
    struct PErr {
        eof: bool,
        text: String,
    }

    impl PErr {
        fn msg(text: String) -> Self {
            Self { eof: false, text }
        }

        fn eof() -> Self {
            Self {
                eof: true,
                text: "end of input".into(),
            }
        }
    }

    struct Lexer<'a> {
        input: &'a str,
        err: Option<String>,
        start: usize,
        pos: usize,
        width: usize,
        column: usize,
        cols: usize,
    }

    impl<'a> Lexer<'a> {
        fn new(input: &'a str) -> Self {
            Self {
                input,
                err: None,
                start: 0,
                pos: 0,
                width: 0,
                column: 0,
                cols: 0,
            }
        }

        fn next(&mut self) -> Option<char> {
            let c = self.input[self.pos..].chars().next();
            match c {
                None => {
                    self.width = 0;
                    None
                }
                Some(c) => {
                    self.width = c.len_utf8();
                    self.pos += self.width;
                    self.cols += 1;
                    Some(c)
                }
            }
        }

        fn rewind(&mut self) {
            self.pos -= self.width;
            if self.width > 0 {
                self.cols -= 1;
            }
        }

        fn skip(&mut self) {
            self.start = self.pos;
            self.column = self.cols;
        }

        fn emit(&mut self, kind: Kind) -> Token<'a> {
            let token = Token {
                kind,
                value: &self.input[self.start..self.pos],
                column_start: self.column,
                column_end: self.cols,
            };
            self.start = self.pos;
            self.column = self.cols;
            token
        }

        fn accept(&mut self, valid: &str) -> bool {
            match self.next() {
                Some(c) if valid.contains(c) => true,
                _ => {
                    self.rewind();
                    false
                }
            }
        }

        fn expected_error(&self, expected: &str) -> String {
            if self.pos >= self.input.len() {
                format!(
                    "{}:{}: unexpected end of input, expected one of '{}'",
                    self.column, self.cols, expected
                )
            } else {
                format!(
                    "{}:{}: {}: expected one of '{}'",
                    self.column,
                    self.cols,
                    &self.input[self.start..self.pos],
                    expected
                )
            }
        }

        fn expect(&mut self, valid: &str) -> Result<(), String> {
            if self.accept(valid) {
                return Ok(());
            }
            Err(self.expected_error(valid))
        }

        fn scan(&mut self) -> Result<Token<'a>, PErr> {
            if let Some(err) = &self.err {
                return Err(PErr::msg(err.clone()));
            }
            while let Some(r) = self.next() {
                let result = match r {
                    '{' => return Ok(self.emit(Kind::OpenBrace)),
                    '}' => return Ok(self.emit(Kind::CloseBrace)),
                    ',' => return Ok(self.emit(Kind::Comma)),
                    '=' | '!' => {
                        self.rewind();
                        self.scan_operator()
                    }
                    '"' => {
                        self.rewind();
                        self.scan_quoted()
                    }
                    r if !is_reserved(r) => {
                        self.rewind();
                        Ok(self.scan_unquoted())
                    }
                    r if r.is_whitespace() => {
                        self.skip();
                        continue;
                    }
                    _ => Err(format!(
                        "{}:{}: {}: invalid input",
                        self.column,
                        self.cols,
                        &self.input[self.start..self.pos]
                    )),
                };
                return match result {
                    Ok(token) => Ok(token),
                    Err(err) => {
                        self.err = Some(err.clone());
                        Err(PErr::msg(err))
                    }
                };
            }
            Ok(Token {
                kind: Kind::Eof,
                value: "",
                column_start: 0,
                column_end: 0,
            })
        }

        fn scan_operator(&mut self) -> Result<Token<'a>, String> {
            if self.accept("!") {
                if self.accept("=") {
                    return Ok(self.emit(Kind::NotEquals));
                }
                if self.accept("~") {
                    return Ok(self.emit(Kind::NotMatches));
                }
                return Err(self.expected_error("=~"));
            }
            if self.accept("=") {
                if self.accept("~") {
                    return Ok(self.emit(Kind::Matches));
                }
                return Ok(self.emit(Kind::Equals));
            }
            Err(self.expected_error("!="))
        }

        fn scan_quoted(&mut self) -> Result<Token<'a>, String> {
            self.expect("\"")?;
            let mut is_escaped = false;
            while let Some(r) = self.next() {
                if is_escaped {
                    is_escaped = false;
                } else if r == '\\' {
                    is_escaped = true;
                } else if r == '"' {
                    self.rewind();
                    break;
                }
            }
            if self.expect("\"").is_err() {
                return Err(format!(
                    "{}:{}: {}: missing end \"",
                    self.column,
                    self.cols,
                    &self.input[self.start..self.pos]
                ));
            }
            Ok(self.emit(Kind::Quoted))
        }

        fn scan_unquoted(&mut self) -> Token<'a> {
            while let Some(r) = self.next() {
                if is_reserved(r) {
                    self.rewind();
                    break;
                }
            }
            self.emit(Kind::Unquoted)
        }

        fn peek(&mut self) -> Result<Token<'a>, PErr> {
            let saved = (self.start, self.pos, self.width, self.column, self.cols);
            let result = self.scan();
            (self.start, self.pos, self.width, self.column, self.cols) = saved;
            result
        }

        fn column_end(&self) -> usize {
            self.cols
        }
    }

    fn go_unquote(quoted: &str) -> Option<String> {
        let inner = quoted.strip_prefix('"')?.strip_suffix('"')?;
        let mut out: Vec<u8> = Vec::new();
        let mut chars = inner.chars();
        let hex = |chars: &mut std::str::Chars<'_>, n: usize| -> Option<u32> {
            let mut v = 0u32;
            for _ in 0..n {
                v = v * 16 + chars.next()?.to_digit(16)?;
            }
            Some(v)
        };
        while let Some(c) = chars.next() {
            match c {
                '"' | '\n' if c != '\\' => return None,
                '\\' => match chars.next()? {
                    'a' => out.push(7),
                    'b' => out.push(8),
                    'f' => out.push(12),
                    'n' => out.push(b'\n'),
                    'r' => out.push(b'\r'),
                    't' => out.push(b'\t'),
                    'v' => out.push(11),
                    '\\' => out.push(b'\\'),
                    '"' => out.push(b'"'),
                    'x' => out.push(hex(&mut chars, 2)? as u8),
                    'u' => {
                        let ch = char::from_u32(hex(&mut chars, 4)?)?;
                        out.extend_from_slice(ch.to_string().as_bytes());
                    }
                    'U' => {
                        let ch = char::from_u32(hex(&mut chars, 8)?)?;
                        out.extend_from_slice(ch.to_string().as_bytes());
                    }
                    d @ '0'..='7' => {
                        let mut v = d.to_digit(8)?;
                        for _ in 0..2 {
                            v = v * 8 + chars.next()?.to_digit(8)?;
                        }
                        if v > 255 {
                            return None;
                        }
                        out.push(v as u8);
                    }
                    _ => return None,
                },
                c => out.extend_from_slice(c.to_string().as_bytes()),
            }
        }
        String::from_utf8(out).ok()
    }

    fn unquote(token: &Token<'_>) -> Option<String> {
        if token.kind == Kind::Quoted {
            go_unquote(token.value)
        } else {
            Some(token.value.to_string())
        }
    }

    enum State {
        OpenBrace,
        CloseBrace,
        Matcher,
        EndOfMatcher,
        Comma,
        Eof,
    }

    struct Parser<'a> {
        lexer: Lexer<'a>,
        matchers: Vec<Matcher>,
        has_open_brace: bool,
    }

    impl<'a> Parser<'a> {
        fn accept_peek(&mut self, kinds: &[Kind]) -> Result<bool, PErr> {
            let token = self.lexer.peek()?;
            if token.kind == Kind::Eof {
                return Err(PErr::eof());
            }
            Ok(kinds.contains(&token.kind))
        }

        fn accept(&mut self, kinds: &[Kind]) -> Result<bool, PErr> {
            let ok = self.accept_peek(kinds)?;
            if ok {
                let _ = self.lexer.scan();
            }
            Ok(ok)
        }

        fn expect_peek(&mut self, kinds: &[Kind]) -> Result<Token<'a>, PErr> {
            let token = self.lexer.peek()?;
            if token.kind == Kind::Eof {
                return Err(PErr::eof());
            }
            if !kinds.contains(&token.kind) {
                return Err(PErr::msg(format!(
                    "{}:{}: unexpected {}",
                    token.column_start, token.column_end, token.value
                )));
            }
            Ok(token)
        }

        fn expect(&mut self, kinds: &[Kind]) -> Result<Token<'a>, PErr> {
            let token = self.expect_peek(kinds)?;
            let _ = self.lexer.scan();
            Ok(token)
        }

        fn parse(&mut self) -> Result<(), PErr> {
            let mut state = State::OpenBrace;
            loop {
                let next = match state {
                    State::OpenBrace => self.parse_open_brace()?,
                    State::CloseBrace => self.parse_close_brace()?,
                    State::Matcher => self.parse_matcher()?,
                    State::EndOfMatcher => self.parse_end_of_matcher()?,
                    State::Comma => self.parse_comma()?,
                    State::Eof => {
                        let token = self
                            .lexer
                            .scan()
                            .map_err(|e| PErr::msg(format!("{}: expected end of input", e.text)))?;
                        if token.kind != Kind::Eof {
                            return Err(PErr::msg(format!(
                                "{}:{}: {}: expected end of input",
                                token.column_start, token.column_end, token.value
                            )));
                        }
                        return Ok(());
                    }
                };
                state = next;
            }
        }

        fn parse_open_brace(&mut self) -> Result<State, PErr> {
            self.has_open_brace = match self.accept(&[Kind::OpenBrace]) {
                Ok(b) => b,
                Err(e) if e.eof => return Ok(State::Eof),
                Err(e) => return Err(e),
            };
            match self.accept_peek(&[Kind::CloseBrace]) {
                Ok(true) => Ok(State::CloseBrace),
                Ok(false) => Ok(State::Matcher),
                Err(e) if e.eof => Ok(State::CloseBrace),
                Err(e) => Err(e),
            }
        }

        fn parse_close_brace(&mut self) -> Result<State, PErr> {
            if self.has_open_brace {
                if let Err(err) = self.expect(&[Kind::CloseBrace]) {
                    return Err(PErr::msg(format!(
                        "0:{}: {}: expected close brace",
                        self.lexer.column_end(),
                        err.text
                    )));
                }
            } else if self.expect(&[Kind::CloseBrace]).is_ok() {
                return Err(PErr::msg(format!(
                    "0:{}: }}: expected opening brace",
                    self.lexer.column_end()
                )));
            }
            Ok(State::Eof)
        }

        fn parse_matcher(&mut self) -> Result<State, PErr> {
            let wrap = |err: PErr, sentinel: &str| PErr::msg(format!("{}: {sentinel}", err.text));
            let token = self
                .expect(&[Kind::Quoted, Kind::Unquoted])
                .map_err(|e| wrap(e, "expected label name"))?;
            let invalid = |t: &Token<'_>| {
                PErr::msg(format!(
                    "{}:{}: {}: invalid input",
                    t.column_start, t.column_end, t.value
                ))
            };
            let name = unquote(&token).ok_or_else(|| invalid(&token))?;
            let op = self
                .expect(&[
                    Kind::Equals,
                    Kind::NotEquals,
                    Kind::Matches,
                    Kind::NotMatches,
                ])
                .map_err(|e| wrap(e, "expected an operator such as '=', '!=', '=~' or '!~'"))?;
            let ty = match op.kind {
                Kind::Equals => Ty::Equal,
                Kind::NotEquals => Ty::NotEqual,
                Kind::Matches => Ty::Regexp,
                _ => Ty::NotRegexp,
            };
            let token = self
                .expect(&[Kind::Unquoted, Kind::Quoted])
                .map_err(|e| wrap(e, "expected label value"))?;
            let value = unquote(&token).ok_or_else(|| invalid(&token))?;
            let matcher = Matcher::new(ty, name, value)
                .map_err(|e| PErr::msg(format!("failed to create matcher: {e}")))?;
            self.matchers.push(matcher);
            Ok(State::EndOfMatcher)
        }

        fn parse_end_of_matcher(&mut self) -> Result<State, PErr> {
            match self.expect_peek(&[Kind::Comma, Kind::CloseBrace]) {
                Ok(token) => Ok(if token.kind == Kind::Comma {
                    State::Comma
                } else {
                    State::CloseBrace
                }),
                Err(e) if e.eof => Ok(State::CloseBrace),
                Err(e) => Err(PErr::msg(format!(
                    "{}: expected a comma or close brace",
                    e.text
                ))),
            }
        }

        fn parse_comma(&mut self) -> Result<State, PErr> {
            self.expect(&[Kind::Comma])
                .map_err(|e| PErr::msg(format!("{}: expected a comma", e.text)))?;
            match self.expect_peek(&[Kind::CloseBrace, Kind::Unquoted, Kind::Quoted]) {
                Ok(token) => Ok(if token.kind == Kind::CloseBrace {
                    State::CloseBrace
                } else {
                    State::Matcher
                }),
                Err(e) if e.eof => Ok(State::CloseBrace),
                Err(e) => Err(PErr::msg(format!(
                    "{}: expected a matcher or close brace after comma",
                    e.text
                ))),
            }
        }
    }

    fn utf8_matchers(input: &str) -> Result<Vec<Matcher>, String> {
        let mut parser = Parser {
            lexer: Lexer::new(input),
            matchers: Vec::new(),
            has_open_brace: false,
        };
        parser.parse().map_err(|e| e.text)?;
        Ok(parser.matchers)
    }

    pub fn warn_strict_mode(out: &mut dyn Write) {
        warn(
            out,
            "featurecontrol.go:160",
            "UTF-8 strict mode enabled",
            &[],
        );
    }

    fn warn(out: &mut dyn Write, caller: &str, msg: &str, attrs: &[(&str, &str)]) {
        let time = mimir_common::logging::format_rfc3339_nano_utc(std::time::SystemTime::now());
        let mut kvs: Vec<(&str, &str)> = vec![
            ("level", "warn"),
            ("caller", caller),
            ("time", &time),
            ("msg", msg),
        ];
        kvs.extend_from_slice(attrs);
        let line = mimir_common::logging::format_logfmt_line(&kvs);
        let _ = writeln!(out, "{}", line.trim_end_matches('\n'));
    }

    pub fn parse_matchers(
        input: &str,
        origin: &str,
        strict: bool,
        out: &mut dyn Write,
    ) -> Result<(), String> {
        if strict {
            return utf8_matchers(input).map(|_| ());
        }
        let native = utf8_matchers(input);
        let classic = classic_matchers(input);
        match native {
            Err(native_err) => match classic {
                Err(classic_err) => Err(classic_err),
                Ok(classic) => {
                    let suggestion = classic
                        .iter()
                        .map(Matcher::render)
                        .collect::<Vec<_>>()
                        .join(",");
                    warn(
                        out,
                        "parse.go:176",
                        WARN_INCOMPATIBLE,
                        &[
                            ("input", input),
                            ("origin", origin),
                            ("err", &native_err),
                            ("suggestion", &suggestion),
                        ],
                    );
                    Ok(())
                }
            },
            Ok(native) => {
                if let Ok(classic) = &classic {
                    if (native.is_empty() && classic.is_empty()) || native != *classic {
                        warn(
                            out,
                            "parse.go:183",
                            "Matchers input has disagreement",
                            &[("input", input), ("origin", origin)],
                        );
                    }
                }
                Ok(())
            }
        }
    }

    pub fn check_config(cfg: &str, strict: bool, out: &mut dyn Write) -> Result<(), String> {
        let Ok(serde_yaml::Value::Mapping(root)) = serde_yaml::from_str::<serde_yaml::Value>(cfg)
        else {
            return Ok(());
        };
        for (key, value) in &root {
            match key.as_str() {
                Some("route") => check_route(value, strict, out)?,
                Some("inhibit_rules") => {
                    if let Some(rules) = value.as_sequence() {
                        for rule in rules {
                            let Some(rule) = rule.as_mapping() else {
                                continue;
                            };
                            for (key, value) in rule {
                                if matches!(
                                    key.as_str(),
                                    Some("source_matchers") | Some("target_matchers")
                                ) {
                                    check_lines(value, strict, out)?;
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn check_route(
        route: &serde_yaml::Value,
        strict: bool,
        out: &mut dyn Write,
    ) -> Result<(), String> {
        let Some(route) = route.as_mapping() else {
            return Ok(());
        };
        for (key, value) in route {
            match key.as_str() {
                Some("matchers") => check_lines(value, strict, out)?,
                Some("routes") => {
                    if let Some(routes) = value.as_sequence() {
                        for child in routes {
                            check_route(child, strict, out)?;
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn check_lines(
        lines: &serde_yaml::Value,
        strict: bool,
        out: &mut dyn Write,
    ) -> Result<(), String> {
        let Some(lines) = lines.as_sequence() else {
            return Ok(());
        };
        for line in lines {
            if let Some(line) = line.as_str() {
                parse_matchers(line, "config", strict, out)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod alerts_tests {
    use super::*;

    fn testdata(path: &str) -> String {
        let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let repo_root = manifest
            .ancestors()
            .find(|dir| dir.join(".ref/mimir/pkg/mimirtool").is_dir())
            .unwrap_or(manifest);
        repo_root
            .join(".ref/mimir/pkg/mimirtool/commands/testdata")
            .join(path)
            .to_string_lossy()
            .into_owned()
    }

    fn must<T, E: std::fmt::Display>(result: Result<T, E>) -> T {
        result.unwrap_or_else(|err| panic!("{err}"))
    }

    // Upstream: pkg/mimirtool/commands/alerts_test.go::TestReadAlertmanagerConfigTemplates
    #[allow(non_snake_case)]
    #[test]
    fn TestReadAlertmanagerConfigTemplates() {
        let cmd = AlertmanagerCommand {
            template_files: vec![testdata("alertmanager_template.tmpl")],
            ..Default::default()
        };
        let templates = must(cmd.read_alertmanager_config_templates());
        assert_eq!(templates.len(), 1);
        let key = match templates.keys().next() {
            Some(key) => key,
            None => panic!("missing template key"),
        };
        assert_eq!(key, "alertmanager_template.tmpl");
        assert!(!templates[key].is_empty());
    }

    // Upstream: pkg/mimirtool/commands/alerts_test.go::TestReadAlertmanagerConfigTemplates_collidingNames
    #[allow(non_snake_case)]
    #[test]
    fn TestReadAlertmanagerConfigTemplates_collidingNames() {
        let cmd = AlertmanagerCommand {
            template_files: vec![
                testdata("alertmanager_template.tmpl"),
                testdata("otherdir/alertmanager_template.tmpl"),
            ],
            ..Default::default()
        };
        assert!(cmd.read_alertmanager_config_templates().is_err());
    }

    // Upstream: pkg/mimirtool/commands/alerts_test.go::TestReadAlertmanagerValidConfigFile
    #[allow(non_snake_case)]
    #[test]
    fn TestReadAlertmanagerValidConfigFile() {
        let cmd = AlertmanagerCommand {
            alertmanager_config_file: testdata("alertmanager_config.yaml"),
            ..Default::default()
        };
        assert!(cmd.read_alertmanager_config().is_ok());
    }

    // Upstream: pkg/mimirtool/commands/alerts_test.go::TestLoadAlertmanagerConfigAndTemplateFile
    #[allow(non_snake_case)]
    #[test]
    fn TestLoadAlertmanagerConfigAndTemplateFile() {
        let dir = must(tempfile::TempDir::new());
        let cmd = AlertmanagerCommand {
            alertmanager_config_file: testdata("alertmanager_config.yaml"),
            template_files: vec![testdata("alertmanager_template.tmpl")],
            output_dir: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        };
        let (original_cfg, original_templates) = must(cmd.read_alertmanager_config());
        must(cmd.output_alertmanager_config_templates(&original_cfg, &original_templates));

        let cmd_load = AlertmanagerCommand {
            alertmanager_config_file: dir
                .path()
                .join("config.yaml")
                .to_string_lossy()
                .into_owned(),
            template_files: vec![dir
                .path()
                .join("alertmanager_template.tmpl")
                .to_string_lossy()
                .into_owned()],
            ..Default::default()
        };
        let (loaded_cfg, loaded_templates) = must(cmd_load.read_alertmanager_config());
        assert_eq!(original_cfg, loaded_cfg);
        assert_eq!(original_templates.len(), loaded_templates.len());
        for (name, content) in &original_templates {
            assert_eq!(&loaded_templates[name], content);
        }
    }
}
