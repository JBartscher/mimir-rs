//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/rules.go.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{anyhow, Result};
use regex::Regex;

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;
use crate::rules::compare::{compare_namespaces, NamespaceChange, NamespaceState};
use crate::rules::parser::RuleNamespace;
use crate::rules::rules::{
    aggregate_by_with, check_recording_rules_with_logger, lint_expressions_with,
};

const MAX_SYNC_CONCURRENCY: i64 = 32;
const DEFAULT_PREPARE_AGGREGATION_LABEL: &str = "cluster";

struct RuleMetrics {
    rule_load_timestamp: prometheus::Gauge,
    rule_load_success_timestamp: prometheus::Gauge,
}

/// RuleCommand.setup: the gauges live on the default registry the push gateway gathers.
fn rule_metrics() -> &'static RuleMetrics {
    static METRICS: std::sync::OnceLock<RuleMetrics> = std::sync::OnceLock::new();
    METRICS.get_or_init(|| {
        let gauge = |name: &str, help: &str| {
            let gauge = prometheus::Gauge::new(name, help).expect("valid gauge");
            let _ = prometheus::register(Box::new(gauge.clone()));
            gauge
        };
        RuleMetrics {
            rule_load_timestamp: gauge(
                "cortex_last_rule_load_timestamp_seconds",
                "The timestamp of the last rule load.",
            ),
            rule_load_success_timestamp: gauge(
                "cortex_last_rule_load_success_timestamp_seconds",
                "The timestamp of the last successful rule load.",
            ),
        }
    })
}

fn set_to_current_time(gauge: &prometheus::Gauge) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    gauge.set(now.as_nanos() as f64 / 1e9);
}

fn stdout_is_terminal() -> bool {
    use std::io::IsTerminal;
    std::io::stdout().is_terminal()
}

fn printer(ctx: &Context) -> crate::printer::Printer {
    crate::printer::Printer::new(
        ctx.bool("disable-color"),
        ctx.bool("force-color"),
        stdout_is_terminal(),
    )
}

pub fn run(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    rule_metrics();
    match ctx.command.get(1).map(String::as_str) {
        Some("check") => check(ctx),
        Some("lint") => lint(ctx),
        Some("prepare") => prepare(ctx),
        Some("diff") => diff(ctx, env),
        Some("sync") => sync(ctx, env),
        Some("load") => load(ctx, env),
        Some("list") => list(ctx, env),
        Some("print") => print(ctx, env),
        Some("get") => get(ctx, env),
        Some("delete") => delete(ctx, env),
        Some("delete-namespace") => delete_namespace(ctx, env),
        _ => Err(anyhow!("must select a subcommand of 'rules'")),
    }
}

pub fn print_help(args: &[String]) {
    let sub = args.get(1).map(String::as_str).unwrap_or("");
    println!("usage: mimirtool rules [<flags>] <command> [<args> ...]\n\nView and edit rules stored in Grafana Mimir.");
    if !sub.is_empty() {
        println!("\nSubcommand: {sub}");
    }
}

fn logger(ctx: &Context) -> crate::log::Logger {
    let level = match ctx.flag("log.level") {
        "" => "info",
        level => level,
    };
    crate::log::Logger::new(level).unwrap_or_default()
}

fn backend(ctx: &Context) -> &str {
    match ctx.flag("backend") {
        "" => crate::rules::rwrulefmt::MIMIR_BACKEND,
        backend => backend,
    }
}

fn experimental_parser(ctx: &Context) -> mimir_promql::PromQLParser {
    crate::util::create_promql_parser(ctx.bool("enable-experimental-functions"))
}

fn rule_files(ctx: &Context) -> Result<Vec<String>> {
    let logger = logger(ctx);
    let mut files = ctx.args("rule-files").to_vec();
    for dir in ctx.flag("rule-dirs").split(',') {
        if dir.is_empty() {
            continue;
        }
        if let Err(err) = walk_rule_dir(dir, &mut files, &logger) {
            return Err(anyhow!("error walking the path {}: {err}", go_quote(dir)));
        }
    }
    for file in &files {
        if !std::path::Path::new(file).exists() {
            return Err(anyhow!("path '{file}' does not exist"));
        }
    }
    Ok(files)
}

fn go_quote(value: &str) -> String {
    mimir_promql::ast::go_quote(value)
}

fn go_io_error(op: &str, path: &str, err: &std::io::Error) -> String {
    let text = err.to_string();
    let text = match text.rfind(" (os error ") {
        Some(at) => text[..at].to_string(),
        None => text,
    };
    let mut chars = text.chars();
    let text = match chars.next() {
        Some(first) => first.to_lowercase().chain(chars).collect(),
        None => text,
    };
    format!("{op} {path}: {text}")
}

/// Go path/filepath.Clean (Unix).
fn go_clean(path: &str) -> String {
    if path.is_empty() {
        return ".".to_string();
    }
    let rooted = path.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if parts.last().is_some_and(|last| *last != "..") {
                    parts.pop();
                } else if !rooted {
                    parts.push("..");
                }
            }
            part => parts.push(part),
        }
    }
    let joined = parts.join("/");
    match (rooted, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".to_string(),
        (false, false) => joined,
    }
}

/// rules.go setupArgs: filepath.Walk (lexical order, Lstat, root may be a file).
fn walk_rule_dir(
    dir: &str,
    files: &mut Vec<String>,
    logger: &crate::log::Logger,
) -> std::result::Result<(), String> {
    let info = std::fs::symlink_metadata(dir).map_err(|err| go_io_error("lstat", dir, &err))?;
    walk_rule_path(dir, &info, files, logger)
}

fn walk_rule_path(
    path: &str,
    info: &std::fs::Metadata,
    files: &mut Vec<String>,
    logger: &crate::log::Logger,
) -> std::result::Result<(), String> {
    if !info.is_dir() {
        let name = std::path::Path::new(path)
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| path.to_string());
        let fields = [("file", name.clone()), ("path", path.to_string())];
        if name.ends_with(".yml") || name.ends_with(".yaml") {
            logger.debug("adding file in rule-path", &fields);
            files.push(path.to_string());
        } else {
            logger.debug("ignoring file in rule-path", &fields);
        }
        return Ok(());
    }
    let mut names = std::fs::read_dir(path)
        .and_then(|entries| {
            entries
                .map(|entry| entry.map(|entry| entry.file_name().to_string_lossy().into_owned()))
                .collect::<std::io::Result<Vec<_>>>()
        })
        .map_err(|err| go_io_error("open", path, &err))?;
    names.sort();
    for name in names {
        let child = go_clean(&format!("{path}/{name}"));
        let info =
            std::fs::symlink_metadata(&child).map_err(|err| go_io_error("lstat", &child, &err))?;
        walk_rule_path(&child, &info, files, logger)?;
    }
    Ok(())
}

fn parse_rule_args(ctx: &Context, operation: &str) -> Result<BTreeMap<String, RuleNamespace>> {
    let files = rule_files(ctx).map_err(|err| {
        anyhow!(
            "{} operation unsuccessful, invalid arguments: {err}",
            setup_operation(operation)
        )
    })?;
    parse_rule_files(ctx, operation, &files)
}

/// lint wraps its setupArgs/parse errors as "prepare operation unsuccessful" upstream.
fn setup_operation(operation: &str) -> &str {
    if operation == "lint" {
        "prepare"
    } else {
        operation
    }
}

fn parse_rule_files(
    ctx: &Context,
    operation: &str,
    files: &[String],
) -> Result<BTreeMap<String, RuleNamespace>> {
    crate::rules::parser::parse_files_with_parser_and_logger(
        backend(ctx),
        files,
        &experimental_parser(ctx),
        &logger(ctx),
    )
    .map_err(|err| {
        anyhow!(
            "{} operation unsuccessful, unable to parse rules files: {err}",
            setup_operation(operation)
        )
    })
}

fn client(ctx: &Context, env: &EnvVarNames) -> Result<crate::client::client::MimirClient> {
    let mut extra_headers = BTreeMap::new();
    for header in ctx.flags("extra-headers") {
        if let Some((key, value)) = header.split_once('=') {
            extra_headers.insert(key.to_string(), value.to_string());
        }
    }
    let config = crate::client::client::Config {
        address: ctx.flag("address").to_string(),
        id: ctx.flag("id").to_string(),
        user: ctx.flag("user").to_string(),
        key: ctx.flag("key").to_string(),
        auth_token: ctx.flag("auth-token").to_string(),
        extra_headers,
        use_legacy_routes: ctx.bool("use-legacy-routes"),
        mimir_http_prefix: ctx.flag("mimir-http-prefix").to_string(),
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
    };
    let _ = env;
    crate::client::client::MimirClient::new_with_logger(config, logger(ctx))
        .map_err(|err| anyhow!(err))
}

fn namespace_filter(ctx: &Context) -> Result<NamespaceFilter> {
    let namespaces = ctx.flag("namespaces");
    let ignored = ctx.flag("ignored-namespaces");
    let namespaces_regex = ctx.flag("namespaces-regex");
    let ignored_regex = ctx.flag("ignored-namespaces-regex");
    let allow_set = !namespaces.is_empty();
    let ignore_set = !ignored.is_empty();
    let allow_regex = ctx.has("namespaces-regex");
    let ignore_regex = ctx.has("ignored-namespaces-regex");
    if (allow_set && ignore_set)
        || (allow_regex && ignore_regex)
        || ((allow_set || ignore_set) && (allow_regex || ignore_regex))
    {
        return Err(anyhow!("only one namespace option can be specified"));
    }
    let compile = |value: &str| Regex::new(value).map_err(|err| anyhow!("{err}"));
    let mut filter = NamespaceFilter::default();
    if allow_set {
        filter.allowed = namespaces
            .split(',')
            .filter(|ns| !ns.is_empty())
            .map(str::to_string)
            .collect();
    } else if ignore_set {
        filter.ignored = ignored
            .split(',')
            .filter(|ns| !ns.is_empty())
            .map(str::to_string)
            .collect();
    } else if allow_regex {
        filter.allowed_regex = Some(compile(namespaces_regex)?);
    } else if ignore_regex {
        filter.ignored_regex = Some(compile(ignored_regex)?);
    }
    Ok(filter)
}

#[derive(Default)]
struct NamespaceFilter {
    allowed: BTreeSet<String>,
    ignored: BTreeSet<String>,
    allowed_regex: Option<Regex>,
    ignored_regex: Option<Regex>,
}

impl NamespaceFilter {
    fn should_check(&self, namespace: &str) -> bool {
        if let Some(regex) = &self.allowed_regex {
            return regex.is_match(namespace);
        }
        if let Some(regex) = &self.ignored_regex {
            return !regex.is_match(namespace);
        }
        if !self.allowed.is_empty() {
            return self.allowed.contains(namespace);
        }
        !self.ignored.contains(namespace)
    }
}

fn current_rules(
    client: &crate::client::client::MimirClient,
    operation: &str,
) -> Result<BTreeMap<String, Vec<crate::rules::rwrulefmt::RuleGroup>>> {
    match client.list_rules("") {
        Ok(rules) => Ok(rules),
        Err(err) if err == crate::client::client::ERR_RESOURCE_NOT_FOUND => Ok(BTreeMap::new()),
        // rules.go: diff wraps with "unable to contact Grafana Mimir API", sync with "... the ...".
        Err(err) if operation == "sync" => Err(anyhow!(
            "{operation} operation unsuccessful, unable to contact the Grafana Mimir API: {err}"
        )),
        Err(err) => Err(anyhow!(
            "{operation} operation unsuccessful, unable to contact Grafana Mimir API: {err}"
        )),
    }
}

fn changes_for(
    namespaces: &BTreeMap<String, RuleNamespace>,
    mut current: BTreeMap<String, Vec<crate::rules::rwrulefmt::RuleGroup>>,
    filter: &NamespaceFilter,
) -> Vec<NamespaceChange> {
    let mut changes = Vec::new();
    for namespace in namespaces.values() {
        if !filter.should_check(&namespace.namespace) {
            continue;
        }
        match current.remove(&namespace.namespace) {
            None => changes.push(NamespaceChange {
                namespace: namespace.namespace.clone(),
                state: NamespaceState::Created,
                groups_created: namespace.groups.clone(),
                ..Default::default()
            }),
            Some(groups) => {
                let original = RuleNamespace {
                    namespace: namespace.namespace.clone(),
                    groups,
                    ..Default::default()
                };
                changes.push(compare_namespaces(&original, namespace));
            }
        }
    }
    for (namespace, groups) in current {
        if !filter.should_check(&namespace) {
            continue;
        }
        changes.push(NamespaceChange {
            namespace,
            state: NamespaceState::Deleted,
            groups_deleted: groups,
            ..Default::default()
        });
    }
    changes
}

fn print_rules_to_dir(
    ctx: &Context,
    namespaces: &BTreeMap<String, Vec<crate::rules::rwrulefmt::RuleGroup>>,
    logger: &crate::log::Logger,
) -> Result<()> {
    let output_dir = ctx.flag("output-dir");
    logger.info(
        "output dir detected, writing rules to directory",
        &[("dir", output_dir.to_string())],
    );
    for (namespace, groups) in namespaces {
        save_namespace_rule_group(namespace, groups, output_dir, logger)?;
    }
    Ok(())
}

fn save_namespace_rule_group(
    namespace: &str,
    groups: &[crate::rules::rwrulefmt::RuleGroup],
    dir: &str,
    logger: &crate::log::Logger,
) -> Result<()> {
    let base_dir = absolute(dir)?;
    let mut filename = namespace.to_string();
    let sanitized = crate::client::rules::sanitize_namespace(namespace);
    if sanitized != namespace {
        logger.warn(
            "found disallowed characters in namespace name, replacing with underscores",
            &[
                ("original", namespace.to_string()),
                ("replaced", sanitized.clone()),
            ],
        );
        filename = sanitized;
    }
    let file = std::path::Path::new(&base_dir).join(format!("{filename}.yaml"));
    logger.info(
        "saving namespace group rules to file",
        &[("file", file.to_string_lossy().into_owned())],
    );
    crate::client::rules::save_namespace_rule_group(namespace, groups, &base_dir.to_string_lossy())
        .map_err(|err| anyhow!(err))
}

fn absolute(path: &str) -> Result<std::path::PathBuf> {
    if std::path::Path::new(path).is_absolute() {
        Ok(std::path::PathBuf::from(path))
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .map_err(|err| anyhow!(err))
    }
}

pub fn check_rules(namespaces: &[RuleNamespace], strict: bool) -> Result<()> {
    check_rules_with_logger(
        namespaces,
        strict,
        &crate::log::Logger::new("info").unwrap_or_default(),
    )
}

/// rules.go checkRules.
pub fn check_rules_with_logger(
    namespaces: &[RuleNamespace],
    strict: bool,
    logger: &crate::log::Logger,
) -> Result<()> {
    for namespace in namespaces {
        let bad = check_recording_rules_with_logger(namespace, strict, logger);
        if bad != 0 {
            return Err(anyhow!("{bad} erroneous recording rule names"));
        }
        let duplicates = check_duplicates(&namespace.groups);
        if duplicates.is_empty() {
            continue;
        }
        let log = |msg: &str, fields: &[(&str, String)]| {
            if strict {
                logger.error(msg, fields)
            } else {
                logger.warn(msg, fields)
            }
        };
        log(
            "duplicate rules found",
            &[
                ("namespace", namespace.namespace.clone()),
                (
                    "error",
                    "rules should emit unique series, to avoid producing inconsistencies while recording expressions".to_string(),
                ),
                ("duplicate_rules", duplicates.len().to_string()),
            ],
        );
        for duplicate in &duplicates {
            let labels = format!(
                "map[{}]",
                duplicate
                    .label
                    .iter()
                    .flatten()
                    .map(|(key, value)| format!("{key}:{value}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            );
            log(
                "duplicate rule",
                &[
                    ("namespace", namespace.namespace.clone()),
                    ("metric", duplicate.metric.clone()),
                    ("labels", labels),
                ],
            );
        }
        if strict {
            return Err(anyhow!(
                "{} duplicate rules found in namespace {}",
                duplicates.len(),
                go_quote(&namespace.namespace)
            ));
        }
    }
    Ok(())
}

fn check(ctx: &Context) -> Result<()> {
    let namespaces = parse_rule_args(ctx, "check")?;
    check_rules_with_logger(
        &namespaces.into_values().collect::<Vec<_>>(),
        ctx.bool("strict"),
        &logger(ctx),
    )
}

fn lint(ctx: &Context) -> Result<()> {
    let dry_run = ctx.bool("dry-run");
    let mut namespaces = parse_rule_args(ctx, "lint")?;
    let parser = experimental_parser(ctx);
    let logger = logger(ctx);
    let mut count = 0;
    let mut modified = 0;
    for namespace in namespaces.values_mut() {
        let (c, m) =
            lint_expressions_with(namespace, &parser, &logger).map_err(|err| anyhow!(err))?;
        count += c;
        modified += m;
    }
    if !dry_run {
        save_namespaces(&namespaces, true)?;
    }
    logger.info(
        "SUCCESS",
        &[
            ("rules_found", count.to_string()),
            ("linted_expressions", modified.to_string()),
        ],
    );
    Ok(())
}

fn prepare(ctx: &Context) -> Result<()> {
    let in_place = ctx.bool("in-place");
    let label = ctx.flag("label");
    let label = if label.is_empty() {
        DEFAULT_PREPARE_AGGREGATION_LABEL
    } else {
        label
    };
    let excluded: BTreeSet<String> = ctx
        .flag("label-excluded-rule-groups")
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect();
    let mut namespaces = parse_rule_args(ctx, "prepare")?;
    let parser = experimental_parser(ctx);
    let logger = logger(ctx);
    let apply_to = |group: &crate::rules::rwrulefmt::RuleGroup,
                    _: &crate::rules::rwrulefmt::Rule| {
        !excluded.contains(&group.name)
    };
    let mut count = 0;
    let mut modified = 0;
    for namespace in namespaces.values_mut() {
        let (c, m) = aggregate_by_with(namespace, label, Some(&apply_to), &parser, &logger)
            .map_err(|err| anyhow!(err))?;
        count += c;
        modified += m;
    }
    save_namespaces(&namespaces, in_place)?;
    logger.info(
        "SUCCESS",
        &[
            ("rules_found", count.to_string()),
            ("modified_expressions", modified.to_string()),
        ],
    );
    Ok(())
}

fn save_namespaces(namespaces: &BTreeMap<String, RuleNamespace>, in_place: bool) -> Result<()> {
    for namespace in namespaces.values() {
        crate::client::rules::save(std::slice::from_ref(namespace), in_place)
            .map_err(|err| anyhow!(err))?;
    }
    Ok(())
}

fn diff(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let client = client(ctx, env)?;
    let filter = namespace_filter(ctx)
        .map_err(|err| anyhow!("diff operation unsuccessful, invalid arguments: {err}"))?;
    let namespaces = parse_rule_args(ctx, "diff")?;
    let current = current_rules(&client, "diff")?;
    let changes = changes_for(&namespaces, current, &filter);
    printer(ctx)
        .print_comparison_result(&changes, ctx.bool("verbose"))
        .map_err(|err| anyhow!(err))
}

fn sync(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let concurrency = ctx.int("concurrency");
    if !(1..=MAX_SYNC_CONCURRENCY).contains(&concurrency) {
        return Err(anyhow!(
            "the configured concurrency ({concurrency}) must be a value between 1 and {MAX_SYNC_CONCURRENCY}"
        ));
    }
    let client = client(ctx, env)?;
    let filter = namespace_filter(ctx)
        .map_err(|err| anyhow!("sync operation unsuccessful, invalid arguments: {err}"))?;
    let namespaces = parse_rule_args(ctx, "sync")?;
    let current = current_rules(&client, "sync")?;
    let changes = changes_for(&namespaces, current, &filter);
    crate::rules::compare::execute_namespace_changes_with_logger(
        &client,
        &changes,
        concurrency as usize,
        &logger(ctx),
    )
    .map_err(|err| {
        anyhow!("sync operation unsuccessful, unable to complete executing changes: {err}")
    })?;
    let (created, updated, deleted) = crate::rules::compare::summarize_changes(&changes);
    println!();
    println!(
        "Sync Summary: {created} Groups Created, {updated} Groups Updated, {deleted} Groups Deleted"
    );
    Ok(())
}

fn load(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let client = client(ctx, env)?;
    let files = ctx.args("rule-files").to_vec();
    let namespaces = parse_rule_files(ctx, "load", &files)?;
    set_to_current_time(&rule_metrics().rule_load_timestamp);
    for namespace in namespaces.values() {
        for group in &namespace.groups {
            println!("group: '{}', ns: '{}'", group.name, namespace.namespace);
            let current = match client.get_rule_group(&namespace.namespace, &group.name) {
                Ok(group) => Some(group),
                Err(err) if err == crate::client::client::ERR_RESOURCE_NOT_FOUND => None,
                Err(err) => {
                    return Err(anyhow!(
                        "load operation unsuccessful, unable to contact Grafana Mimir API: {err}"
                    ))
                }
            };
            if let Some(current) = current {
                match crate::rules::compare::compare_groups(&current, group) {
                    Ok(()) => {
                        logger(ctx).info(
                            "group already exists",
                            &[
                                ("group", group.name.clone()),
                                ("namespace", namespace.namespace.clone()),
                            ],
                        );
                        continue;
                    }
                    Err(diff) => logger(ctx).info(
                        "updating group",
                        &[
                            ("group", group.name.clone()),
                            ("namespace", namespace.namespace.clone()),
                            ("difference", diff),
                        ],
                    ),
                }
            }
            if let Err(err) = client.create_rule_group(&namespace.namespace, group) {
                logger(ctx).error(
                    "unable to load rule group",
                    &[
                        ("group", group.name.clone()),
                        ("namespace", namespace.namespace.clone()),
                        ("err", err.to_string()),
                    ],
                );
                return Err(anyhow!("load operation unsuccessful"));
            }
        }
    }
    set_to_current_time(&rule_metrics().rule_load_success_timestamp);
    Ok(())
}

fn list(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let client = client(ctx, env)?;
    let rules = match client.list_rules("") {
        Ok(rules) => rules,
        Err(err) => {
            logger(ctx).error(
                "Unable to read rules from Grafana Mimir",
                &[("err", err.to_string())],
            );
            // rules.go: os.Exit(1) after logging.
            std::process::exit(1);
        }
    };
    let format = ctx.flag("format");
    let format = if format.is_empty() { "table" } else { format };
    printer(ctx)
        .print_rule_set(&rules, format, &mut std::io::stdout())
        .map_err(|err| anyhow!(err))
}

fn print(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let client = client(ctx, env)?;
    let rules = match client.list_rules("") {
        Ok(rules) => rules,
        Err(err) if err == crate::client::client::ERR_RESOURCE_NOT_FOUND => {
            logger(ctx).info("no rule groups currently exist for this user", &[]);
            return Ok(());
        }
        Err(err) => {
            logger(ctx).error(
                "Unable to read rules from Grafana Mimir",
                &[("err", err.to_string())],
            );
            // rules.go: os.Exit(1) after logging.
            std::process::exit(1);
        }
    };
    if ctx.has("output-dir") {
        return print_rules_to_dir(ctx, &rules, &logger(ctx));
    }
    printer(ctx)
        .print_rule_groups(&rules)
        .map_err(|err| anyhow!(err))
}

fn get(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let client = client(ctx, env)?;
    let namespace = ctx.arg("namespace");
    let group = ctx.arg("group");
    let group = match client.get_rule_group(namespace, group) {
        Ok(group) => group,
        Err(err) if err == crate::client::client::ERR_RESOURCE_NOT_FOUND => {
            logger(ctx).info("this rule group does not currently exist", &[]);
            return Ok(());
        }
        Err(err) => {
            logger(ctx).error(
                "Unable to read rules from Grafana Mimir",
                &[("err", err.to_string())],
            );
            // rules.go: os.Exit(1) after logging.
            std::process::exit(1);
        }
    };
    if ctx.has("output-dir") {
        logger(ctx).info(
            "output dir detected, writing group to directory",
            &[
                ("group", ctx.arg("group").to_string()),
                ("namespace", namespace.to_string()),
                ("dir", ctx.flag("output-dir").to_string()),
            ],
        );
        return save_namespace_rule_group(
            namespace,
            std::slice::from_ref(&group),
            ctx.flag("output-dir"),
            &logger(ctx),
        );
    }
    printer(ctx)
        .print_rule_group(&group)
        .map_err(|err| anyhow!(err))
}

fn delete(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let client = client(ctx, env)?;
    if let Err(err) = client.delete_rule_group(ctx.arg("namespace"), ctx.arg("group")) {
        if err != crate::client::client::ERR_RESOURCE_NOT_FOUND {
            logger(ctx).error(
                "Unable to delete rule group from Grafana Mimir",
                &[("err", err.to_string())],
            );
            std::process::exit(1);
        }
    }
    Ok(())
}

fn delete_namespace(ctx: &Context, env: &EnvVarNames) -> Result<()> {
    let client = client(ctx, env)?;
    if let Err(err) = client.delete_namespace(ctx.arg("namespace")) {
        if err != crate::client::client::ERR_RESOURCE_NOT_FOUND {
            logger(ctx).error(
                "Unable to delete namespace from Grafana Mimir",
                &[("err", err.to_string())],
            );
            std::process::exit(1);
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompareRuleType {
    pub metric: String,
    pub label: Option<BTreeMap<String, String>>,
}

pub fn check_duplicates(groups: &[crate::rules::rwrulefmt::RuleGroup]) -> Vec<CompareRuleType> {
    let mut duplicates = Vec::new();
    for group in groups {
        for index in 0..group.rules.len() {
            let rule = &group.rules[index];
            let current = CompareRuleType {
                metric: rule_metric(rule),
                label: labels_to_map(&rule.labels),
            };
            for previous in &group.rules[..index] {
                let candidate = CompareRuleType {
                    metric: rule_metric(previous),
                    label: labels_to_map(&previous.labels),
                };
                if candidate == current {
                    duplicates.push(candidate);
                }
            }
        }
    }
    duplicates
}

fn labels_to_map(
    labels: &Option<indexmap::IndexMap<String, String>>,
) -> Option<BTreeMap<String, String>> {
    labels
        .as_ref()
        .map(|labels| labels.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
}

fn rule_metric(rule: &crate::rules::rwrulefmt::Rule) -> String {
    if !rule.alert.is_empty() {
        rule.alert.clone()
    } else {
        rule.record.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rule_dirs_walk_like_filepath_walk() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("rules");
        std::fs::create_dir_all(root.join("sub")).unwrap();
        for name in ["b.yaml", "a.yml", "sub/c.yaml", "x.txt"] {
            std::fs::write(root.join(name), "").unwrap();
        }
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("o.yaml"), "").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("linked")).unwrap();
        let root_text = format!("{}/./", root.display());
        let mut files = Vec::new();
        walk_rule_dir(&root_text, &mut files, &crate::log::Logger::default()).unwrap();
        let base = root.display().to_string();
        assert_eq!(
            files,
            [
                format!("{base}/a.yml"),
                format!("{base}/b.yaml"),
                format!("{base}/sub/c.yaml"),
            ]
        );
        let file_root = root.join("b.yaml").display().to_string();
        let mut files = Vec::new();
        walk_rule_dir(&file_root, &mut files, &crate::log::Logger::default()).unwrap();
        assert_eq!(files, [file_root]);
        let missing = dir.path().join("missing").display().to_string();
        assert_eq!(
            walk_rule_dir(&missing, &mut Vec::new(), &crate::log::Logger::default()),
            Err(format!("lstat {missing}: no such file or directory"))
        );
    }

    #[test]
    fn go_clean_matches_filepath_clean() {
        for (input, want) in [
            ("a/./b/", "a/b"),
            ("./rules//x.yaml", "rules/x.yaml"),
            ("/a/../../b", "/b"),
            ("../a/..", ".."),
            ("", "."),
        ] {
            assert_eq!(go_clean(input), want, "{input}");
        }
    }

    #[test]
    fn empty_namespace_regex_counts_as_set() {
        let ctx =
            Context::new(vec!["rules".into(), "diff".into()]).with_flag("namespaces-regex", "");
        let filter = namespace_filter(&ctx).unwrap();
        assert!(filter.should_check("anything"));
        let ctx = Context::new(vec!["rules".into(), "diff".into()])
            .with_flag("ignored-namespaces-regex", "")
            .with_flag("namespaces", "a");
        assert_eq!(
            namespace_filter(&ctx).err().map(|err| err.to_string()),
            Some("only one namespace option can be specified".to_string())
        );
        let ctx = Context::new(vec!["rules".into(), "diff".into()])
            .with_flag("ignored-namespaces-regex", "");
        assert!(!namespace_filter(&ctx).unwrap().should_check("anything"));
    }

    #[test]
    fn rule_load_gauges_are_registered_for_the_push_gateway() {
        set_to_current_time(&rule_metrics().rule_load_timestamp);
        let names: Vec<String> = prometheus::gather()
            .iter()
            .map(|family| family.get_name().to_string())
            .collect();
        assert!(names.contains(&"cortex_last_rule_load_timestamp_seconds".to_string()));
        assert!(names.contains(&"cortex_last_rule_load_success_timestamp_seconds".to_string()));
        assert!(rule_metrics().rule_load_timestamp.get() > 1.0e9);
    }

    #[test]
    fn namespace_sanitizing_matches_disallowed_namespace_chars() {
        use crate::client::rules::sanitize_namespace;
        assert_eq!(sanitize_namespace(" foo "), " foo ");
        assert_eq!(sanitize_namespace("a:b "), "a_b");
        assert_eq!(sanitize_namespace("x\u{7f}\u{85}"), "x\u{7f}\u{85}");
        assert_eq!(sanitize_namespace("x\u{1f}"), "x_");
    }
}
