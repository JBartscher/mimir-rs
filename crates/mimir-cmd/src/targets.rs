//! Wave 0/1 module wiring: vault, overrides-exporter, continuous-test, distributor,
//! usage-tracker, block-builder(-scheduler) and alertmanager.
//!
//! Ported from pkg/mimir/modules.go and pkg/api/api.go (module init functions and
//! Register* route registration).

#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::services::{
    basic_service, stop_and_await_terminated, BoxFuture, ManagedBasicService, Service,
    ServiceContext, ServiceError, State,
};
use mimir_config::MimirConfig;
use prometheus::Registry;

use crate::modules::{ModuleStates, StateFn};

pub(crate) fn service_state_fn(svc: &Arc<ManagedBasicService>) -> StateFn {
    let _ = svc;
    let svc = Arc::clone(svc);
    Arc::new(move || svc.state())
}

/// Go `streamingpromql.EngineOpts.RegisterFlags` (pkg/streamingpromql/config.go) and
/// `-querier.default-evaluation-interval` (pkg/querier/engine/config.go): the querier engine
/// options `engine.NewPromQLEngineOptions` creates every MQE engine and planner with (querier,
/// ruler and query-frontend).
pub(crate) fn mimir_query_engine_config(
    cfg: &MimirConfig,
) -> mimir_frontend::MimirQueryEngineConfig {
    let defaults = mimir_frontend::MimirQueryEngineConfig::default();
    let flag = |yaml: &str, flag: &str, default: bool| {
        extra_bool(
            cfg,
            &["querier", "mimir_query_engine", yaml],
            &format!("querier.mimir-query-engine.{flag}"),
            default,
        )
    };
    fn ce(yaml: &str) -> [&str; 4] {
        [
            "querier",
            "mimir_query_engine",
            "cardinality_estimation",
            yaml,
        ]
    }
    let ce_flag = |flag: &str| format!("querier.mimir-query-engine.cardinality-estimation.{flag}");
    let ce_defaults = &defaults.cardinality_estimation;
    mimir_frontend::MimirQueryEngineConfig {
        enable_common_subexpression_elimination: flag(
            "enable_common_subexpression_elimination",
            "enable-common-subexpression-elimination",
            defaults.enable_common_subexpression_elimination,
        ),
        enable_subset_selector_elimination: flag(
            "enable_subset_selector_elimination",
            "enable-subset-selector-elimination",
            defaults.enable_subset_selector_elimination,
        ),
        enable_range_query_range_vector_common_subexpression_elimination: flag(
            "enable_range_query_range_vector_common_subexpression_elimination",
            "enable-range-query-range-vector-common-subexpression-elimination",
            defaults.enable_range_query_range_vector_common_subexpression_elimination,
        ),
        enable_narrow_binary_selectors: flag(
            "enable_narrow_binary_selectors",
            "enable-narrow-binary-selectors",
            defaults.enable_narrow_binary_selectors,
        ),
        enable_eliminate_deduplicate_and_merge: flag(
            "enable_eliminate_deduplicate_and_merge",
            "enable-eliminate-deduplicate-and-merge",
            defaults.enable_eliminate_deduplicate_and_merge,
        ),
        enable_propagate_matchers: flag(
            "enable_propagate_matchers",
            "enable-propagate-matchers",
            defaults.enable_propagate_matchers,
        ),
        enable_reduce_matchers: flag(
            "enable_reduce_matchers",
            "enable-reduce-matchers",
            defaults.enable_reduce_matchers,
        ),
        enable_multi_aggregation: flag(
            "enable_multi_aggregation",
            "enable-multi-aggregation",
            defaults.enable_multi_aggregation,
        ),
        enable_remove_statically_empty_expressions: flag(
            "enable_remove_statically_empty_expressions",
            "enable-remove-statically-empty-expressions",
            defaults.enable_remove_statically_empty_expressions,
        ),
        range_vector_splitting: range_vector_splitting_options(cfg),
        default_evaluation_interval: extra_duration(
            cfg,
            &["querier", "default_evaluation_interval"],
            "querier.default-evaluation-interval",
            defaults.default_evaluation_interval,
        ),
        cardinality_estimation: mimir_frontend::CardinalityEstimationFlags {
            bucket_size: extra_duration(
                cfg,
                &ce("bucket_size"),
                &ce_flag("bucket-size"),
                ce_defaults.bucket_size,
            ),
            ttl: extra_duration(cfg, &ce("ttl"), &ce_flag("ttl"), ce_defaults.ttl),
            max_buckets_read_per_selector: extra_i64(
                cfg,
                &ce("max_buckets_read_per_selector"),
                &ce_flag("max-buckets-read-per-selector"),
                ce_defaults.max_buckets_read_per_selector,
            ),
            estimate_update_threshold: extra_f64(
                cfg,
                &ce("estimate_update_threshold"),
                &ce_flag("estimate-update-threshold"),
                ce_defaults.estimate_update_threshold,
            ),
            use_cryptographic_hash: extra_bool(
                cfg,
                &ce("use_cryptographic_hash"),
                &ce_flag("use-cryptographic-hash"),
                ce_defaults.use_cryptographic_hash,
            ),
        },
    }
}

/// Go `streamingpromql.RangeVectorSplittingConfig` (`-querier.mimir-query-engine.range-vector-splitting.*`).
fn range_vector_splitting_options(
    cfg: &MimirConfig,
) -> mimir_streamingpromql::expression::RangeVectorSplittingOptions {
    fn path(key: &str) -> [&str; 4] {
        [
            "querier",
            "mimir_query_engine",
            "range_vector_splitting",
            key,
        ]
    }
    let flag = |name: &str| format!("querier.mimir-query-engine.range-vector-splitting.{name}");
    let defaults = mimir_streamingpromql::expression::RangeVectorSplittingOptions::default();
    mimir_streamingpromql::expression::RangeVectorSplittingOptions {
        enabled: extra_bool(cfg, &path("enabled"), &flag("enabled"), defaults.enabled),
        split_interval: extra_duration(
            cfg,
            &path("split_interval"),
            &flag("split-interval"),
            defaults.split_interval,
        ),
        enable_subquery_splitting: extra_bool(
            cfg,
            &path("enable_subquery_splitting"),
            &flag("enable-subquery-splitting"),
            defaults.enable_subquery_splitting,
        ),
    }
}

/// Go `engine.NewPromQLEngineOptions`: the MQE options from the querier engine config.
pub(crate) fn apply_mimir_query_engine_config(
    opts: &mut mimir_streamingpromql::EngineOptions,
    mqe: &mimir_frontend::MimirQueryEngineConfig,
) -> Result<()> {
    opts.range_vector_splitting = mqe.range_vector_splitting;
    opts.enable_common_subexpression_elimination = mqe.enable_common_subexpression_elimination;
    opts.enable_subset_selector_elimination = mqe.enable_subset_selector_elimination;
    opts.enable_range_query_range_vector_cse =
        mqe.enable_range_query_range_vector_common_subexpression_elimination;
    opts.enable_narrow_binary_selectors = mqe.enable_narrow_binary_selectors;
    opts.enable_eliminate_deduplicate_and_merge = mqe.enable_eliminate_deduplicate_and_merge;
    opts.enable_propagate_matchers = mqe.enable_propagate_matchers;
    opts.enable_reduce_matchers = mqe.enable_reduce_matchers;
    opts.enable_multi_aggregation = mqe.enable_multi_aggregation;
    opts.enable_remove_statically_empty_expressions =
        mqe.enable_remove_statically_empty_expressions;
    let interval_ms = mqe.default_evaluation_interval.as_millis() as i64;
    *opts = std::mem::take(opts).with_no_step_subquery_interval_fn(move |_| interval_ms);
    Ok(())
}

fn extra(cfg: &MimirConfig, path: &[&str]) -> Option<serde_yaml::Value> {
    let mut cur = cfg.extra_sections.get(*path.first()?)?;
    for key in &path[1..] {
        cur = cur.get(*key)?;
    }
    Some(cur.clone())
}

pub(crate) fn extra_str(cfg: &MimirConfig, path: &[&str], flag: &str, default: &str) -> String {
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        return v.to_string();
    }
    extra(cfg, path)
        .as_ref()
        .and_then(serde_yaml::Value::as_str)
        .unwrap_or(default)
        .to_string()
}

pub(crate) fn extra_i64(cfg: &MimirConfig, path: &[&str], flag: &str, default: i64) -> i64 {
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        // Go flag.int64Value.Set uses strconv.ParseInt(s, 0, 64).
        return mimir_config::flags::go_parse_int(v).unwrap_or(default);
    }
    extra(cfg, path)
        .as_ref()
        .and_then(serde_yaml::Value::as_i64)
        .unwrap_or(default)
}

pub(crate) fn extra_f64(cfg: &MimirConfig, path: &[&str], flag: &str, default: f64) -> f64 {
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        return v.parse().unwrap_or(default);
    }
    extra(cfg, path)
        .as_ref()
        .and_then(serde_yaml::Value::as_f64)
        .unwrap_or(default)
}

pub(crate) fn extra_bool(cfg: &MimirConfig, path: &[&str], flag: &str, default: bool) -> bool {
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        // Go flag.boolValue.Set uses strconv.ParseBool, which accepts 1/t/T/TRUE/true/True
        // and 0/f/F/FALSE/false/False.
        return mimir_config::parse_go_bool(v).unwrap_or(default);
    }
    extra(cfg, path)
        .as_ref()
        .and_then(serde_yaml::Value::as_bool)
        .unwrap_or(default)
}

pub(crate) fn extra_duration(
    cfg: &MimirConfig,
    path: &[&str],
    flag: &str,
    default: Duration,
) -> Duration {
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        if let Ok(d) = mimir_config::parse_go_duration(v) {
            return Duration::from_nanos(d.max(0) as u64);
        }
    }
    match extra(cfg, path) {
        Some(serde_yaml::Value::String(s)) => mimir_config::parse_go_duration(&s)
            .map(|d| Duration::from_nanos(d.max(0) as u64))
            .unwrap_or(default),
        // Mirrors `GoDuration` deserialization: a bare YAML number is only valid as 0.
        Some(serde_yaml::Value::Number(n))
            if n.as_i64() == Some(0) || n.as_u64() == Some(0) || n.as_f64() == Some(0.0) =>
        {
            Duration::ZERO
        }
        _ => default,
    }
}

/// Effective YAML value (schema defaults < YAML < CLI flags) at `path` inside a non-core
/// top-level config section.
pub(crate) fn effective_value(
    cfg: &MimirConfig,
    section: &str,
    path: &[&str],
) -> Result<serde_yaml::Value> {
    let mut value = cfg
        .effective_section_value_unmasked(section)
        .map_err(|e| anyhow!("{e}"))?;
    for key in path {
        value = value
            .get(*key)
            .cloned()
            .ok_or_else(|| anyhow!("config section {section}: missing {}", path.join(".")))?;
    }
    Ok(value)
}

/// dskit `kv.Config` of `<section>.<path>.kvstore` with the defaults its `RegisterFlagsWithPrefix`
/// registers (store, key prefix, consul, etcd and multi sub-configs).
pub(crate) fn kv_store_config(
    cfg: &MimirConfig,
    section: &str,
    path: &[&str],
) -> Result<mimir_config::ingester::KVStoreConfig> {
    let full: Vec<&str> = path.iter().copied().chain(["kvstore"]).collect();
    let value = effective_value(cfg, section, &full)?;
    serde_yaml::from_value(value)
        .map_err(|e| anyhow!("can't unmarshal {section}.{} config: {e}", full.join(".")))
}

fn module_key(name: &str) -> String {
    name.to_string()
}

pub(crate) fn add_module(modules: &Arc<ModuleStates>, name: &str, svc: &Arc<ManagedBasicService>) {
    modules.add(&module_key(name), service_state_fn(svc));
}

pub(crate) fn log_starting(logger: &dyn Logger, module: &str) {
    logger.log(LogLevel::Info, &[("msg", "starting"), ("module", module)]);
}

pub(crate) fn log_stopped(logger: &dyn Logger, module: &str) {
    logger.log(
        LogLevel::Info,
        &[("msg", "module stopped"), ("module", module)],
    );
}

pub(crate) async fn start_service(
    logger: &dyn Logger,
    module: &str,
    svc: &Arc<dyn Service>,
) -> Result<()> {
    log_starting(logger, module);
    svc.start_async(ServiceContext::background())
        .await
        .map_err(|e| anyhow!("error starting module {module}: {e}"))?;
    svc.await_running()
        .await
        .map_err(|e| anyhow!("starting module {module}: {e}"))?;
    Ok(())
}

pub(crate) async fn stop_service(logger: &dyn Logger, module: &str, svc: &Arc<dyn Service>) {
    let failed = svc.state() == State::Failed;
    let _ = stop_and_await_terminated(ServiceContext::background(), svc.as_ref()).await;
    if failed {
        let err = svc
            .failure_case()
            .map(|e| e.to_string())
            .unwrap_or_default();
        logger.log(
            LogLevel::Warn,
            &[
                ("msg", "module failed with error"),
                ("module", module),
                ("err", &err),
            ],
        );
    } else {
        log_stopped(logger, module);
    }
}

pub(crate) fn module_failure_listener(
    svc: &Arc<dyn Service>,
    name: String,
    tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> mimir_common::services::ListenerHandle {
    let tx = tx.clone();
    let name2 = name.clone();
    svc.add_listener(mimir_common::services::FnListener::new(
        None,
        None,
        None,
        None,
        Some(Box::new(move |_from, err| {
            let _ = tx.send((name2.clone(), err.to_string()));
        })),
    ))
}

pub(crate) fn timer_service(
    name: &str,
    interval: Duration,
    f: impl Fn() + Send + Sync + 'static,
) -> Arc<ManagedBasicService> {
    let f = Arc::new(f);
    let svc = basic_service(
        None,
        Some(Box::new(move |ctx: ServiceContext| {
            let f = Arc::clone(&f);
            Box::pin(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        _ = ctx.canceled() => return Ok(()),
                        _ = ticker.tick() => f(),
                    }
                }
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
        None,
    );
    svc.with_name(name)
}

// ---------------------------------------------------------------------------------------------
// Vault (pkg/mimir/modules.go initVault)
// ---------------------------------------------------------------------------------------------

pub(crate) struct VaultModule {
    pub service: Arc<ManagedBasicService>,
}

pub(crate) fn vault_config(cfg: &MimirConfig) -> mimir_common::vault::Config {
    let mut v = mimir_common::vault::Config::default();
    v.enabled = cfg.vault_enabled().unwrap_or(false);
    v.url = extra_str(cfg, &["vault", "url"], "vault.url", "");
    v.mount_path = extra_str(cfg, &["vault", "mount_path"], "vault.mount-path", "");
    v.auth.auth_type = extra_str(cfg, &["vault", "auth", "type"], "vault.auth.type", "");
    v.auth.auth_token.token = mimir_common::vault::SecretValue::new(extra_str(
        cfg,
        &["vault", "auth", "token", "token"],
        "vault.auth.token",
        "",
    ));
    v.auth.auth_approle.role_id = extra_str(
        cfg,
        &["vault", "auth", "approle", "role_id"],
        "vault.auth.approle.role-id",
        "",
    );
    v.auth.auth_approle.secret_id = mimir_common::vault::SecretValue::new(extra_str(
        cfg,
        &["vault", "auth", "approle", "secret_id"],
        "vault.auth.approle.secret-id",
        "",
    ));
    v.auth.auth_user_pass.username = extra_str(
        cfg,
        &["vault", "auth", "userpass", "username"],
        "vault.auth.userpass.username",
        "",
    );
    v.auth.auth_user_pass.password = mimir_common::vault::SecretValue::new(extra_str(
        cfg,
        &["vault", "auth", "userpass", "password"],
        "vault.auth.userpass.password",
        "",
    ));
    v
}

pub(crate) async fn init_vault(
    cfg: &MimirConfig,
    logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<Option<VaultModule>> {
    let vcfg = vault_config(cfg);
    if !vcfg.enabled {
        return Ok(None);
    }
    vcfg.validate()
        .map_err(|e| anyhow!("invalid vault config: {e}"))?;
    let vault = Arc::new(
        mimir_common::vault::Vault::new_async(vcfg, Some(logger), Some(registry))
            .await
            .map_err(|e| anyhow!("{e}"))?,
    );
    let (tx, _rx) = tokio::sync::watch::channel(false);
    let svc = {
        let vault = Arc::clone(&vault);
        let rx = _rx;
        let svc = basic_service(
            None,
            Some(Box::new(move |_ctx: ServiceContext| {
                let vault = Arc::clone(&vault);
                let rx = rx.clone();
                Box::pin(async move {
                    let res = vault.keep_renewing_token_lease(&rx).await;
                    let _ = tx;
                    res.map_err(ServiceError::failure)
                }) as BoxFuture<'static, Result<(), ServiceError>>
            })),
            None,
        );
        svc.with_name("vault")
    };
    let _ = &vault;
    Ok(Some(VaultModule { service: svc }))
}

#[cfg(test)]
mod extra_duration_tests {
    use super::*;

    #[test]
    fn extra_duration_accepts_bare_zero_number() {
        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(b"compactor:\n  deletion_delay: 0\n", false)
            .unwrap();
        let d = extra_duration(
            &cfg,
            &["compactor", "deletion_delay"],
            "x.unset",
            Duration::from_secs(7),
        );
        assert_eq!(d, Duration::ZERO);
        let d = extra_duration(
            &cfg,
            &["compactor", "missing"],
            "x.unset",
            Duration::from_secs(7),
        );
        assert_eq!(d, Duration::from_secs(7));
    }
}
