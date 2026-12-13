//! overrides-exporter module (pkg/mimir/modules.go initOverridesExporter,
//! pkg/api/api.go RegisterOverridesExporter).

use std::sync::Arc;

use anyhow::{anyhow, Result};
use axum::extract::{RawQuery, Request};
use axum::http::HeaderMap;

use axum::routing::get;
use axum::Router;
use mimir_common::logging::Logger;
use mimir_config::MimirConfig;
use mimir_overrides_exporter::{Config, OverridesExporter, TenantLimits};
use prometheus::Registry;

use crate::targets::{extra_bool, extra_duration, extra_i64, extra_str};

pub(crate) struct OverridesExporterModule {
    pub exporter: Arc<OverridesExporter>,
    pub service: Arc<dyn mimir_common::services::Service>,
}

fn extra_strings(cfg: &MimirConfig, path: &[&str], flag: &str) -> Vec<String> {
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        return if v.is_empty() {
            Vec::new()
        } else {
            v.split(',').map(str::to_string).collect()
        };
    }
    match cfg.extra_sections.get(path[0]) {
        Some(v) => {
            let mut cur = v;
            for k in &path[1..] {
                match cur.get(*k) {
                    Some(next) => cur = next,
                    None => return Vec::new(),
                }
            }
            match cur {
                serde_yaml::Value::String(s) if !s.is_empty() => {
                    s.split(',').map(str::to_string).collect()
                }
                serde_yaml::Value::Sequence(seq) => seq
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect(),
                _ => Vec::new(),
            }
        }
        None => Vec::new(),
    }
}

pub(crate) fn build_config(cfg: &MimirConfig) -> Config {
    let enabled = extra_strings(
        cfg,
        &["overrides_exporter", "enabled_metrics"],
        "overrides-exporter.enabled-metrics",
    );
    let mut c = Config::default();
    if !enabled.is_empty() {
        c.enabled_metrics = mimir_config::types::StringSliceCSV(enabled);
    }
    c.ring.enabled = extra_bool(
        cfg,
        &["overrides_exporter", "ring", "enabled"],
        "overrides-exporter.ring.enabled",
        false,
    );
    c.ring.common.kvstore =
        crate::targets::kv_store_config(cfg, "overrides_exporter", &["ring"]).unwrap_or_default();
    c.ring.common.instance_id = extra_str(
        cfg,
        &["overrides_exporter", "ring", "instance_id"],
        "overrides-exporter.ring.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    c.ring.common.instance_addr = extra_str(
        cfg,
        &["overrides_exporter", "ring", "instance_addr"],
        "overrides-exporter.ring.instance-addr",
        "",
    );
    c.ring.common.instance_port = extra_i64(
        cfg,
        &["overrides_exporter", "ring", "instance_port"],
        "overrides-exporter.ring.instance-port",
        0,
    );
    c.ring.common.listen_port = cfg.server.grpc_listen_port;
    c.ring.common.heartbeat_period = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["overrides_exporter", "ring", "heartbeat_period"],
            "overrides-exporter.ring.heartbeat-period",
            std::time::Duration::from_secs(15),
        )
        .as_nanos() as i64,
    );
    c.ring.common.heartbeat_timeout = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["overrides_exporter", "ring", "heartbeat_timeout"],
            "overrides-exporter.ring.heartbeat-timeout",
            std::time::Duration::from_secs(60),
        )
        .as_nanos() as i64,
    );
    c.ring.wait_stability_min_duration = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["overrides_exporter", "ring", "wait_stability_min_duration"],
            "overrides-exporter.ring.wait-stability-min-duration",
            std::time::Duration::ZERO,
        )
        .as_nanos() as i64,
    );
    c.ring.wait_stability_max_duration = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["overrides_exporter", "ring", "wait_stability_max_duration"],
            "overrides-exporter.ring.wait-stability-max-duration",
            std::time::Duration::from_secs(300),
        )
        .as_nanos() as i64,
    );
    c.ring.auto_forget_unhealthy_periods = extra_i64(
        cfg,
        &["overrides_exporter", "ring", "auto_forget_unhealthy_periods"],
        "overrides-exporter.ring.auto-forget-unhealthy-periods",
        4,
    );
    c
}

pub(crate) fn init(
    cfg: &MimirConfig,
    limits: mimir_config::Overrides,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<OverridesExporterModule> {
    let config = build_config(cfg);
    config
        .validate()
        .map_err(|e| anyhow!("failed to instantiate overrides-exporter: {e}"))?;
    // Go: overrides-exporter receives the deployment's configured default limits
    // (t.Cfg.Limits), not a zero LimitsConfig.
    let default_limits = limits.defaults();
    let tenant_limits = Arc::new(OverridesTenantLimits {
        limits,
        runtime_config,
    });
    let exporter = Arc::new(
        OverridesExporter::new(
            config,
            default_limits,
            Some(tenant_limits),
            logger,
            Some(registry),
        )
        .map_err(|e| anyhow!("failed to instantiate overrides-exporter: {e}"))?,
    );
    registry
        .register(Box::new(exporter.as_ref().clone()))
        .map_err(|e| anyhow!("failed to register overrides-exporter: {e}"))?;
    let service: Arc<dyn mimir_common::services::Service> =
        Arc::new(exporter.as_ref().clone());
    Ok(OverridesExporterModule { exporter, service })
}

pub(crate) fn router(module: &OverridesExporterModule) -> Router {
    let exporter = Arc::clone(&module.exporter);
    let exporter_post = Arc::clone(&module.exporter);
    Router::new().route(
        "/overrides-exporter/ring",
        get(move |headers: HeaderMap, RawQuery(q): RawQuery| {
            let exporter = Arc::clone(&exporter);
            async move { exporter.ring_handler(&headers, q.as_deref()).await }
        })
        .post(move |req: Request| {
            let exporter = Arc::clone(&exporter_post);
            async move { exporter.ring_handler_post(req).await }
        }),
    )
}

#[allow(dead_code)]
pub(crate) fn index_links(module: &OverridesExporterModule) -> Vec<crate::http::IndexPageLink> {
    let _ = module;
    vec![crate::http::IndexPageLink {
        desc: "Ring status".to_string(),
        path: "overrides-exporter/ring".to_string(),
        dangerous: false,
    }]
}

pub(crate) struct OverridesTenantLimits {
    limits: mimir_config::Overrides,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
}

impl TenantLimits for OverridesTenantLimits {
    fn by_user_id(&self, user_id: &str) -> Option<Arc<mimir_config::LimitsConfig>> {
        Some(self.limits.for_tenant(user_id))
    }

    fn all_by_user_id(&self) -> std::collections::HashMap<String, Arc<mimir_config::LimitsConfig>> {
        let mut out = std::collections::HashMap::new();
        if let Some(mgr) = &self.runtime_config {
            let cfg = mgr.get_config();
            for (user, limits) in &cfg.overrides {
                if let Some(limits) = limits {
                    out.insert(user.clone(), Arc::clone(limits));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overrides_exporter_ring_forwards_consul_etcd_and_multi_subconfigs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mimir.yaml");
        std::fs::write(
            &path,
            "overrides_exporter:
  ring:
    enabled: true
    kvstore:
      store: consul
      prefix: oe/
      consul:
        host: consul.oe:8500
        acl_token: oe-tok
      etcd:
        endpoints: [oe-etcd:2379]
      multi:
        primary: consul
        secondary: etcd
",
        )
        .unwrap();
        let outcome = crate::cli::parse_cli_for_run(
            "mimir",
            &[
                format!("-config.file={}", path.display()),
                "-target=overrides-exporter".to_string(),
            ],
        );
        let cfg = outcome.config.expect("parse config");
        let oc = build_config(&cfg);
        let kv = &oc.ring.common.kvstore;
        assert!(oc.ring.enabled);
        assert_eq!(kv.store, "consul");
        assert_eq!(kv.prefix, "oe/");
        assert_eq!(kv.consul.host, "consul.oe:8500");
        assert_eq!(kv.consul.acl_token, "oe-tok");
        assert_eq!(kv.etcd.endpoints, vec!["oe-etcd:2379".to_string()]);
        assert_eq!(kv.multi.primary, "consul");
        assert_eq!(kv.multi.secondary, "etcd");
    }
}

