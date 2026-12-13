//! Ruler module (pkg/mimir/modules.go initRuler, pkg/api/api.go RegisterRuler).

#![allow(clippy::field_reassign_with_default, clippy::too_many_arguments)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use axum::body::Body;
use axum::extract::{Path as AxumPath, RawQuery, Request};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{any, get, post};
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::services::{BoxFuture, Service, ServiceContext, ServiceError};
use mimir_config::{MimirConfig, Overrides};
use mimir_distributor::distributor::Distributor;
use mimir_proto::rulespb::RuleGroupDesc;
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ruler::api::API;
use mimir_ruler::config::Config as RulerConfig;
use mimir_ruler::manager::{DefaultMultiTenantManager, RulesLimits};
use mimir_ruler::query::{DistributorRulePusher, RulePusher, RuleQueryable, RuleWrite, RuleWriteResponse};
use mimir_ruler::ring::RulerRing;
use mimir_ruler::ruler::Ruler;
use mimir_ruler::rulestore::{
    LocalClient, Options, RuleStore, RuleStoreError,
};
use mimir_storage::BucketClient;
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    extra_bool, extra_duration, extra_i64, extra_str, module_failure_listener, start_service,
    stop_service,
};

pub(crate) const MODULE_NAME: &str = "ruler";

pub(crate) struct RulerModule {
    pub ruler: Arc<Ruler>,
    pub store: Arc<dyn RuleStore>,
    pub api: Arc<API>,
    pub service: Arc<dyn Service>,
    pub ring: Option<Arc<RulerRing>>,
    pub extra_services: Vec<(String, Arc<dyn Service>)>,
    pub prometheus_http_prefix: String,
}

fn split_csv(value: String) -> Vec<String> {
    value
        .split(',')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}
fn extra_f64(cfg: &MimirConfig, path: &[&str], flag: &str, default: f64) -> Result<f64> {
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        return mimir_config::flags::go_parse_float(v)
            .map_err(|_| anyhow!("invalid value {v:?} for flag -{flag}: parse error"));
    }
    let mut cur = match cfg.extra_sections.get(path[0]) {
        Some(v) => v,
        None => return Ok(default),
    };
    for key in &path[1..] {
        cur = match cur.get(*key) {
            Some(v) => v,
            None => return Ok(default),
        };
    }
    cur.as_f64()
        .ok_or_else(|| anyhow!("{}: cannot unmarshal {cur:?} into float64", path.join(".")))
}

fn ruler_config(cfg: &MimirConfig, grpc_port: u16) -> Result<RulerConfig> {
    let mut c = RulerConfig::default();
    c.external_url = extra_str(cfg, &["ruler", "external_url"], "ruler.external.url", "");
    c.evaluation_interval = extra_duration(
        cfg,
        &["ruler", "evaluation_interval"],
        "ruler.evaluation-interval",
        Duration::from_secs(60),
    );
    c.poll_interval = extra_duration(
        cfg,
        &["ruler", "poll_interval"],
        "ruler.poll-interval",
        Duration::from_secs(600),
    );
    c.rule_path = extra_str(
        cfg,
        &["ruler", "rule_path"],
        "ruler.rule-path",
        "./data-ruler/",
    );
    c.alertmanager_refresh_interval = extra_duration(
        cfg,
        &["ruler", "alertmanager_refresh_interval"],
        "ruler.alertmanager-refresh-interval",
        Duration::from_secs(60),
    );
    c.notification_queue_capacity = extra_i64(
        cfg,
        &["ruler", "notification_queue_capacity"],
        "ruler.notification-queue-capacity",
        10_000,
    )
    .max(0) as usize;
    c.max_notification_batch_size = extra_i64(
        cfg,
        &["ruler", "max_notification_batch_size"],
        "ruler.max-notification-batch-size",
        256,
    )
    .max(0) as usize;
    c.notification_timeout = extra_duration(
        cfg,
        &["ruler", "notification_timeout"],
        "ruler.notification-timeout",
        Duration::from_secs(10),
    );
    c.outage_tolerance = extra_duration(
        cfg,
        &["ruler", "for_outage_tolerance"],
        "ruler.for-outage-tolerance",
        Duration::from_secs(3600),
    );
    c.for_grace_period = extra_duration(
        cfg,
        &["ruler", "for_grace_period"],
        "ruler.for-grace-period",
        Duration::from_secs(120),
    );
    c.resend_delay = extra_duration(
        cfg,
        &["ruler", "resend_delay"],
        "ruler.resend-delay",
        Duration::from_secs(300),
    );
    c.enable_api = extra_bool(cfg, &["ruler", "enable_api"], "ruler.enable-api", true);
    c.enabled_tenants = split_csv(extra_str(
        cfg,
        &["ruler", "enabled_tenants"],
        "ruler.enabled-tenants",
        "",
    ));
    c.disabled_tenants = split_csv(extra_str(
        cfg,
        &["ruler", "disabled_tenants"],
        "ruler.disabled-tenants",
        "",
    ));
    c.enable_query_stats = extra_bool(
        cfg,
        &["ruler", "query_stats_enabled"],
        "ruler.query-stats-enabled",
        false,
    );
    c.rule_evaluation_write_enabled = extra_bool(
        cfg,
        &["ruler", "rule_evaluation_write_enabled"],
        "ruler.rule-evaluation-write-enabled",
        true,
    );
    c.tenant_federation.enabled = extra_bool(
        cfg,
        &["ruler", "tenant_federation", "enabled"],
        "ruler.tenant-federation.enabled",
        false,
    );
    c.outbound_sync_queue_poll_interval = extra_duration(
        cfg,
        &["ruler", "outbound_sync_queue_poll_interval"],
        "ruler.outbound-sync-queue-poll-interval",
        Duration::from_secs(10),
    );
    c.inbound_sync_queue_poll_interval = extra_duration(
        cfg,
        &["ruler", "inbound_sync_queue_poll_interval"],
        "ruler.inbound-sync-queue-poll-interval",
        Duration::from_secs(10),
    );
    c.ring_change_debounce = extra_duration(
        cfg,
        &["ruler", "ring_change_debounce"],
        "ruler.ring-change-debounce",
        Duration::ZERO,
    );
    c.ring_change_max_debounce = extra_duration(
        cfg,
        &["ruler", "ring_change_max_debounce"],
        "ruler.ring-change-max-debounce",
        Duration::from_secs(15),
    );
    c.max_independent_rule_evaluation_concurrency = extra_i64(
        cfg,
        &["ruler", "max_independent_rule_evaluation_concurrency"],
        "ruler.max-independent-rule-evaluation-concurrency",
        0,
    );
    c.independent_rule_evaluation_concurrency_min_duration_percentage = extra_f64(
        cfg,
        &[
            "ruler",
            "independent_rule_evaluation_concurrency_min_duration_percentage",
        ],
        "ruler.independent-rule-evaluation-concurrency-min-duration-percentage",
        50.0,
    )?;
    c.ring.instance_id = extra_str(
        cfg,
        &["ruler", "ring", "instance_id"],
        "ruler.ring.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    c.ring.instance_addr = extra_str(
        cfg,
        &["ruler", "ring", "instance_addr"],
        "ruler.ring.instance-addr",
        "",
    );
    c.ring.instance_port = extra_i64(
        cfg,
        &["ruler", "ring", "instance_port"],
        "ruler.ring.instance-port",
        i64::from(grpc_port),
    )
    .clamp(0, u16::MAX as i64) as u16;
    c.ring.num_tokens = extra_i64(
        cfg,
        &["ruler", "ring", "num_tokens"],
        "ruler.ring.num-tokens",
        128,
    )
    .max(0) as usize;
    c.ring.auto_forget_unhealthy_periods = extra_i64(
        cfg,
        &["ruler", "ring", "auto_forget_unhealthy_periods"],
        "ruler.ring.auto-forget-unhealthy-periods",
        2,
    )
    .max(0) as usize;
    // ruler_ring.go toRingConfig: the ruler ring always uses RF=1.
    c.ring.replication_factor = 1;
    c.ring.heartbeat_period = extra_duration(
        cfg,
        &["ruler", "ring", "heartbeat_period"],
        "ruler.ring.heartbeat-period",
        Duration::from_secs(15),
    );
    c.ring.heartbeat_timeout = extra_duration(
        cfg,
        &["ruler", "ring", "heartbeat_timeout"],
        "ruler.ring.heartbeat-timeout",
        Duration::from_secs(60),
    );
    c.query_frontend.address = extra_str(
        cfg,
        &["ruler", "query_frontend", "address"],
        "ruler.query-frontend.address",
        "",
    );
    c.query_frontend.query_result_response_format = extra_str(
        cfg,
        &["ruler", "query_frontend", "query_result_response_format"],
        "ruler.query-frontend.query-result-response-format",
        "protobuf",
    );
    c.query_frontend.max_retries_rate = extra_f64(
        cfg,
        &["ruler", "query_frontend", "max_retries_rate"],
        "ruler.query-frontend.max-retries-rate",
        170.0,
    )?;
    c.query_frontend.enable_rule_detail_headers = extra_bool(
        cfg,
        &["ruler", "query_frontend", "enable_rule_detail_headers"],
        "ruler.query-frontend.enable-rule-detail-headers",
        false,
    );
    c.distributor.address = extra_str(
        cfg,
        &["ruler", "distributor", "address"],
        "ruler.distributor.address",
        "",
    );
    c.distributor.remote_timeout = extra_duration(
        cfg,
        &["ruler", "distributor", "remote_timeout"],
        "ruler.distributor.remote-timeout",
        Duration::from_secs(10),
    );
    c.distributor.max_send_msg_size = extra_i64(
        cfg,
        &["ruler", "distributor", "max_send_msg_size"],
        "ruler.distributor.max-send-msg-size",
        16 * 1024 * 1024,
    )
    .max(0) as usize;
    c.distributor.grpc_compression = extra_str(
        cfg,
        &["ruler", "distributor", "grpc_compression"],
        "ruler.distributor.grpc-compression",
        "",
    );
    Ok(c)
}

fn ruler_ring_store(
    cfg: &MimirConfig,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
) -> Result<Arc<dyn mimir_ring::kv::KvClient>> {
    let mut kv_cfg = mimir_config::ingester::KVStoreConfig {
        prefix: "rulers/".to_string(),
        ..Default::default()
    };
    let configured = cfg
        .extra_sections
        .get("ruler")
        .and_then(|ruler| ruler.get("ring"))
        .and_then(|ring| ring.get("kvstore"));
    if let Some(value) = configured {
        let mut parsed: mimir_config::ingester::KVStoreConfig =
            serde_yaml::from_value(value.clone())?;
        if value.get("prefix").is_none() {
            parsed.prefix = "rulers/".to_string();
        }
        kv_cfg = parsed;
    }
    mimir_ring::kv::build_kv_client_with_multi_config_provider(
        &kv_cfg,
        mimir_ring::ring::model::ring_desc_codec(),
        memberlist,
        mimir_ring::kv::registerer_with_kv_name(
            Some(&mimir_ring::kv::Registerer::new(registry).wrap_with_prefix("cortex_")),
            "ruler",
        )
        .as_ref(),
        runtime_config
            .as_ref()
            .map(mimir_ring::kv::multi::runtime_config_provider),
    )
    .map_err(|e| anyhow!("creating ruler ring KV client: {e}"))
}

fn has_explicit_ruler_storage(cfg: &MimirConfig) -> bool {
    cfg.extra_sections.contains_key("ruler_storage")
        || cfg
            .extra_cli_flag_value("ruler-storage.backend")
            .is_some()
        || cfg
            .extra_cli_flag_value("ruler-storage.filesystem.dir")
            .is_some()
        || cfg
            .extra_cli_flag_value("ruler-storage.local.directory")
            .is_some()
}

fn should_init_ruler_storage(cfg: &MimirConfig) -> bool {
    if cfg.is_module_explicitly_targeted("all") {
        has_explicit_ruler_storage(cfg)
    } else {
        true
    }
}

fn rule_store(cfg: &MimirConfig, registry: &Registry) -> Result<Arc<dyn RuleStore>> {
    let mut store_cfg = mimir_ruler::rulestore::Config::defaults();
    if let Some(value) = cfg.extra_sections.get("ruler_storage") {
        store_cfg = serde_yaml::from_value(value.clone())
            .map_err(|e| anyhow!("invalid ruler_storage config: {e}"))?;
    } else {
        store_cfg.bucket.backend_cfg.backend = extra_str(
            cfg,
            &["ruler_storage", "backend"],
            "ruler-storage.backend",
            "filesystem",
        );
        store_cfg.bucket.backend_cfg.filesystem.dir = extra_str(
            cfg,
            &["ruler_storage", "filesystem", "dir"],
            "ruler-storage.filesystem.dir",
            "ruler",
        );
        store_cfg.local.directory = extra_str(
            cfg,
            &["ruler_storage", "local", "directory"],
            "ruler-storage.local.directory",
            "",
        );
    }
    if store_cfg.bucket.backend_cfg.backend == mimir_ruler::rulestore::config::BACKEND_LOCAL {
        if store_cfg.local.directory.is_empty() {
            store_cfg.local.directory = ".".to_string();
        }
        let client = LocalClient::new(mimir_ruler::rulestore::local::LocalStoreConfig::new(store_cfg.local.directory))
            .map_err(|e| anyhow!("ruler storage: {e}"))?;
        return Ok(Arc::new(client));
    }
    store_cfg
        .validate()
        .map_err(|e| anyhow!("ruler storage: {e}"))?;
    let bucket = BucketClient::new_client(&store_cfg.bucket, "ruler", Some(registry))
        .map_err(|e| anyhow!("ruler storage bucket: {e}"))?;
    let store: Arc<dyn RuleStore> = Arc::new(BucketBackedRuleStore { bucket });
    Ok(store)
}

struct BucketBackedRuleStore {
    bucket: BucketClient,
}

impl BucketBackedRuleStore {
    fn object_key(user: &str, namespace: &str, group: &str) -> String {
        format!(
            "{}/{user}/{}",
            mimir_ruler::rulestore::bucketclient::RULES_PREFIX,
            mimir_ruler::rulestore::bucketclient::get_rule_group_object_key(namespace, group)
        )
    }

    fn namespace_prefix(user: &str, namespace: &str) -> String {
        format!(
            "{}/{user}/{}",
            mimir_ruler::rulestore::bucketclient::RULES_PREFIX,
            mimir_ruler::rulestore::bucketclient::get_namespace_prefix(namespace)
        )
    }

    fn user_prefix(user: &str) -> String {
        format!(
            "{}/{user}/",
            mimir_ruler::rulestore::bucketclient::RULES_PREFIX
        )
    }
}

#[async_trait::async_trait]
impl RuleStore for BucketBackedRuleStore {
    async fn list_all_users(&self, _opts: Options) -> Result<Vec<String>, RuleStoreError> {
        let prefix = format!(
            "{}/",
            mimir_ruler::rulestore::bucketclient::RULES_PREFIX
        );
        let keys = self
            .bucket
            .list_all(&prefix)
            .await
            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
        let mut users: Vec<String> = keys
            .iter()
            .filter_map(|key| key.strip_prefix(&prefix))
            .filter_map(|key| key.split('/').next())
            .map(str::to_string)
            .collect();
        users.sort();
        users.dedup();
        Ok(users)
    }

    async fn list_rule_groups_for_user_and_namespace(
        &self,
        user: &str,
        namespace: &str,
        _opts: Options,
    ) -> Result<Vec<RuleGroupDesc>, RuleStoreError> {
        let prefix = if namespace.is_empty() {
            Self::user_prefix(user)
        } else {
            Self::namespace_prefix(user, namespace)
        };
        let keys = self
            .bucket
            .list_all(&prefix)
            .await
            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
        let mut groups = Vec::new();
        let user_prefix = Self::user_prefix(user);
        for key in keys {
            let Some(rest) = key.strip_prefix(&user_prefix) else {
                continue;
            };
            let Ok((ns, name)) =
                mimir_ruler::rulestore::bucketclient::parse_rule_group_object_key(rest)
            else {
                continue;
            };
            groups.push(RuleGroupDesc {
                user: user.to_string(),
                namespace: ns,
                name,
                ..Default::default()
            });
        }
        Ok(groups)
    }

    async fn load_rule_groups(
        &self,
        groups: &mut HashMap<String, Vec<RuleGroupDesc>>,
        _opts: Options,
    ) -> Result<Vec<RuleGroupDesc>, RuleStoreError> {
        let mut missing = Vec::new();
        for groups in groups.values_mut() {
            for group in groups {
                let key = Self::object_key(&group.user, &group.namespace, &group.name);
                match self.bucket.download(&key).await {
                    Ok(bytes) => {
                        let decoded = <RuleGroupDesc as prost::Message>::decode(bytes)
                            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
                        if decoded.user != group.user
                            || decoded.namespace != group.namespace
                            || decoded.name != group.name
                        {
                            return Err(RuleStoreError::Other(
                                "mismatch between requested rule group and loaded rule group"
                                    .into(),
                            ));
                        }
                        *group = decoded;
                    }
                    Err(e) if e.is_not_found() => missing.push(group.clone()),
                    Err(e) => return Err(RuleStoreError::Other(e.to_string())),
                }
            }
        }
        Ok(missing)
    }

    async fn get_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &str,
        _opts: Options,
    ) -> Result<RuleGroupDesc, RuleStoreError> {
        let key = Self::object_key(user, namespace, group);
        let bytes = self
            .bucket
            .download(&key)
            .await
            .map_err(|e| match e {
                mimir_storage::bucket::BucketError::NotFound(_) => RuleStoreError::GroupNotFound,
                other => RuleStoreError::Other(other.to_string()),
            })?;
        <RuleGroupDesc as prost::Message>::decode(bytes)
            .map_err(|e| RuleStoreError::Other(e.to_string()))
    }

    async fn set_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &RuleGroupDesc,
    ) -> Result<(), RuleStoreError> {
        let key = Self::object_key(user, namespace, &group.name);
        self.bucket
            .upload(&key, prost::Message::encode_to_vec(group))
            .await
            .map_err(|e| RuleStoreError::Other(e.to_string()))
    }

    async fn delete_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &str,
    ) -> Result<(), RuleStoreError> {
        let key = Self::object_key(user, namespace, group);
        match self.bucket.delete(&key).await {
            Ok(()) => Ok(()),
            Err(e) if e.is_not_found() => Err(RuleStoreError::GroupNotFound),
            Err(e) => Err(RuleStoreError::Other(e.to_string())),
        }
    }

    async fn delete_namespace(&self, user: &str, namespace: &str) -> Result<(), RuleStoreError> {
        let groups = self
            .list_rule_groups_for_user_and_namespace(user, namespace, Options::default())
            .await?;
        if groups.is_empty() {
            return Err(RuleStoreError::NamespaceNotFound);
        }
        for group in groups {
            self.delete_rule_group(user, &group.namespace, &group.name)
                .await?;
        }
        Ok(())
    }
}

struct RulerLimits {
    overrides: Overrides,
}

impl RulesLimits for RulerLimits {
    fn ruler_evaluation_delay(&self, user: &str) -> Duration {
        self.overrides
            .for_tenant(user)
            .ruler_evaluation_delay_duration
            .as_std()
            .unwrap_or(Duration::ZERO)
    }
    fn ruler_evaluation_consistency_max_delay(&self, user: &str) -> Duration {
        self.overrides
            .for_tenant(user)
            .ruler_evaluation_consistency_max_delay
            .as_std()
            .unwrap_or(Duration::ZERO)
    }
    fn ruler_tenant_shard_size(&self, user: &str) -> i64 {
        self.overrides.for_tenant(user).ruler_tenant_shard_size
    }
    fn ruler_max_rule_groups_per_tenant(&self, user: &str, namespace: &str) -> i64 {
        let limits = self.overrides.for_tenant(user);
        limits
            .ruler_max_rule_groups_per_tenant_by_namespace
            .get(namespace)
            .copied()
            .unwrap_or(limits.ruler_max_rule_groups_per_tenant)
    }
    fn ruler_max_rule_groups_per_tenant_by_namespace_configured(
        &self,
        user: &str,
        namespace: &str,
    ) -> bool {
        self.overrides
            .for_tenant(user)
            .ruler_max_rule_groups_per_tenant_by_namespace
            .contains_key(namespace)
    }
    fn ruler_max_rules_per_rule_group(&self, user: &str, namespace: &str) -> i64 {
        let limits = self.overrides.for_tenant(user);
        limits
            .ruler_max_rules_per_rule_group_by_namespace
            .get(namespace)
            .copied()
            .unwrap_or(limits.ruler_max_rules_per_rule_group)
    }
    fn ruler_recording_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.overrides
            .for_tenant(user)
            .ruler_recording_rules_evaluation_enabled
    }
    fn ruler_alerting_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.overrides
            .for_tenant(user)
            .ruler_alerting_rules_evaluation_enabled
    }
    fn ruler_sync_rules_on_changes_enabled(&self, user: &str) -> bool {
        self.overrides
            .for_tenant(user)
            .ruler_sync_rules_on_changes_enabled
    }
    fn ruler_protected_namespaces(&self, user: &str) -> Vec<String> {
        self.overrides
            .for_tenant(user)
            .ruler_protected_namespaces
            .0
            .clone()
    }
    fn ruler_max_independent_rule_evaluation_concurrency_per_tenant(&self, user: &str) -> i64 {
        self.overrides
            .for_tenant(user)
            .ruler_max_independent_rule_evaluation_concurrency_per_tenant
    }
    fn ruler_min_rule_evaluation_interval(&self, user: &str) -> Duration {
        self.overrides
            .for_tenant(user)
            .ruler_min_rule_evaluation_interval
            .as_std()
            .unwrap_or(Duration::ZERO)
    }
    fn ruler_max_rule_evaluation_results(&self, user: &str) -> i64 {
        self.overrides
            .for_tenant(user)
            .ruler_max_rule_evaluation_results
    }
    fn name_validation_scheme(&self, user: &str) -> mimir_tsdb::labels::ValidationScheme {
        match self.overrides.for_tenant(user).name_validation_scheme {
            mimir_config::NameValidationScheme::Legacy => {
                mimir_tsdb::labels::ValidationScheme::Legacy
            }
            _ => mimir_tsdb::labels::ValidationScheme::Utf8,
        }
    }
}

struct RulerPusher {
    user: String,
    distributor: Arc<Distributor>,
}

#[async_trait::async_trait]
impl RulePusher for RulerPusher {
    async fn push(&self, write: RuleWrite) -> Result<RuleWriteResponse, String> {
        let tenant = crate::targets_querier::current_rule_tenant();
        let tenant = if tenant.is_empty() {
            self.user.clone()
        } else {
            tenant
        };
        let pusher = DistributorRulePusher::new(tenant.clone(), {
            let distributor = Arc::clone(&self.distributor);
            move |user, request| {
                let distributor = Arc::clone(&distributor);
                async move {
                    distributor
                        .push_request(&user, request)
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                }
            }
        });
        pusher.push(write).await
    }

    async fn push_for_tenant(&self, tenant: &str, write: RuleWrite) -> Result<RuleWriteResponse, String> {
        crate::targets_querier::in_rule_tenant(tenant.to_string(), self.push(write)).await
    }

    async fn push_for_tenant_classified(
        &self,
        tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, (String, bool)> {
        let client_error = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let pusher = DistributorRulePusher::new(tenant.to_string(), {
            let distributor = Arc::clone(&self.distributor);
            let client_error = Arc::clone(&client_error);
            move |user, request| {
                let distributor = Arc::clone(&distributor);
                let client_error = Arc::clone(&client_error);
                async move {
                    distributor.push_request(&user, request).await.map(|_| ()).map_err(|e| {
                        let status = mimir_distributor::push::to_http_status(&e);
                        client_error
                            .store((400..500).contains(&status), std::sync::atomic::Ordering::Relaxed);
                        e.to_string()
                    })
                }
            }
        });
        crate::targets_querier::in_rule_tenant(tenant.to_string(), pusher.push(write))
            .await
            .map_err(|err| (err, client_error.load(std::sync::atomic::Ordering::Relaxed)))
    }
}

fn alertmanager_client_config(
    cfg: mimir_config::limits::RulerAlertmanagerClientConfig,
) -> mimir_ruler::notifier::AlertmanagerClientConfig {
    mimir_ruler::notifier::AlertmanagerClientConfig {
        alertmanager_url: cfg.alertmanager_url,
        notifier: mimir_ruler::notifier::Config {
            tls_enabled: cfg.tls_enabled,
            tls: mimir_ruler::notifier::TlsClientConfig {
                cert_path: cfg.tls_cert_path,
                key_path: cfg.tls_key_path,
                ca_path: cfg.tls_ca_path,
                server_name: cfg.tls_server_name,
                insecure_skip_verify: cfg.tls_insecure_skip_verify,
            },
            basic_auth: mimir_ruler::notifier::BasicAuth {
                username: cfg.basic_auth_username,
                password: cfg.basic_auth_password,
            },
            oauth2: mimir_ruler::notifier::OAuth2Config {
                client_id: cfg.oauth2.client_id,
                client_secret: cfg.oauth2.client_secret,
                token_url: cfg.oauth2.token_url,
                ..Default::default()
            },
            proxy_url: cfg.proxy_url,
        },
    }
}

pub(crate) async fn init(
    cfg: &MimirConfig,
    overrides: Overrides,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    distributor: Option<Arc<Distributor>>,
    queryable: Option<Arc<dyn mimir_storage::lazyquery::Queryable>>,
    classic_engine: Option<Arc<mimir_promql::engine::Engine>>,
    streaming_engine: Option<Arc<mimir_streamingpromql::Engine>>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    grpc_port: u16,
) -> Result<Option<RulerModule>> {
    if !should_init_ruler_storage(cfg) {
        return Ok(None);
    }
    let rc = ruler_config(cfg, grpc_port)?;
    rc.validate(overrides.defaults().ruler_tenant_shard_size)
        .map_err(|e| anyhow!("ruler config: {e}"))?;
    let store = rule_store(cfg, registry)?;
    let limits = Arc::new(RulerLimits {
        overrides: overrides.clone(),
    });
    let queryable: Arc<dyn RuleQueryable> = if !rc.query_frontend.address.is_empty() {
        Arc::new(RemoteRuleQueryable::new(cfg, &rc.query_frontend)?)
    } else {
        match (queryable, classic_engine.as_ref(), streaming_engine.as_ref()) {
            (Some(queryable), Some(classic), Some(streaming)) => {
                crate::targets_querier::rule_queryable(
                    &crate::targets_querier::query_engine_name(cfg),
                    Arc::clone(classic),
                    Arc::clone(streaming),
                    queryable,
                    crate::targets_querier::fallback_enabled(cfg),
                )
            }
            _ => {
                return Err(anyhow!(
                    "ruler init: no query path: -ruler.query-frontend.address is empty and no local querier engine is available"
                ))
            }
        }
    };
    let pusher = if rc.rule_evaluation_write_enabled {
        distributor.as_ref().map(|distributor| {
            Arc::new(RulerPusher {
                user: String::new(),
                distributor: Arc::clone(distributor),
            }) as Arc<dyn RulePusher>
        })
    } else {
        None
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        rc.clone(),
        limits.clone(),
        queryable,
        pusher,
        Arc::new(mimir_ruler::query::NoopRuleQueryStats),
        Some(registry),
    ));
    let ruler = Arc::new(Ruler::new(rc.clone(), manager, store.clone(), limits.clone()));
    ruler.metrics.register(registry);
    let api = Arc::new(API::new(Arc::clone(&ruler), store.clone(), limits));
    let mut services: Vec<(String, Arc<dyn Service>)> = Vec::new();
    let mut ring: Option<Arc<RulerRing>> = None;
    if !rc.ring.instance_addr.is_empty() || !rc.ring.instance_id.is_empty() {
        let store = ruler_ring_store(
            cfg,
            memberlist.clone(),
            runtime_config.clone(),
            registry,
        )?;
        let mut rr = RulerRing::new(&rc.ring, Some(store), Some(registry))
            .await
            .map_err(|e| anyhow!("creating ruler ring: {e}"))?;
        if let Some(svc) = rr.lifecycler_service() {
            services.push(("ruler-lifecycler".to_string(), svc));
        }
        services.push(("ruler-ring".to_string(), rr.ring.clone().into_service()));
        let rr = Arc::new(rr);
        if let Some(lifecycler) = &rr.lifecycler {
            ruler.set_ring(mimir_ruler::ruler::RulerRingMembership {
                ring: Arc::clone(&rr),
                instance_id: lifecycler.instance_id().to_string(),
                instance_addr: lifecycler.instance_addr().to_string(),
            });
        }
        ruler.set_client_pool(Arc::new(
            mimir_ruler::ruler::GrpcRulerClientPool::with_request_duration(
                ruler.metrics.prom.client_request_duration.clone(),
            ),
        ));
        ring = Some(rr);
    }
    let _ = cfg;
    let _ = registry;
    let _ = logger;
    let notifier_overrides = overrides.clone();
    let notifier = mimir_ruler::notifier::AlertmanagerNotifier::new(
        mimir_ruler::notifier::NotifierOptions {
            queue_capacity: rc.notification_queue_capacity,
            max_batch_size: rc.max_notification_batch_size,
            timeout: rc.notification_timeout,
            refresh_interval: rc.alertmanager_refresh_interval,
            ..Default::default()
        },
        rc.external_url.clone(),
        Arc::new(move |user: &str| {
            alertmanager_client_config(notifier_overrides.ruler_alertmanager_client_config(user))
        }),
        Some(registry),
    )
    .map_err(|e| anyhow!("ruler notifier: {e}"))?;
    let service: Arc<dyn Service> = Arc::new(RulerServiceHandle {
        ruler: Arc::clone(&ruler),
        notifier: Arc::new(notifier),
        task: parking_lot::Mutex::new(None),
    });
    let prometheus_http_prefix = extra_str(
        cfg,
        &["api", "prometheus_http_prefix"],
        "http.prometheus-http-prefix",
        "/prometheus",
    );
    Ok(Some(RulerModule {
        ruler,
        store,
        api,
        service,
        ring,
        extra_services: services,
        prometheus_http_prefix,
    }))
}

use mimir_ruler::query_utils::remote_querier::{
    HttpRequest as RemoteHttpRequest, HttpResponse as RemoteHttpResponse, HttpRoundTripper,
    RemoteQuerier,
};
use mimir_ruler::config::QueryFrontendConfig;

const GRPC_CLIENT_MAX_RECV_MSG_SIZE: usize = 100 << 20;
const GRPC_CLIENT_MAX_SEND_MSG_SIZE: usize = 100 << 20;

enum FrontendTransport {
    Grpc(mimir_proto::httpgrpcpb::http_client::HttpClient<tonic::transport::Channel>),
    Http(reqwest::Client),
}

fn canonical_header_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    let mut upper = true;
    for c in key.chars() {
        if upper {
            out.extend(c.to_uppercase());
        } else {
            out.extend(c.to_lowercase());
        }
        upper = c == '-';
    }
    out
}

fn go_grpc_code_name(code: tonic::Code) -> String {
    match code {
        tonic::Code::Ok => "OK".to_string(),
        tonic::Code::Cancelled => "Canceled".to_string(),
        other => format!("{other:?}"),
    }
}

impl FrontendTransport {
    async fn round_trip(
        &self,
        tenant: &str,
        request: RemoteHttpRequest,
    ) -> Result<RemoteHttpResponse, String> {
        match self {
            FrontendTransport::Grpc(client) => {
                let headers = request
                    .headers
                    .iter()
                    .filter(|(k, _)| !k.eq_ignore_ascii_case("content-length"))
                    .map(|(k, v)| mimir_proto::httpgrpcpb::Header {
                        key: canonical_header_key(k),
                        values: vec![v.clone()],
                    })
                    .collect();
                let mut req = tonic::Request::new(mimir_proto::httpgrpcpb::HttpRequest {
                    method: request.method,
                    url: request.url,
                    headers,
                    body: request.body.into(),
                });
                let org = tonic::metadata::MetadataValue::try_from(tenant)
                    .map_err(|e| format!("invalid org id {tenant:?}: {e}"))?;
                req.metadata_mut().insert("x-scope-orgid", org);
                let resp = client.clone().handle(req).await.map_err(|status| {
                    format!(
                        "rpc error: code = {} desc = {}",
                        go_grpc_code_name(status.code()),
                        status.message()
                    )
                })?;
                let resp = resp.into_inner();
                let mut headers = BTreeMap::new();
                for h in resp.headers {
                    if let Some(v) = h.values.into_iter().next() {
                        headers.entry(canonical_header_key(&h.key)).or_insert(v);
                    }
                }
                Ok(RemoteHttpResponse {
                    status: u16::try_from(resp.code).unwrap_or(500),
                    headers,
                    body: resp.body.to_vec(),
                })
            }
            FrontendTransport::Http(client) => {
                let method = reqwest::Method::from_bytes(request.method.as_bytes())
                    .map_err(|e| e.to_string())?;
                let mut builder = client.request(method, &request.url);
                for (k, v) in &request.headers {
                    builder = builder.header(k.as_str(), v.as_str());
                }
                let resp = builder
                    .body(request.body)
                    .send()
                    .await
                    .map_err(|e| e.to_string())?;
                let status = resp.status().as_u16();
                let mut headers = BTreeMap::new();
                for (k, v) in resp.headers() {
                    headers
                        .entry(canonical_header_key(k.as_str()))
                        .or_insert_with(|| String::from_utf8_lossy(v.as_bytes()).into_owned());
                }
                let body = resp.bytes().await.map_err(|e| e.to_string())?.to_vec();
                Ok(RemoteHttpResponse {
                    status,
                    headers,
                    body,
                })
            }
        }
    }
}

struct FrontendRoundTripper {
    transport: Arc<FrontendTransport>,
    tenant: String,
    timeout: Duration,
    handle: tokio::runtime::Handle,
}

impl HttpRoundTripper for FrontendRoundTripper {
    fn round_trip(&self, request: RemoteHttpRequest) -> Result<RemoteHttpResponse, String> {
        let fut = self.transport.round_trip(&self.tenant, request);
        if self.timeout.is_zero() {
            return self.handle.block_on(fut);
        }
        self.handle.block_on(async {
            tokio::time::timeout(self.timeout, fut)
                .await
                .map_err(|_| "context deadline exceeded".to_string())?
        })
    }
}

/// `-ruler.query-frontend.address` evaluation path (pkg/ruler/remotequerier.go,
/// grpc_roundtripper.go, http_roundtripper.go; pkg/mimir/modules.go initRuler).
struct RemoteRuleQueryable {
    transport: Arc<FrontendTransport>,
    prometheus_http_url: String,
    timeout: Duration,
    max_retries_rate: f64,
    preferred_format: String,
}

impl RemoteRuleQueryable {
    fn new(cfg: &MimirConfig, qf: &QueryFrontendConfig) -> Result<Self> {
        if qf.enable_rule_detail_headers {
            return Err(anyhow!(
                "-ruler.query-frontend.enable-rule-detail-headers is not supported by this ruler"
            ));
        }
        let timeout = extra_duration(
            cfg,
            &["querier", "timeout"],
            "querier.timeout",
            Duration::from_secs(120),
        );
        let (transport, prometheus_http_url) =
            if qf.address.starts_with("http://") || qf.address.starts_with("https://") {
                let mut base = qf.address.clone();
                if reqwest::Url::parse(&base)
                    .map_err(|e| anyhow!("ruler query-frontend address: {e}"))?
                    .path()
                    .is_empty()
                {
                    base.push('/');
                }
                (FrontendTransport::Http(reqwest::Client::new()), base)
            } else {
                let target = qf.address.strip_prefix("dns:///").unwrap_or(&qf.address);
                let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{target}"))
                    .map_err(|e| anyhow!("ruler query-frontend address {:?}: {e}", qf.address))?;
                let client = mimir_proto::httpgrpcpb::http_client::HttpClient::new(
                    endpoint.connect_lazy(),
                )
                .max_decoding_message_size(GRPC_CLIENT_MAX_RECV_MSG_SIZE)
                .max_encoding_message_size(GRPC_CLIENT_MAX_SEND_MSG_SIZE);
                let prefix = extra_str(
                    cfg,
                    &["api", "prometheus_http_prefix"],
                    "http.prometheus-http-prefix",
                    "/prometheus",
                );
                (FrontendTransport::Grpc(client), prefix)
            };
        Ok(Self {
            transport: Arc::new(transport),
            prometheus_http_url,
            timeout,
            max_retries_rate: qf.max_retries_rate,
            preferred_format: qf.query_result_response_format.clone(),
        })
    }

    fn build_querier(&self, tenant: String) -> Result<RemoteQuerier<FrontendRoundTripper>, String> {
        if tenant.is_empty() {
            return Err("no org id".to_string());
        }
        let org = tenant.clone();
        Ok(RemoteQuerier::new(
            FrontendRoundTripper {
                transport: Arc::clone(&self.transport),
                tenant,
                timeout: self.timeout,
                handle: tokio::runtime::Handle::current(),
            },
            self.timeout,
            self.max_retries_rate,
            self.preferred_format.clone(),
            self.prometheus_http_url.clone(),
        )
        .with_middleware(Box::new(move |req: &mut RemoteHttpRequest| {
            req.headers.insert("X-Scope-OrgID".to_string(), org.clone());
            Ok(())
        })))
    }

    async fn query(
        &self,
        tenant: String,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        let querier = self.build_querier(tenant)?;
        let query = query.to_string();
        let samples = tokio::task::spawn_blocking(move || querier.query(&query, timestamp_ms))
            .await
            .map_err(|e| format!("remote rule query task failed: {e}"))??;
        Ok(mimir_ruler::query::QueryResult {
            samples,
            ..Default::default()
        })
    }
}

#[async_trait::async_trait]
impl RuleQueryable for RemoteRuleQueryable {
    async fn instant_query(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        self.query(crate::targets_querier::current_rule_tenant(), query, timestamp_ms)
            .await
    }

    async fn instant_query_for_tenant(
        &self,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        let query_tenant =
            crate::targets_querier::normalize_rule_query_tenant(tenant, source_tenants);
        self.query(query_tenant, query, timestamp_ms).await
    }

    async fn select_series(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        let tenant = crate::targets_querier::current_rule_tenant();
        self.select_series_for_tenant(&tenant, query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant(
        &self,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        let querier = self.build_querier(tenant.to_string())?;
        let delegate = mimir_ruler::query_utils::remote_querier::RemoteRuleQueryable {
            querier: Arc::new(querier),
        };
        delegate
            .select_series_for_tenant(tenant, query, timestamp_ms)
            .await
    }

    fn failed_query_reason(&self, err: &str) -> Option<&'static str> {
        if mimir_ruler::query_utils::remote_querier::error_status_code(err) / 100 == 4 {
            Some(mimir_ruler::query::FAILURE_REASON_CLIENT_ERROR)
        } else {
            Some(mimir_ruler::query::FAILURE_REASON_SERVER_ERROR)
        }
    }
}

struct RulerServiceHandle {
    ruler: Arc<Ruler>,
    notifier: Arc<mimir_ruler::notifier::AlertmanagerNotifier>,
    task: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl RulerServiceHandle {
    fn start_task(&self) -> tokio::task::JoinHandle<()> {
        self.ruler.start_evaluations(Some(Arc::new(mimir_ruler::notifier::SharedNotifier(
            Arc::clone(&self.notifier),
        ))));
        tokio::spawn(Arc::clone(&self.ruler).run_loop())
    }
}

impl Service for RulerServiceHandle {
    fn service_name(&self) -> String {
        "ruler".to_string()
    }
    fn start_async(
        &self,
        _parent: ServiceContext,
    ) -> BoxFuture<'_, Result<(), ServiceError>> {
        let ruler = Arc::clone(&self.ruler);
        Box::pin(async move {
            ruler.start();
            let lifecycle = ruler.ring_membership().and_then(|membership| {
                membership
                    .ring
                    .lifecycler
                    .clone()
                    .map(|lifecycler| (membership, lifecycler))
            });
            match lifecycle {
                Some((membership, lifecycler)) => {
                    use mimir_ring::ring::util::wait_instance_state;
                    use mimir_proto::ringpb::InstanceState;
                    let ctx = mimir_ring::ring::replication_set_tracker::RingContext::background();
                    let ring = membership.ring.ring.as_ref();
                    let id = membership.instance_id.as_str();
                    tracing::info!("waiting until ruler is JOINING in the ring");
                    wait_instance_state(&ctx, ring, id, InstanceState::Joining)
                        .await
                        .map_err(|err| ServiceError::failure(err.to_string()))?;
                    tracing::info!("ruler is JOINING in the ring");
                    ruler
                        .sync_rules(&[], mimir_ruler::ruler::RuleSyncReason::Initial, true)
                        .await
                        .map_err(|err| {
                            ServiceError::failure(format!("unable to do initial sync: {err}"))
                        })?;
                    lifecycler.change_state(InstanceState::Active).await.map_err(|err| {
                        ServiceError::failure(format!(
                            "switch instance to ACTIVE in the ring: {err}"
                        ))
                    })?;
                    tracing::info!("waiting until ruler is ACTIVE in the ring");
                    wait_instance_state(&ctx, ring, id, InstanceState::Active)
                        .await
                        .map_err(|err| ServiceError::failure(err.to_string()))?;
                    tracing::info!("ruler is ACTIVE in the ring");
                }
                None => {
                    if let Err(err) = ruler
                        .sync_rules(&[], mimir_ruler::ruler::RuleSyncReason::Initial, true)
                        .await
                    {
                        tracing::warn!(%err, "unable to do initial sync");
                    }
                }
            }
            let task = self.start_task();
            *self.task.lock() = Some(task);
            Ok(())
        })
    }
    fn await_running(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        Box::pin(async move { Ok(()) })
    }
    fn await_running_ctx(&self, _ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.await_running()
    }
    fn stop_async(&self) {
        if let Some(task) = self.task.lock().take() {
            task.abort();
        }
        self.ruler.stop();
    }
    fn await_terminated(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        Box::pin(async move { Ok(()) })
    }
    fn await_terminated_ctx(&self, _ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.await_terminated()
    }
    fn failure_case(&self) -> Option<ServiceError> {
        None
    }
    fn state(&self) -> mimir_common::services::State {
        if *self.ruler.running.lock() {
            mimir_common::services::State::Running
        } else {
            mimir_common::services::State::Terminated
        }
    }
    fn add_listener(
        &self,
        _listener: Arc<dyn mimir_common::services::Listener>,
    ) -> mimir_common::services::ListenerHandle {
        mimir_common::services::ListenerHandle::noop()
    }
}

fn is_ruler_subservice(name: &str) -> bool {
    matches!(name, "ruler-lifecycler" | "ruler-ring")
}

pub(crate) fn register_modules(module: &RulerModule, modules: &Arc<ModuleStates>) {
    modules.add(MODULE_NAME, {
        let service = Arc::clone(&module.service);
        Arc::new(move || service.state())
    });
    for (name, service) in &module.extra_services {
        if is_ruler_subservice(name) {
            continue;
        }
        let service = Arc::clone(service);
        modules.add(name, Arc::new(move || service.state()));
    }
}

pub(crate) async fn start(
    module: &RulerModule,
    logger: &dyn Logger,
    _modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    for (name, service) in &module.extra_services {
        start_service(logger, name, service).await?;
        module_failure_listener(service, name.clone(), module_failed_tx.clone());
    }
    start_service(logger, MODULE_NAME, &module.service).await?;
    module_failure_listener(&module.service, MODULE_NAME.to_string(), module_failed_tx.clone());
    Ok(())
}

pub(crate) async fn stop(module: &RulerModule, logger: &dyn Logger) {
    stop_service(logger, MODULE_NAME, &module.service).await;
    for (name, service) in module.extra_services.iter().rev() {
        stop_service(logger, name, service).await;
    }
}

pub(crate) fn router(module: &RulerModule, serve_buildinfo: bool) -> Router {
    let mut router = Router::new();
    if let Some(ring) = &module.ring {
        let ring = Arc::clone(ring);
        let ring_post = Arc::clone(&ring);
        router = router.route(
            "/ruler/ring",
            get(move |headers: HeaderMap, RawQuery(query): RawQuery| {
                let ring = Arc::clone(&ring);
                async move {
                    let access: Arc<dyn mimir_ring::ring::http::RingAccess> =
                        ring.ring.clone();
                    RingPageHandler::new(
                        access,
                        Duration::from_secs(60),
                        StatusPageConfig::default(),
                    )
                    .handle_get(&headers, query.as_deref())
                    .await
                }
            })
            .post(move |req: Request| {
                let ring = Arc::clone(&ring_post);
                async move {
                    let access: Arc<dyn mimir_ring::ring::http::RingAccess> =
                        ring.ring.clone();
                    RingPageHandler::new(
                        access,
                        Duration::from_secs(60),
                        StatusPageConfig::default(),
                    )
                    .handle_post(req)
                    .await
                }
            }),
        );
    }
    let normalized_prefix = normalize_http_prefix(&module.prometheus_http_prefix);
    let api = Arc::clone(&module.api);
    let api_rules = Arc::clone(&api);
    let api_alerts = Arc::clone(&api);
    router = router
        .route(
            &join_http_route(&normalized_prefix, "/api/v1/rules"),
            get(move |headers: HeaderMap, RawQuery(query): RawQuery| {
                let api = Arc::clone(&api_rules);
                async move {
                    let user = mimir_ruler::api::request_user(&headers).unwrap_or_default();
                    let query = mimir_ruler::api::query_map(query.as_deref());
                    api.prometheus_rules(&user, &query).await
                }
            }),
        )
        .route(
            &join_http_route(&normalized_prefix, "/api/v1/alerts"),
            get(move |headers: HeaderMap| {
                let api = Arc::clone(&api_alerts);
                async move {
                    let user = mimir_ruler::api::request_user(&headers).unwrap_or_default();
                    api.prometheus_alerts(&user).await
                }
            }),
        );
    if serve_buildinfo {
        router = router.route(
            &join_http_route(&normalized_prefix, "/api/v1/status/buildinfo"),
            get(|| async { crate::http::buildinfo_response(&MimirConfig::default()) }),
        );
    }
    if module.ruler.cfg.enable_api {
        let prefix_for_config = Arc::new(normalized_prefix.clone());
        for path in [
            join_http_route(&normalized_prefix, "/config/v1/rules"),
            join_http_route(&normalized_prefix, "/config/v1/rules/*path"),
        ] {
            let api = Arc::clone(&api);
            let prefix_for_config = Arc::clone(&prefix_for_config);
            router = router.route(
                &path,
                any(move |req: Request| {
                    let api = Arc::clone(&api);
                    let prefix_for_config = Arc::clone(&prefix_for_config);
                    async move { route_ruler_config(api, &prefix_for_config, req).await }
                }),
            );
        }
    }
    router
        .route(
            "/ruler/delete_tenant_config",
            post({
                let api = Arc::clone(&module.api);
                move |headers: HeaderMap| {
                    let api = Arc::clone(&api);
                    async move {
                        let user = mimir_ruler::api::request_user(&headers);
                        api.delete_tenant_configuration(user.as_deref()).await
                    }
                }
            }),
        )
        .route(
            "/ruler/rule_groups",
            get({
                let api = Arc::clone(&module.api);
                move || {
                    let api = Arc::clone(&api);
                    async move { api.list_all_rules().await }
                }
            }),
        )
        .route(
            "/ruler/tenants",
            get({
                let store = Arc::clone(&module.store);
                move || {
                    let store = Arc::clone(&store);
                    async move {
                        let users = store.list_all_users(Options::default()).await.unwrap_or_default();
                        let body = users.join("
");
                        let mut response = Response::new(Body::from(body));
                        *response.status_mut() = StatusCode::OK;
                        response
                    }
                }
            }),
        )
        .route(
            "/ruler/tenant/:tenant/rule_groups",
            get({
                let store = Arc::clone(&module.store);
                move |AxumPath(tenant): AxumPath<String>| {
                    let store = Arc::clone(&store);
                    async move {
                        let groups = store
                            .list_rule_groups_for_user_and_namespace(&tenant, "", Options::default())
                            .await
                            .unwrap_or_default();
                        let mut body = Vec::new();
                        for group in groups {
                            if let Ok(group) = store
                                .get_rule_group(&group.user, &group.namespace, &group.name, Options::default())
                                .await
                            {
                                let formatted = mimir_proto::rulespb::FormattedRuleGroup::from_proto(&group);
                                body.extend_from_slice(mimir_ruler::model::format_rule_group(&formatted).as_bytes());
                            }
                        }
                        let mut response = Response::new(Body::from(body));
                        *response.status_mut() = StatusCode::OK;
                        response
                    }
                }
            }),
        )
}

fn normalize_http_prefix(prefix: &str) -> String {
    let trimmed = prefix.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        String::new()
    } else if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

fn join_http_route(prefix: &str, suffix: &str) -> String {
    if prefix.is_empty() {
        suffix.to_string()
    } else {
        format!("{prefix}{suffix}")
    }
}

async fn route_ruler_config(
    api: Arc<API>,
    prometheus_http_prefix: &str,
    req: Request,
) -> Response {
    let (parts, body) = req.into_parts();
    let body = axum::body::to_bytes(body, usize::MAX)
        .await
        .unwrap_or_default();
    let body = String::from_utf8_lossy(&body).into_owned();
    let raw_path = parts.uri.path();
    let path = if !prometheus_http_prefix.is_empty() {
        raw_path
            .strip_prefix(prometheus_http_prefix)
            .filter(|rest| rest.starts_with('/'))
            .unwrap_or(raw_path)
    } else {
        raw_path
    };
    mimir_ruler::api::handle_request(api, &parts.method, path, &parts.headers, &body).await
}

pub(crate) struct RulerGrpc {
    pub ruler: Arc<Ruler>,
}

#[async_trait::async_trait]
impl mimir_proto::rulerpb::ruler_server::Ruler for RulerGrpc {
    async fn rules(
        &self,
        request: tonic::Request<mimir_proto::rulerpb::RulesRequest>,
    ) -> Result<tonic::Response<mimir_proto::rulerpb::RulesResponse>, tonic::Status> {
        let user = mimir_common::tenant::extract_org_id_from_grpc_metadata(request.metadata())
            .unwrap_or_default();
        match self.ruler.rules(&user, &request.into_inner()).await {
            Ok(response) => Ok(tonic::Response::new(response)),
            Err(error) => Err(tonic::Status::internal(error)),
        }
    }

    async fn sync_rules(
        &self,
        request: tonic::Request<mimir_proto::rulerpb::SyncRulesRequest>,
    ) -> Result<tonic::Response<mimir_proto::rulerpb::SyncRulesResponse>, tonic::Status> {
        let request = request.into_inner();
        Ok(tonic::Response::new(self.ruler.sync_rules_rpc(&request)))
    }
}

pub(crate) fn add_grpc_services(
    module: &RulerModule,
    routes: tonic::service::Routes,
) -> tonic::service::Routes {
    routes.add_service(
        mimir_proto::rulerpb::ruler_server::RulerServer::new(RulerGrpc {
            ruler: Arc::clone(&module.ruler),
        })
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_from_args(args: &[&str]) -> MimirConfig {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let outcome = crate::cli::parse_cli_for_run("mimir", &args);
        outcome.config.unwrap_or_else(|| panic!("{}", outcome.stderr))
    }

    fn cfg_from_yaml(yaml: &str) -> MimirConfig {
        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(yaml.as_bytes(), false).unwrap();
        cfg
    }

    #[test]
    fn ruler_config_uses_upstream_flag_names_and_defaults() {
        let rc = ruler_config(&MimirConfig::default(), 9095).unwrap();
        assert_eq!(rc.ring.heartbeat_period, Duration::from_secs(15));
        assert_eq!(rc.ring.replication_factor, 1);
        assert_eq!(rc.query_frontend.max_retries_rate, 170.0);
        assert_eq!(
            rc.independent_rule_evaluation_concurrency_min_duration_percentage,
            50.0
        );

        let cfg = cfg_from_args(&[
            "-ruler.external.url=http://ruler.example/",
            "-ruler.query-stats-enabled=true",
            "-ruler.for-outage-tolerance=2h",
            "-ruler.query-frontend.max-retries-rate=0.5",
            "-ruler.independent-rule-evaluation-concurrency-min-duration-percentage=12.5",
            "-ruler.rule-evaluation-write-enabled=false",
        ]);
        let rc = ruler_config(&cfg, 9095).unwrap();
        assert_eq!(rc.external_url, "http://ruler.example/");
        assert!(rc.enable_query_stats);
        assert_eq!(rc.outage_tolerance, Duration::from_secs(7200));
        assert_eq!(rc.query_frontend.max_retries_rate, 0.5);
        assert_eq!(
            rc.independent_rule_evaluation_concurrency_min_duration_percentage,
            12.5
        );
        assert!(!rc.rule_evaluation_write_enabled);

        let cfg = cfg_from_yaml(
            "ruler:\n  for_outage_tolerance: 3h\n  query_stats_enabled: true\n  query_frontend:\n    max_retries_rate: 1.5\n",
        );
        let rc = ruler_config(&cfg, 9095).unwrap();
        assert_eq!(rc.outage_tolerance, Duration::from_secs(3 * 3600));
        assert!(rc.enable_query_stats);
        assert_eq!(rc.query_frontend.max_retries_rate, 1.5);
    }

    #[test]
    fn ruler_ring_is_not_a_top_level_service() {
        assert!(is_ruler_subservice("ruler-ring"));
        assert!(is_ruler_subservice("ruler-lifecycler"));
        assert!(!is_ruler_subservice("store-queryable"));
    }

    #[test]
    fn ruler_rejects_rule_detail_headers_with_remote_querier() {
        let qf = QueryFrontendConfig {
            address: "query-frontend:9095".to_string(),
            enable_rule_detail_headers: true,
            ..Default::default()
        };
        let err = RemoteRuleQueryable::new(&MimirConfig::default(), &qf)
            .err()
            .unwrap();
        assert!(err.to_string().contains("enable-rule-detail-headers"));
    }

    type Captured = Arc<parking_lot::Mutex<Vec<(String, String, String)>>>;

    fn frontend_router(captured: Captured) -> Router {
        Router::new().route(
            "/prometheus/api/v1/query",
            post(move |headers: HeaderMap, body: String| {
                let captured = Arc::clone(&captured);
                async move {
                    let org = headers
                        .get("x-scope-orgid")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    let accept = headers
                        .get("accept")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    captured.lock().push((org, accept, body));
                    let mut resp = Response::new(Body::from(
                        r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up","job":"a"},"value":[1700000000,"1"]}]}}"#,
                    ));
                    resp.headers_mut().insert(
                        axum::http::header::CONTENT_TYPE,
                        "application/json".parse().unwrap(),
                    );
                    resp
                }
            }),
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ruler_remote_querier_over_http() {
        let captured: Captured = Default::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = frontend_router(Arc::clone(&captured));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let qf = QueryFrontendConfig {
            address: format!("http://{addr}/prometheus"),
            query_result_response_format: "json".to_string(),
            ..Default::default()
        };
        let q = RemoteRuleQueryable::new(&MimirConfig::default(), &qf).unwrap();
        let result = q
            .query("tenant-a".to_string(), "up", 1_700_000_000_000)
            .await
            .unwrap();
        assert_eq!(result.samples.len(), 1);
        assert_eq!(result.samples[0].value, 1.0);
        let captured = captured.lock().clone();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].0, "tenant-a");
        assert_eq!(captured[0].1, "application/json");
        assert!(captured[0].2.starts_with("query=up&time="), "{}", captured[0].2);

        assert_eq!(
            q.query(String::new(), "up", 0).await.unwrap_err(),
            "no org id"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ruler_remote_querier_over_httpgrpc() {
        let captured: Captured = Default::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let svc = mimir_proto::httpgrpcpb::http_server::HttpServer::new(
            crate::grpc::HttpGrpcBridge::new(frontend_router(Arc::clone(&captured))),
        );
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap()
        });

        let qf = QueryFrontendConfig {
            address: format!("dns:///{addr}"),
            query_result_response_format: "json".to_string(),
            ..Default::default()
        };
        let q = RemoteRuleQueryable::new(&MimirConfig::default(), &qf).unwrap();
        let result = q
            .query("tenant-b".to_string(), "up", 1_700_000_000_000)
            .await
            .unwrap();
        assert_eq!(result.samples.len(), 1);
        let captured = captured.lock().clone();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].0, "tenant-b");
    }

    // Regression test for Finding #2 (remote): RemoteRuleQueryable normalizes source_tenants and restores ALERTS_FOR_STATE.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remote_rule_queryable_source_tenants_and_select_series_for_tenant() {
        use prost::Message as _;

        let captured_query_orgs = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let captured_read_orgs = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let q_orgs = Arc::clone(&captured_query_orgs);
        let r_orgs = Arc::clone(&captured_read_orgs);

        let app = Router::new()
            .route(
                "/prometheus/api/v1/query",
                post(move |headers: HeaderMap| {
                    let q_orgs = Arc::clone(&q_orgs);
                    async move {
                        let org = headers
                            .get("X-Scope-OrgID")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        q_orgs.lock().push(org);
                        let body = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up","__tenant_id__":"tenant-a"},"value":[1700000000,"1"]}]}}"#;
                        axum::http::Response::builder()
                            .status(StatusCode::OK)
                            .header("Content-Type", "application/json")
                            .body(Body::from(body))
                            .unwrap()
                    }
                }),
            )
            .route(
                "/prometheus/api/v1/read",
                post(move |headers: HeaderMap| {
                    let r_orgs = Arc::clone(&r_orgs);
                    async move {
                        let org = headers
                            .get("X-Scope-OrgID")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        r_orgs.lock().push(org);
                        let resp = mimir_ruler::query_utils::remote_querier::prompb::ReadResponse {
                            results: vec![mimir_ruler::query_utils::remote_querier::prompb::QueryResult {
                                timeseries: vec![mimir_ruler::query_utils::remote_querier::prompb::TimeSeries {
                                    labels: vec![
                                        mimir_ruler::query_utils::remote_querier::prompb::Label {
                                            name: "__name__".to_string(),
                                            value: "ALERTS_FOR_STATE".to_string(),
                                        },
                                        mimir_ruler::query_utils::remote_querier::prompb::Label {
                                            name: "alertname".to_string(),
                                            value: "HighLoad".to_string(),
                                        },
                                    ],
                                    samples: vec![mimir_ruler::query_utils::remote_querier::prompb::Sample {
                                        value: 1_699_999_940.0,
                                        timestamp: 1_699_999_990_000,
                                    }],
                                }],
                            }],
                        };
                        let compressed = snap::raw::Encoder::new()
                            .compress_vec(&resp.encode_to_vec())
                            .unwrap();
                        axum::http::Response::builder()
                            .status(StatusCode::OK)
                            .header("Content-Type", "application/x-protobuf")
                            .header("Content-Encoding", "snappy")
                            .body(Body::from(compressed))
                            .unwrap()
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let qf = QueryFrontendConfig {
            address: format!("http://{addr}/prometheus"),
            query_result_response_format: "json".to_string(),
            ..Default::default()
        };
        let q = RemoteRuleQueryable::new(&MimirConfig::default(), &qf).unwrap();

        let eval = q
            .instant_query_for_tenant(
                "owner",
                &[
                    "tenant-b".to_string(),
                    "tenant-a".to_string(),
                    "tenant-a".to_string(),
                ],
                "up",
                1_700_000_000_000,
            )
            .await
            .unwrap();
        assert_eq!(eval.samples.len(), 1);
        assert_eq!(*captured_query_orgs.lock(), vec!["tenant-a|tenant-b".to_string()]);

        let restored = q
            .select_series_for_tenant(
                "owner",
                r#"ALERTS_FOR_STATE{alertname="HighLoad"}[5m]"#,
                1_700_000_000_000,
            )
            .await
            .unwrap();
        assert_eq!(restored.len(), 1);
        assert_eq!(restored[0].labels.get("alertname"), "HighLoad");
        assert_eq!(restored[0].samples, vec![(1_699_999_990_000, 1_699_999_940.0)]);
        assert_eq!(*captured_read_orgs.lock(), vec!["owner".to_string()]);

        srv.abort();
    }

    // Regression test for Finding #7: Axum 0.7 :tenant route and configured prometheus_http_prefix.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ruler_router_respects_prometheus_http_prefix_and_tenant_rule_groups_route() {
        use tower::ServiceExt as _;

        let dir = tempfile::tempdir().unwrap();
        let cfg = cfg_from_yaml(&format!(
            "api:
  prometheus_http_prefix: /prom
ruler:
  enable_api: true
  ring:
    instance_id: \"\"
    instance_addr: \"\"
    kvstore:
      store: inmemory
ruler_storage:
  backend: filesystem
  filesystem:
    dir: {}
",
            dir.path().display()
        ));
        let overrides = Overrides::new(mimir_config::LimitsConfig::default());
        let registry = Registry::new();
        let logger: Arc<dyn Logger> = Arc::new(NopTestLogger);

        let dummy_queryable: Arc<dyn mimir_storage::lazyquery::Queryable> = Arc::new(
            mimir_querier::error_translate_queryable::ErrorTranslateQueryable::new(Arc::new(
                EmptyTestQueryable,
            )),
        );
        let classic = Arc::new(mimir_promql::engine::Engine::new(
            mimir_promql::engine::EngineOpts::default(),
        ));
        let streaming = Arc::new(
            mimir_streamingpromql::Engine::new(
                mimir_streamingpromql::EngineOptions::default(),
                mimir_streamingpromql::QueryLimits::default(),
            )
            .unwrap(),
        );
        let module = init(
            &cfg,
            overrides,
            None,
            None,
            None,
            Some(dummy_queryable),
            Some(classic),
            Some(streaming),
            logger,
            &registry,
            9095,
        )
        .await
        .unwrap()
        .unwrap();

        module.ruler.start();
        let group_yaml = "name: grp1
rules:
  - record: job:up:sum
    expr: sum(up)
";
        let app = router(&module, true);

        // Create rule group under configured /prom prefix.
        let create_req = Request::builder()
            .method("POST")
            .uri("/prom/config/v1/rules/ns1")
            .header("X-Scope-OrgID", "tenant-a")
            .body(Body::from(group_yaml))
            .unwrap();
        let create_resp = app.clone().oneshot(create_req).await.unwrap();
        assert_eq!(create_resp.status(), StatusCode::ACCEPTED);

        // /prom/api/v1/rules, /prom/api/v1/alerts, /prom/api/v1/status/buildinfo, /prom/config/v1/rules all resolve.
        for (uri, org) in [
            ("/prom/api/v1/rules", Some("tenant-a")),
            ("/prom/api/v1/alerts", Some("tenant-a")),
            ("/prom/api/v1/status/buildinfo", None),
            ("/prom/config/v1/rules", Some("tenant-a")),
        ] {
            let mut req = Request::builder().method("GET").uri(uri);
            if let Some(o) = org {
                req = req.header("X-Scope-OrgID", o);
            }
            let resp = app.clone().oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "uri={uri}");
        }

        // Old hardcoded /prometheus prefix must NOT be registered when /prom is configured.
        let old_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/prometheus/api/v1/rules")
                    .header("X-Scope-OrgID", "tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(old_resp.status(), StatusCode::NOT_FOUND);

        // Axum 0.7 :tenant path parameter must match /ruler/tenant/tenant-a/rule_groups (not 404).
        let tenant_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ruler/tenant/tenant-a/rule_groups")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tenant_resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(tenant_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("grp1"), "expected grp1 in response: {text}");
    }

    struct NopTestLogger;
    impl Logger for NopTestLogger {
        fn log(&self, _level: mimir_common::logging::LogLevel, _kvs: &[(&str, &str)]) {}
    }

    struct EmptyTestQueryable;
    struct EmptyTestQuerier;
    impl mimir_storage::lazyquery::Queryable for EmptyTestQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, String> {
            Ok(Box::new(EmptyTestQuerier))
        }
    }
    impl mimir_storage::lazyquery::Querier for EmptyTestQuerier {
        fn select(
            &self,
            _ctx: &mimir_storage::lazyquery::Context,
            _sort: bool,
            _hints: Option<&mimir_storage::lazyquery::SelectHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Box<dyn mimir_storage::series::SeriesSet> {
            Box::new(mimir_storage::series::ConcreteSeriesSet::from_sorted_series(
                Vec::new(),
            ))
        }
        fn label_values(
            &self,
            _ctx: &mimir_storage::lazyquery::Context,
            _name: &str,
            _hints: Option<&mimir_storage::lazyquery::LabelHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<(Vec<String>, mimir_storage::series::Annotations), String> {
            Ok((Vec::new(), mimir_storage::series::Annotations::new()))
        }
        fn label_names(
            &self,
            _ctx: &mimir_storage::lazyquery::Context,
            _hints: Option<&mimir_storage::lazyquery::LabelHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<(Vec<String>, mimir_storage::series::Annotations), String> {
            Ok((Vec::new(), mimir_storage::series::Annotations::new()))
        }
        fn close(&self) -> Result<(), String> {
            Ok(())
        }
    }
}
