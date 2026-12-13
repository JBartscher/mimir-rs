//! Multi-tenant Prometheus rules manager.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/manager.go and
//! manager_metrics.go.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_config::LimitsConfig;
use mimir_proto::rulespb::{FormattedRuleGroup, RuleGroupDesc};
use mimir_tsdb::labels::ValidationScheme;
use parking_lot::RwLock;
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::engine::{GroupStateDesc, RuleGroup, RuleStateDesc};
use crate::mapper::RuleMapper;
use crate::model::{RuleGroupDescExt, RuleGroupListExt};
use crate::query::{RulePusher, RuleQueryStatsRecorder, RuleQueryable};

pub type RuleGroupsByUser = HashMap<String, Vec<RuleGroupDesc>>;

pub trait RulesLimits: Send + Sync {
    fn ruler_evaluation_delay(&self, _user: &str) -> Duration {
        Duration::ZERO
    }
    fn ruler_evaluation_consistency_max_delay(&self, _user: &str) -> Duration {
        Duration::ZERO
    }
    fn ruler_tenant_shard_size(&self, _user: &str) -> i64 {
        0
    }
    fn ruler_max_rule_groups_per_tenant(&self, _user: &str, _namespace: &str) -> i64 {
        0
    }
    fn ruler_max_rule_groups_per_tenant_by_namespace_configured(
        &self,
        _user: &str,
        _namespace: &str,
    ) -> bool {
        false
    }
    fn ruler_max_rules_per_rule_group(&self, _user: &str, _namespace: &str) -> i64 {
        0
    }
    fn ruler_recording_rules_evaluation_enabled(&self, _user: &str) -> bool {
        true
    }
    fn ruler_alerting_rules_evaluation_enabled(&self, _user: &str) -> bool {
        true
    }
    fn ruler_sync_rules_on_changes_enabled(&self, _user: &str) -> bool {
        true
    }
    fn ruler_protected_namespaces(&self, _user: &str) -> Vec<String> {
        Vec::new()
    }
    fn ruler_max_independent_rule_evaluation_concurrency_per_tenant(&self, _user: &str) -> i64 {
        0
    }
    fn ruler_min_rule_evaluation_interval(&self, _user: &str) -> Duration {
        Duration::ZERO
    }
    fn ruler_max_rule_evaluation_results(&self, _user: &str) -> i64 {
        0
    }
    fn name_validation_scheme(&self, _user: &str) -> ValidationScheme {
        ValidationScheme::Utf8
    }
}

#[derive(Clone, Debug, Default)]
pub struct ConfigLimits {
    pub defaults: LimitsConfig,
    pub tenants: HashMap<String, LimitsConfig>,
}

impl ConfigLimits {
    fn for_user(&self, user: &str) -> &LimitsConfig {
        self.tenants.get(user).unwrap_or(&self.defaults)
    }
}

impl RulesLimits for ConfigLimits {
    fn ruler_evaluation_delay(&self, user: &str) -> Duration {
        Duration::from_nanos(self.for_user(user).ruler_evaluation_delay_duration.0.max(0) as u64)
    }
    fn ruler_evaluation_consistency_max_delay(&self, user: &str) -> Duration {
        Duration::from_nanos(
            self.for_user(user)
                .ruler_evaluation_consistency_max_delay
                .0
                .max(0) as u64,
        )
    }
    fn ruler_tenant_shard_size(&self, user: &str) -> i64 {
        self.for_user(user).ruler_tenant_shard_size
    }
    fn ruler_max_rule_groups_per_tenant(&self, user: &str, namespace: &str) -> i64 {
        let limits = self.for_user(user);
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
        self.for_user(user)
            .ruler_max_rule_groups_per_tenant_by_namespace
            .contains_key(namespace)
    }
    fn ruler_max_rules_per_rule_group(&self, user: &str, namespace: &str) -> i64 {
        let limits = self.for_user(user);
        limits
            .ruler_max_rules_per_rule_group_by_namespace
            .get(namespace)
            .copied()
            .unwrap_or(limits.ruler_max_rules_per_rule_group)
    }
    fn ruler_recording_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.for_user(user).ruler_recording_rules_evaluation_enabled
    }
    fn ruler_alerting_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.for_user(user).ruler_alerting_rules_evaluation_enabled
    }
    fn ruler_sync_rules_on_changes_enabled(&self, user: &str) -> bool {
        self.for_user(user).ruler_sync_rules_on_changes_enabled
    }
    fn ruler_protected_namespaces(&self, user: &str) -> Vec<String> {
        self.for_user(user).ruler_protected_namespaces.0.clone()
    }
    fn ruler_max_independent_rule_evaluation_concurrency_per_tenant(&self, user: &str) -> i64 {
        self.for_user(user)
            .ruler_max_independent_rule_evaluation_concurrency_per_tenant
    }
    fn ruler_min_rule_evaluation_interval(&self, user: &str) -> Duration {
        Duration::from_nanos(
            self.for_user(user)
                .ruler_min_rule_evaluation_interval
                .0
                .max(0) as u64,
        )
    }
    fn ruler_max_rule_evaluation_results(&self, user: &str) -> i64 {
        self.for_user(user).ruler_max_rule_evaluation_results
    }
    fn name_validation_scheme(&self, user: &str) -> ValidationScheme {
        match self.for_user(user).name_validation_scheme {
            mimir_config::NameValidationScheme::Legacy => ValidationScheme::Legacy,
            _ => ValidationScheme::Utf8,
        }
    }
}

/// Series of a removed group, to be marked stale once `due_ms` passes
/// (Prometheus waits two group intervals before cleanupStaleSeries).
#[derive(Clone, Debug)]
pub struct PendingStaleSeries {
    pub due_ms: i64,
    pub query_offset: Duration,
    pub series: Vec<mimir_tsdb::labels::Labels>,
}

pub struct TenantManager {
    pub user: String,
    pub groups: Vec<RuleGroup>,
    pub last_reload_successful: bool,
    pub last_reload_successful_timestamp: Option<Instant>,
    pub config_updates_total: u64,
    pub running: bool,
    pub task: Option<JoinHandle<()>>,
    pub pending_stale: Vec<PendingStaleSeries>,
}

impl TenantManager {
    fn new(user: String) -> Self {
        Self {
            user,
            groups: Vec::new(),
            last_reload_successful: true,
            last_reload_successful_timestamp: None,
            config_updates_total: 0,
            running: false,
            task: None,
            pending_stale: Vec::new(),
        }
    }
}

pub struct ManagerMetrics {
    pub users: RwLock<HashMap<String, Arc<prometheus::Registry>>>,
    pub managers_total: prometheus::Gauge,
    pub last_reload_successful: prometheus::GaugeVec,
    pub last_reload_successful_timestamp: prometheus::GaugeVec,
    pub config_updates_total: prometheus::CounterVec,
}

impl ManagerMetrics {
    pub fn new(registry: Option<&prometheus::Registry>) -> Self {
        let metrics = Self {
            users: RwLock::new(HashMap::new()),
            managers_total: make_gauge(
                "cortex_ruler_managers_total",
                "Total number of managers registered and running in the ruler",
            ),
            last_reload_successful: make_gauge_vec(
                "cortex_ruler_config_last_reload_successful",
                "Boolean set to 1 whenever the last configuration reload attempt was successful.",
            ),
            last_reload_successful_timestamp: make_gauge_vec(
                "cortex_ruler_config_last_reload_successful_seconds",
                "Timestamp of the last successful configuration reload.",
            ),
            config_updates_total: make_counter_vec(
                "cortex_ruler_config_updates_total",
                "Total number of config updates triggered by a user",
            ),
        };
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(metrics.managers_total.clone()));
            let _ = registry.register(Box::new(metrics.last_reload_successful.clone()));
            let _ = registry.register(Box::new(metrics.last_reload_successful_timestamp.clone()));
            let _ = registry.register(Box::new(metrics.config_updates_total.clone()));
        }
        metrics
    }

    pub fn add_user_registry(&self, user: &str, registry: Arc<prometheus::Registry>) {
        self.users.write().insert(user.to_string(), registry);
    }

    pub fn remove_user_registry(&self, user: &str) {
        self.users.write().remove(user);
    }

    pub fn gather_per_user(&self) -> Vec<(String, Vec<prometheus::proto::MetricFamily>)> {
        self.users
            .read()
            .iter()
            .map(|(user, registry)| (user.clone(), registry.gather()))
            .collect()
    }
}

fn abort_on_invalid_metric<T>(value: Result<T, prometheus::Error>) -> T {
    match value {
        Ok(value) => value,
        Err(_) => std::process::abort(),
    }
}

fn make_gauge(name: &str, help: &str) -> prometheus::Gauge {
    abort_on_invalid_metric(prometheus::Gauge::new(name, help))
}

fn make_gauge_vec(name: &str, help: &str) -> prometheus::GaugeVec {
    abort_on_invalid_metric(prometheus::GaugeVec::new(
        prometheus::Opts::new(name, help),
        &["user"],
    ))
}

fn make_counter_vec(name: &str, help: &str) -> prometheus::CounterVec {
    abort_on_invalid_metric(prometheus::CounterVec::new(
        prometheus::Opts::new(name, help),
        &["user"],
    ))
}

pub struct DefaultMultiTenantManager {
    pub cfg: Config,
    pub limits: Arc<dyn RulesLimits>,
    pub mapper: RuleMapper,
    pub queryable: Arc<dyn RuleQueryable>,
    pub pusher: Option<Arc<dyn RulePusher>>,
    pub query_stats: Arc<dyn RuleQueryStatsRecorder>,
    pub eval_metrics: Option<crate::query::RuleEvalMetrics>,
    pub user_managers: RwLock<HashMap<String, TenantManager>>,
    pub notifiers: RwLock<HashSet<String>>,
    pub alert_notifier: RwLock<Option<Arc<dyn crate::notifier::AlertNotifier>>>,
    pub manager_metrics: ManagerMetrics,
    pub running: RwLock<bool>,
    pub evaluation_interval: Duration,
    pub outage_tolerance: Duration,
    pub for_grace_period: Duration,
    pub resend_delay: Duration,
    pub external_url: String,
    pub evaluator_enabled: bool,
    pub group_generation: std::sync::atomic::AtomicU64,
}

impl DefaultMultiTenantManager {
    pub fn new(
        cfg: Config,
        limits: Arc<dyn RulesLimits>,
        queryable: Arc<dyn RuleQueryable>,
        pusher: Option<Arc<dyn RulePusher>>,
        query_stats: Arc<dyn RuleQueryStatsRecorder>,
        registry: Option<&prometheus::Registry>,
    ) -> Self {
        let cfg_write_enabled = cfg.rule_evaluation_write_enabled;
        Self {
            mapper: RuleMapper::new(cfg.rule_path.clone()),
            evaluation_interval: cfg.evaluation_interval,
            outage_tolerance: cfg.outage_tolerance,
            for_grace_period: cfg.for_grace_period,
            resend_delay: cfg.resend_delay,
            external_url: cfg.external_url.clone(),
            cfg,
            limits,
            queryable,
            pusher: if cfg_write_enabled { pusher } else { None },
            query_stats,
            eval_metrics: registry.map(|registry| crate::query::RuleEvalMetrics::new(Some(registry))),
            user_managers: RwLock::new(HashMap::new()),
            notifiers: RwLock::new(HashSet::new()),
            alert_notifier: RwLock::new(None),
            manager_metrics: ManagerMetrics::new(registry),
            running: RwLock::new(false),
            evaluator_enabled: true,
            group_generation: std::sync::atomic::AtomicU64::new(1),
        }
    }

    pub fn set_notifier(&self, notifier: Option<Arc<dyn crate::notifier::AlertNotifier>>) {
        *self.alert_notifier.write() = notifier;
    }

    pub fn stop_user_manager(&self, user: &str) {
        let removed = {
            let mut managers = self.user_managers.write();
            let removed = managers.remove(user);
            self.manager_metrics
                .managers_total
                .set(managers.len() as f64);
            removed
        };
        self.finish_stop_user_manager(user, removed);
    }

    pub fn sync_full_rule_groups(&self, rule_groups: &RuleGroupsByUser) {
        let _ = self.try_sync_full_rule_groups(rule_groups);
    }

    pub fn try_sync_full_rule_groups(
        &self,
        rule_groups: &RuleGroupsByUser,
    ) -> Result<(), String> {
        let mut cloned = rule_groups.clone();
        if !self.cfg.tenant_federation.enabled {
            remove_federated_rule_groups(&mut cloned);
        }
        let (filtered, _empty) = filter_rule_groups_by_not_empty_users(&cloned);
        let sync_res = self.sync_rules_to_manager(&filtered);
        let removed_managers: Vec<(String, TenantManager)> = {
            let mut managers = self.user_managers.write();
            let users_to_remove: Vec<String> = managers
                .keys()
                .filter(|user| !filtered.contains_key(*user))
                .cloned()
                .collect();
            let mut removed = Vec::with_capacity(users_to_remove.len());
            for user in users_to_remove {
                if let Some(manager) = managers.remove(&user) {
                    removed.push((user, manager));
                }
            }
            self.manager_metrics
                .managers_total
                .set(managers.len() as f64);
            removed
        };
        for (user, manager) in removed_managers {
            self.finish_stop_user_manager(&user, Some(manager));
        }
        sync_res
    }

    pub fn sync_partial_rule_groups(&self, rule_groups: &RuleGroupsByUser) {
        let _ = self.try_sync_partial_rule_groups(rule_groups);
    }

    pub fn try_sync_partial_rule_groups(
        &self,
        rule_groups: &RuleGroupsByUser,
    ) -> Result<(), String> {
        let mut cloned = rule_groups.clone();
        if !self.cfg.tenant_federation.enabled {
            remove_federated_rule_groups(&mut cloned);
        }
        let (filtered, removed) = filter_rule_groups_by_not_empty_users(&cloned);
        let sync_res = self.sync_rules_to_manager(&filtered);
        let removed_managers: Vec<(String, Option<TenantManager>)> = {
            let mut managers = self.user_managers.write();
            let mut out = Vec::with_capacity(removed.len());
            for user in removed {
                let manager = managers.remove(&user);
                out.push((user, manager));
            }
            self.manager_metrics
                .managers_total
                .set(managers.len() as f64);
            out
        };
        for (user, manager) in removed_managers {
            self.finish_stop_user_manager(&user, manager);
        }
        sync_res
    }

    fn sync_rules_to_manager(&self, rule_groups: &RuleGroupsByUser) -> Result<(), String> {
        let mut users: Vec<&String> = rule_groups.keys().collect();
        users.sort();
        let mut errors = Vec::new();
        for user in users {
            let groups = &rule_groups[user];
            if let Err(err) = self.sync_rules_for_user(user, groups) {
                errors.push(err);
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    fn new_group(&self, user: &str, desc: &RuleGroupDesc) -> RuleGroup {
        let file = self.mapper.file_for(user, &desc.namespace);
        let mut group = RuleGroup::from_desc(desc, file, false);
        group.default_query_offset = self.limits.ruler_evaluation_delay(user);
        group.outage_tolerance = self.outage_tolerance;
        group.for_grace_period = self.for_grace_period;
        group.generation = self
            .group_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        group
    }

    /// Manager.Update: unchanged groups keep running with their state,
    /// changed groups copy state from the group they replace, and removed
    /// groups have their series marked stale after two intervals.
    fn update_groups(&self, manager: &mut TenantManager, user: &str, groups: &[RuleGroupDesc]) {
        let mut old: HashMap<String, RuleGroup> = std::mem::take(&mut manager.groups)
            .into_iter()
            .map(|g| (g.key(), g))
            .collect();
        let mut new_groups = Vec::with_capacity(groups.len());
        for desc in groups {
            let mut group = self.new_group(user, desc);
            match old.remove(&group.key()) {
                Some(old_group) if old_group.equals(&group) => new_groups.push(old_group),
                Some(old_group) => {
                    group.copy_state(&old_group);
                    new_groups.push(group);
                }
                None => new_groups.push(group),
            }
        }
        let now_ms = current_unix_millis();
        for (_, removed) in old {
            let series = removed.series_to_mark_stale();
            if series.is_empty() {
                continue;
            }
            let interval = removed.effective_interval(self.evaluation_interval);
            manager.pending_stale.push(PendingStaleSeries {
                due_ms: now_ms + 2 * interval.as_millis() as i64,
                query_offset: removed.effective_query_offset(),
                series,
            });
        }
        manager.groups = new_groups;
    }

    fn sync_rules_for_user(&self, user: &str, groups: &[RuleGroupDesc]) -> Result<(), String> {
        let formatted: Vec<FormattedRuleGroup> =
            groups.iter().map(FormattedRuleGroup::from_proto).collect();
        match self.mapper.map_rules(user, &formatted) {
            Ok((updated, _files)) => {
                let mut managers = self.user_managers.write();
                let manager = managers
                    .entry(user.to_string())
                    .or_insert_with(|| TenantManager::new(user.to_string()));
                let default_offset = self.limits.ruler_evaluation_delay(user);
                for group in &mut manager.groups {
                    group.default_query_offset = default_offset;
                }
                if !updated && manager.config_updates_total > 0 {
                    return Ok(());
                }
                self.update_groups(manager, user, groups);
                manager.last_reload_successful = true;
                manager.last_reload_successful_timestamp = Some(Instant::now());
                manager.config_updates_total += 1;
                self.manager_metrics
                    .last_reload_successful
                    .with_label_values(&[user])
                    .set(1.0);
                self.manager_metrics
                    .last_reload_successful_timestamp
                    .with_label_values(&[user])
                    .set(current_unix_seconds());
                self.manager_metrics
                    .config_updates_total
                    .with_label_values(&[user])
                    .inc();
                Ok(())
            }
            Err(error) => {
                let mut managers = self.user_managers.write();
                let manager = managers
                    .entry(user.to_string())
                    .or_insert_with(|| TenantManager::new(user.to_string()));
                manager.last_reload_successful = false;
                self.manager_metrics
                    .last_reload_successful
                    .with_label_values(&[user])
                    .set(0.0);
                tracing::error!(%error, user, "unable to map rule files");
                Err(format!("unable to map rule files for user {user}: {error}"))
            }
        }
    }

    fn finish_stop_user_manager(&self, user: &str, manager: Option<TenantManager>) {
        if let Some(manager) = manager {
            if let Some(task) = manager.task {
                task.abort();
            }
        }
        if let Some(notifier) = self.alert_notifier.read().clone() {
            notifier.remove_tenant(user);
        }
        self.notifiers.write().remove(user);
        self.mapper.cleanup_user(user);
        let _ = self
            .manager_metrics
            .last_reload_successful
            .remove_label_values(&[user]);
        let _ = self
            .manager_metrics
            .last_reload_successful_timestamp
            .remove_label_values(&[user]);
        let _ = self
            .manager_metrics
            .config_updates_total
            .remove_label_values(&[user]);
        self.manager_metrics.manager_metrics_remove(user);
    }

    pub fn start(&self) {
        let mut running = self.running.write();
        if *running {
            return;
        }
        *running = true;
        drop(running);
        let mut managers = self.user_managers.write();
        for manager in managers.values_mut() {
            manager.running = true;
        }
    }

    pub fn stop(&self) {
        *self.running.write() = false;
        let removed_managers: Vec<(String, TenantManager)> = {
            let mut managers = self.user_managers.write();
            let drained: Vec<(String, TenantManager)> = managers.drain().collect();
            self.manager_metrics.managers_total.set(0.0);
            drained
        };
        for (user, manager) in removed_managers {
            self.finish_stop_user_manager(&user, Some(manager));
        }
        self.mapper.cleanup();
        self.notifiers.write().clear();
    }

    pub fn get_rules(&self, user: &str) -> Vec<RuleGroup> {
        let managers = self.user_managers.read();
        let Some(manager) = managers.get(user) else {
            return Vec::new();
        };
        let mut groups: Vec<RuleGroup> = manager
            .groups
            .iter()
            .map(|group| {
                let mut snap = group.snapshot();
                let effective_interval = group.effective_interval(self.evaluation_interval);
                snap.interval = effective_interval;
                snap.desc.interval = mimir_proto::well_known::GoDuration(
                    effective_interval.as_nanos() as i64,
                );
                if snap.desc.user.is_empty() {
                    snap.desc.user = user.to_string();
                }
                snap.desc.rules = snap
                    .state_desc()
                    .rules
                    .into_iter()
                    .filter_map(|r| r.rule)
                    .collect();
                snap
            })
            .collect();
        groups.sort_by(|a, b| (&a.file, &a.name).cmp(&(&b.file, &b.name)));
        groups
    }

    pub fn validate_rule_group(
        &self,
        user: &str,
        group: &FormattedRuleGroup,
        federation_enabled: bool,
    ) -> Vec<String> {
        let proto = group.to_proto();
        let mut errors =
            proto.validation_errors(federation_enabled, self.limits.name_validation_scheme(user));
        if errors.is_empty() && group.rules.is_empty() {
            errors.push(format!(
                "invalid rules configuration: rule group '{}' has no rules",
                group.name
            ));
        }
        errors
    }

    /// Manager.RuleGroups order (file, then name) with each group's state.
    pub fn group_states(&self, user: &str) -> Vec<GroupStateDesc> {
        let managers = self.user_managers.read();
        let Some(manager) = managers.get(user) else {
            return Vec::new();
        };
        let mut groups: Vec<&RuleGroup> = manager.groups.iter().collect();
        groups.sort_by(|a, b| (&a.file, &a.name).cmp(&(&b.file, &b.name)));
        groups
            .into_iter()
            .map(|group| {
                let mut state = group.state_desc();
                let desc = RuleGroupDesc {
                    name: group.name.clone(),
                    namespace: group.namespace.clone(),
                    interval: mimir_proto::well_known::GoDuration(
                        group.effective_interval(self.evaluation_interval).as_nanos() as i64,
                    ),
                    rules: state.rules.iter().filter_map(|r| r.rule.clone()).collect(),
                    user: user.to_string(),
                    source_tenants: group.source_tenants.clone(),
                    labels: group.desc.labels.clone(),
                    limit: group.limit as i32,
                    query_offset: group.desc.query_offset,
                    evaluation_delay: group.desc.evaluation_delay,
                    align_evaluation_time_on_interval: group.align_evaluation_time_on_interval,
                    ..Default::default()
                };
                state.group = Some(desc);
                state
            })
            .collect()
    }

    pub fn rules_state_desc(&self, user: &str) -> Vec<RuleStateDesc> {
        let mut out = Vec::new();
        let managers = self.user_managers.read();
        if let Some(manager) = managers.get(user) {
            for group in &manager.groups {
                let states = group.state_desc();
                out.extend(states.rules);
            }
        }
        out
    }
}

trait ManagerMetricsRemoveExt {
    fn manager_metrics_remove(&self, user: &str);
}

impl ManagerMetricsRemoveExt for ManagerMetrics {
    fn manager_metrics_remove(&self, user: &str) {
        self.remove_user_registry(user);
    }
}

pub(crate) fn current_unix_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn current_unix_seconds() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub fn remove_federated_rule_groups(groups: &mut RuleGroupsByUser) {
    for groups in groups.values_mut() {
        groups.retain(|group| group.source_tenants.is_empty());
    }
}

pub fn filter_rule_groups_by_not_empty_users(
    groups: &RuleGroupsByUser,
) -> (RuleGroupsByUser, HashSet<String>) {
    let removed: HashSet<String> = groups
        .iter()
        .filter(|(_, groups)| groups.is_empty())
        .map(|(user, _)| user.clone())
        .collect();
    if removed.is_empty() {
        return (groups.clone(), removed);
    }
    let filtered = groups
        .iter()
        .filter(|(user, _)| !removed.contains(*user))
        .map(|(user, groups)| (user.clone(), groups.clone()))
        .collect();
    (filtered, removed)
}

pub fn filter_rule_groups_by_enabled(
    groups: &RuleGroupsByUser,
    limits: &dyn RulesLimits,
) -> RuleGroupsByUser {
    let mut filtered = RuleGroupsByUser::new();
    for (user, groups) in groups {
        let recording = limits.ruler_recording_rules_evaluation_enabled(user);
        let alerting = limits.ruler_alerting_rules_evaluation_enabled(user);
        if !recording && !alerting {
            continue;
        }
        if recording && alerting {
            filtered.insert(user.clone(), groups.clone());
            continue;
        }
        let mut user_groups = Vec::new();
        for group in groups {
            let mut group = group.clone();
            group.rules.retain(|rule| {
                (!rule.record.is_empty() && recording) || (!rule.alert.is_empty() && alerting)
            });
            if !group.rules.is_empty() {
                user_groups.push(group);
            }
        }
        filtered.insert(user.clone(), user_groups);
    }
    filtered
}

pub fn filter_rule_groups_by_not_missing(
    groups: &RuleGroupsByUser,
    missing: &[RuleGroupDesc],
) -> RuleGroupsByUser {
    if missing.is_empty() {
        return groups.clone();
    }
    let missing_keys: HashSet<String> = missing
        .iter()
        .map(|g| crate::rulestore::group_key(&g.user, &g.namespace, &g.name))
        .collect();
    let mut filtered = RuleGroupsByUser::new();
    for (user, groups) in groups {
        let kept: Vec<RuleGroupDesc> = groups
            .iter()
            .filter(|g| {
                !missing_keys.contains(&crate::rulestore::group_key(&g.user, &g.namespace, &g.name))
            })
            .cloned()
            .collect();
        if !kept.is_empty() {
            filtered.insert(user.clone(), kept);
        }
    }
    filtered
}

pub fn apply_rule_group_limits(
    groups: &RuleGroupsByUser,
    limits: &dyn RulesLimits,
    ruler_cfg: &Config,
) -> RuleGroupsByUser {
    let mut adjusted = groups.clone();
    for (user, groups) in &mut adjusted {
        let min_interval = limits.ruler_min_rule_evaluation_interval(user);
        let max_results = limits.ruler_max_rule_evaluation_results(user);
        for group in groups {
            if min_interval > Duration::ZERO {
                let group_interval = Duration::from_nanos(group.interval.0.max(0) as u64);
                if (group.interval.0 == 0 || group_interval < min_interval)
                    && (group_interval != Duration::ZERO
                        || min_interval > ruler_cfg.evaluation_interval)
                {
                    group.interval.0 = min_interval.as_nanos() as i64;
                }
            }
            if max_results > 0 && (group.limit == 0 || max_results < group.limit as i64) {
                group.limit = max_results as i32;
            }
        }
    }
    adjusted
}

pub fn token_for_group(group: &RuleGroupDesc) -> u32 {
    let mut hash: u32 = 2166136261;
    for byte in group
        .user
        .bytes()
        .chain(*b"/")
        .chain(group.namespace.bytes())
        .chain(*b"/")
        .chain(group.name.bytes())
    {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(16777619);
    }
    hash
}

pub fn formatted_rules(groups: &[RuleGroupDesc]) -> BTreeMap<String, Vec<FormattedRuleGroup>> {
    groups.to_vec().formatted_by_namespace()
}
