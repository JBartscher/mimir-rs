//! Per-tenant and global rule-evaluation concurrency control.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rule_concurrency.go.

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use prometheus::{CounterVec, GaugeVec, Opts};

pub const DEFAULT_THRESHOLD_RULE_CONCURRENCY: f64 = 50.0;

pub trait ConcurrencyLimits: Send + Sync {
    fn max_independent_rule_evaluation_concurrency(&self, tenant: &str) -> i64;
}

impl<T: crate::manager::RulesLimits + ?Sized> ConcurrencyLimits for T {
    fn max_independent_rule_evaluation_concurrency(&self, tenant: &str) -> i64 {
        self.ruler_max_independent_rule_evaluation_concurrency_per_tenant(tenant)
    }
}

pub struct DynamicSemaphore {
    max_concurrency: Arc<dyn Fn() -> i64 + Send + Sync>,
    state: Mutex<i64>,
}

impl DynamicSemaphore {
    pub fn new<F>(max_concurrency: F) -> Self
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        Self {
            max_concurrency: Arc::new(max_concurrency),
            state: Mutex::new(0),
        }
    }

    pub fn try_acquire(&self) -> bool {
        let max_tokens = (self.max_concurrency)();
        let mut acquired = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if *acquired < max_tokens {
            *acquired += 1;
            true
        } else {
            false
        }
    }

    pub fn release(&self) -> bool {
        let mut acquired = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if *acquired > 0 {
            *acquired -= 1;
            true
        } else {
            false
        }
    }

    pub fn acquired(&self) -> i64 {
        *self.state.lock().unwrap_or_else(|err| err.into_inner())
    }
}

impl std::fmt::Debug for DynamicSemaphore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicSemaphore")
            .field("acquired", &self.acquired())
            .finish()
    }
}

struct WeightedSemaphore {
    state: Mutex<i64>,
    available: Condvar,
}

impl WeightedSemaphore {
    fn new(max: i64) -> Self {
        Self {
            state: Mutex::new(max.max(0)),
            available: Condvar::new(),
        }
    }

    fn try_acquire(&self, n: i64) -> bool {
        let mut available = self.state.lock().unwrap_or_else(|err| err.into_inner());
        if *available >= n {
            *available -= n;
            true
        } else {
            false
        }
    }

    fn release(&self, n: i64) {
        let mut available = self.state.lock().unwrap_or_else(|err| err.into_inner());
        *available += n;
        drop(available);
        self.available.notify_all();
    }
}

#[derive(Clone)]
pub struct MultiTenantConcurrencyControllerMetrics {
    pub slots_in_use: GaugeVec,
    pub attempts_started_total: CounterVec,
    pub attempts_incomplete_total: CounterVec,
    pub attempts_completed_total: CounterVec,
}

impl MultiTenantConcurrencyControllerMetrics {
    pub fn new(registry: &prometheus::Registry) -> Self {
        let metrics = Self {
            slots_in_use: make_gauge_vec(
                "cortex_ruler_independent_rule_evaluation_concurrency_slots_in_use",
                "Current number of concurrency slots currently in use across all tenants",
            ),
            attempts_started_total: make_counter_vec(
                "cortex_ruler_independent_rule_evaluation_concurrency_attempts_started_total",
                "Total number of started attempts to acquire concurrency slots across all tenants",
            ),
            attempts_incomplete_total: make_counter_vec(
                "cortex_ruler_independent_rule_evaluation_concurrency_attempts_incomplete_total",
                "Total number of incomplete attempts to acquire concurrency slots across all tenants",
            ),
            attempts_completed_total: make_counter_vec(
                "cortex_ruler_independent_rule_evaluation_concurrency_attempts_completed_total",
                "Total number of concurrency slots we're done using across all tenants",
            ),
        };
        let _ = registry.register(Box::new(metrics.slots_in_use.clone()));
        let _ = registry.register(Box::new(metrics.attempts_started_total.clone()));
        let _ = registry.register(Box::new(metrics.attempts_incomplete_total.clone()));
        let _ = registry.register(Box::new(metrics.attempts_completed_total.clone()));
        metrics
    }
}

fn make_gauge_vec(name: &str, help: &str) -> GaugeVec {
    GaugeVec::new(Opts::new(name, help), &["user"]).unwrap_or_else(|_| std::process::abort())
}

fn make_counter_vec(name: &str, help: &str) -> CounterVec {
    CounterVec::new(Opts::new(name, help), &["user"]).unwrap_or_else(|_| std::process::abort())
}

pub trait RuleConcurrencyController: Send + Sync {
    fn allow(&self, group: &RuleGroupInfo, rule_index: usize) -> bool;
    fn done(&self);
    fn split_group_into_batches(&self, group: &RuleGroupInfo) -> Option<Vec<Vec<usize>>>;
}

pub struct MultiTenantConcurrencyController {
    threshold_rule_concurrency: f64,
    metrics: Option<MultiTenantConcurrencyControllerMetrics>,
    limits: Arc<dyn ConcurrencyLimits>,
    global: Arc<WeightedSemaphore>,
}

impl MultiTenantConcurrencyController {
    pub fn new(
        max_global_concurrency: i64,
        threshold_rule_concurrency: f64,
        limits: Arc<dyn ConcurrencyLimits>,
    ) -> Self {
        Self {
            threshold_rule_concurrency,
            metrics: None,
            limits,
            global: Arc::new(WeightedSemaphore::new(max_global_concurrency)),
        }
    }

    pub fn with_registry(
        max_global_concurrency: i64,
        threshold_rule_concurrency: f64,
        registry: &prometheus::Registry,
        limits: Arc<dyn ConcurrencyLimits>,
    ) -> Self {
        Self {
            threshold_rule_concurrency,
            metrics: Some(MultiTenantConcurrencyControllerMetrics::new(registry)),
            limits,
            global: Arc::new(WeightedSemaphore::new(max_global_concurrency)),
        }
    }

    pub fn new_tenant_controller(&self, tenant_id: &str) -> TenantConcurrencyController {
        let labels = [tenant_id];
        TenantConcurrencyController {
            tenant_id: tenant_id.to_string(),
            threshold_rule_concurrency: self.threshold_rule_concurrency,
            slots_in_use: self
                .metrics
                .as_ref()
                .map(|m| m.slots_in_use.with_label_values(&labels)),
            attempts_started_total: self
                .metrics
                .as_ref()
                .map(|m| m.attempts_started_total.with_label_values(&labels)),
            attempts_incomplete_total: self
                .metrics
                .as_ref()
                .map(|m| m.attempts_incomplete_total.with_label_values(&labels)),
            attempts_completed_total: self
                .metrics
                .as_ref()
                .map(|m| m.attempts_completed_total.with_label_values(&labels)),
            global_concurrency: Arc::clone(&self.global),
            tenant_concurrency: Arc::new(DynamicSemaphore::new({
                let limits = Arc::clone(&self.limits);
                let tenant_id = tenant_id.to_string();
                move || limits.max_independent_rule_evaluation_concurrency(&tenant_id)
            })),
        }
    }
}

pub struct TenantConcurrencyController {
    pub tenant_id: String,
    pub threshold_rule_concurrency: f64,
    slots_in_use: Option<prometheus::Gauge>,
    attempts_started_total: Option<prometheus::Counter>,
    attempts_incomplete_total: Option<prometheus::Counter>,
    attempts_completed_total: Option<prometheus::Counter>,
    global_concurrency: Arc<WeightedSemaphore>,
    tenant_concurrency: Arc<DynamicSemaphore>,
}

impl TenantConcurrencyController {
    pub fn acquired_tenant_slots(&self) -> i64 {
        self.tenant_concurrency.acquired()
    }

    pub fn is_group_at_risk(&self, group: &RuleGroupInfo) -> bool {
        let runtime_threshold =
            group.interval.as_secs_f64() * self.threshold_rule_concurrency / 100.0;
        if group.evaluation_time.as_secs_f64() >= runtime_threshold {
            return true;
        }
        group.rule_evaluation_time_sum.as_secs_f64() >= runtime_threshold
    }
}

impl RuleConcurrencyController for TenantConcurrencyController {
    fn allow(&self, _group: &RuleGroupInfo, _rule_index: usize) -> bool {
        if let Some(counter) = &self.attempts_started_total {
            counter.inc();
        }
        if !self.global_concurrency.try_acquire(1) {
            if let Some(counter) = &self.attempts_incomplete_total {
                counter.inc();
            }
            return false;
        }
        if let Some(gauge) = &self.slots_in_use {
            gauge.inc();
        }

        if self.tenant_concurrency.try_acquire() {
            return true;
        }

        self.global_concurrency.release(1);
        if let Some(gauge) = &self.slots_in_use {
            gauge.dec();
        }
        if let Some(counter) = &self.attempts_incomplete_total {
            counter.inc();
        }
        false
    }

    fn done(&self) {
        self.global_concurrency.release(1);
        if let Some(gauge) = &self.slots_in_use {
            gauge.dec();
        }
        if let Some(counter) = &self.attempts_completed_total {
            counter.inc();
        }
        self.tenant_concurrency.release();
    }

    fn split_group_into_batches(&self, group: &RuleGroupInfo) -> Option<Vec<Vec<usize>>> {
        if !self.is_group_at_risk(group) {
            return None;
        }
        split_group_into_batches(group)
    }
}

#[derive(Clone, Debug)]
pub struct RuleNode {
    pub dependencies: Vec<usize>,
    pub dependents: Vec<usize>,
    pub dependencies_computed: bool,
}

impl RuleNode {
    pub fn independent() -> Self {
        Self {
            dependencies: Vec::new(),
            dependents: Vec::new(),
            dependencies_computed: true,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct RuleGroupInfo {
    pub name: String,
    pub interval: Duration,
    pub evaluation_time: Duration,
    pub rule_evaluation_time_sum: Duration,
    pub rules: Vec<RuleNode>,
}

impl RuleGroupInfo {
    pub fn from_dependencies(
        interval: Duration,
        evaluation_time: Duration,
        rule_evaluation_time_sum: Duration,
        dependencies: Vec<Option<Vec<usize>>>,
    ) -> Self {
        let mut rules: Vec<RuleNode> = dependencies
            .iter()
            .map(|deps| RuleNode {
                dependencies: deps.clone().unwrap_or_default(),
                dependents: Vec::new(),
                dependencies_computed: deps.is_some(),
            })
            .collect();
        for rule in &mut rules {
            rule.dependencies.sort_unstable();
            rule.dependencies.dedup();
        }
        for idx in 0..rules.len() {
            for dependency in rules[idx].dependencies.clone() {
                if dependency == idx || dependency >= rules.len() {
                    continue;
                }
                if !rules[dependency].dependents.contains(&idx) {
                    rules[dependency].dependents.push(idx);
                }
            }
        }
        Self {
            name: String::new(),
            interval,
            evaluation_time,
            rule_evaluation_time_sum,
            rules,
        }
    }
}

pub fn split_group_into_batches(group: &RuleGroupInfo) -> Option<Vec<Vec<usize>>> {
    let mut remaining: Vec<usize> = Vec::new();
    let mut first_batch = Vec::new();
    let mut unevaluated: Vec<Vec<usize>> = vec![Vec::new(); group.rules.len()];

    for (idx, rule) in group.rules.iter().enumerate() {
        if !rule.dependencies_computed {
            return None;
        }
        for dependency in &rule.dependencies {
            if *dependency == idx || *dependency >= group.rules.len() {
                continue;
            }
            if !unevaluated[idx].contains(dependency) {
                unevaluated[idx].push(*dependency);
            }
        }
        if unevaluated[idx].is_empty() {
            first_batch.push(idx);
        } else {
            remaining.push(idx);
        }
    }

    if first_batch.is_empty() {
        return None;
    }

    let mut batches = vec![first_batch];
    while !remaining.is_empty() {
        let previous_batch = batches.last().cloned().unwrap_or_default();
        for rule_index in previous_batch {
            for dependent in &group.rules[rule_index].dependents {
                if let Some(dependencies) = unevaluated.get_mut(*dependent) {
                    dependencies.retain(|dependency| *dependency != rule_index);
                }
            }
        }

        let mut batch = Vec::new();
        let mut still_remaining = Vec::new();
        for rule_index in remaining {
            if unevaluated[rule_index].is_empty() {
                batch.push(rule_index);
            } else {
                still_remaining.push(rule_index);
            }
        }
        if batch.is_empty() {
            return None;
        }
        remaining = still_remaining;
        batches.push(batch);
    }
    Some(batches)
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NoopTenantConcurrencyController;

impl RuleConcurrencyController for NoopTenantConcurrencyController {
    fn allow(&self, _group: &RuleGroupInfo, _rule_index: usize) -> bool {
        false
    }

    fn done(&self) {}

    fn split_group_into_batches(&self, _group: &RuleGroupInfo) -> Option<Vec<Vec<usize>>> {
        None
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NoopMultiTenantConcurrencyController;

impl NoopMultiTenantConcurrencyController {
    pub fn new_tenant_controller(&self, _tenant_id: &str) -> NoopTenantConcurrencyController {
        NoopTenantConcurrencyController
    }
}

impl ConcurrencyLimits for NoopMultiTenantConcurrencyController {
    fn max_independent_rule_evaluation_concurrency(&self, _tenant: &str) -> i64 {
        0
    }
}
