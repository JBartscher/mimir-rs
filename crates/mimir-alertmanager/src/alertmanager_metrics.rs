//! Per-tenant Alertmanager metric aggregation.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanager_metrics.go
//! and the dskit `metrics.TenantRegistries` helpers it relies on.

use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;
use prometheus::core::{Collector, Desc};
use prometheus::proto;
use prometheus::{Registry, TextEncoder};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    Counter,
    Gauge,
    Summary,
    Histogram,
}

/// The dskit `MetricFamiliesPerTenant.Send*` helper used for a family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Aggregation {
    SumCounters,
    SumGauges,
    SumSummaries,
    SumHistograms,
    SumCountersWithLabels,
    CountersPerTenant { skip_zero: bool },
    GaugesPerTenant { skip_zero: bool },
    MaxGaugesPerTenant,
}

#[derive(Debug, Clone)]
pub struct MetricDesc {
    pub name: &'static str,
    pub help: &'static str,
    pub labels: &'static [&'static str],
    pub kind: MetricKind,
    pub aggregation: Aggregation,
}

impl MetricDesc {
    pub const fn new(
        name: &'static str,
        help: &'static str,
        labels: &'static [&'static str],
        kind: MetricKind,
        aggregation: Aggregation,
    ) -> Self {
        Self {
            name,
            help,
            labels,
            kind,
            aggregation,
        }
    }

    fn source(&self) -> &str {
        self.name.strip_prefix("cortex_").unwrap_or(self.name)
    }

    fn extra_labels(&self) -> Vec<&'static str> {
        self.labels
            .iter()
            .copied()
            .filter(|label| *label != "user")
            .collect()
    }

    fn desc(&self) -> Option<Desc> {
        Desc::new(
            self.name.to_string(),
            self.help.to_string(),
            self.labels.iter().map(|s| (*s).to_string()).collect(),
            Default::default(),
        )
        .ok()
    }
}

macro_rules! metric_descs {
    ($($name:ident: $metric:literal, $help:literal, [$($label:literal),*], $kind:ident, $agg:expr;)*) => {
        $(pub const $name: MetricDesc = MetricDesc::new($metric, $help, &[$($label),*], MetricKind::$kind, $agg);)*
        pub const ALL_DESCS: &[MetricDesc] = &[$($name),*];
    };
}

use Aggregation::*;

const SKIP: bool = true;

metric_descs! {
    ALERTS_RECEIVED: "cortex_alertmanager_alerts_received_total", "The total number of received alerts.", ["user"], Counter, CountersPerTenant { skip_zero: SKIP };
    ALERTS_INVALID: "cortex_alertmanager_alerts_invalid_total", "The total number of received alerts that were invalid.", ["user"], Counter, CountersPerTenant { skip_zero: SKIP };
    NUM_NOTIFICATIONS: "cortex_alertmanager_notifications_total", "The total number of attempted notifications.", ["user", "integration"], Counter, CountersPerTenant { skip_zero: SKIP };
    NUM_FAILED_NOTIFICATIONS: "cortex_alertmanager_notifications_failed_total", "The total number of failed notifications.", ["user", "integration", "reason"], Counter, CountersPerTenant { skip_zero: SKIP };
    NUM_NOTIFICATION_REQUESTS_TOTAL: "cortex_alertmanager_notification_requests_total", "The total number of attempted notification requests.", ["user", "integration"], Counter, CountersPerTenant { skip_zero: SKIP };
    NUM_NOTIFICATION_REQUESTS_FAILED_TOTAL: "cortex_alertmanager_notification_requests_failed_total", "The total number of failed notification requests.", ["user", "integration"], Counter, CountersPerTenant { skip_zero: SKIP };
    NUM_NOTIFICATION_SUPPRESSED_TOTAL: "cortex_alertmanager_notifications_suppressed_total", "The total number of notifications suppressed for being silenced, inhibited, outside of active time intervals or within muted time intervals.", ["user", "reason"], Counter, CountersPerTenant { skip_zero: SKIP };
    NOTIFICATION_LATENCY_SECONDS: "cortex_alertmanager_notification_latency_seconds", "The latency of notifications in seconds.", [], Histogram, SumHistograms;
    MARKER_ALERTS: "cortex_alertmanager_alerts", "How many alerts by state.", ["user", "state"], Gauge, GaugesPerTenant { skip_zero: SKIP };
    NFLOG_GC_DURATION: "cortex_alertmanager_nflog_gc_duration_seconds", "Duration of the last notification log garbage collection cycle.", [], Summary, SumSummaries;
    NFLOG_SNAPSHOT_DURATION: "cortex_alertmanager_nflog_snapshot_duration_seconds", "Duration of the last notification log snapshot.", [], Summary, SumSummaries;
    NFLOG_SNAPSHOT_SIZE: "cortex_alertmanager_nflog_snapshot_size_bytes", "Size of the last notification log snapshot in bytes.", [], Gauge, SumGauges;
    NFLOG_MAINTENANCE_TOTAL: "cortex_alertmanager_nflog_maintenance_total", "How many maintenances were executed for the notification log.", [], Counter, SumCounters;
    NFLOG_MAINTENANCE_ERRORS_TOTAL: "cortex_alertmanager_nflog_maintenance_errors_total", "How many maintenances were executed for the notification log that failed.", [], Counter, SumCounters;
    NFLOG_QUERIES_TOTAL: "cortex_alertmanager_nflog_queries_total", "Number of notification log queries were received.", [], Counter, SumCounters;
    NFLOG_QUERY_ERRORS_TOTAL: "cortex_alertmanager_nflog_query_errors_total", "Number notification log received queries that failed.", [], Counter, SumCounters;
    NFLOG_QUERY_DURATION: "cortex_alertmanager_nflog_query_duration_seconds", "Duration of notification log query evaluation.", [], Histogram, SumHistograms;
    NFLOG_PROPAGATED_MESSAGES_TOTAL: "cortex_alertmanager_nflog_gossip_messages_propagated_total", "Number of received gossip messages that have been further gossiped.", [], Counter, SumCounters;
    SILENCES_GC_DURATION: "cortex_alertmanager_silences_gc_duration_seconds", "Duration of the last silence garbage collection cycle.", [], Summary, SumSummaries;
    SILENCES_MAINTENANCE_TOTAL: "cortex_alertmanager_silences_maintenance_total", "How many maintenances were executed for silences.", [], Counter, SumCounters;
    SILENCES_MAINTENANCE_ERRORS_TOTAL: "cortex_alertmanager_silences_maintenance_errors_total", "How many maintenances were executed for silences that failed.", [], Counter, SumCounters;
    SILENCES_SNAPSHOT_DURATION: "cortex_alertmanager_silences_snapshot_duration_seconds", "Duration of the last silence snapshot.", [], Summary, SumSummaries;
    SILENCES_SNAPSHOT_SIZE: "cortex_alertmanager_silences_snapshot_size_bytes", "Size of the last silence snapshot in bytes.", [], Gauge, SumGauges;
    SILENCES_QUERIES_TOTAL: "cortex_alertmanager_silences_queries_total", "How many silence queries were received.", [], Counter, SumCounters;
    SILENCES_QUERY_ERRORS_TOTAL: "cortex_alertmanager_silences_query_errors_total", "How many silence received queries did not succeed.", [], Counter, SumCounters;
    SILENCES_QUERY_DURATION: "cortex_alertmanager_silences_query_duration_seconds", "Duration of silence query evaluation.", [], Histogram, SumHistograms;
    SILENCES_PROPAGATED_MESSAGES_TOTAL: "cortex_alertmanager_silences_gossip_messages_propagated_total", "Number of received gossip messages that have been further gossiped.", [], Counter, SumCounters;
    SILENCES: "cortex_alertmanager_silences", "How many silences by state.", ["user", "state"], Gauge, GaugesPerTenant { skip_zero: SKIP };
    CONFIG_HASH: "cortex_alertmanager_config_hash", "Hash of the currently loaded alertmanager configuration. Note that this is not a cryptographically strong hash.", ["user"], Gauge, MaxGaugesPerTenant;
    PARTIAL_MERGES: "cortex_alertmanager_partial_state_merges_total", "Number of times we have received a partial state to merge for a key.", ["user"], Counter, CountersPerTenant { skip_zero: SKIP };
    PARTIAL_MERGES_FAILED: "cortex_alertmanager_partial_state_merges_failed_total", "Number of times we have failed to merge a partial state received for a key.", ["user"], Counter, CountersPerTenant { skip_zero: SKIP };
    REPLICATION_TOTAL: "cortex_alertmanager_state_replication_total", "Number of times we have tried to replicate a state to other alertmanagers", ["user"], Counter, CountersPerTenant { skip_zero: SKIP };
    REPLICATION_FAILED: "cortex_alertmanager_state_replication_failed_total", "Number of times we have failed to replicate a state to other alertmanagers", ["user"], Counter, CountersPerTenant { skip_zero: SKIP };
    FETCH_REPLICA_STATE_TOTAL: "cortex_alertmanager_state_fetch_replica_state_total", "Number of times we have tried to read and merge the full state from another replica.", [], Counter, SumCounters;
    FETCH_REPLICA_STATE_FAILED: "cortex_alertmanager_state_fetch_replica_state_failed_total", "Number of times we have failed to read and merge the full state from another replica.", [], Counter, SumCounters;
    INITIAL_SYNC_TOTAL: "cortex_alertmanager_state_initial_sync_total", "Number of times we have tried to sync initial state from peers or storage.", [], Counter, SumCounters;
    INITIAL_SYNC_COMPLETED: "cortex_alertmanager_state_initial_sync_completed_total", "Number of times we have completed syncing initial state for each possible outcome.", ["outcome"], Counter, SumCountersWithLabels;
    INITIAL_SYNC_DURATION: "cortex_alertmanager_state_initial_sync_duration_seconds", "Time spent syncing initial state from peers or storage.", [], Histogram, SumHistograms;
    PERSIST_TOTAL: "cortex_alertmanager_state_persist_total", "Number of times we have tried to persist the running state to storage.", [], Counter, SumCounters;
    PERSIST_FAILED: "cortex_alertmanager_state_persist_failed_total", "Number of times we have failed to persist the running state to storage.", [], Counter, SumCounters;
    DISPATCHER_AGGR_GROUPS: "cortex_alertmanager_dispatcher_aggregation_groups", "Number of active aggregation groups", [], Gauge, SumGauges;
    DISPATCHER_PROCESSING_DURATION: "cortex_alertmanager_dispatcher_alert_processing_duration_seconds", "Summary of latencies for the processing of alerts.", [], Summary, SumSummaries;
    DISPATCHER_AGGREGATION_GROUPS_LIMIT_REACHED: "cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total", "Number of times when dispatcher failed to create new aggregation group due to limit.", ["user"], Counter, CountersPerTenant { skip_zero: false };
    NOTIFICATION_RATE_LIMITED: "cortex_alertmanager_notification_rate_limited_total", "Total number of rate-limited notifications per integration.", ["user", "integration"], Counter, CountersPerTenant { skip_zero: SKIP };
    INSERT_ALERT_FAILURES: "cortex_alertmanager_alerts_insert_limited_total", "Total number of failures to store alert due to hitting alertmanager limits.", ["user"], Counter, CountersPerTenant { skip_zero: false };
    ALERTS_LIMITER_ALERTS_COUNT: "cortex_alertmanager_alerts_limiter_current_alerts", "Number of alerts tracked by alerts limiter.", ["user"], Gauge, GaugesPerTenant { skip_zero: false };
    ALERTS_LIMITER_ALERTS_SIZE: "cortex_alertmanager_alerts_limiter_current_alerts_size_bytes", "Total size of alerts tracked by alerts limiter.", ["user"], Gauge, GaugesPerTenant { skip_zero: false };
}

type FamilyMap = BTreeMap<String, proto::MetricFamily>;

#[derive(Default)]
struct TenantRegistries {
    regs: Vec<(String, Arc<Registry>)>,
    archived: FamilyMap,
}

impl TenantRegistries {
    /// dskit `archiveTenantRegistry`: keep counters, summaries and histograms
    /// of a replaced or removed registry so totals never go backwards.
    fn archive(&mut self, reg: &Registry) {
        for family in reg.gather() {
            if !matches!(
                family.get_field_type(),
                proto::MetricType::COUNTER
                    | proto::MetricType::SUMMARY
                    | proto::MetricType::HISTOGRAM
            ) {
                continue;
            }
            let name = family.get_name().to_string();
            match self.archived.get_mut(&name) {
                None => {
                    self.archived.insert(name, family);
                }
                Some(existing) => {
                    let kind = existing.get_field_type();
                    let mut merged: Vec<proto::Metric> = existing.get_metric().to_vec();
                    for metric in family.get_metric() {
                        let sig = label_signature(metric);
                        match merged.iter().position(|m| label_signature(m) == sig) {
                            Some(idx) => {
                                merged[idx] = merge_metric_values(&merged[idx], metric, kind)
                            }
                            None => merged.push(metric.clone()),
                        }
                    }
                    existing.set_metric(merged.into());
                }
            }
        }
    }
}

fn label_signature(metric: &proto::Metric) -> Vec<(String, String)> {
    metric
        .get_label()
        .iter()
        .map(|l| (l.get_name().to_string(), l.get_value().to_string()))
        .collect()
}

fn merge_metric_values(
    existing: &proto::Metric,
    new: &proto::Metric,
    kind: proto::MetricType,
) -> proto::Metric {
    let mut merged = proto::Metric::default();
    merged.set_label(existing.get_label().to_vec().into());
    match kind {
        proto::MetricType::COUNTER => {
            let mut counter = proto::Counter::default();
            counter.set_value(existing.get_counter().get_value() + new.get_counter().get_value());
            merged.set_counter(counter);
        }
        proto::MetricType::HISTOGRAM => {
            let (a, b) = (existing.get_histogram(), new.get_histogram());
            let mut histogram = proto::Histogram::default();
            histogram.set_sample_count(a.get_sample_count() + b.get_sample_count());
            histogram.set_sample_sum(a.get_sample_sum() + b.get_sample_sum());
            let mut buckets: BTreeMap<u64, (f64, u64)> = BTreeMap::new();
            for bucket in a.get_bucket() {
                buckets.insert(
                    bucket.get_upper_bound().to_bits(),
                    (bucket.get_upper_bound(), bucket.get_cumulative_count()),
                );
            }
            for bucket in b.get_bucket() {
                let entry = buckets
                    .entry(bucket.get_upper_bound().to_bits())
                    .or_insert((bucket.get_upper_bound(), 0));
                entry.1 += bucket.get_cumulative_count();
            }
            histogram.set_bucket(histogram_buckets(buckets.into_values()).into());
            merged.set_histogram(histogram);
        }
        proto::MetricType::SUMMARY => {
            let (a, b) = (existing.get_summary(), new.get_summary());
            let mut summary = proto::Summary::default();
            summary.set_sample_count(a.get_sample_count() + b.get_sample_count());
            summary.set_sample_sum(a.get_sample_sum() + b.get_sample_sum());
            let mut quantiles: BTreeMap<u64, (f64, f64)> = BTreeMap::new();
            for q in a.get_quantile() {
                quantiles.insert(
                    q.get_quantile().to_bits(),
                    (q.get_quantile(), q.get_value()),
                );
            }
            for q in b.get_quantile() {
                let entry = quantiles
                    .entry(q.get_quantile().to_bits())
                    .or_insert((q.get_quantile(), q.get_value()));
                if q.get_value() > entry.1 {
                    entry.1 = q.get_value();
                }
            }
            summary.set_quantile(summary_quantiles(quantiles.into_values()).into());
            merged.set_summary(summary);
        }
        _ => {}
    }
    merged
}

fn histogram_buckets(buckets: impl Iterator<Item = (f64, u64)>) -> Vec<proto::Bucket> {
    buckets
        .map(|(bound, count)| {
            let mut bucket = proto::Bucket::default();
            bucket.set_upper_bound(bound);
            bucket.set_cumulative_count(count);
            bucket
        })
        .collect()
}

fn summary_quantiles(quantiles: impl Iterator<Item = (f64, f64)>) -> Vec<proto::Quantile> {
    quantiles
        .map(|(quantile, value)| {
            let mut q = proto::Quantile::default();
            q.set_quantile(quantile);
            q.set_value(value);
            q
        })
        .collect()
}

/// dskit `MetricFamiliesPerTenant`: the archived families as tenant "",
/// followed by each live tenant registry.
type PerTenant = Vec<(String, FamilyMap)>;

pub struct AlertmanagerMetrics {
    regs: Mutex<TenantRegistries>,
    descs: Vec<Desc>,
}

impl AlertmanagerMetrics {
    pub fn new() -> Self {
        Self {
            regs: Mutex::new(TenantRegistries::default()),
            descs: ALL_DESCS.iter().filter_map(MetricDesc::desc).collect(),
        }
    }

    /// Go `addUserRegistry` / dskit `AddTenantRegistry`: a registry already
    /// present for the tenant is archived and replaced.
    pub fn add_user_registry(&self, user: &str, reg: Arc<Registry>) {
        let mut regs = self.regs.lock();
        let old: Vec<_> = regs
            .regs
            .iter()
            .filter(|(tenant, _)| tenant == user)
            .map(|(_, reg)| Arc::clone(reg))
            .collect();
        for old in old {
            regs.archive(&old);
        }
        regs.regs.retain(|(tenant, _)| tenant != user);
        regs.regs.push((user.to_string(), reg));
    }

    /// Go `removeUserRegistry`: soft removal (dskit `RemoveTenantRegistry(user, false)`).
    pub fn remove_user_registry(&self, user: &str) {
        let mut regs = self.regs.lock();
        let old: Vec<_> = regs
            .regs
            .iter()
            .filter(|(tenant, _)| tenant == user)
            .map(|(_, reg)| Arc::clone(reg))
            .collect();
        for old in old {
            regs.archive(&old);
        }
        regs.regs.retain(|(tenant, _)| tenant != user);
    }

    pub fn gather(&self) -> Vec<proto::MetricFamily> {
        Collector::collect(self)
    }

    pub fn describe_names(&self) -> Vec<&'static str> {
        ALL_DESCS.iter().map(|d| d.name).collect()
    }

    fn build(&self) -> PerTenant {
        let (archived, regs) = {
            let regs = self.regs.lock();
            (regs.archived.clone(), regs.regs.clone())
        };
        let mut out = Vec::with_capacity(regs.len() + 1);
        if !archived.is_empty() {
            out.push((String::new(), archived));
        }
        for (tenant, reg) in regs {
            let families = reg
                .gather()
                .into_iter()
                .map(|mf| (mf.get_name().to_string(), mf))
                .collect();
            out.push((tenant, families));
        }
        out
    }

    fn collect_desc(desc: &MetricDesc, data: &PerTenant) -> Option<proto::MetricFamily> {
        let source = desc.source();
        let metrics_of = |families: &FamilyMap| -> Vec<proto::Metric> {
            families
                .get(source)
                .map(|mf| mf.get_metric().to_vec())
                .unwrap_or_default()
        };
        let label_names = desc.extra_labels();
        let mut out: BTreeMap<Vec<String>, Aggregate> = BTreeMap::new();
        match desc.aggregation {
            SumCounters | SumGauges | SumSummaries | SumHistograms => {
                let mut total = Aggregate::default();
                for (_, families) in data {
                    for metric in metrics_of(families) {
                        total.add(desc.kind, &metric);
                    }
                }
                out.insert(Vec::new(), total);
            }
            SumCountersWithLabels => {
                for (_, families) in data {
                    for metric in metrics_of(families) {
                        if let Some(values) = label_values(&metric, &label_names) {
                            out.entry(values).or_default().add(desc.kind, &metric);
                        }
                    }
                }
            }
            CountersPerTenant { skip_zero } | GaugesPerTenant { skip_zero } => {
                for (tenant, families) in data {
                    if tenant.is_empty() {
                        continue;
                    }
                    for metric in metrics_of(families) {
                        let Some(values) = label_values(&metric, &label_names) else {
                            continue;
                        };
                        let value = match desc.kind {
                            MetricKind::Counter => metric.get_counter().get_value(),
                            _ => metric.get_gauge().get_value(),
                        };
                        if skip_zero && value == 0.0 {
                            continue;
                        }
                        let mut key = vec![tenant.clone()];
                        key.extend(values);
                        out.entry(key).or_default().value += value;
                    }
                }
            }
            MaxGaugesPerTenant => {
                for (tenant, families) in data {
                    if tenant.is_empty() {
                        continue;
                    }
                    let max = metrics_of(families)
                        .iter()
                        .filter(|m| m.has_gauge())
                        .map(|m| m.get_gauge().get_value())
                        .filter(|v| !v.is_nan())
                        .fold(None, |acc: Option<f64>, v| {
                            Some(acc.map_or(v, |a| a.max(v)))
                        });
                    if let Some(max) = max {
                        out.insert(
                            vec![tenant.clone()],
                            Aggregate {
                                value: max,
                                ..Aggregate::default()
                            },
                        );
                    }
                }
            }
        }
        if out.is_empty() {
            return None;
        }
        Some(metric_family(desc, out))
    }
}

fn label_values(metric: &proto::Metric, names: &[&str]) -> Option<Vec<String>> {
    names
        .iter()
        .map(|name| {
            metric
                .get_label()
                .iter()
                .find(|l| l.get_name() == *name)
                .map(|l| l.get_value().to_string())
        })
        .collect()
}

#[derive(Debug, Clone, Default)]
struct Aggregate {
    value: f64,
    count: u64,
    buckets: BTreeMap<u64, (f64, u64)>,
    quantiles: BTreeMap<u64, (f64, f64)>,
}

impl Aggregate {
    fn add(&mut self, kind: MetricKind, metric: &proto::Metric) {
        match kind {
            MetricKind::Counter => self.value += metric.get_counter().get_value(),
            MetricKind::Gauge => self.value += metric.get_gauge().get_value(),
            MetricKind::Summary => {
                let summary = metric.get_summary();
                self.value += summary.get_sample_sum();
                self.count += summary.get_sample_count();
                for q in summary.get_quantile() {
                    self.quantiles
                        .entry(q.get_quantile().to_bits())
                        .or_insert((q.get_quantile(), 0.0))
                        .1 += q.get_value();
                }
            }
            MetricKind::Histogram => {
                let histogram = metric.get_histogram();
                self.value += histogram.get_sample_sum();
                self.count += histogram.get_sample_count();
                for bucket in histogram.get_bucket() {
                    self.buckets
                        .entry(bucket.get_upper_bound().to_bits())
                        .or_insert((bucket.get_upper_bound(), 0))
                        .1 += bucket.get_cumulative_count();
                }
            }
        }
    }
}

fn metric_family(
    desc: &MetricDesc,
    grouped: BTreeMap<Vec<String>, Aggregate>,
) -> proto::MetricFamily {
    let label_names: Vec<&str> = if desc.labels.contains(&"user") {
        let mut names = vec!["user"];
        names.extend(desc.extra_labels());
        names
    } else {
        desc.extra_labels()
    };
    let mut metrics = Vec::new();
    for (values, aggregate) in grouped {
        let mut metric = proto::Metric::default();
        let mut pairs = label_names
            .iter()
            .zip(values)
            .map(|(name, value)| {
                let mut pair = proto::LabelPair::default();
                pair.set_name((*name).to_string());
                pair.set_value(value);
                pair
            })
            .collect::<Vec<_>>();
        pairs.sort_by(|a, b| a.get_name().cmp(b.get_name()));
        metric.set_label(pairs.into());
        match desc.kind {
            MetricKind::Counter => {
                let mut counter = proto::Counter::default();
                counter.set_value(aggregate.value);
                metric.set_counter(counter);
            }
            MetricKind::Gauge => {
                let mut gauge = proto::Gauge::default();
                gauge.set_value(aggregate.value);
                metric.set_gauge(gauge);
            }
            MetricKind::Summary => {
                let mut summary = proto::Summary::default();
                summary.set_sample_sum(aggregate.value);
                summary.set_sample_count(aggregate.count);
                summary.set_quantile(summary_quantiles(aggregate.quantiles.into_values()).into());
                metric.set_summary(summary);
            }
            MetricKind::Histogram => {
                let mut histogram = proto::Histogram::default();
                histogram.set_sample_sum(aggregate.value);
                histogram.set_sample_count(aggregate.count);
                histogram.set_bucket(
                    histogram_buckets(
                        aggregate
                            .buckets
                            .into_values()
                            .filter(|(bound, _)| bound.is_finite()),
                    )
                    .into(),
                );
                metric.set_histogram(histogram);
            }
        }
        metrics.push(metric);
    }
    metrics.sort_by_key(label_signature);
    let mut family = proto::MetricFamily::default();
    family.set_name(desc.name.to_string());
    family.set_help(desc.help.to_string());
    family.set_field_type(match desc.kind {
        MetricKind::Counter => proto::MetricType::COUNTER,
        MetricKind::Gauge => proto::MetricType::GAUGE,
        MetricKind::Summary => proto::MetricType::SUMMARY,
        MetricKind::Histogram => proto::MetricType::HISTOGRAM,
    });
    family.set_metric(metrics.into());
    family
}

impl Default for AlertmanagerMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Collector for AlertmanagerMetrics {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<proto::MetricFamily> {
        let data = self.build();
        ALL_DESCS
            .iter()
            .filter_map(|desc| Self::collect_desc(desc, &data))
            .collect()
    }
}

pub fn gather_and_compare(registry: &Registry, expected: &str) -> Result<(), String> {
    let gathered = registry.gather();
    let mut encoded = String::new();
    TextEncoder::new()
        .encode_utf8(&gathered, &mut encoded)
        .map_err(|e| e.to_string())?;
    let normalize = |text: &str| {
        let mut lines: Vec<String> = text
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect();
        lines.sort();
        lines
    };
    if normalize(&encoded) == normalize(expected) {
        Ok(())
    } else {
        Err(format!(
            "metric output mismatch\n--- expected ---\n{expected}\n--- actual ---\n{encoded}"
        ))
    }
}

#[cfg(test)]
mod tests;
