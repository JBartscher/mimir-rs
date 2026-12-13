//! Ported from github.com/grafana/mimir/pkg/storegateway/metadata_fetcher_metrics.go

use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;
use prometheus::core::{Collector, Desc};
use prometheus::proto::{LabelPair, Metric, MetricFamily, MetricType};
use prometheus::Registry;

const SYNCS_NAME: &str = "cortex_blocks_meta_syncs_total";
const SYNC_FAILURES_NAME: &str = "cortex_blocks_meta_sync_failures_total";
const SYNC_DURATION_NAME: &str = "cortex_blocks_meta_sync_duration_seconds";
const SYNCED_NAME: &str = "cortex_blocks_meta_synced";
const META_LOADS_NAME: &str = "cortex_blocks_meta_loads_total";
const META_CACHED_LOADS_NAME: &str = "cortex_blocks_meta_cached_loads";
const META_DISK_LOADS_NAME: &str = "cortex_blocks_meta_disk_loads";

const SRC_SYNCS_NAME: &str = "blocks_meta_syncs_total";
const SRC_SYNC_FAILURES_NAME: &str = "blocks_meta_sync_failures_total";
const SRC_SYNC_DURATION_NAME: &str = "blocks_meta_sync_duration_seconds";
const SRC_SYNCED_NAME: &str = "blocks_meta_synced";
const SRC_META_LOADS_NAME: &str = "blocks_meta_loads_total";
const SRC_META_CACHED_LOADS_NAME: &str = "blocks_meta_cached_loads";
const SRC_META_DISK_LOADS_NAME: &str = "blocks_meta_disk_loads";

#[derive(Clone)]
struct TenantRegistry {
    tenant: String,
    registry: Registry,
}

#[derive(Clone)]
struct AggregatedMetricFamily {
    name: String,
    #[allow(dead_code)]
    help: String,
    #[allow(dead_code)]
    metric_type: MetricType,
    metrics: Vec<Metric>,
}

#[derive(Default, Clone)]
struct TenantRegistries {
    regs: Vec<TenantRegistry>,
    archived: BTreeMap<String, AggregatedMetricFamily>,
}

impl TenantRegistries {
    fn add(&mut self, tenant: String, registry: Registry) {
        self.remove(&tenant, false);
        self.regs.push(TenantRegistry { tenant, registry });
    }

    fn remove(&mut self, tenant: &str, hard: bool) {
        let mut idx = 0;
        while idx < self.regs.len() {
            if self.regs[idx].tenant != tenant {
                idx += 1;
                continue;
            }
            if !hard {
                let registry = self.regs[idx].registry.clone();
                self.archive(&registry);
            }
            self.regs.remove(idx);
        }
    }

    fn archive(&mut self, registry: &Registry) {
        for mut family in registry.gather() {
            if !matches!(
                family.get_field_type(),
                MetricType::COUNTER | MetricType::HISTOGRAM | MetricType::SUMMARY
            ) {
                continue;
            }
            let name = family.get_name().to_owned();
            let help = family.get_help().to_owned();
            let metric_type = family.get_field_type();
            let mut gathered = family.take_metric().to_vec();
            let mut metrics = self
                .archived
                .remove(&name)
                .map(|existing| existing.metrics)
                .unwrap_or_default();
            metrics.append(&mut gathered);
            self.archived.insert(
                name.clone(),
                AggregatedMetricFamily {
                    name,
                    help,
                    metric_type,
                    metrics,
                },
            );
        }
    }

    fn snapshot(&self) -> Vec<AggregatedMetricFamily> {
        let mut out: Vec<_> = self.archived.values().cloned().collect();
        for entry in &self.regs {
            for mut family in entry.registry.gather() {
                out.push(AggregatedMetricFamily {
                    name: family.get_name().to_owned(),
                    help: family.get_help().to_owned(),
                    metric_type: family.get_field_type(),
                    metrics: family.take_metric().to_vec().to_vec(),
                });
            }
        }
        out
    }
}

fn desc(name: &str, help: &str, variable_labels: &[&str]) -> Desc {
    fn stable_hash(parts: &[&str]) -> u64 {
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        for part in parts {
            for byte in part.as_bytes() {
                hash ^= u64::from(*byte);
                hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
            }
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash
    }

    let variable_labels: Vec<String> = variable_labels.iter().map(|s| (*s).to_owned()).collect();
    let mut id_parts = vec![name];
    id_parts.extend(variable_labels.iter().map(String::as_str));
    Desc {
        fq_name: name.to_owned(),
        help: help.to_owned(),
        const_label_pairs: Vec::new(),
        id: stable_hash(&id_parts),
        dim_hash: stable_hash(&[name, help]),
        variable_labels,
    }
}

fn label_pairs(labels: &[(&str, &str)]) -> Vec<LabelPair> {
    labels
        .iter()
        .map(|(name, value)| {
            let mut pair = LabelPair::default();
            pair.set_name((*name).to_owned());
            pair.set_value((*value).to_owned());
            pair
        })
        .collect()
}

fn sum_counter(families: &[AggregatedMetricFamily], name: &str) -> f64 {
    families
        .iter()
        .filter(|family| family.name == name)
        .flat_map(|family| &family.metrics)
        .map(|metric| metric.get_counter().get_value())
        .sum()
}

fn sum_gauge_by_label(
    families: &[AggregatedMetricFamily],
    name: &str,
    label: &str,
) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for metric in families
        .iter()
        .filter(|family| family.name == name)
        .flat_map(|family| &family.metrics)
    {
        let value = metric.get_gauge().get_value();
        if let Some(pair) = metric
            .get_label()
            .iter()
            .find(|pair| pair.get_name() == label)
        {
            *out.entry(pair.get_value().to_owned()).or_insert(0.0) += value;
        }
    }
    out
}

#[derive(Default, Clone)]
struct HistogramData {
    sample_count: u64,
    sample_sum: f64,
    buckets: BTreeMap<u64, u64>,
}

impl HistogramData {
    fn add(&mut self, metric: &Metric) {
        let histogram = metric.get_histogram();
        self.sample_count += histogram.get_sample_count();
        self.sample_sum += histogram.get_sample_sum();
        for bucket in histogram.get_bucket() {
            if bucket.get_upper_bound().is_infinite() {
                continue;
            }
            *self
                .buckets
                .entry(bucket.get_upper_bound().to_bits())
                .or_insert(0) += bucket.get_cumulative_count();
        }
    }
}

fn sum_histogram(families: &[AggregatedMetricFamily], name: &str) -> HistogramData {
    let mut out = HistogramData::default();
    for metric in families
        .iter()
        .filter(|family| family.name == name)
        .flat_map(|family| &family.metrics)
    {
        out.add(metric);
    }
    out
}

pub(crate) fn metric_family(
    name: &str,
    help: &str,
    metric_type: MetricType,
    metrics: Vec<Metric>,
) -> MetricFamily {
    let mut family = MetricFamily::default();
    family.set_name(name.to_owned());
    family.set_help(help.to_owned());
    family.set_field_type(metric_type);
    family.set_metric(metrics.into());
    family
}

pub(crate) fn single_metric(labels: &[(&str, &str)], kind: MetricType, value: f64) -> Metric {
    let mut metric = Metric::default();
    metric.set_label(label_pairs(labels).into());
    match kind {
        MetricType::COUNTER => {
            let mut counter = prometheus::proto::Counter::default();
            counter.set_value(value);
            metric.set_counter(counter);
        }
        MetricType::GAUGE => {
            let mut gauge = prometheus::proto::Gauge::default();
            gauge.set_value(value);
            metric.set_gauge(gauge);
        }
        _ => {}
    }
    metric
}

/// Aggregates per-tenant Thanos MetaFetcher registries and re-exports them as Mimir metrics.
#[derive(Clone)]
pub struct MetadataFetcherMetrics {
    regs: Arc<Mutex<TenantRegistries>>,

    syncs: Desc,
    sync_failures: Desc,
    sync_duration: Desc,
    synced: Desc,
    meta_loads: Desc,
    meta_cached_loads: Desc,
    meta_disk_loads: Desc,
}

impl MetadataFetcherMetrics {
    pub fn new<L>(_logger: L) -> Self {
        Self::new_without_logger()
    }

    pub fn new_without_logger() -> Self {
        Self {
            regs: Arc::new(Mutex::new(TenantRegistries::default())),
            syncs: desc(
                SYNCS_NAME,
                "Total blocks metadata synchronization attempts",
                &[],
            ),
            sync_failures: desc(
                SYNC_FAILURES_NAME,
                "Total blocks metadata synchronization failures",
                &[],
            ),
            sync_duration: desc(
                SYNC_DURATION_NAME,
                "Duration of the blocks metadata synchronization in seconds",
                &[],
            ),
            synced: desc(
                SYNCED_NAME,
                "Reflects current state of synced blocks (over all tenants).",
                &["state"],
            ),
            meta_loads: desc(
                META_LOADS_NAME,
                "Total number of block metadata load attempts",
                &[],
            ),
            meta_cached_loads: desc(
                META_CACHED_LOADS_NAME,
                "Block metadata loads served from in-memory cache",
                &[],
            ),
            meta_disk_loads: desc(
                META_DISK_LOADS_NAME,
                "Block metadata loads served from local disk",
                &[],
            ),
        }
    }

    pub fn add_user_registry(&self, user: impl Into<String>, registry: Registry) {
        self.regs.lock().add(user.into(), registry);
    }

    pub fn remove_user_registry(&self, user: &str) {
        self.regs.lock().remove(user, false);
    }

    #[allow(non_snake_case)]
    pub fn AddUserRegistry(&self, user: impl Into<String>, registry: Registry) {
        self.add_user_registry(user, registry);
    }

    #[allow(non_snake_case)]
    pub fn RemoveUserRegistry(&self, user: &str) {
        self.remove_user_registry(user);
    }

    pub fn collect_families(&self) -> Vec<MetricFamily> {
        let families = self.regs.lock().snapshot();
        let mut out = Vec::new();

        out.push(metric_family(
            SYNCS_NAME,
            &self.syncs.help,
            MetricType::COUNTER,
            vec![single_metric(
                &[],
                MetricType::COUNTER,
                sum_counter(&families, SRC_SYNCS_NAME),
            )],
        ));
        out.push(metric_family(
            SYNC_FAILURES_NAME,
            &self.sync_failures.help,
            MetricType::COUNTER,
            vec![single_metric(
                &[],
                MetricType::COUNTER,
                sum_counter(&families, SRC_SYNC_FAILURES_NAME),
            )],
        ));

        let mut hist = sum_histogram(&families, SRC_SYNC_DURATION_NAME);
        let mut metric = Metric::default();
        let mut proto_hist = prometheus::proto::Histogram::default();
        proto_hist.set_sample_count(hist.sample_count);
        proto_hist.set_sample_sum(hist.sample_sum);
        let mut buckets = Vec::with_capacity(hist.buckets.len());
        for (upper_bound, cumulative_count) in std::mem::take(&mut hist.buckets) {
            let mut bucket = prometheus::proto::Bucket::default();
            bucket.set_upper_bound(f64::from_bits(upper_bound));
            bucket.set_cumulative_count(cumulative_count);
            buckets.push(bucket);
        }
        proto_hist.set_bucket(buckets.into());
        metric.set_histogram(proto_hist);
        out.push(metric_family(
            SYNC_DURATION_NAME,
            &self.sync_duration.help,
            MetricType::HISTOGRAM,
            vec![metric],
        ));

        let mut synced_metrics = Vec::new();
        for (state, value) in sum_gauge_by_label(&families, SRC_SYNCED_NAME, "state") {
            synced_metrics.push(single_metric(
                &[("state", state.as_str())],
                MetricType::GAUGE,
                value,
            ));
        }
        out.push(metric_family(
            SYNCED_NAME,
            &self.synced.help,
            MetricType::GAUGE,
            synced_metrics,
        ));

        for (output_name, source_name, desc) in [
            (META_LOADS_NAME, SRC_META_LOADS_NAME, &self.meta_loads),
            (
                META_CACHED_LOADS_NAME,
                SRC_META_CACHED_LOADS_NAME,
                &self.meta_cached_loads,
            ),
            (
                META_DISK_LOADS_NAME,
                SRC_META_DISK_LOADS_NAME,
                &self.meta_disk_loads,
            ),
        ] {
            out.push(metric_family(
                output_name,
                &desc.help,
                MetricType::COUNTER,
                vec![single_metric(
                    &[],
                    MetricType::COUNTER,
                    sum_counter(&families, source_name),
                )],
            ));
        }
        out
    }
}

impl Collector for MetadataFetcherMetrics {
    fn desc(&self) -> Vec<&Desc> {
        vec![
            &self.syncs,
            &self.sync_failures,
            &self.sync_duration,
            &self.synced,
            &self.meta_loads,
            &self.meta_cached_loads,
            &self.meta_disk_loads,
        ]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.collect_families()
    }
}

impl Default for MetadataFetcherMetrics {
    fn default() -> Self {
        Self::new_without_logger()
    }
}

#[allow(non_snake_case)]
pub fn NewMetadataFetcherMetrics<L>(logger: L) -> MetadataFetcherMetrics {
    MetadataFetcherMetrics::new(logger)
}
