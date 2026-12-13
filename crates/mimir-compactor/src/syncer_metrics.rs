//! Aggregate metrics reported by per-tenant Thanos meta syncers.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/syncer_metrics.go

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use parking_lot::RwLock;
use prometheus::core::{Collector, Desc};
use prometheus::proto::{Bucket, Histogram, Metric, MetricFamily, MetricType};
use prometheus::{Counter, GaugeVec, Opts, Registry};

#[derive(Clone, Debug, Default)]
pub struct HistogramData {
    sample_count: u64,
    sample_sum: f64,
    buckets: BTreeMap<u64, u64>,
}

impl HistogramData {
    fn add_proto(&mut self, histogram: &prometheus::proto::Histogram) {
        self.sample_count += histogram.get_sample_count();
        self.sample_sum += histogram.get_sample_sum();
        for bucket in histogram.get_bucket() {
            *self
                .buckets
                .entry(bucket.get_upper_bound().to_bits())
                .or_insert(0) += bucket.get_cumulative_count();
        }
    }

    fn add_data(&mut self, other: &HistogramData) {
        self.sample_count += other.sample_count;
        self.sample_sum += other.sample_sum;
        for (bound, count) in &other.buckets {
            *self.buckets.entry(*bound).or_insert(0) += count;
        }
    }
}

/// A Prometheus collector that accumulates the histogram data of gathered
/// Thanos syncers (dskit `metrics.HistogramDataCollector`).
#[derive(Clone, Debug)]
pub struct HistogramDataCollector {
    desc: Desc,
    data: Arc<RwLock<HistogramData>>,
}

impl HistogramDataCollector {
    pub fn new(fq_name: &str, help: &str) -> Result<Self, prometheus::Error> {
        Ok(Self {
            desc: Desc::new(
                fq_name.to_string(),
                help.to_string(),
                Vec::new(),
                HashMap::new(),
            )?,
            data: Arc::new(RwLock::new(HistogramData::default())),
        })
    }

    pub fn add_histogram_data(&self, data: &HistogramData) {
        self.data.write().add_data(data);
    }

    fn add_proto(&self, histogram: &prometheus::proto::Histogram) {
        self.data.write().add_proto(histogram);
    }
}

impl Collector for HistogramDataCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let data = self.data.read().clone();
        let mut histogram = Histogram::default();
        histogram.set_sample_count(data.sample_count);
        histogram.set_sample_sum(data.sample_sum);
        let mut buckets: Vec<Bucket> = data
            .buckets
            .iter()
            .map(|(bound, count)| {
                let mut bucket = Bucket::default();
                bucket.set_upper_bound(f64::from_bits(*bound));
                bucket.set_cumulative_count(*count);
                bucket
            })
            .collect();
        if !buckets
            .iter()
            .any(|bucket| bucket.get_upper_bound() == f64::INFINITY)
        {
            let mut bucket = Bucket::default();
            bucket.set_upper_bound(f64::INFINITY);
            bucket.set_cumulative_count(data.sample_count);
            buckets.push(bucket);
        }
        histogram.set_bucket(buckets.into());

        let mut metric = Metric::default();
        metric.set_histogram(histogram);

        let mut family = MetricFamily::default();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(MetricType::HISTOGRAM);
        family.set_metric(vec![metric].into());
        vec![family]
    }
}

fn register(
    reg: Option<&Registry>,
    collector: Box<dyn Collector>,
) -> Result<(), prometheus::Error> {
    match reg {
        Some(reg) => reg.register(collector),
        None => Ok(()),
    }
}

/// Aggregates the metrics produced by all completed Thanos syncers
/// (`aggregatedSyncerMetrics` in Go).
#[derive(Clone)]
pub struct AggregatedSyncerMetrics {
    pub meta_sync: Counter,
    pub meta_sync_failures: Counter,
    pub meta_sync_duration: Arc<HistogramDataCollector>,
    pub meta_blocks_synced: GaugeVec,
    pub meta_loads: Counter,
    pub meta_cached_loads: Counter,
    pub meta_disk_loads: Counter,
    pub garbage_collections: Counter,
    pub garbage_collection_failures: Counter,
    pub garbage_collection_duration: Arc<HistogramDataCollector>,
}

/// Go-style alias kept for parity with upstream type names.
#[allow(non_camel_case_types)]
pub type aggregatedSyncerMetrics = AggregatedSyncerMetrics;

impl AggregatedSyncerMetrics {
    pub fn new(reg: Option<&Registry>) -> Result<Self, prometheus::Error> {
        let metrics = Self {
            meta_sync: Counter::with_opts(Opts::new(
                "cortex_compactor_meta_syncs_total",
                "Total blocks metadata synchronization attempts.",
            ))?,
            meta_sync_failures: Counter::with_opts(Opts::new(
                "cortex_compactor_meta_sync_failures_total",
                "Total blocks metadata synchronization failures.",
            ))?,
            meta_sync_duration: Arc::new(HistogramDataCollector::new(
                "cortex_compactor_meta_sync_duration_seconds",
                "Duration of the blocks metadata synchronization in seconds.",
            )?),
            meta_blocks_synced: GaugeVec::new(
                Opts::new(
                    "cortex_compactor_meta_blocks_synced",
                    "Number of block metadata synced",
                ),
                &["state"],
            )?,
            meta_loads: Counter::with_opts(Opts::new(
                "cortex_compactor_meta_loads_total",
                "Total number of block metadata load attempts",
            ))?,
            meta_cached_loads: Counter::with_opts(Opts::new(
                "cortex_compactor_meta_cached_loads",
                "Block metadata loads served from in-memory cache",
            ))?,
            meta_disk_loads: Counter::with_opts(Opts::new(
                "cortex_compactor_meta_disk_loads",
                "Block metadata loads served from local disk",
            ))?,
            garbage_collections: Counter::with_opts(Opts::new(
                "cortex_compactor_garbage_collection_total",
                "Total number of garbage collection operations.",
            ))?,
            garbage_collection_failures: Counter::with_opts(Opts::new(
                "cortex_compactor_garbage_collection_failures_total",
                "Total number of failed garbage collection operations.",
            ))?,
            garbage_collection_duration: Arc::new(HistogramDataCollector::new(
                "cortex_compactor_garbage_collection_duration_seconds",
                "Time it took to perform garbage collection iteration.",
            )?),
        };

        register(reg, Box::new(metrics.meta_sync.clone()))?;
        register(reg, Box::new(metrics.meta_sync_failures.clone()))?;
        register(reg, Box::new((*metrics.meta_sync_duration).clone()))?;
        register(reg, Box::new(metrics.meta_blocks_synced.clone()))?;
        register(reg, Box::new(metrics.meta_loads.clone()))?;
        register(reg, Box::new(metrics.meta_cached_loads.clone()))?;
        register(reg, Box::new(metrics.meta_disk_loads.clone()))?;
        register(reg, Box::new(metrics.garbage_collections.clone()))?;
        register(reg, Box::new(metrics.garbage_collection_failures.clone()))?;
        register(
            reg,
            Box::new((*metrics.garbage_collection_duration).clone()),
        )?;
        Ok(metrics)
    }

    /// Adds metrics from a per-tenant syncer registry into the aggregate.
    pub fn gather_thanos_syncer_metrics(&self, reg: &Registry) {
        let families = match metric_family_map(reg) {
            Ok(families) => families,
            Err(err) => {
                tracing::warn!(%err, "failed to gather metrics from syncer registry after compaction");
                return;
            }
        };

        self.meta_sync
            .inc_by(sum_counters(&families, "blocks_meta_syncs_total"));
        self.meta_sync_failures
            .inc_by(sum_counters(&families, "blocks_meta_sync_failures_total"));
        add_histograms(
            &families,
            "blocks_meta_sync_duration_seconds",
            &self.meta_sync_duration,
        );

        if let Some(family) = families.get("blocks_meta_synced") {
            for metric in family.get_metric() {
                let value = metric.get_gauge().get_value();
                let labels: Vec<&str> = metric
                    .get_label()
                    .iter()
                    .map(|pair| pair.get_value())
                    .collect();
                if let Ok(gauge) = self
                    .meta_blocks_synced
                    .get_metric_with_label_values(&labels)
                {
                    gauge.add(value);
                }
            }
        }

        self.meta_loads
            .inc_by(sum_counters(&families, "blocks_meta_loads_total"));
        self.meta_cached_loads
            .inc_by(sum_counters(&families, "blocks_meta_cached_loads"));
        self.meta_disk_loads
            .inc_by(sum_counters(&families, "blocks_meta_disk_loads"));
        self.garbage_collections.inc_by(sum_counters(
            &families,
            "thanos_compact_garbage_collection_total",
        ));
        self.garbage_collection_failures.inc_by(sum_counters(
            &families,
            "thanos_compact_garbage_collection_failures_total",
        ));
        add_histograms(
            &families,
            "thanos_compact_garbage_collection_duration_seconds",
            &self.garbage_collection_duration,
        );
    }
}

/// Convenience constructor matching Go's `newAggregatedSyncerMetrics`.
pub fn new_aggregated_syncer_metrics(
    reg: Option<&Registry>,
) -> Result<AggregatedSyncerMetrics, prometheus::Error> {
    AggregatedSyncerMetrics::new(reg)
}

fn add_histograms(
    families: &HashMap<String, MetricFamily>,
    name: &str,
    collector: &HistogramDataCollector,
) {
    if let Some(family) = families.get(name) {
        for metric in family.get_metric() {
            collector.add_proto(metric.get_histogram());
        }
    }
}

fn metric_family_map(reg: &Registry) -> Result<HashMap<String, MetricFamily>, String> {
    let mut families = HashMap::new();
    for family in reg.gather() {
        if family.get_name().is_empty() {
            return Err("empty name for metric family".to_string());
        }
        if families
            .insert(family.get_name().to_string(), family)
            .is_some()
        {
            return Err(format!(
                "non-unique name for metric family: {:?}",
                families.len()
            ));
        }
    }
    Ok(families)
}

fn sum_counters(families: &HashMap<String, MetricFamily>, name: &str) -> f64 {
    families
        .get(name)
        .map(|family| {
            family
                .get_metric()
                .iter()
                .map(|metric| metric.get_counter().get_value())
                .sum()
        })
        .unwrap_or(0.0)
}

/// Returns the sum of gauges for `name`, or 0 when absent (dskit `SumGauges`).
pub fn sum_gauges(families: &HashMap<String, MetricFamily>, name: &str) -> f64 {
    families
        .get(name)
        .map(|family| {
            family
                .get_metric()
                .iter()
                .map(|metric| metric.get_gauge().get_value())
                .sum()
        })
        .unwrap_or(0.0)
}
