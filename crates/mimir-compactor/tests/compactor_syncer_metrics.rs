#![allow(clippy::unwrap_used)]
//! Upstream syncer metrics tests.
//!
//! Ported from pkg/compactor/syncer_metrics_test.go.

use mimir_compactor::syncer_metrics::AggregatedSyncerMetrics;
use prometheus::{
    Counter, Encoder, GaugeVec, Histogram, HistogramOpts, Opts, Registry, TextEncoder,
};

fn new_test_syncer_metrics(reg: &Registry) -> TestSyncerMetrics {
    let meta_sync = Counter::with_opts(Opts::new(
        "blocks_meta_syncs_total",
        "Total blocks metadata synchronization attempts.",
    ))
    .expect("counter");
    let meta_sync_failures = Counter::with_opts(Opts::new(
        "blocks_meta_sync_failures_total",
        "Total blocks metadata synchronization failures.",
    ))
    .expect("counter");
    let meta_sync_duration = Histogram::with_opts(
        HistogramOpts::new(
            "blocks_meta_sync_duration_seconds",
            "Duration of the blocks metadata synchronization in seconds.",
        )
        .buckets(vec![
            0.01, 0.1, 0.3, 0.6, 1.0, 3.0, 6.0, 9.0, 20.0, 30.0, 60.0, 90.0, 120.0, 240.0, 360.0,
            720.0,
        ]),
    )
    .expect("histogram");
    let meta_blocks_synced = GaugeVec::new(
        Opts::new("blocks_meta_synced", "Number of block metadata synced"),
        &["state"],
    )
    .expect("gauge vec");
    let meta_loads = Counter::with_opts(Opts::new(
        "blocks_meta_loads_total",
        "Total number of block metadata load attempts",
    ))
    .expect("counter");
    let meta_cached_loads = Counter::with_opts(Opts::new(
        "blocks_meta_cached_loads",
        "Block metadata loads served from in-memory cache",
    ))
    .expect("counter");
    let meta_disk_loads = Counter::with_opts(Opts::new(
        "blocks_meta_disk_loads",
        "Block metadata loads served from local disk",
    ))
    .expect("counter");
    let garbage_collections = Counter::with_opts(Opts::new(
        "thanos_compact_garbage_collection_total",
        "Total number of garbage collection operations.",
    ))
    .expect("counter");
    let garbage_collection_failures = Counter::with_opts(Opts::new(
        "thanos_compact_garbage_collection_failures_total",
        "Total number of failed garbage collection operations.",
    ))
    .expect("counter");
    let garbage_collection_duration = Histogram::with_opts(
        HistogramOpts::new(
            "thanos_compact_garbage_collection_duration_seconds",
            "Time it took to perform garbage collection iteration.",
        )
        .buckets(vec![
            0.01, 0.1, 0.3, 0.6, 1.0, 3.0, 6.0, 9.0, 20.0, 30.0, 60.0, 90.0, 120.0, 240.0, 360.0,
            720.0,
        ]),
    )
    .expect("histogram");

    reg.register(Box::new(meta_sync.clone())).expect("register");
    reg.register(Box::new(meta_sync_failures.clone()))
        .expect("register");
    reg.register(Box::new(meta_sync_duration.clone()))
        .expect("register");
    reg.register(Box::new(meta_blocks_synced.clone()))
        .expect("register");
    reg.register(Box::new(meta_loads.clone()))
        .expect("register");
    reg.register(Box::new(meta_cached_loads.clone()))
        .expect("register");
    reg.register(Box::new(meta_disk_loads.clone()))
        .expect("register");
    reg.register(Box::new(garbage_collections.clone()))
        .expect("register");
    reg.register(Box::new(garbage_collection_failures.clone()))
        .expect("register");
    reg.register(Box::new(garbage_collection_duration.clone()))
        .expect("register");

    TestSyncerMetrics {
        meta_sync,
        meta_sync_failures,
        meta_sync_duration,
        meta_blocks_synced,
        meta_loads,
        meta_cached_loads,
        meta_disk_loads,
        garbage_collections,
        garbage_collection_failures,
        garbage_collection_duration,
    }
}

struct TestSyncerMetrics {
    meta_sync: Counter,
    meta_sync_failures: Counter,
    meta_sync_duration: Histogram,
    meta_blocks_synced: GaugeVec,
    meta_loads: Counter,
    meta_cached_loads: Counter,
    meta_disk_loads: Counter,
    garbage_collections: Counter,
    garbage_collection_failures: Counter,
    garbage_collection_duration: Histogram,
}

fn generate_test_data(base: f64) -> Registry {
    let reg = Registry::new();
    let metrics = new_test_syncer_metrics(&reg);
    metrics.meta_sync.inc_by(base);
    metrics.meta_sync_failures.inc_by(2.0 * base);
    metrics.meta_sync_duration.observe(3.0 * base / 10000.0);
    metrics
        .meta_blocks_synced
        .with_label_values(&["loaded"])
        .add(10.0);
    metrics.meta_loads.inc_by(3.0 * base);
    metrics.meta_cached_loads.inc_by(4.0 * base);
    metrics.meta_disk_loads.inc_by(8.0 * base);
    metrics.garbage_collections.inc_by(5.0 * base);
    metrics.garbage_collection_failures.inc_by(6.0 * base);
    metrics
        .garbage_collection_duration
        .observe(7.0 * base / 10000.0);
    reg
}

fn encode(reg: &Registry) -> String {
    let encoder = TextEncoder::new();
    let mut buf = Vec::new();
    encoder.encode(&reg.gather(), &mut buf).expect("encode");
    String::from_utf8(buf).expect("utf8")
}

fn family<'a>(
    families: &'a [prometheus::proto::MetricFamily],
    name: &str,
) -> Option<&'a prometheus::proto::MetricFamily> {
    families.iter().find(|family| family.get_name() == name)
}

// Upstream: pkg/compactor/syncer_metrics_test.go::TestSyncerMetrics
#[test]
fn test_syncer_metrics() {
    let reg = Registry::new();
    let metrics = AggregatedSyncerMetrics::new(Some(&reg)).expect("metrics");
    metrics.gather_thanos_syncer_metrics(&generate_test_data(12345.0));
    metrics.gather_thanos_syncer_metrics(&generate_test_data(76543.0));
    metrics.gather_thanos_syncer_metrics(&generate_test_data(22222.0));
    // total base = 111110

    let encoded = encode(&reg);
    let mut expected = String::from(
        r#"
# HELP cortex_compactor_meta_blocks_synced Number of block metadata synced
# TYPE cortex_compactor_meta_blocks_synced gauge
cortex_compactor_meta_blocks_synced{state="loaded"} 30

# HELP cortex_compactor_meta_cached_loads Block metadata loads served from in-memory cache
# TYPE cortex_compactor_meta_cached_loads counter
cortex_compactor_meta_cached_loads 444440

# HELP cortex_compactor_meta_disk_loads Block metadata loads served from local disk
# TYPE cortex_compactor_meta_disk_loads counter
cortex_compactor_meta_disk_loads 888880

# HELP cortex_compactor_meta_loads_total Total number of block metadata load attempts
# TYPE cortex_compactor_meta_loads_total counter
cortex_compactor_meta_loads_total 333330

# HELP cortex_compactor_meta_sync_failures_total Total blocks metadata synchronization failures.
# TYPE cortex_compactor_meta_sync_failures_total counter
cortex_compactor_meta_sync_failures_total 222220

# HELP cortex_compactor_meta_syncs_total Total blocks metadata synchronization attempts.
# TYPE cortex_compactor_meta_syncs_total counter
cortex_compactor_meta_syncs_total 111110
"#,
    );
    let actual = encoded
        .lines()
        .filter(|line| {
            !line.starts_with("# HELP cortex_compactor_meta_sync_duration_seconds")
                && !line.starts_with("# TYPE cortex_compactor_meta_sync_duration_seconds")
                && !line.starts_with("cortex_compactor_meta_sync_duration_seconds")
                && !line.starts_with("# HELP cortex_compactor_garbage_collection_duration_seconds")
                && !line.starts_with("# TYPE cortex_compactor_garbage_collection_duration_seconds")
                && !line.starts_with("cortex_compactor_garbage_collection_duration_seconds")
                && !line.starts_with("# HELP cortex_compactor_garbage_collection_total")
                && !line.starts_with("# TYPE cortex_compactor_garbage_collection_total")
                && !line.starts_with("cortex_compactor_garbage_collection_total")
                && !line.starts_with("# HELP cortex_compactor_garbage_collection_failures_total")
                && !line.starts_with("# TYPE cortex_compactor_garbage_collection_failures_total")
                && !line.starts_with("cortex_compactor_garbage_collection_failures_total")
                && !line.starts_with("# EOF")
        })
        .collect::<Vec<_>>()
        .join(
            "
",
        );
    expected = expected
        .lines()
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(
            "
",
        );
    assert_eq!(expected, actual.trim());

    let families = reg.gather();
    let meta_sync_duration = family(&families, "cortex_compactor_meta_sync_duration_seconds")
        .expect("meta sync duration");
    let histogram = meta_sync_duration.get_metric()[0].get_histogram();
    assert_eq!(3, histogram.get_sample_count());
    assert!((histogram.get_sample_sum() - 33.333).abs() < 1e-9);
    assert_bucket(histogram, 6.0, 1);
    assert_bucket(histogram, 9.0, 2);
    assert_bucket(histogram, 20.0, 2);
    assert_bucket(histogram, 30.0, 3);
    assert_bucket(histogram, f64::INFINITY, 3);

    let garbage_collection =
        family(&families, "cortex_compactor_garbage_collection_total").expect("gc total");
    assert_eq!(
        555550.0,
        garbage_collection.get_metric()[0].get_counter().get_value()
    );
    let garbage_collection_failures = family(
        &families,
        "cortex_compactor_garbage_collection_failures_total",
    )
    .expect("gc failures");
    assert_eq!(
        666660.0,
        garbage_collection_failures.get_metric()[0]
            .get_counter()
            .get_value()
    );
    let garbage_collection_duration = family(
        &families,
        "cortex_compactor_garbage_collection_duration_seconds",
    )
    .expect("gc duration");
    let histogram = garbage_collection_duration.get_metric()[0].get_histogram();
    assert_eq!(3, histogram.get_sample_count());
    assert!((histogram.get_sample_sum() - 77.777).abs() < 1e-9);
    assert_bucket(histogram, 9.0, 1);
    assert_bucket(histogram, 20.0, 2);
    assert_bucket(histogram, 60.0, 3);
    assert_bucket(histogram, 90.0, 3);
    assert_bucket(histogram, 120.0, 3);
}

fn assert_bucket(histogram: &prometheus::proto::Histogram, bound: f64, count: u64) {
    let bucket = histogram
        .get_bucket()
        .iter()
        .find(|bucket| bucket.get_upper_bound() == bound)
        .unwrap_or_else(|| panic!("missing bucket {bound}"));
    assert_eq!(count, bucket.get_cumulative_count());
}
