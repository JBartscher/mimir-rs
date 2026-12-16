//! Engine metrics registered by github.com/prometheus/prometheus/promql/engine.go NewEngine.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_promql::engine::engine::{Engine, EngineOpts};
use mimir_promql::engine::storage::{Sample as StorageSample, StaticSeries, StorageSeries};
use mimir_promql::engine::ActiveQueryTracker;
use mimir_tsdb::labels::{Labels, LabelsBuilder};
use prometheus::proto::MetricFamily;
use prometheus::Registry;

fn families(registry: &Registry) -> BTreeMap<String, MetricFamily> {
    registry
        .gather()
        .into_iter()
        .map(|mf| (mf.get_name().to_string(), mf))
        .collect()
}

fn slice_count(mf: &MetricFamily, slice: &str) -> u64 {
    mf.get_metric()
        .iter()
        .find(|m| {
            m.get_label()
                .iter()
                .any(|l| l.get_name() == "slice" && l.get_value() == slice)
        })
        .map(|m| {
            if m.has_summary() {
                m.get_summary().get_sample_count()
            } else {
                m.get_histogram().get_sample_count()
            }
        })
        .unwrap_or_else(|| panic!("missing slice {slice}"))
}

fn queryable() -> Arc<StaticSeries> {
    let mut b = LabelsBuilder::new(Labels::empty());
    b.set("__name__", "up");
    let samples = (0..5)
        .map(|i| StorageSample {
            t: i * 15_000,
            st: 0,
            f: i as f64,
            h: None,
            fh: None,
        })
        .collect();
    Arc::new(StaticSeries::new(vec![Box::new(StorageSeries::new(
        b.labels(),
        samples,
    ))]))
}

#[test]
fn registers_engine_metrics_like_new_engine() {
    let registry = Registry::new();
    let _engine = Engine::new(EngineOpts {
        registry: Some(registry.clone()),
        ..EngineOpts::default()
    });
    let mfs = families(&registry);
    let names: Vec<&str> = mfs.keys().map(String::as_str).collect();
    assert_eq!(
        names,
        vec![
            "prometheus_engine_queries",
            "prometheus_engine_queries_concurrent_max",
            "prometheus_engine_query_duration_histogram_seconds",
            "prometheus_engine_query_duration_seconds",
            "prometheus_engine_query_log_enabled",
            "prometheus_engine_query_log_failures_total",
            "prometheus_engine_query_samples_read_total",
            "prometheus_engine_query_samples_total",
        ]
    );
    assert_eq!(
        mfs["prometheus_engine_queries_concurrent_max"].get_metric()[0]
            .get_gauge()
            .get_value(),
        -1.0
    );
    assert_eq!(
        mfs["prometheus_engine_query_log_enabled"].get_metric()[0]
            .get_gauge()
            .get_value(),
        0.0
    );
    for name in [
        "prometheus_engine_query_duration_seconds",
        "prometheus_engine_query_duration_histogram_seconds",
    ] {
        for slice in ["queue_time", "prepare_time", "inner_eval", "result_sort"] {
            assert_eq!(slice_count(&mfs[name], slice), 0, "{name} {slice}");
        }
    }
    let quantiles: Vec<f64> = mfs["prometheus_engine_query_duration_seconds"].get_metric()[0]
        .get_summary()
        .get_quantile()
        .iter()
        .map(|q| q.get_quantile())
        .collect();
    assert_eq!(quantiles, vec![0.5, 0.9, 0.99]);
    let buckets: Vec<f64> = mfs["prometheus_engine_query_duration_histogram_seconds"].get_metric()
        [0]
    .get_histogram()
    .get_bucket()
    .iter()
    .map(|b| b.get_upper_bound())
    .collect();
    assert_eq!(buckets, vec![0.01, 0.1, 1.0, 10.0]);
}

#[test]
fn concurrent_max_comes_from_active_query_tracker() {
    let registry = Registry::new();
    let _engine = Engine::new(EngineOpts {
        registry: Some(registry.clone()),
        active_query_tracker: Some(Arc::new(ActiveQueryTracker::new(7))),
        ..EngineOpts::default()
    });
    let mfs = families(&registry);
    assert_eq!(
        mfs["prometheus_engine_queries_concurrent_max"].get_metric()[0]
            .get_gauge()
            .get_value(),
        7.0
    );
}

#[test]
fn records_query_timings_and_samples() {
    let registry = Registry::new();
    let engine = Engine::new(EngineOpts {
        registry: Some(registry.clone()),
        ..EngineOpts::default()
    });
    let q = engine
        .new_range_query(queryable(), None, "up", 0, 60_000, 15_000)
        .unwrap();
    assert!(q.exec().error().is_none());
    let q = engine
        .new_instant_query(queryable(), None, "up", 60_000)
        .unwrap();
    assert!(q.exec().error().is_none());

    let mfs = families(&registry);
    assert_eq!(
        mfs["prometheus_engine_queries"].get_metric()[0]
            .get_gauge()
            .get_value(),
        0.0
    );
    assert!(
        mfs["prometheus_engine_query_samples_total"].get_metric()[0]
            .get_counter()
            .get_value()
            >= 6.0
    );
    assert!(
        mfs["prometheus_engine_query_samples_read_total"].get_metric()[0]
            .get_counter()
            .get_value()
            > 0.0
    );
    for name in [
        "prometheus_engine_query_duration_seconds",
        "prometheus_engine_query_duration_histogram_seconds",
    ] {
        assert_eq!(
            slice_count(&mfs[name], "queue_time"),
            0,
            "no active query tracker"
        );
        assert_eq!(slice_count(&mfs[name], "prepare_time"), 2);
        assert_eq!(slice_count(&mfs[name], "inner_eval"), 2);
        assert_eq!(
            slice_count(&mfs[name], "result_sort"),
            1,
            "only the range query sorts a matrix"
        );
    }
}

#[test]
#[should_panic(expected = "registering PromQL engine metrics")]
fn duplicate_registration_panics_like_must_register() {
    let registry = Registry::new();
    let _a = Engine::new(EngineOpts {
        registry: Some(registry.clone()),
        ..EngineOpts::default()
    });
    let _b = Engine::new(EngineOpts {
        registry: Some(registry),
        ..EngineOpts::default()
    });
}
