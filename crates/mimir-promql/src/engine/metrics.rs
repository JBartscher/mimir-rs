//! Ported from github.com/prometheus/prometheus/promql/engine.go (engineMetrics, NewEngine).

use std::time::Duration;

use mimir_common::native_histogram::{Histogram, HistogramOpts, HistogramVec};
use mimir_common::summary::{Summary, SummaryOpts, SummaryVec};
use prometheus::{Counter, Gauge, Opts, Registry};

pub const SLICE_QUEUE_TIME: &str = "queue_time";
pub const SLICE_PREPARE_TIME: &str = "prepare_time";
pub const SLICE_INNER_EVAL: &str = "inner_eval";
pub const SLICE_RESULT_SORT: &str = "result_sort";

#[derive(Clone)]
pub struct SliceObserver {
    summary: Summary,
    histogram: std::sync::Arc<Histogram>,
}

impl SliceObserver {
    pub fn observe(&self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        self.summary.observe(seconds);
        self.histogram.observe(seconds);
    }
}

#[derive(Clone)]
pub struct EngineMetrics {
    pub current_queries: Gauge,
    pub max_concurrent_queries: Gauge,
    pub query_log_enabled: Gauge,
    pub query_log_failures: Counter,
    pub query_queue_time: SliceObserver,
    pub query_prepare_time: SliceObserver,
    pub query_inner_eval: SliceObserver,
    pub query_result_sort: SliceObserver,
    pub query_samples: Counter,
    pub query_samples_read: Counter,
    summary: SummaryVec,
    histogram: HistogramVec,
}

impl EngineMetrics {
    pub fn new() -> Self {
        let mut summary_opts =
            SummaryOpts::new("prometheus_engine_query_duration_seconds", "Query timings");
        summary_opts.objectives = vec![(0.5, 0.05), (0.9, 0.01), (0.99, 0.001)];
        let summary = SummaryVec::new(summary_opts, &["slice"]).expect("valid summary options");
        let histogram = HistogramVec::new(
            HistogramOpts::new(
                "prometheus_engine_query_duration_histogram_seconds",
                "The duration of various parts of PromQL query execution.",
            )
            .buckets(vec![0.01, 0.1, 1.0, 10.0])
            .native(1.1, 100, Duration::from_secs(3600)),
            &["slice"],
        )
        .expect("valid histogram options");
        let slice = |name: &str| SliceObserver {
            summary: summary.with_label_values(&[name]),
            histogram: histogram.with_label_values(&[name]),
        };
        let gauge = |name: &str, help: &str| {
            Gauge::with_opts(Opts::new(name, help)).expect("valid gauge options")
        };
        let counter = |name: &str, help: &str| {
            Counter::with_opts(Opts::new(name, help)).expect("valid counter options")
        };
        Self {
            current_queries: gauge("prometheus_engine_queries", "The current number of queries being executed or waiting."),
            max_concurrent_queries: gauge("prometheus_engine_queries_concurrent_max", "The max number of concurrent queries."),
            query_log_enabled: gauge("prometheus_engine_query_log_enabled", "State of the query log."),
            query_log_failures: counter("prometheus_engine_query_log_failures_total", "The number of query log failures."),
            query_queue_time: slice(SLICE_QUEUE_TIME),
            query_prepare_time: slice(SLICE_PREPARE_TIME),
            query_inner_eval: slice(SLICE_INNER_EVAL),
            query_result_sort: slice(SLICE_RESULT_SORT),
            query_samples: counter(
                "prometheus_engine_query_samples_total",
                "The total number of samples loaded by all queries (full window per step for range-vector).",
            ),
            query_samples_read: counter(
                "prometheus_engine_query_samples_read_total",
                "The total number of samples read by all queries (only new points per step for range-vector).",
            ),
            summary,
            histogram,
        }
    }

    /// Go `opts.Reg.MustRegister(...)` in NewEngine.
    pub fn register(&self, registry: &Registry) -> prometheus::Result<()> {
        registry.register(Box::new(self.current_queries.clone()))?;
        registry.register(Box::new(self.max_concurrent_queries.clone()))?;
        registry.register(Box::new(self.query_log_enabled.clone()))?;
        registry.register(Box::new(self.query_log_failures.clone()))?;
        registry.register(Box::new(self.query_samples.clone()))?;
        registry.register(Box::new(self.query_samples_read.clone()))?;
        registry.register(Box::new(self.summary.clone()))?;
        registry.register(Box::new(self.histogram.clone()))?;
        Ok(())
    }
}

impl Default for EngineMetrics {
    fn default() -> Self {
        Self::new()
    }
}
