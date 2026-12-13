//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/subqueryspinoff/metrics.go.

use prometheus::core::Collector;
use prometheus::{
    exponential_buckets, Counter, CounterVec, Histogram, HistogramOpts, Opts, Registry,
};

pub const SKIPPED_REASON_PARSING_FAILED: &str = "parsing-failed";
pub const SKIPPED_REASON_MAPPING_FAILED: &str = "mapping-failed";
pub const SKIPPED_REASON_NO_SUBQUERIES: &str = "no-subqueries";
pub const SKIPPED_REASON_DOWNSTREAM_QUERIES: &str = "too-many-downstream-queries";

fn counter(name: &str, help: &str) -> Counter {
    Counter::with_opts(Opts::new(name, help)).unwrap_or_else(|_| {
        Counter::with_opts(Opts::new("invalid", "invalid"))
            .unwrap_or_else(|_| std::process::abort())
    })
}

fn counter_vec(name: &str, help: &str, labels: &[&str]) -> CounterVec {
    CounterVec::new(Opts::new(name, help), labels).unwrap_or_else(|_| {
        CounterVec::new(Opts::new("invalid", "invalid"), labels)
            .unwrap_or_else(|_| std::process::abort())
    })
}

fn histogram(name: &str, help: &str, buckets: Vec<f64>) -> Histogram {
    Histogram::with_opts(HistogramOpts::new(name, help).buckets(buckets)).unwrap_or_else(|_| {
        Histogram::with_opts(HistogramOpts::new("invalid", "invalid"))
            .unwrap_or_else(|_| std::process::abort())
    })
}

#[derive(Clone)]
pub struct Metrics {
    pub spin_off_attempts: Counter,
    pub spin_off_successes: Counter,
    pub spin_off_skipped: CounterVec,
    pub spun_off_subqueries: Counter,
    pub spun_off_subqueries_per_query: Histogram,
}

impl Metrics {
    pub fn new(registry: Option<&Registry>) -> Self {
        let metrics = Self {
            spin_off_attempts: counter(
                "cortex_frontend_subquery_spinoff_attempts_total",
                "Total number of queries the query-frontend attempted to spin-off subqueries from.",
            ),
            spin_off_successes: counter(
                "cortex_frontend_subquery_spinoff_successes_total",
                "Total number of queries the query-frontend successfully spun off subqueries from.",
            ),
            spin_off_skipped: counter_vec(
                "cortex_frontend_subquery_spinoff_skipped_total",
                "Total number of queries the query-frontend skipped or failed to spin-off subqueries from.",
                &["reason"],
            ),
            spun_off_subqueries: counter(
                "cortex_frontend_spun_off_subqueries_total",
                "Total number of subqueries that were spun off.",
            ),
            spun_off_subqueries_per_query: histogram(
                "cortex_frontend_spun_off_subqueries_per_query",
                "Number of subqueries spun off from a single query.",
                exponential_buckets(2.0, 2.0, 10).unwrap_or_default(),
            ),
        };
        for reason in [
            SKIPPED_REASON_PARSING_FAILED,
            SKIPPED_REASON_MAPPING_FAILED,
            SKIPPED_REASON_NO_SUBQUERIES,
            SKIPPED_REASON_DOWNSTREAM_QUERIES,
        ] {
            metrics.spin_off_skipped.with_label_values(&[reason]);
        }
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(metrics.spin_off_attempts.clone()));
            let _ = registry.register(Box::new(metrics.spin_off_successes.clone()));
            let _ = registry.register(Box::new(metrics.spin_off_skipped.clone()));
            let _ = registry.register(Box::new(metrics.spun_off_subqueries.clone()));
            let _ = registry.register(Box::new(metrics.spun_off_subqueries_per_query.clone()));
        }
        metrics
    }

    pub fn skipped_count(&self, reason: &str) -> f64 {
        self.spin_off_skipped.with_label_values(&[reason]).get()
    }

    pub fn histogram_sample_count(&self) -> u64 {
        for family in self.spun_off_subqueries_per_query.collect() {
            if let Some(metric) = family.get_metric().first() {
                return metric.get_histogram().get_sample_count();
            }
        }
        0
    }
}
