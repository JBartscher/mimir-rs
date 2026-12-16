#![allow(clippy::unwrap_used)]
//! Regression tests for relative duration histograms, trace options and HTTP conn-limit wiring.

use mimir_query_tee::server::validate_server_config;
use mimir_query_tee::trace::TraceOptions;
use mimir_query_tee::{ProxyMetrics, QueryTeeServerConfig};
use prometheus::Registry;

#[test]
fn relative_duration_histograms_have_no_classic_finite_buckets() {
    let registry = Registry::new();
    let metrics = ProxyMetrics::new(Some(&registry));
    metrics
        .relative_duration
        .with_label_values(&["route-a", "backend-b"])
        .observe(-0.75);
    metrics
        .proportional_duration
        .with_label_values(&["route-a", "backend-b"])
        .observe(-0.25);
    let families = registry.gather();
    for name in [
        "cortex_querytee_backend_response_relative_duration_seconds",
        "cortex_querytee_backend_response_relative_duration_proportional",
    ] {
        let family = families.iter().find(|f| f.get_name() == name).unwrap();
        let histogram = family.get_metric()[0].get_histogram();
        assert_eq!(0, histogram.get_bucket().len(), "{name}");
        assert_eq!(1, histogram.get_sample_count(), "{name}");
        assert!(histogram.get_sample_sum() < 0.0, "{name}");
    }
}

#[test]
fn http_conn_limit_is_accepted() {
    let mut cfg = QueryTeeServerConfig::default();
    cfg.server.http_listen_conn_limit = 10;
    assert!(validate_server_config(&cfg).is_ok());
}

#[test]
fn trace_options_always_exclude_credentials() {
    let opts = TraceOptions::new(true, true, "x-extra");
    assert!(opts.create_new_traces && opts.trace_headers);
    for h in ["Authorization", "Cookie", "X-Csrf-Token", "X-Extra"] {
        assert!(opts.excluded_headers.contains(h), "{h}");
    }
}
