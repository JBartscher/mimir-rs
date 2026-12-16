#![allow(clippy::unwrap_used)]
//! Metric names, labels, help and types registered by dskit `NewMemcachedClientWithConfig`
//! (cache/memcached_client.go, dns/provider.go).

use std::collections::BTreeMap;

use mimir_cache::memcached_client::{create_memcached_client, MemcachedClientConfig};
use prometheus::proto::MetricType;
use prometheus::Registry;

fn labels(metric: &prometheus::proto::Metric) -> BTreeMap<String, String> {
    metric
        .get_label()
        .iter()
        .map(|l| (l.get_name().to_string(), l.get_value().to_string()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn memcached_client_registers_client_info_and_dns_provider_metrics() {
    let registry = Registry::new();
    let config = MemcachedClientConfig {
        addresses: "127.0.0.1:11211".to_string(),
        ..Default::default()
    };
    let client =
        create_memcached_client("frontend-cache", config, None, Some(registry.clone())).unwrap();

    let families: BTreeMap<String, prometheus::proto::MetricFamily> = registry
        .gather()
        .into_iter()
        .map(|mf| (mf.get_name().to_string(), mf))
        .collect();
    let base = |extra: &[(&str, &str)]| {
        [("backend", "memcached"), ("name", "frontend-cache")]
            .iter()
            .chain(extra)
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect::<BTreeMap<String, String>>()
    };

    let info = &families["cache_client_info"];
    assert_eq!(
        info.get_help(),
        "A metric with a constant '1' value labeled by configuration options from which memcached client was configured."
    );
    assert_eq!(info.get_field_type(), MetricType::GAUGE);
    assert_eq!(info.get_metric().len(), 1);
    assert_eq!(info.get_metric()[0].get_gauge().get_value(), 1.0);
    assert_eq!(
        labels(&info.get_metric()[0]),
        base(&[
            ("max_async_buffer_size", "25000"),
            ("max_async_concurrency", "50"),
            ("max_get_multi_batch_size", "100"),
            ("max_get_multi_concurrency", "100"),
            ("max_idle_connections", "100"),
            ("max_item_size", "1048576"),
            ("min_idle_connections_headroom_percentage", "-1.000000.2"),
            ("timeout", "200ms"),
        ])
    );

    for (name, help) in [
        (
            "cache_dns_lookups_total",
            "The number of DNS lookups resolutions attempts",
        ),
        (
            "cache_dns_failures_total",
            "The number of DNS lookup failures",
        ),
    ] {
        let mf = &families[name];
        assert_eq!(mf.get_help(), help);
        assert_eq!(mf.get_field_type(), MetricType::COUNTER);
        assert_eq!(labels(&mf.get_metric()[0]), base(&[]));
        assert_eq!(mf.get_metric()[0].get_counter().get_value(), 0.0);
    }

    let results = &families["cache_dns_provider_results"];
    assert_eq!(
        results.get_help(),
        "The number of resolved endpoints for each configured address"
    );
    assert_eq!(results.get_field_type(), MetricType::GAUGE);
    assert_eq!(results.get_metric().len(), 1);
    assert_eq!(
        labels(&results.get_metric()[0]),
        base(&[("addr", "127.0.0.1:11211")])
    );
    assert_eq!(results.get_metric()[0].get_gauge().get_value(), 1.0);

    client.stop_client();
}
