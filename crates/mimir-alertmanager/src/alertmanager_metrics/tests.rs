// Upstream test ports for alertmanager_metrics.go.

use super::*;
use prometheus::{Histogram, HistogramOpts, IntCounter, IntGauge};

fn counter(reg: &Registry, name: &str, value: u64) {
    let metric = IntCounter::new(name, "help").unwrap();
    metric.inc_by(value);
    reg.register(Box::new(metric)).unwrap();
}

fn gauge(reg: &Registry, name: &str, labels: &[&str], value: i64) {
    let metric = IntGauge::new(name, "help").unwrap();
    metric.set(value);
    reg.register(Box::new(metric)).unwrap();
    let _ = labels;
}

// Upstream: pkg/alertmanager/alertmanager_metrics_test.go::TestAlertmanagerMetricsStore
#[test]
fn test_alertmanager_metrics_store() {
    let metrics = AlertmanagerMetrics::new();
    for (user, base) in [("user1", 1u64), ("user2", 10), ("user3", 100)] {
        let reg = Arc::new(Registry::new());
        counter(&reg, "alertmanager_alerts_received_total", 10 * base);
        counter(&reg, "alertmanager_alerts_invalid_total", 2 * base);
        gauge(&reg, "alertmanager_alerts", &[], base as i64);
        gauge(&reg, "alertmanager_config_hash", &[], 0);
        let histogram = Histogram::with_opts(HistogramOpts::new(
            "alertmanager_notification_latency_seconds",
            "help",
        ))
        .unwrap();
        histogram.observe(base as f64);
        reg.register(Box::new(histogram)).unwrap();
        metrics.add_user_registry(user, reg);
    }

    let names = metrics.describe_names();
    assert!(names.contains(&"cortex_alertmanager_alerts"));
    assert!(names.contains(&"cortex_alertmanager_notifications_total"));
    assert_eq!(ALL_DESCS.len(), 47);

    let gathered = metrics.gather();
    let received = gathered
        .iter()
        .find(|mf| mf.get_name() == "cortex_alertmanager_alerts_received_total")
        .unwrap();
    assert_eq!(received.get_metric().len(), 3);
    for (idx, user) in ["user1", "user2", "user3"].iter().enumerate() {
        let metric = &received.get_metric()[idx];
        assert!(metric
            .get_label()
            .iter()
            .any(|label| label.get_name() == "user" && label.get_value() == *user));
    }
    assert_eq!(
        received
            .get_metric()
            .iter()
            .map(|metric| metric.get_counter().get_value())
            .sum::<f64>(),
        1110.0
    );
}

// Live twin A5: skipped zero-valued per-tenant children must not be replaced
// by an unlabelled zero sample.
#[test]
fn per_tenant_zero_children_emit_no_unlabelled_sample() {
    let metrics = AlertmanagerMetrics::new();
    let idle = Arc::new(Registry::new());
    let alerts = prometheus::IntGaugeVec::new(
        prometheus::Opts::new("alertmanager_alerts", "help"),
        &["state"],
    )
    .unwrap();
    alerts.with_label_values(&["active"]).set(0);
    alerts.with_label_values(&["suppressed"]).set(0);
    idle.register(Box::new(alerts)).unwrap();
    counter(&idle, "alertmanager_alerts_received_total", 0);
    metrics.add_user_registry("idle", idle);

    let find = |gathered: &[proto::MetricFamily], name: &str| {
        gathered.iter().find(|mf| mf.get_name() == name).cloned()
    };
    let gathered = metrics.gather();
    assert!(find(&gathered, "cortex_alertmanager_alerts").is_none());
    assert!(find(&gathered, "cortex_alertmanager_alerts_received_total").is_none());

    let busy = Arc::new(Registry::new());
    let alerts = prometheus::IntGaugeVec::new(
        prometheus::Opts::new("alertmanager_alerts", "help"),
        &["state"],
    )
    .unwrap();
    alerts.with_label_values(&["active"]).set(2);
    alerts.with_label_values(&["suppressed"]).set(0);
    busy.register(Box::new(alerts)).unwrap();
    counter(&busy, "alertmanager_alerts_received_total", 2);
    metrics.add_user_registry("rules-demo", busy);

    let gathered = metrics.gather();
    let labels = |mf: &proto::MetricFamily| {
        mf.get_metric()
            .iter()
            .map(|m| {
                (
                    m.get_label()
                        .iter()
                        .map(|l| format!("{}={}", l.get_name(), l.get_value()))
                        .collect::<Vec<_>>()
                        .join(","),
                    m.get_gauge().get_value() + m.get_counter().get_value(),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        labels(&find(&gathered, "cortex_alertmanager_alerts").unwrap()),
        vec![("state=active,user=rules-demo".to_string(), 2.0)]
    );
    assert_eq!(
        labels(&find(&gathered, "cortex_alertmanager_alerts_received_total").unwrap()),
        vec![("user=rules-demo".to_string(), 2.0)]
    );
}

// Upstream: pkg/alertmanager/alertmanager_metrics_test.go::TestAlertmanagerMetricsRemoval
#[test]
fn test_alertmanager_metrics_removal() {
    let metrics = AlertmanagerMetrics::new();
    let reg = Arc::new(Registry::new());
    counter(&reg, "alertmanager_alerts_received_total", 1);
    gauge(&reg, "alertmanager_alerts", &[], 1);
    metrics.add_user_registry("user1", reg);
    metrics.remove_user_registry("user1");
    let gathered = metrics.gather();
    assert!(gathered
        .iter()
        .any(|mf| mf.get_name() == "cortex_alertmanager_alerts_received_total"));
    assert!(!gathered
        .iter()
        .any(|mf| mf.get_name() == "cortex_alertmanager_alerts"));
}
