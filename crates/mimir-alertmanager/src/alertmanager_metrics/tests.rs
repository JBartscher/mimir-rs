// Upstream test ports for pkg/alertmanager/alertmanager_metrics_test.go.

use super::*;
use crate::tenant_metrics::TenantMetrics;
use prometheus::{Counter, CounterVec, Gauge, Opts};

const INTEGRATIONS: &[&str] = &[
    "email",
    "pagerduty",
    "wechat",
    "pushover",
    "slack",
    "opsgenie",
    "webhook",
    "victorops",
    "sns",
    "telegram",
];

const POSSIBLE_SUPPRESSED_REASON: &[&str] = &[
    "silence",
    "inhibition",
    "mute_time_interval",
    "active_time_interval",
];

fn register<C: prometheus::core::Collector + Clone + 'static>(reg: &Registry, c: &C) {
    reg.register(Box::new(c.clone())).unwrap();
}

/// Go `populateAlertmanager`: the per-tenant registry a tenant Alertmanager
/// fills, built from the production metric definitions plus the extra
/// families the Go test registers.
fn populate_alertmanager(base: f64) -> Arc<Registry> {
    let m = TenantMetrics::new();
    let reg = Arc::clone(&m.registry);
    let gauge = |name: &str, state: &str, value: f64| {
        let g = Gauge::with_opts(Opts::new(name, "help").const_label("state", state)).unwrap();
        g.set(value);
        register(&reg, &g);
    };

    m.silences.gc_duration.observe(base);
    m.silences.snapshot_duration.observe(base);
    m.silences.snapshot_size.add(base);
    m.silences.queries_total.inc_by(base as u64);
    m.silences.query_errors_total.inc_by(base as u64);
    m.silences.query_duration.observe(base);
    m.silences.propagated_messages_total.inc_by(base as u64);
    gauge("alertmanager_silences", "active", base);
    gauge("alertmanager_silences", "expired", base * 2.0);
    gauge("alertmanager_silences", "pending", base * 3.0);
    m.silences.maintenance_total.inc_by(base as u64);
    m.silences.maintenance_errors_total.inc_by(base as u64);

    m.nflog.gc_duration.observe(base);
    m.nflog.snapshot_duration.observe(base);
    m.nflog.snapshot_size.add(base);
    m.nflog.queries_total.inc_by(base as u64);
    m.nflog.query_errors_total.inc_by(base as u64);
    m.nflog.query_duration.observe(base);
    m.nflog.propagated_messages_total.inc_by(base as u64);
    m.nflog.maintenance_total.inc_by(base as u64);
    m.nflog.maintenance_errors_total.inc_by(base as u64);

    for (i, integration) in INTEGRATIONS.iter().enumerate() {
        let v = (base * i as f64) as u64;
        m.notify
            .notifications_total
            .with_label_values(&[integration])
            .inc_by(v);
        m.notify
            .notifications_failed_total
            .with_label_values(&[integration, "clientError"])
            .inc_by(v);
        m.notify
            .notification_requests_total
            .with_label_values(&[integration])
            .inc_by(v);
        m.notify
            .notification_requests_failed_total
            .with_label_values(&[integration])
            .inc_by(v);
        m.notify
            .notification_latency_seconds
            .with_label_values(&[integration])
            .observe(base * i as f64 * 0.025);
    }
    for (i, reason) in POSSIBLE_SUPPRESSED_REASON.iter().enumerate() {
        m.notify
            .notifications_suppressed_total
            .with_label_values(&[reason])
            .inc_by((base * i as f64) as u64);
    }

    gauge("alertmanager_alerts", "active", base);
    gauge("alertmanager_alerts", "suppressed", base * 2.0);

    let v1 = CounterVec::new(
        Opts::new(
            "alertmanager_alerts_received_total",
            "The total number of received alerts.",
        )
        .const_label("version", "v1"),
        &["status"],
    )
    .unwrap();
    register(&reg, &v1);
    let v1_invalid = Counter::with_opts(
        Opts::new(
            "alertmanager_alerts_invalid_total",
            "The total number of received alerts that were invalid.",
        )
        .const_label("version", "v1"),
    )
    .unwrap();
    register(&reg, &v1_invalid);
    v1.with_label_values(&["firing"]).inc_by(base * 2.0);
    v1_invalid.inc_by(base);
    v1.with_label_values(&["resolved"]).inc_by(base * 3.0);
    m.api.firing.inc_by(base * 2.0);
    m.api.invalid.inc_by(base);
    m.api.resolved.inc_by(base * 3.0);

    let aggr_groups = Gauge::new("alertmanager_dispatcher_aggregation_groups", "help").unwrap();
    aggr_groups.set(base);
    register(&reg, &aggr_groups);
    m.dispatcher.processing_duration.observe(base);
    m.dispatcher
        .aggr_group_limit_reached
        .inc_by((base * 2.0) as u64);

    let count = Gauge::new("alertmanager_alerts_limiter_current_alerts", "help").unwrap();
    count.set(10.0 * base);
    register(&reg, &count);
    let size = Gauge::new(
        "alertmanager_alerts_limiter_current_alerts_size_bytes",
        "help",
    )
    .unwrap();
    size.set(100.0 * base);
    register(&reg, &size);
    m.insert_limited.inc_by((7.0 * base) as u64);

    drop(m);
    reg
}

fn main_registry(metrics: &Arc<AlertmanagerMetrics>) -> Registry {
    struct Shared(Arc<AlertmanagerMetrics>);
    impl Collector for Shared {
        fn desc(&self) -> Vec<&Desc> {
            self.0.desc()
        }
        fn collect(&self) -> Vec<proto::MetricFamily> {
            self.0.collect()
        }
    }
    let reg = Registry::new();
    reg.register(Box::new(Shared(Arc::clone(metrics)))).unwrap();
    reg
}

// Upstream: pkg/alertmanager/alertmanager_metrics_test.go::TestAlertmanagerMetricsStore
#[test]
fn test_alertmanager_metrics_store() {
    let metrics = Arc::new(AlertmanagerMetrics::new());
    let main = main_registry(&metrics);
    metrics.add_user_registry("user1", populate_alertmanager(1.0));
    metrics.add_user_registry("user2", populate_alertmanager(10.0));
    metrics.add_user_registry("user3", populate_alertmanager(100.0));
    gather_and_compare(&main, STORE_EXPECTED).unwrap();
}

// Upstream: pkg/alertmanager/alertmanager_metrics_test.go::TestAlertmanagerMetricsRemoval
#[test]
fn test_alertmanager_metrics_removal() {
    let metrics = Arc::new(AlertmanagerMetrics::new());
    let main = main_registry(&metrics);
    metrics.add_user_registry("user1", populate_alertmanager(1.0));
    metrics.add_user_registry("user2", populate_alertmanager(10.0));
    metrics.add_user_registry("user3", populate_alertmanager(100.0));
    gather_and_compare(&main, REMOVAL_BEFORE_EXPECTED).unwrap();

    metrics.remove_user_registry("user3");
    gather_and_compare(&main, REMOVAL_AFTER_EXPECTED).unwrap();
}

// Live twin A5: an idle tenant's zero per-tenant children are omitted, and
// unlabelled sums are still emitted without any tenant.
#[test]
fn idle_tenant_omits_zero_per_tenant_families() {
    let metrics = Arc::new(AlertmanagerMetrics::new());
    let names = |m: &AlertmanagerMetrics| {
        m.gather()
            .iter()
            .map(|mf| mf.get_name().to_string())
            .collect::<Vec<_>>()
    };
    let none = names(&metrics);
    assert!(none.contains(&"cortex_alertmanager_nflog_queries_total".to_string()));
    assert!(!none.contains(&"cortex_alertmanager_alerts".to_string()));
    assert!(!none.contains(&"cortex_alertmanager_alerts_insert_limited_total".to_string()));

    let idle = TenantMetrics::new();
    metrics.add_user_registry("idle", Arc::clone(&idle.registry));
    let idle_names = names(&metrics);
    assert!(!idle_names.contains(&"cortex_alertmanager_alerts_received_total".to_string()));
    assert!(idle_names.contains(&"cortex_alertmanager_alerts_insert_limited_total".to_string()));
    assert!(idle_names.contains(&"cortex_alertmanager_config_hash".to_string()));

    idle.api.firing.inc();
    let received = metrics
        .gather()
        .into_iter()
        .find(|mf| mf.get_name() == "cortex_alertmanager_alerts_received_total")
        .unwrap();
    assert_eq!(received.get_metric().len(), 1);
    assert_eq!(received.get_metric()[0].get_counter().get_value(), 1.0);
    assert_eq!(received.get_metric()[0].get_label()[0].get_value(), "idle");
}

const STORE_EXPECTED: &str = r#"
# HELP cortex_alertmanager_alerts How many alerts by state.
# TYPE cortex_alertmanager_alerts gauge
cortex_alertmanager_alerts{state="active",user="user1"} 1
cortex_alertmanager_alerts{state="active",user="user2"} 10
cortex_alertmanager_alerts{state="active",user="user3"} 100
cortex_alertmanager_alerts{state="suppressed",user="user1"} 2
cortex_alertmanager_alerts{state="suppressed",user="user2"} 20
cortex_alertmanager_alerts{state="suppressed",user="user3"} 200
# HELP cortex_alertmanager_alerts_invalid_total The total number of received alerts that were invalid.
# TYPE cortex_alertmanager_alerts_invalid_total counter
cortex_alertmanager_alerts_invalid_total{user="user1"} 2
cortex_alertmanager_alerts_invalid_total{user="user2"} 20
cortex_alertmanager_alerts_invalid_total{user="user3"} 200
# HELP cortex_alertmanager_alerts_received_total The total number of received alerts.
# TYPE cortex_alertmanager_alerts_received_total counter
cortex_alertmanager_alerts_received_total{user="user1"} 10
cortex_alertmanager_alerts_received_total{user="user2"} 100
cortex_alertmanager_alerts_received_total{user="user3"} 1000
# HELP cortex_alertmanager_config_hash Hash of the currently loaded alertmanager configuration. Note that this is not a cryptographically strong hash.
# TYPE cortex_alertmanager_config_hash gauge
cortex_alertmanager_config_hash{user="user1"} 0
cortex_alertmanager_config_hash{user="user2"} 0
cortex_alertmanager_config_hash{user="user3"} 0
# HELP cortex_alertmanager_nflog_gc_duration_seconds Duration of the last notification log garbage collection cycle.
# TYPE cortex_alertmanager_nflog_gc_duration_seconds summary
cortex_alertmanager_nflog_gc_duration_seconds_sum 111
cortex_alertmanager_nflog_gc_duration_seconds_count 3
# HELP cortex_alertmanager_nflog_gossip_messages_propagated_total Number of received gossip messages that have been further gossiped.
# TYPE cortex_alertmanager_nflog_gossip_messages_propagated_total counter
cortex_alertmanager_nflog_gossip_messages_propagated_total 111
# HELP cortex_alertmanager_nflog_maintenance_errors_total How many maintenances were executed for the notification log that failed.
# TYPE cortex_alertmanager_nflog_maintenance_errors_total counter
cortex_alertmanager_nflog_maintenance_errors_total 111
# HELP cortex_alertmanager_nflog_maintenance_total How many maintenances were executed for the notification log.
# TYPE cortex_alertmanager_nflog_maintenance_total counter
cortex_alertmanager_nflog_maintenance_total 111
# HELP cortex_alertmanager_nflog_queries_total Number of notification log queries were received.
# TYPE cortex_alertmanager_nflog_queries_total counter
cortex_alertmanager_nflog_queries_total 111
# HELP cortex_alertmanager_nflog_query_duration_seconds Duration of notification log query evaluation.
# TYPE cortex_alertmanager_nflog_query_duration_seconds histogram
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.005"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.01"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.025"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.05"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.1"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.25"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.5"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="1"} 1
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="2.5"} 1
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="5"} 1
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="10"} 2
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="+Inf"} 3
cortex_alertmanager_nflog_query_duration_seconds_sum 111
cortex_alertmanager_nflog_query_duration_seconds_count 3
# HELP cortex_alertmanager_nflog_query_errors_total Number notification log received queries that failed.
# TYPE cortex_alertmanager_nflog_query_errors_total counter
cortex_alertmanager_nflog_query_errors_total 111
# HELP cortex_alertmanager_nflog_snapshot_duration_seconds Duration of the last notification log snapshot.
# TYPE cortex_alertmanager_nflog_snapshot_duration_seconds summary
cortex_alertmanager_nflog_snapshot_duration_seconds_sum 111
cortex_alertmanager_nflog_snapshot_duration_seconds_count 3
# HELP cortex_alertmanager_nflog_snapshot_size_bytes Size of the last notification log snapshot in bytes.
# TYPE cortex_alertmanager_nflog_snapshot_size_bytes gauge
cortex_alertmanager_nflog_snapshot_size_bytes 111
# HELP cortex_alertmanager_notification_latency_seconds The latency of notifications in seconds.
# TYPE cortex_alertmanager_notification_latency_seconds histogram
cortex_alertmanager_notification_latency_seconds_bucket{le="1"} 16
cortex_alertmanager_notification_latency_seconds_bucket{le="5"} 23
cortex_alertmanager_notification_latency_seconds_bucket{le="10"} 25
cortex_alertmanager_notification_latency_seconds_bucket{le="15"} 27
cortex_alertmanager_notification_latency_seconds_bucket{le="20"} 29
cortex_alertmanager_notification_latency_seconds_bucket{le="+Inf"} 30
cortex_alertmanager_notification_latency_seconds_sum 124.875
cortex_alertmanager_notification_latency_seconds_count 30
# HELP cortex_alertmanager_notifications_failed_total The total number of failed notifications.
# TYPE cortex_alertmanager_notifications_failed_total counter
cortex_alertmanager_notifications_failed_total{integration="opsgenie",reason="clientError",user="user1"} 5
cortex_alertmanager_notifications_failed_total{integration="opsgenie",reason="clientError",user="user2"} 50
cortex_alertmanager_notifications_failed_total{integration="opsgenie",reason="clientError",user="user3"} 500
cortex_alertmanager_notifications_failed_total{integration="pagerduty",reason="clientError",user="user1"} 1
cortex_alertmanager_notifications_failed_total{integration="pagerduty",reason="clientError",user="user2"} 10
cortex_alertmanager_notifications_failed_total{integration="pagerduty",reason="clientError",user="user3"} 100
cortex_alertmanager_notifications_failed_total{integration="pushover",reason="clientError",user="user1"} 3
cortex_alertmanager_notifications_failed_total{integration="pushover",reason="clientError",user="user2"} 30
cortex_alertmanager_notifications_failed_total{integration="pushover",reason="clientError",user="user3"} 300
cortex_alertmanager_notifications_failed_total{integration="slack",reason="clientError",user="user1"} 4
cortex_alertmanager_notifications_failed_total{integration="slack",reason="clientError",user="user2"} 40
cortex_alertmanager_notifications_failed_total{integration="slack",reason="clientError",user="user3"} 400
cortex_alertmanager_notifications_failed_total{integration="victorops",reason="clientError",user="user1"} 7
cortex_alertmanager_notifications_failed_total{integration="victorops",reason="clientError",user="user2"} 70
cortex_alertmanager_notifications_failed_total{integration="victorops",reason="clientError",user="user3"} 700
cortex_alertmanager_notifications_failed_total{integration="webhook",reason="clientError",user="user1"} 6
cortex_alertmanager_notifications_failed_total{integration="webhook",reason="clientError",user="user2"} 60
cortex_alertmanager_notifications_failed_total{integration="webhook",reason="clientError",user="user3"} 600
cortex_alertmanager_notifications_failed_total{integration="wechat",reason="clientError",user="user1"} 2
cortex_alertmanager_notifications_failed_total{integration="wechat",reason="clientError",user="user2"} 20
cortex_alertmanager_notifications_failed_total{integration="wechat",reason="clientError",user="user3"} 200
cortex_alertmanager_notifications_failed_total{integration="sns",reason="clientError",user="user1"} 8
cortex_alertmanager_notifications_failed_total{integration="sns",reason="clientError",user="user2"} 80
cortex_alertmanager_notifications_failed_total{integration="sns",reason="clientError",user="user3"} 800
cortex_alertmanager_notifications_failed_total{integration="telegram",reason="clientError",user="user1"} 9
cortex_alertmanager_notifications_failed_total{integration="telegram",reason="clientError",user="user2"} 90
cortex_alertmanager_notifications_failed_total{integration="telegram",reason="clientError",user="user3"} 900
# HELP cortex_alertmanager_notifications_suppressed_total The total number of notifications suppressed for being silenced, inhibited, outside of active time intervals or within muted time intervals.
# TYPE cortex_alertmanager_notifications_suppressed_total counter
cortex_alertmanager_notifications_suppressed_total{reason="active_time_interval",user="user1"} 3
cortex_alertmanager_notifications_suppressed_total{reason="active_time_interval",user="user2"} 30
cortex_alertmanager_notifications_suppressed_total{reason="active_time_interval",user="user3"} 300
cortex_alertmanager_notifications_suppressed_total{reason="inhibition",user="user1"} 1
cortex_alertmanager_notifications_suppressed_total{reason="inhibition",user="user2"} 10
cortex_alertmanager_notifications_suppressed_total{reason="inhibition",user="user3"} 100
cortex_alertmanager_notifications_suppressed_total{reason="mute_time_interval",user="user1"} 2
cortex_alertmanager_notifications_suppressed_total{reason="mute_time_interval",user="user2"} 20
cortex_alertmanager_notifications_suppressed_total{reason="mute_time_interval",user="user3"} 200
# HELP cortex_alertmanager_notification_requests_total The total number of attempted notification requests.
# TYPE cortex_alertmanager_notification_requests_total counter
cortex_alertmanager_notification_requests_total{integration="opsgenie",user="user1"} 5
cortex_alertmanager_notification_requests_total{integration="opsgenie",user="user2"} 50
cortex_alertmanager_notification_requests_total{integration="opsgenie",user="user3"} 500
cortex_alertmanager_notification_requests_total{integration="pagerduty",user="user1"} 1
cortex_alertmanager_notification_requests_total{integration="pagerduty",user="user2"} 10
cortex_alertmanager_notification_requests_total{integration="pagerduty",user="user3"} 100
cortex_alertmanager_notification_requests_total{integration="pushover",user="user1"} 3
cortex_alertmanager_notification_requests_total{integration="pushover",user="user2"} 30
cortex_alertmanager_notification_requests_total{integration="pushover",user="user3"} 300
cortex_alertmanager_notification_requests_total{integration="slack",user="user1"} 4
cortex_alertmanager_notification_requests_total{integration="slack",user="user2"} 40
cortex_alertmanager_notification_requests_total{integration="slack",user="user3"} 400
cortex_alertmanager_notification_requests_total{integration="victorops",user="user1"} 7
cortex_alertmanager_notification_requests_total{integration="victorops",user="user2"} 70
cortex_alertmanager_notification_requests_total{integration="victorops",user="user3"} 700
cortex_alertmanager_notification_requests_total{integration="webhook",user="user1"} 6
cortex_alertmanager_notification_requests_total{integration="webhook",user="user2"} 60
cortex_alertmanager_notification_requests_total{integration="webhook",user="user3"} 600
cortex_alertmanager_notification_requests_total{integration="wechat",user="user1"} 2
cortex_alertmanager_notification_requests_total{integration="wechat",user="user2"} 20
cortex_alertmanager_notification_requests_total{integration="wechat",user="user3"} 200
cortex_alertmanager_notification_requests_total{integration="sns",user="user1"} 8
cortex_alertmanager_notification_requests_total{integration="sns",user="user2"} 80
cortex_alertmanager_notification_requests_total{integration="sns",user="user3"} 800
cortex_alertmanager_notification_requests_total{integration="telegram",user="user1"} 9
cortex_alertmanager_notification_requests_total{integration="telegram",user="user2"} 90
cortex_alertmanager_notification_requests_total{integration="telegram",user="user3"} 900
# HELP cortex_alertmanager_notification_requests_failed_total The total number of failed notification requests.
# TYPE cortex_alertmanager_notification_requests_failed_total counter
cortex_alertmanager_notification_requests_failed_total{integration="opsgenie",user="user1"} 5
cortex_alertmanager_notification_requests_failed_total{integration="opsgenie",user="user2"} 50
cortex_alertmanager_notification_requests_failed_total{integration="opsgenie",user="user3"} 500
cortex_alertmanager_notification_requests_failed_total{integration="pagerduty",user="user1"} 1
cortex_alertmanager_notification_requests_failed_total{integration="pagerduty",user="user2"} 10
cortex_alertmanager_notification_requests_failed_total{integration="pagerduty",user="user3"} 100
cortex_alertmanager_notification_requests_failed_total{integration="pushover",user="user1"} 3
cortex_alertmanager_notification_requests_failed_total{integration="pushover",user="user2"} 30
cortex_alertmanager_notification_requests_failed_total{integration="pushover",user="user3"} 300
cortex_alertmanager_notification_requests_failed_total{integration="slack",user="user1"} 4
cortex_alertmanager_notification_requests_failed_total{integration="slack",user="user2"} 40
cortex_alertmanager_notification_requests_failed_total{integration="slack",user="user3"} 400
cortex_alertmanager_notification_requests_failed_total{integration="victorops",user="user1"} 7
cortex_alertmanager_notification_requests_failed_total{integration="victorops",user="user2"} 70
cortex_alertmanager_notification_requests_failed_total{integration="victorops",user="user3"} 700
cortex_alertmanager_notification_requests_failed_total{integration="webhook",user="user1"} 6
cortex_alertmanager_notification_requests_failed_total{integration="webhook",user="user2"} 60
cortex_alertmanager_notification_requests_failed_total{integration="webhook",user="user3"} 600
cortex_alertmanager_notification_requests_failed_total{integration="wechat",user="user1"} 2
cortex_alertmanager_notification_requests_failed_total{integration="wechat",user="user2"} 20
cortex_alertmanager_notification_requests_failed_total{integration="wechat",user="user3"} 200
cortex_alertmanager_notification_requests_failed_total{integration="sns",user="user1"} 8
cortex_alertmanager_notification_requests_failed_total{integration="sns",user="user2"} 80
cortex_alertmanager_notification_requests_failed_total{integration="sns",user="user3"} 800
cortex_alertmanager_notification_requests_failed_total{integration="telegram",user="user1"} 9
cortex_alertmanager_notification_requests_failed_total{integration="telegram",user="user2"} 90
cortex_alertmanager_notification_requests_failed_total{integration="telegram",user="user3"} 900
# HELP cortex_alertmanager_notifications_total The total number of attempted notifications.
# TYPE cortex_alertmanager_notifications_total counter
cortex_alertmanager_notifications_total{integration="opsgenie",user="user1"} 5
cortex_alertmanager_notifications_total{integration="opsgenie",user="user2"} 50
cortex_alertmanager_notifications_total{integration="opsgenie",user="user3"} 500
cortex_alertmanager_notifications_total{integration="pagerduty",user="user1"} 1
cortex_alertmanager_notifications_total{integration="pagerduty",user="user2"} 10
cortex_alertmanager_notifications_total{integration="pagerduty",user="user3"} 100
cortex_alertmanager_notifications_total{integration="pushover",user="user1"} 3
cortex_alertmanager_notifications_total{integration="pushover",user="user2"} 30
cortex_alertmanager_notifications_total{integration="pushover",user="user3"} 300
cortex_alertmanager_notifications_total{integration="slack",user="user1"} 4
cortex_alertmanager_notifications_total{integration="slack",user="user2"} 40
cortex_alertmanager_notifications_total{integration="slack",user="user3"} 400
cortex_alertmanager_notifications_total{integration="victorops",user="user1"} 7
cortex_alertmanager_notifications_total{integration="victorops",user="user2"} 70
cortex_alertmanager_notifications_total{integration="victorops",user="user3"} 700
cortex_alertmanager_notifications_total{integration="webhook",user="user1"} 6
cortex_alertmanager_notifications_total{integration="webhook",user="user2"} 60
cortex_alertmanager_notifications_total{integration="webhook",user="user3"} 600
cortex_alertmanager_notifications_total{integration="wechat",user="user1"} 2
cortex_alertmanager_notifications_total{integration="wechat",user="user2"} 20
cortex_alertmanager_notifications_total{integration="wechat",user="user3"} 200
cortex_alertmanager_notifications_total{integration="sns",user="user1"} 8
cortex_alertmanager_notifications_total{integration="sns",user="user2"} 80
cortex_alertmanager_notifications_total{integration="sns",user="user3"} 800
cortex_alertmanager_notifications_total{integration="telegram",user="user1"} 9
cortex_alertmanager_notifications_total{integration="telegram",user="user2"} 90
cortex_alertmanager_notifications_total{integration="telegram",user="user3"} 900
# HELP cortex_alertmanager_silences How many silences by state.
# TYPE cortex_alertmanager_silences gauge
cortex_alertmanager_silences{state="active",user="user1"} 1
cortex_alertmanager_silences{state="active",user="user2"} 10
cortex_alertmanager_silences{state="active",user="user3"} 100
cortex_alertmanager_silences{state="expired",user="user1"} 2
cortex_alertmanager_silences{state="expired",user="user2"} 20
cortex_alertmanager_silences{state="expired",user="user3"} 200
cortex_alertmanager_silences{state="pending",user="user1"} 3
cortex_alertmanager_silences{state="pending",user="user2"} 30
cortex_alertmanager_silences{state="pending",user="user3"} 300
# HELP cortex_alertmanager_silences_gc_duration_seconds Duration of the last silence garbage collection cycle.
# TYPE cortex_alertmanager_silences_gc_duration_seconds summary
cortex_alertmanager_silences_gc_duration_seconds_sum 111
cortex_alertmanager_silences_gc_duration_seconds_count 3
# HELP cortex_alertmanager_silences_gossip_messages_propagated_total Number of received gossip messages that have been further gossiped.
# TYPE cortex_alertmanager_silences_gossip_messages_propagated_total counter
cortex_alertmanager_silences_gossip_messages_propagated_total 111
# HELP cortex_alertmanager_silences_maintenance_errors_total How many maintenances were executed for silences that failed.
# TYPE cortex_alertmanager_silences_maintenance_errors_total counter
cortex_alertmanager_silences_maintenance_errors_total 111
# HELP cortex_alertmanager_silences_maintenance_total How many maintenances were executed for silences.
# TYPE cortex_alertmanager_silences_maintenance_total counter
cortex_alertmanager_silences_maintenance_total 111
# HELP cortex_alertmanager_silences_queries_total How many silence queries were received.
# TYPE cortex_alertmanager_silences_queries_total counter
cortex_alertmanager_silences_queries_total 111
# HELP cortex_alertmanager_silences_query_duration_seconds Duration of silence query evaluation.
# TYPE cortex_alertmanager_silences_query_duration_seconds histogram
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.005"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.01"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.025"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.05"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.1"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.25"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.5"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="1"} 1
cortex_alertmanager_silences_query_duration_seconds_bucket{le="2.5"} 1
cortex_alertmanager_silences_query_duration_seconds_bucket{le="5"} 1
cortex_alertmanager_silences_query_duration_seconds_bucket{le="10"} 2
cortex_alertmanager_silences_query_duration_seconds_bucket{le="+Inf"} 3
cortex_alertmanager_silences_query_duration_seconds_sum 111
cortex_alertmanager_silences_query_duration_seconds_count 3
# HELP cortex_alertmanager_silences_query_errors_total How many silence received queries did not succeed.
# TYPE cortex_alertmanager_silences_query_errors_total counter
cortex_alertmanager_silences_query_errors_total 111
# HELP cortex_alertmanager_silences_snapshot_duration_seconds Duration of the last silence snapshot.
# TYPE cortex_alertmanager_silences_snapshot_duration_seconds summary
cortex_alertmanager_silences_snapshot_duration_seconds_sum 111
cortex_alertmanager_silences_snapshot_duration_seconds_count 3
# HELP cortex_alertmanager_silences_snapshot_size_bytes Size of the last silence snapshot in bytes.
# TYPE cortex_alertmanager_silences_snapshot_size_bytes gauge
cortex_alertmanager_silences_snapshot_size_bytes 111
# HELP cortex_alertmanager_state_fetch_replica_state_failed_total Number of times we have failed to read and merge the full state from another replica.
# TYPE cortex_alertmanager_state_fetch_replica_state_failed_total counter
cortex_alertmanager_state_fetch_replica_state_failed_total 0
# HELP cortex_alertmanager_state_fetch_replica_state_total Number of times we have tried to read and merge the full state from another replica.
# TYPE cortex_alertmanager_state_fetch_replica_state_total counter
cortex_alertmanager_state_fetch_replica_state_total 0
# HELP cortex_alertmanager_state_initial_sync_duration_seconds Time spent syncing initial state from peers or storage.
# TYPE cortex_alertmanager_state_initial_sync_duration_seconds histogram
cortex_alertmanager_state_initial_sync_duration_seconds_bucket{le="+Inf"} 0
cortex_alertmanager_state_initial_sync_duration_seconds_sum 0
cortex_alertmanager_state_initial_sync_duration_seconds_count 0
# HELP cortex_alertmanager_state_initial_sync_total Number of times we have tried to sync initial state from peers or storage.
# TYPE cortex_alertmanager_state_initial_sync_total counter
cortex_alertmanager_state_initial_sync_total 0
# HELP cortex_alertmanager_state_persist_failed_total Number of times we have failed to persist the running state to storage.
# TYPE cortex_alertmanager_state_persist_failed_total counter
cortex_alertmanager_state_persist_failed_total 0
# HELP cortex_alertmanager_state_persist_total Number of times we have tried to persist the running state to storage.
# TYPE cortex_alertmanager_state_persist_total counter
cortex_alertmanager_state_persist_total 0
# HELP cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total Number of times when dispatcher failed to create new aggregation group due to limit.
# TYPE cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total counter
cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total{user="user1"} 2
cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total{user="user2"} 20
cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total{user="user3"} 200
# HELP cortex_alertmanager_dispatcher_aggregation_groups Number of active aggregation groups
# TYPE cortex_alertmanager_dispatcher_aggregation_groups gauge
cortex_alertmanager_dispatcher_aggregation_groups 111
# HELP cortex_alertmanager_dispatcher_alert_processing_duration_seconds Summary of latencies for the processing of alerts.
# TYPE cortex_alertmanager_dispatcher_alert_processing_duration_seconds summary
cortex_alertmanager_dispatcher_alert_processing_duration_seconds_sum 111
cortex_alertmanager_dispatcher_alert_processing_duration_seconds_count 3
# HELP cortex_alertmanager_alerts_limiter_current_alerts Number of alerts tracked by alerts limiter.
# TYPE cortex_alertmanager_alerts_limiter_current_alerts gauge
cortex_alertmanager_alerts_limiter_current_alerts{user="user1"} 10
cortex_alertmanager_alerts_limiter_current_alerts{user="user2"} 100
cortex_alertmanager_alerts_limiter_current_alerts{user="user3"} 1000
# HELP cortex_alertmanager_alerts_limiter_current_alerts_size_bytes Total size of alerts tracked by alerts limiter.
# TYPE cortex_alertmanager_alerts_limiter_current_alerts_size_bytes gauge
cortex_alertmanager_alerts_limiter_current_alerts_size_bytes{user="user1"} 100
cortex_alertmanager_alerts_limiter_current_alerts_size_bytes{user="user2"} 1000
cortex_alertmanager_alerts_limiter_current_alerts_size_bytes{user="user3"} 10000
# HELP cortex_alertmanager_alerts_insert_limited_total Total number of failures to store alert due to hitting alertmanager limits.
# TYPE cortex_alertmanager_alerts_insert_limited_total counter
cortex_alertmanager_alerts_insert_limited_total{user="user1"} 7
cortex_alertmanager_alerts_insert_limited_total{user="user2"} 70
cortex_alertmanager_alerts_insert_limited_total{user="user3"} 700
"#;

const REMOVAL_BEFORE_EXPECTED: &str = r#"
# HELP cortex_alertmanager_alerts How many alerts by state.
# TYPE cortex_alertmanager_alerts gauge
cortex_alertmanager_alerts{state="active",user="user1"} 1
cortex_alertmanager_alerts{state="active",user="user2"} 10
cortex_alertmanager_alerts{state="active",user="user3"} 100
cortex_alertmanager_alerts{state="suppressed",user="user1"} 2
cortex_alertmanager_alerts{state="suppressed",user="user2"} 20
cortex_alertmanager_alerts{state="suppressed",user="user3"} 200
# HELP cortex_alertmanager_alerts_invalid_total The total number of received alerts that were invalid.
# TYPE cortex_alertmanager_alerts_invalid_total counter
cortex_alertmanager_alerts_invalid_total{user="user1"} 2
cortex_alertmanager_alerts_invalid_total{user="user2"} 20
cortex_alertmanager_alerts_invalid_total{user="user3"} 200
# HELP cortex_alertmanager_alerts_received_total The total number of received alerts.
# TYPE cortex_alertmanager_alerts_received_total counter
cortex_alertmanager_alerts_received_total{user="user1"} 10
cortex_alertmanager_alerts_received_total{user="user2"} 100
cortex_alertmanager_alerts_received_total{user="user3"} 1000
# HELP cortex_alertmanager_config_hash Hash of the currently loaded alertmanager configuration. Note that this is not a cryptographically strong hash.
# TYPE cortex_alertmanager_config_hash gauge
cortex_alertmanager_config_hash{user="user1"} 0
cortex_alertmanager_config_hash{user="user2"} 0
cortex_alertmanager_config_hash{user="user3"} 0
# HELP cortex_alertmanager_nflog_gc_duration_seconds Duration of the last notification log garbage collection cycle.
# TYPE cortex_alertmanager_nflog_gc_duration_seconds summary
cortex_alertmanager_nflog_gc_duration_seconds_sum 111
cortex_alertmanager_nflog_gc_duration_seconds_count 3
# HELP cortex_alertmanager_nflog_gossip_messages_propagated_total Number of received gossip messages that have been further gossiped.
# TYPE cortex_alertmanager_nflog_gossip_messages_propagated_total counter
cortex_alertmanager_nflog_gossip_messages_propagated_total 111
# HELP cortex_alertmanager_nflog_maintenance_errors_total How many maintenances were executed for the notification log that failed.
# TYPE cortex_alertmanager_nflog_maintenance_errors_total counter
cortex_alertmanager_nflog_maintenance_errors_total 111
# HELP cortex_alertmanager_nflog_maintenance_total How many maintenances were executed for the notification log.
# TYPE cortex_alertmanager_nflog_maintenance_total counter
cortex_alertmanager_nflog_maintenance_total 111
# HELP cortex_alertmanager_nflog_queries_total Number of notification log queries were received.
# TYPE cortex_alertmanager_nflog_queries_total counter
cortex_alertmanager_nflog_queries_total 111
# HELP cortex_alertmanager_nflog_query_duration_seconds Duration of notification log query evaluation.
# TYPE cortex_alertmanager_nflog_query_duration_seconds histogram
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.005"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.01"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.025"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.05"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.1"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.25"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.5"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="1"} 1
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="2.5"} 1
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="5"} 1
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="10"} 2
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="+Inf"} 3
cortex_alertmanager_nflog_query_duration_seconds_sum 111
cortex_alertmanager_nflog_query_duration_seconds_count 3
# HELP cortex_alertmanager_nflog_query_errors_total Number notification log received queries that failed.
# TYPE cortex_alertmanager_nflog_query_errors_total counter
cortex_alertmanager_nflog_query_errors_total 111
# HELP cortex_alertmanager_nflog_snapshot_duration_seconds Duration of the last notification log snapshot.
# TYPE cortex_alertmanager_nflog_snapshot_duration_seconds summary
cortex_alertmanager_nflog_snapshot_duration_seconds_sum 111
cortex_alertmanager_nflog_snapshot_duration_seconds_count 3
# HELP cortex_alertmanager_nflog_snapshot_size_bytes Size of the last notification log snapshot in bytes.
# TYPE cortex_alertmanager_nflog_snapshot_size_bytes gauge
cortex_alertmanager_nflog_snapshot_size_bytes 111
# HELP cortex_alertmanager_notification_latency_seconds The latency of notifications in seconds.
# TYPE cortex_alertmanager_notification_latency_seconds histogram
cortex_alertmanager_notification_latency_seconds_bucket{le="1"} 16
cortex_alertmanager_notification_latency_seconds_bucket{le="5"} 23
cortex_alertmanager_notification_latency_seconds_bucket{le="10"} 25
cortex_alertmanager_notification_latency_seconds_bucket{le="15"} 27
cortex_alertmanager_notification_latency_seconds_bucket{le="20"} 29
cortex_alertmanager_notification_latency_seconds_bucket{le="+Inf"} 30
cortex_alertmanager_notification_latency_seconds_sum 124.875
cortex_alertmanager_notification_latency_seconds_count 30
# HELP cortex_alertmanager_notification_requests_failed_total The total number of failed notification requests.
# TYPE cortex_alertmanager_notification_requests_failed_total counter
cortex_alertmanager_notification_requests_failed_total{integration="opsgenie",user="user1"} 5
cortex_alertmanager_notification_requests_failed_total{integration="opsgenie",user="user2"} 50
cortex_alertmanager_notification_requests_failed_total{integration="opsgenie",user="user3"} 500
cortex_alertmanager_notification_requests_failed_total{integration="pagerduty",user="user1"} 1
cortex_alertmanager_notification_requests_failed_total{integration="pagerduty",user="user2"} 10
cortex_alertmanager_notification_requests_failed_total{integration="pagerduty",user="user3"} 100
cortex_alertmanager_notification_requests_failed_total{integration="pushover",user="user1"} 3
cortex_alertmanager_notification_requests_failed_total{integration="pushover",user="user2"} 30
cortex_alertmanager_notification_requests_failed_total{integration="pushover",user="user3"} 300
cortex_alertmanager_notification_requests_failed_total{integration="slack",user="user1"} 4
cortex_alertmanager_notification_requests_failed_total{integration="slack",user="user2"} 40
cortex_alertmanager_notification_requests_failed_total{integration="slack",user="user3"} 400
cortex_alertmanager_notification_requests_failed_total{integration="victorops",user="user1"} 7
cortex_alertmanager_notification_requests_failed_total{integration="victorops",user="user2"} 70
cortex_alertmanager_notification_requests_failed_total{integration="victorops",user="user3"} 700
cortex_alertmanager_notification_requests_failed_total{integration="webhook",user="user1"} 6
cortex_alertmanager_notification_requests_failed_total{integration="webhook",user="user2"} 60
cortex_alertmanager_notification_requests_failed_total{integration="webhook",user="user3"} 600
cortex_alertmanager_notification_requests_failed_total{integration="wechat",user="user1"} 2
cortex_alertmanager_notification_requests_failed_total{integration="wechat",user="user2"} 20
cortex_alertmanager_notification_requests_failed_total{integration="wechat",user="user3"} 200
cortex_alertmanager_notification_requests_failed_total{integration="sns",user="user1"} 8
cortex_alertmanager_notification_requests_failed_total{integration="sns",user="user2"} 80
cortex_alertmanager_notification_requests_failed_total{integration="sns",user="user3"} 800
cortex_alertmanager_notification_requests_failed_total{integration="telegram",user="user1"} 9
cortex_alertmanager_notification_requests_failed_total{integration="telegram",user="user2"} 90
cortex_alertmanager_notification_requests_failed_total{integration="telegram",user="user3"} 900
# HELP cortex_alertmanager_notification_requests_total The total number of attempted notification requests.
# TYPE cortex_alertmanager_notification_requests_total counter
cortex_alertmanager_notification_requests_total{integration="opsgenie",user="user1"} 5
cortex_alertmanager_notification_requests_total{integration="opsgenie",user="user2"} 50
cortex_alertmanager_notification_requests_total{integration="opsgenie",user="user3"} 500
cortex_alertmanager_notification_requests_total{integration="pagerduty",user="user1"} 1
cortex_alertmanager_notification_requests_total{integration="pagerduty",user="user2"} 10
cortex_alertmanager_notification_requests_total{integration="pagerduty",user="user3"} 100
cortex_alertmanager_notification_requests_total{integration="pushover",user="user1"} 3
cortex_alertmanager_notification_requests_total{integration="pushover",user="user2"} 30
cortex_alertmanager_notification_requests_total{integration="pushover",user="user3"} 300
cortex_alertmanager_notification_requests_total{integration="slack",user="user1"} 4
cortex_alertmanager_notification_requests_total{integration="slack",user="user2"} 40
cortex_alertmanager_notification_requests_total{integration="slack",user="user3"} 400
cortex_alertmanager_notification_requests_total{integration="victorops",user="user1"} 7
cortex_alertmanager_notification_requests_total{integration="victorops",user="user2"} 70
cortex_alertmanager_notification_requests_total{integration="victorops",user="user3"} 700
cortex_alertmanager_notification_requests_total{integration="webhook",user="user1"} 6
cortex_alertmanager_notification_requests_total{integration="webhook",user="user2"} 60
cortex_alertmanager_notification_requests_total{integration="webhook",user="user3"} 600
cortex_alertmanager_notification_requests_total{integration="wechat",user="user1"} 2
cortex_alertmanager_notification_requests_total{integration="wechat",user="user2"} 20
cortex_alertmanager_notification_requests_total{integration="wechat",user="user3"} 200
cortex_alertmanager_notification_requests_total{integration="sns",user="user1"} 8
cortex_alertmanager_notification_requests_total{integration="sns",user="user2"} 80
cortex_alertmanager_notification_requests_total{integration="sns",user="user3"} 800
cortex_alertmanager_notification_requests_total{integration="telegram",user="user1"} 9
cortex_alertmanager_notification_requests_total{integration="telegram",user="user2"} 90
cortex_alertmanager_notification_requests_total{integration="telegram",user="user3"} 900
# HELP cortex_alertmanager_notifications_failed_total The total number of failed notifications.
# TYPE cortex_alertmanager_notifications_failed_total counter
cortex_alertmanager_notifications_failed_total{integration="opsgenie",reason="clientError",user="user1"} 5
cortex_alertmanager_notifications_failed_total{integration="opsgenie",reason="clientError",user="user2"} 50
cortex_alertmanager_notifications_failed_total{integration="opsgenie",reason="clientError",user="user3"} 500
cortex_alertmanager_notifications_failed_total{integration="pagerduty",reason="clientError",user="user1"} 1
cortex_alertmanager_notifications_failed_total{integration="pagerduty",reason="clientError",user="user2"} 10
cortex_alertmanager_notifications_failed_total{integration="pagerduty",reason="clientError",user="user3"} 100
cortex_alertmanager_notifications_failed_total{integration="pushover",reason="clientError",user="user1"} 3
cortex_alertmanager_notifications_failed_total{integration="pushover",reason="clientError",user="user2"} 30
cortex_alertmanager_notifications_failed_total{integration="pushover",reason="clientError",user="user3"} 300
cortex_alertmanager_notifications_failed_total{integration="slack",reason="clientError",user="user1"} 4
cortex_alertmanager_notifications_failed_total{integration="slack",reason="clientError",user="user2"} 40
cortex_alertmanager_notifications_failed_total{integration="slack",reason="clientError",user="user3"} 400
cortex_alertmanager_notifications_failed_total{integration="victorops",reason="clientError",user="user1"} 7
cortex_alertmanager_notifications_failed_total{integration="victorops",reason="clientError",user="user2"} 70
cortex_alertmanager_notifications_failed_total{integration="victorops",reason="clientError",user="user3"} 700
cortex_alertmanager_notifications_failed_total{integration="webhook",reason="clientError",user="user1"} 6
cortex_alertmanager_notifications_failed_total{integration="webhook",reason="clientError",user="user2"} 60
cortex_alertmanager_notifications_failed_total{integration="webhook",reason="clientError",user="user3"} 600
cortex_alertmanager_notifications_failed_total{integration="wechat",reason="clientError",user="user1"} 2
cortex_alertmanager_notifications_failed_total{integration="wechat",reason="clientError",user="user2"} 20
cortex_alertmanager_notifications_failed_total{integration="wechat",reason="clientError",user="user3"} 200
cortex_alertmanager_notifications_failed_total{integration="sns",reason="clientError",user="user1"} 8
cortex_alertmanager_notifications_failed_total{integration="sns",reason="clientError",user="user2"} 80
cortex_alertmanager_notifications_failed_total{integration="sns",reason="clientError",user="user3"} 800
cortex_alertmanager_notifications_failed_total{integration="telegram",reason="clientError",user="user1"} 9
cortex_alertmanager_notifications_failed_total{integration="telegram",reason="clientError",user="user2"} 90
cortex_alertmanager_notifications_failed_total{integration="telegram",reason="clientError",user="user3"} 900
# HELP cortex_alertmanager_notifications_suppressed_total The total number of notifications suppressed for being silenced, inhibited, outside of active time intervals or within muted time intervals.
# TYPE cortex_alertmanager_notifications_suppressed_total counter
cortex_alertmanager_notifications_suppressed_total{reason="active_time_interval",user="user1"} 3
cortex_alertmanager_notifications_suppressed_total{reason="active_time_interval",user="user2"} 30
cortex_alertmanager_notifications_suppressed_total{reason="active_time_interval",user="user3"} 300
cortex_alertmanager_notifications_suppressed_total{reason="inhibition",user="user1"} 1
cortex_alertmanager_notifications_suppressed_total{reason="inhibition",user="user2"} 10
cortex_alertmanager_notifications_suppressed_total{reason="inhibition",user="user3"} 100
cortex_alertmanager_notifications_suppressed_total{reason="mute_time_interval",user="user1"} 2
cortex_alertmanager_notifications_suppressed_total{reason="mute_time_interval",user="user2"} 20
cortex_alertmanager_notifications_suppressed_total{reason="mute_time_interval",user="user3"} 200
# HELP cortex_alertmanager_notifications_total The total number of attempted notifications.
# TYPE cortex_alertmanager_notifications_total counter
cortex_alertmanager_notifications_total{integration="opsgenie",user="user1"} 5
cortex_alertmanager_notifications_total{integration="opsgenie",user="user2"} 50
cortex_alertmanager_notifications_total{integration="opsgenie",user="user3"} 500
cortex_alertmanager_notifications_total{integration="pagerduty",user="user1"} 1
cortex_alertmanager_notifications_total{integration="pagerduty",user="user2"} 10
cortex_alertmanager_notifications_total{integration="pagerduty",user="user3"} 100
cortex_alertmanager_notifications_total{integration="pushover",user="user1"} 3
cortex_alertmanager_notifications_total{integration="pushover",user="user2"} 30
cortex_alertmanager_notifications_total{integration="pushover",user="user3"} 300
cortex_alertmanager_notifications_total{integration="slack",user="user1"} 4
cortex_alertmanager_notifications_total{integration="slack",user="user2"} 40
cortex_alertmanager_notifications_total{integration="slack",user="user3"} 400
cortex_alertmanager_notifications_total{integration="victorops",user="user1"} 7
cortex_alertmanager_notifications_total{integration="victorops",user="user2"} 70
cortex_alertmanager_notifications_total{integration="victorops",user="user3"} 700
cortex_alertmanager_notifications_total{integration="webhook",user="user1"} 6
cortex_alertmanager_notifications_total{integration="webhook",user="user2"} 60
cortex_alertmanager_notifications_total{integration="webhook",user="user3"} 600
cortex_alertmanager_notifications_total{integration="wechat",user="user1"} 2
cortex_alertmanager_notifications_total{integration="wechat",user="user2"} 20
cortex_alertmanager_notifications_total{integration="wechat",user="user3"} 200
cortex_alertmanager_notifications_total{integration="sns",user="user1"} 8
cortex_alertmanager_notifications_total{integration="sns",user="user2"} 80
cortex_alertmanager_notifications_total{integration="sns",user="user3"} 800
cortex_alertmanager_notifications_total{integration="telegram",user="user1"} 9
cortex_alertmanager_notifications_total{integration="telegram",user="user2"} 90
cortex_alertmanager_notifications_total{integration="telegram",user="user3"} 900
# HELP cortex_alertmanager_silences How many silences by state.
# TYPE cortex_alertmanager_silences gauge
cortex_alertmanager_silences{state="active",user="user1"} 1
cortex_alertmanager_silences{state="active",user="user2"} 10
cortex_alertmanager_silences{state="active",user="user3"} 100
cortex_alertmanager_silences{state="expired",user="user1"} 2
cortex_alertmanager_silences{state="expired",user="user2"} 20
cortex_alertmanager_silences{state="expired",user="user3"} 200
cortex_alertmanager_silences{state="pending",user="user1"} 3
cortex_alertmanager_silences{state="pending",user="user2"} 30
cortex_alertmanager_silences{state="pending",user="user3"} 300
# HELP cortex_alertmanager_silences_gc_duration_seconds Duration of the last silence garbage collection cycle.
# TYPE cortex_alertmanager_silences_gc_duration_seconds summary
cortex_alertmanager_silences_gc_duration_seconds_sum 111
cortex_alertmanager_silences_gc_duration_seconds_count 3
# HELP cortex_alertmanager_silences_gossip_messages_propagated_total Number of received gossip messages that have been further gossiped.
# TYPE cortex_alertmanager_silences_gossip_messages_propagated_total counter
cortex_alertmanager_silences_gossip_messages_propagated_total 111
# HELP cortex_alertmanager_silences_maintenance_errors_total How many maintenances were executed for silences that failed.
# TYPE cortex_alertmanager_silences_maintenance_errors_total counter
cortex_alertmanager_silences_maintenance_errors_total 111
# HELP cortex_alertmanager_silences_maintenance_total How many maintenances were executed for silences.
# TYPE cortex_alertmanager_silences_maintenance_total counter
cortex_alertmanager_silences_maintenance_total 111
# HELP cortex_alertmanager_silences_queries_total How many silence queries were received.
# TYPE cortex_alertmanager_silences_queries_total counter
cortex_alertmanager_silences_queries_total 111
# HELP cortex_alertmanager_silences_query_duration_seconds Duration of silence query evaluation.
# TYPE cortex_alertmanager_silences_query_duration_seconds histogram
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.005"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.01"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.025"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.05"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.1"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.25"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.5"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="1"} 1
cortex_alertmanager_silences_query_duration_seconds_bucket{le="2.5"} 1
cortex_alertmanager_silences_query_duration_seconds_bucket{le="5"} 1
cortex_alertmanager_silences_query_duration_seconds_bucket{le="10"} 2
cortex_alertmanager_silences_query_duration_seconds_bucket{le="+Inf"} 3
cortex_alertmanager_silences_query_duration_seconds_sum 111
cortex_alertmanager_silences_query_duration_seconds_count 3
# HELP cortex_alertmanager_silences_query_errors_total How many silence received queries did not succeed.
# TYPE cortex_alertmanager_silences_query_errors_total counter
cortex_alertmanager_silences_query_errors_total 111
# HELP cortex_alertmanager_silences_snapshot_duration_seconds Duration of the last silence snapshot.
# TYPE cortex_alertmanager_silences_snapshot_duration_seconds summary
cortex_alertmanager_silences_snapshot_duration_seconds_sum 111
cortex_alertmanager_silences_snapshot_duration_seconds_count 3
# HELP cortex_alertmanager_silences_snapshot_size_bytes Size of the last silence snapshot in bytes.
# TYPE cortex_alertmanager_silences_snapshot_size_bytes gauge
cortex_alertmanager_silences_snapshot_size_bytes 111
# HELP cortex_alertmanager_state_fetch_replica_state_failed_total Number of times we have failed to read and merge the full state from another replica.
# TYPE cortex_alertmanager_state_fetch_replica_state_failed_total counter
cortex_alertmanager_state_fetch_replica_state_failed_total 0
# HELP cortex_alertmanager_state_fetch_replica_state_total Number of times we have tried to read and merge the full state from another replica.
# TYPE cortex_alertmanager_state_fetch_replica_state_total counter
cortex_alertmanager_state_fetch_replica_state_total 0
# HELP cortex_alertmanager_state_initial_sync_duration_seconds Time spent syncing initial state from peers or storage.
# TYPE cortex_alertmanager_state_initial_sync_duration_seconds histogram
cortex_alertmanager_state_initial_sync_duration_seconds_bucket{le="+Inf"} 0
cortex_alertmanager_state_initial_sync_duration_seconds_sum 0
cortex_alertmanager_state_initial_sync_duration_seconds_count 0
# HELP cortex_alertmanager_state_initial_sync_total Number of times we have tried to sync initial state from peers or storage.
# TYPE cortex_alertmanager_state_initial_sync_total counter
cortex_alertmanager_state_initial_sync_total 0
# HELP cortex_alertmanager_state_persist_failed_total Number of times we have failed to persist the running state to storage.
# TYPE cortex_alertmanager_state_persist_failed_total counter
cortex_alertmanager_state_persist_failed_total 0
# HELP cortex_alertmanager_state_persist_total Number of times we have tried to persist the running state to storage.
# TYPE cortex_alertmanager_state_persist_total counter
cortex_alertmanager_state_persist_total 0
# HELP cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total Number of times when dispatcher failed to create new aggregation group due to limit.
# TYPE cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total counter
cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total{user="user1"} 2
cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total{user="user2"} 20
cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total{user="user3"} 200
# HELP cortex_alertmanager_dispatcher_aggregation_groups Number of active aggregation groups
# TYPE cortex_alertmanager_dispatcher_aggregation_groups gauge
cortex_alertmanager_dispatcher_aggregation_groups 111
# HELP cortex_alertmanager_dispatcher_alert_processing_duration_seconds Summary of latencies for the processing of alerts.
# TYPE cortex_alertmanager_dispatcher_alert_processing_duration_seconds summary
cortex_alertmanager_dispatcher_alert_processing_duration_seconds_sum 111
cortex_alertmanager_dispatcher_alert_processing_duration_seconds_count 3
# HELP cortex_alertmanager_alerts_limiter_current_alerts Number of alerts tracked by alerts limiter.
# TYPE cortex_alertmanager_alerts_limiter_current_alerts gauge
cortex_alertmanager_alerts_limiter_current_alerts{user="user1"} 10
cortex_alertmanager_alerts_limiter_current_alerts{user="user2"} 100
cortex_alertmanager_alerts_limiter_current_alerts{user="user3"} 1000
# HELP cortex_alertmanager_alerts_limiter_current_alerts_size_bytes Total size of alerts tracked by alerts limiter.
# TYPE cortex_alertmanager_alerts_limiter_current_alerts_size_bytes gauge
cortex_alertmanager_alerts_limiter_current_alerts_size_bytes{user="user1"} 100
cortex_alertmanager_alerts_limiter_current_alerts_size_bytes{user="user2"} 1000
cortex_alertmanager_alerts_limiter_current_alerts_size_bytes{user="user3"} 10000
# HELP cortex_alertmanager_alerts_insert_limited_total Total number of failures to store alert due to hitting alertmanager limits.
# TYPE cortex_alertmanager_alerts_insert_limited_total counter
cortex_alertmanager_alerts_insert_limited_total{user="user1"} 7
cortex_alertmanager_alerts_insert_limited_total{user="user2"} 70
cortex_alertmanager_alerts_insert_limited_total{user="user3"} 700
"#;

const REMOVAL_AFTER_EXPECTED: &str = r#"
# HELP cortex_alertmanager_alerts How many alerts by state.
# TYPE cortex_alertmanager_alerts gauge
cortex_alertmanager_alerts{state="active",user="user1"} 1
cortex_alertmanager_alerts{state="active",user="user2"} 10
cortex_alertmanager_alerts{state="suppressed",user="user1"} 2
cortex_alertmanager_alerts{state="suppressed",user="user2"} 20
# HELP cortex_alertmanager_alerts_invalid_total The total number of received alerts that were invalid.
# TYPE cortex_alertmanager_alerts_invalid_total counter
cortex_alertmanager_alerts_invalid_total{user="user1"} 2
cortex_alertmanager_alerts_invalid_total{user="user2"} 20
# HELP cortex_alertmanager_alerts_received_total The total number of received alerts.
# TYPE cortex_alertmanager_alerts_received_total counter
cortex_alertmanager_alerts_received_total{user="user1"} 10
cortex_alertmanager_alerts_received_total{user="user2"} 100
# HELP cortex_alertmanager_config_hash Hash of the currently loaded alertmanager configuration. Note that this is not a cryptographically strong hash.
# TYPE cortex_alertmanager_config_hash gauge
cortex_alertmanager_config_hash{user="user1"} 0
cortex_alertmanager_config_hash{user="user2"} 0
# HELP cortex_alertmanager_nflog_gc_duration_seconds Duration of the last notification log garbage collection cycle.
# TYPE cortex_alertmanager_nflog_gc_duration_seconds summary
cortex_alertmanager_nflog_gc_duration_seconds_sum 111
cortex_alertmanager_nflog_gc_duration_seconds_count 3
# HELP cortex_alertmanager_nflog_gossip_messages_propagated_total Number of received gossip messages that have been further gossiped.
# TYPE cortex_alertmanager_nflog_gossip_messages_propagated_total counter
cortex_alertmanager_nflog_gossip_messages_propagated_total 111
# HELP cortex_alertmanager_nflog_maintenance_errors_total How many maintenances were executed for the notification log that failed.
# TYPE cortex_alertmanager_nflog_maintenance_errors_total counter
cortex_alertmanager_nflog_maintenance_errors_total 111
# HELP cortex_alertmanager_nflog_maintenance_total How many maintenances were executed for the notification log.
# TYPE cortex_alertmanager_nflog_maintenance_total counter
cortex_alertmanager_nflog_maintenance_total 111
# HELP cortex_alertmanager_nflog_queries_total Number of notification log queries were received.
# TYPE cortex_alertmanager_nflog_queries_total counter
cortex_alertmanager_nflog_queries_total 111
# HELP cortex_alertmanager_nflog_query_duration_seconds Duration of notification log query evaluation.
# TYPE cortex_alertmanager_nflog_query_duration_seconds histogram
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.005"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.01"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.025"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.05"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.1"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.25"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="0.5"} 0
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="1"} 1
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="2.5"} 1
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="5"} 1
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="10"} 2
cortex_alertmanager_nflog_query_duration_seconds_bucket{le="+Inf"} 3
cortex_alertmanager_nflog_query_duration_seconds_sum 111
cortex_alertmanager_nflog_query_duration_seconds_count 3
# HELP cortex_alertmanager_nflog_query_errors_total Number notification log received queries that failed.
# TYPE cortex_alertmanager_nflog_query_errors_total counter
cortex_alertmanager_nflog_query_errors_total 111
# HELP cortex_alertmanager_nflog_snapshot_duration_seconds Duration of the last notification log snapshot.
# TYPE cortex_alertmanager_nflog_snapshot_duration_seconds summary
cortex_alertmanager_nflog_snapshot_duration_seconds_sum 111
cortex_alertmanager_nflog_snapshot_duration_seconds_count 3
# HELP cortex_alertmanager_nflog_snapshot_size_bytes Size of the last notification log snapshot in bytes.
# TYPE cortex_alertmanager_nflog_snapshot_size_bytes gauge
cortex_alertmanager_nflog_snapshot_size_bytes 11
# HELP cortex_alertmanager_notification_latency_seconds The latency of notifications in seconds.
# TYPE cortex_alertmanager_notification_latency_seconds histogram
cortex_alertmanager_notification_latency_seconds_bucket{le="1"} 16
cortex_alertmanager_notification_latency_seconds_bucket{le="5"} 23
cortex_alertmanager_notification_latency_seconds_bucket{le="10"} 25
cortex_alertmanager_notification_latency_seconds_bucket{le="15"} 27
cortex_alertmanager_notification_latency_seconds_bucket{le="20"} 29
cortex_alertmanager_notification_latency_seconds_bucket{le="+Inf"} 30
cortex_alertmanager_notification_latency_seconds_sum 124.875
cortex_alertmanager_notification_latency_seconds_count 30
# HELP cortex_alertmanager_notification_requests_failed_total The total number of failed notification requests.
# TYPE cortex_alertmanager_notification_requests_failed_total counter
cortex_alertmanager_notification_requests_failed_total{integration="opsgenie",user="user1"} 5
cortex_alertmanager_notification_requests_failed_total{integration="opsgenie",user="user2"} 50
cortex_alertmanager_notification_requests_failed_total{integration="pagerduty",user="user1"} 1
cortex_alertmanager_notification_requests_failed_total{integration="pagerduty",user="user2"} 10
cortex_alertmanager_notification_requests_failed_total{integration="pushover",user="user1"} 3
cortex_alertmanager_notification_requests_failed_total{integration="pushover",user="user2"} 30
cortex_alertmanager_notification_requests_failed_total{integration="slack",user="user1"} 4
cortex_alertmanager_notification_requests_failed_total{integration="slack",user="user2"} 40
cortex_alertmanager_notification_requests_failed_total{integration="victorops",user="user1"} 7
cortex_alertmanager_notification_requests_failed_total{integration="victorops",user="user2"} 70
cortex_alertmanager_notification_requests_failed_total{integration="webhook",user="user1"} 6
cortex_alertmanager_notification_requests_failed_total{integration="webhook",user="user2"} 60
cortex_alertmanager_notification_requests_failed_total{integration="wechat",user="user1"} 2
cortex_alertmanager_notification_requests_failed_total{integration="wechat",user="user2"} 20
cortex_alertmanager_notification_requests_failed_total{integration="sns",user="user1"} 8
cortex_alertmanager_notification_requests_failed_total{integration="sns",user="user2"} 80
cortex_alertmanager_notification_requests_failed_total{integration="telegram",user="user1"} 9
cortex_alertmanager_notification_requests_failed_total{integration="telegram",user="user2"} 90
# HELP cortex_alertmanager_notification_requests_total The total number of attempted notification requests.
# TYPE cortex_alertmanager_notification_requests_total counter
cortex_alertmanager_notification_requests_total{integration="opsgenie",user="user1"} 5
cortex_alertmanager_notification_requests_total{integration="opsgenie",user="user2"} 50
cortex_alertmanager_notification_requests_total{integration="pagerduty",user="user1"} 1
cortex_alertmanager_notification_requests_total{integration="pagerduty",user="user2"} 10
cortex_alertmanager_notification_requests_total{integration="pushover",user="user1"} 3
cortex_alertmanager_notification_requests_total{integration="pushover",user="user2"} 30
cortex_alertmanager_notification_requests_total{integration="slack",user="user1"} 4
cortex_alertmanager_notification_requests_total{integration="slack",user="user2"} 40
cortex_alertmanager_notification_requests_total{integration="victorops",user="user1"} 7
cortex_alertmanager_notification_requests_total{integration="victorops",user="user2"} 70
cortex_alertmanager_notification_requests_total{integration="webhook",user="user1"} 6
cortex_alertmanager_notification_requests_total{integration="webhook",user="user2"} 60
cortex_alertmanager_notification_requests_total{integration="wechat",user="user1"} 2
cortex_alertmanager_notification_requests_total{integration="wechat",user="user2"} 20
cortex_alertmanager_notification_requests_total{integration="sns",user="user1"} 8
cortex_alertmanager_notification_requests_total{integration="sns",user="user2"} 80
cortex_alertmanager_notification_requests_total{integration="telegram",user="user1"} 9
cortex_alertmanager_notification_requests_total{integration="telegram",user="user2"} 90
# HELP cortex_alertmanager_notifications_failed_total The total number of failed notifications.
# TYPE cortex_alertmanager_notifications_failed_total counter
cortex_alertmanager_notifications_failed_total{integration="opsgenie",reason="clientError",user="user1"} 5
cortex_alertmanager_notifications_failed_total{integration="opsgenie",reason="clientError",user="user2"} 50
cortex_alertmanager_notifications_failed_total{integration="pagerduty",reason="clientError",user="user1"} 1
cortex_alertmanager_notifications_failed_total{integration="pagerduty",reason="clientError",user="user2"} 10
cortex_alertmanager_notifications_failed_total{integration="pushover",reason="clientError",user="user1"} 3
cortex_alertmanager_notifications_failed_total{integration="pushover",reason="clientError",user="user2"} 30
cortex_alertmanager_notifications_failed_total{integration="slack",reason="clientError",user="user1"} 4
cortex_alertmanager_notifications_failed_total{integration="slack",reason="clientError",user="user2"} 40
cortex_alertmanager_notifications_failed_total{integration="victorops",reason="clientError",user="user1"} 7
cortex_alertmanager_notifications_failed_total{integration="victorops",reason="clientError",user="user2"} 70
cortex_alertmanager_notifications_failed_total{integration="webhook",reason="clientError",user="user1"} 6
cortex_alertmanager_notifications_failed_total{integration="webhook",reason="clientError",user="user2"} 60
cortex_alertmanager_notifications_failed_total{integration="wechat",reason="clientError",user="user1"} 2
cortex_alertmanager_notifications_failed_total{integration="wechat",reason="clientError",user="user2"} 20
cortex_alertmanager_notifications_failed_total{integration="sns",reason="clientError",user="user1"} 8
cortex_alertmanager_notifications_failed_total{integration="sns",reason="clientError",user="user2"} 80
cortex_alertmanager_notifications_failed_total{integration="telegram",reason="clientError",user="user1"} 9
cortex_alertmanager_notifications_failed_total{integration="telegram",reason="clientError",user="user2"} 90
# HELP cortex_alertmanager_notifications_suppressed_total The total number of notifications suppressed for being silenced, inhibited, outside of active time intervals or within muted time intervals.
# TYPE cortex_alertmanager_notifications_suppressed_total counter
cortex_alertmanager_notifications_suppressed_total{reason="active_time_interval",user="user1"} 3
cortex_alertmanager_notifications_suppressed_total{reason="active_time_interval",user="user2"} 30
cortex_alertmanager_notifications_suppressed_total{reason="inhibition",user="user1"} 1
cortex_alertmanager_notifications_suppressed_total{reason="inhibition",user="user2"} 10
cortex_alertmanager_notifications_suppressed_total{reason="mute_time_interval",user="user1"} 2
cortex_alertmanager_notifications_suppressed_total{reason="mute_time_interval",user="user2"} 20
# HELP cortex_alertmanager_notifications_total The total number of attempted notifications.
# TYPE cortex_alertmanager_notifications_total counter
cortex_alertmanager_notifications_total{integration="opsgenie",user="user1"} 5
cortex_alertmanager_notifications_total{integration="opsgenie",user="user2"} 50
cortex_alertmanager_notifications_total{integration="pagerduty",user="user1"} 1
cortex_alertmanager_notifications_total{integration="pagerduty",user="user2"} 10
cortex_alertmanager_notifications_total{integration="pushover",user="user1"} 3
cortex_alertmanager_notifications_total{integration="pushover",user="user2"} 30
cortex_alertmanager_notifications_total{integration="slack",user="user1"} 4
cortex_alertmanager_notifications_total{integration="slack",user="user2"} 40
cortex_alertmanager_notifications_total{integration="victorops",user="user1"} 7
cortex_alertmanager_notifications_total{integration="victorops",user="user2"} 70
cortex_alertmanager_notifications_total{integration="webhook",user="user1"} 6
cortex_alertmanager_notifications_total{integration="webhook",user="user2"} 60
cortex_alertmanager_notifications_total{integration="wechat",user="user1"} 2
cortex_alertmanager_notifications_total{integration="wechat",user="user2"} 20
cortex_alertmanager_notifications_total{integration="sns",user="user1"} 8
cortex_alertmanager_notifications_total{integration="sns",user="user2"} 80
cortex_alertmanager_notifications_total{integration="telegram",user="user1"} 9
cortex_alertmanager_notifications_total{integration="telegram",user="user2"} 90
# HELP cortex_alertmanager_silences How many silences by state.
# TYPE cortex_alertmanager_silences gauge
cortex_alertmanager_silences{state="active",user="user1"} 1
cortex_alertmanager_silences{state="active",user="user2"} 10
cortex_alertmanager_silences{state="expired",user="user1"} 2
cortex_alertmanager_silences{state="expired",user="user2"} 20
cortex_alertmanager_silences{state="pending",user="user1"} 3
cortex_alertmanager_silences{state="pending",user="user2"} 30
# HELP cortex_alertmanager_silences_gc_duration_seconds Duration of the last silence garbage collection cycle.
# TYPE cortex_alertmanager_silences_gc_duration_seconds summary
cortex_alertmanager_silences_gc_duration_seconds_sum 111
cortex_alertmanager_silences_gc_duration_seconds_count 3
# HELP cortex_alertmanager_silences_gossip_messages_propagated_total Number of received gossip messages that have been further gossiped.
# TYPE cortex_alertmanager_silences_gossip_messages_propagated_total counter
cortex_alertmanager_silences_gossip_messages_propagated_total 111
# HELP cortex_alertmanager_silences_maintenance_errors_total How many maintenances were executed for silences that failed.
# TYPE cortex_alertmanager_silences_maintenance_errors_total counter
cortex_alertmanager_silences_maintenance_errors_total 111
# HELP cortex_alertmanager_silences_maintenance_total How many maintenances were executed for silences.
# TYPE cortex_alertmanager_silences_maintenance_total counter
cortex_alertmanager_silences_maintenance_total 111
# HELP cortex_alertmanager_silences_queries_total How many silence queries were received.
# TYPE cortex_alertmanager_silences_queries_total counter
cortex_alertmanager_silences_queries_total 111
# HELP cortex_alertmanager_silences_query_duration_seconds Duration of silence query evaluation.
# TYPE cortex_alertmanager_silences_query_duration_seconds histogram
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.005"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.01"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.025"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.05"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.1"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.25"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="0.5"} 0
cortex_alertmanager_silences_query_duration_seconds_bucket{le="1"} 1
cortex_alertmanager_silences_query_duration_seconds_bucket{le="2.5"} 1
cortex_alertmanager_silences_query_duration_seconds_bucket{le="5"} 1
cortex_alertmanager_silences_query_duration_seconds_bucket{le="10"} 2
cortex_alertmanager_silences_query_duration_seconds_bucket{le="+Inf"} 3
cortex_alertmanager_silences_query_duration_seconds_sum 111
cortex_alertmanager_silences_query_duration_seconds_count 3
# HELP cortex_alertmanager_silences_query_errors_total How many silence received queries did not succeed.
# TYPE cortex_alertmanager_silences_query_errors_total counter
cortex_alertmanager_silences_query_errors_total 111
# HELP cortex_alertmanager_silences_snapshot_duration_seconds Duration of the last silence snapshot.
# TYPE cortex_alertmanager_silences_snapshot_duration_seconds summary
cortex_alertmanager_silences_snapshot_duration_seconds_sum 111
cortex_alertmanager_silences_snapshot_duration_seconds_count 3
# HELP cortex_alertmanager_silences_snapshot_size_bytes Size of the last silence snapshot in bytes.
# TYPE cortex_alertmanager_silences_snapshot_size_bytes gauge
cortex_alertmanager_silences_snapshot_size_bytes 11
# HELP cortex_alertmanager_state_fetch_replica_state_failed_total Number of times we have failed to read and merge the full state from another replica.
# TYPE cortex_alertmanager_state_fetch_replica_state_failed_total counter
cortex_alertmanager_state_fetch_replica_state_failed_total 0
# HELP cortex_alertmanager_state_fetch_replica_state_total Number of times we have tried to read and merge the full state from another replica.
# TYPE cortex_alertmanager_state_fetch_replica_state_total counter
cortex_alertmanager_state_fetch_replica_state_total 0
# HELP cortex_alertmanager_state_initial_sync_duration_seconds Time spent syncing initial state from peers or storage.
# TYPE cortex_alertmanager_state_initial_sync_duration_seconds histogram
cortex_alertmanager_state_initial_sync_duration_seconds_bucket{le="+Inf"} 0
cortex_alertmanager_state_initial_sync_duration_seconds_sum 0
cortex_alertmanager_state_initial_sync_duration_seconds_count 0
# HELP cortex_alertmanager_state_initial_sync_total Number of times we have tried to sync initial state from peers or storage.
# TYPE cortex_alertmanager_state_initial_sync_total counter
cortex_alertmanager_state_initial_sync_total 0
# HELP cortex_alertmanager_state_persist_failed_total Number of times we have failed to persist the running state to storage.
# TYPE cortex_alertmanager_state_persist_failed_total counter
cortex_alertmanager_state_persist_failed_total 0
# HELP cortex_alertmanager_state_persist_total Number of times we have tried to persist the running state to storage.
# TYPE cortex_alertmanager_state_persist_total counter
cortex_alertmanager_state_persist_total 0
# HELP cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total Number of times when dispatcher failed to create new aggregation group due to limit.
# TYPE cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total counter
cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total{user="user1"} 2
cortex_alertmanager_dispatcher_aggregation_group_limit_reached_total{user="user2"} 20
# HELP cortex_alertmanager_dispatcher_aggregation_groups Number of active aggregation groups
# TYPE cortex_alertmanager_dispatcher_aggregation_groups gauge
cortex_alertmanager_dispatcher_aggregation_groups 11
# HELP cortex_alertmanager_dispatcher_alert_processing_duration_seconds Summary of latencies for the processing of alerts.
# TYPE cortex_alertmanager_dispatcher_alert_processing_duration_seconds summary
cortex_alertmanager_dispatcher_alert_processing_duration_seconds_sum 111
cortex_alertmanager_dispatcher_alert_processing_duration_seconds_count 3
# HELP cortex_alertmanager_alerts_limiter_current_alerts Number of alerts tracked by alerts limiter.
# TYPE cortex_alertmanager_alerts_limiter_current_alerts gauge
cortex_alertmanager_alerts_limiter_current_alerts{user="user1"} 10
cortex_alertmanager_alerts_limiter_current_alerts{user="user2"} 100
# HELP cortex_alertmanager_alerts_limiter_current_alerts_size_bytes Total size of alerts tracked by alerts limiter.
# TYPE cortex_alertmanager_alerts_limiter_current_alerts_size_bytes gauge
cortex_alertmanager_alerts_limiter_current_alerts_size_bytes{user="user1"} 100
cortex_alertmanager_alerts_limiter_current_alerts_size_bytes{user="user2"} 1000
# HELP cortex_alertmanager_alerts_insert_limited_total Total number of failures to store alert due to hitting alertmanager limits.
# TYPE cortex_alertmanager_alerts_insert_limited_total counter
cortex_alertmanager_alerts_insert_limited_total{user="user1"} 7
cortex_alertmanager_alerts_insert_limited_total{user="user2"} 70
"#;
