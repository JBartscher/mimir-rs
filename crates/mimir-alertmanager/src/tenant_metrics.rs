//! Metrics registered in each tenant's own registry by the upstream
//! Alertmanager components (Go `alertmanager.New` passes one
//! `prometheus.Registry` to nflog, silences, notify, dispatch, mem, api and
//! the alerts limiter). The multitenant aggregator reads them by these names.

use std::sync::Arc;

use parking_lot::Mutex;
use prometheus::core::{Collector, Desc};
use prometheus::{
    proto, Counter, CounterVec, Gauge, Histogram, HistogramOpts, HistogramVec, IntCounter,
    IntCounterVec, Opts, Registry,
};

/// Go `prometheus.DefBuckets`.
pub const DEF_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// A Go `prometheus.Summary` without objectives: only `_sum` and `_count`.
pub struct Summary {
    desc: Desc,
    state: Mutex<(u64, f64)>,
}

impl Summary {
    pub fn new(name: &str, help: &str) -> Self {
        Self {
            desc: Desc::new(
                name.to_string(),
                help.to_string(),
                Vec::new(),
                Default::default(),
            )
            .unwrap_or_else(|e| panic!("invalid summary {name}: {e}")),
            state: Mutex::new((0, 0.0)),
        }
    }

    pub fn observe(&self, value: f64) {
        let mut state = self.state.lock();
        state.0 += 1;
        state.1 += value;
    }

    pub fn sample_count(&self) -> u64 {
        self.state.lock().0
    }
}

impl Collector for Summary {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<proto::MetricFamily> {
        let (count, sum) = *self.state.lock();
        let mut summary = proto::Summary::default();
        summary.set_sample_count(count);
        summary.set_sample_sum(sum);
        let mut metric = proto::Metric::default();
        metric.set_summary(summary);
        let mut family = proto::MetricFamily::default();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(proto::MetricType::SUMMARY);
        family.set_metric(vec![metric].into());
        vec![family]
    }
}

struct SharedSummary(Arc<Summary>);

impl Collector for SharedSummary {
    fn desc(&self) -> Vec<&Desc> {
        self.0.desc()
    }

    fn collect(&self) -> Vec<proto::MetricFamily> {
        self.0.collect()
    }
}

type SamplesFn = Box<dyn Fn() -> Vec<(Vec<(String, String)>, f64)> + Send + Sync>;

/// Go `NewGaugeFunc` / a custom gauge collector: samples are computed at
/// gather time.
pub struct GaugeFunc {
    desc: Desc,
    samples: SamplesFn,
}

impl GaugeFunc {
    pub fn new(
        name: &str,
        help: &str,
        label_names: &[&str],
        samples: impl Fn() -> Vec<(Vec<(String, String)>, f64)> + Send + Sync + 'static,
    ) -> Self {
        Self {
            desc: Desc::new(
                name.to_string(),
                help.to_string(),
                label_names.iter().map(|s| (*s).to_string()).collect(),
                Default::default(),
            )
            .unwrap_or_else(|e| panic!("invalid gauge func {name}: {e}")),
            samples: Box::new(samples),
        }
    }

    pub fn single(name: &str, help: &str, value: impl Fn() -> f64 + Send + Sync + 'static) -> Self {
        Self::new(name, help, &[], move || vec![(Vec::new(), value())])
    }
}

impl Collector for GaugeFunc {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<proto::MetricFamily> {
        let metrics: Vec<proto::Metric> = (self.samples)()
            .into_iter()
            .map(|(labels, value)| {
                let mut gauge = proto::Gauge::default();
                gauge.set_value(value);
                let mut metric = proto::Metric::default();
                metric.set_gauge(gauge);
                metric.set_label(
                    labels
                        .into_iter()
                        .map(|(name, value)| {
                            let mut pair = proto::LabelPair::default();
                            pair.set_name(name);
                            pair.set_value(value);
                            pair
                        })
                        .collect::<Vec<_>>()
                        .into(),
                );
                metric
            })
            .collect();
        if metrics.is_empty() {
            return Vec::new();
        }
        let mut family = proto::MetricFamily::default();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(proto::MetricType::GAUGE);
        family.set_metric(metrics.into());
        vec![family]
    }
}

fn must<T>(name: &str, r: prometheus::Result<T>) -> T {
    r.unwrap_or_else(|e| panic!("invalid alertmanager metric {name}: {e}"))
}

/// Go `nflog.newMetrics` / `silence.newMetrics` (the families the
/// aggregator reads).
pub struct StateMetrics {
    pub gc_duration: Arc<Summary>,
    pub snapshot_duration: Arc<Summary>,
    pub snapshot_size: Gauge,
    pub maintenance_total: IntCounter,
    pub maintenance_errors_total: IntCounter,
    pub queries_total: IntCounter,
    pub query_errors_total: IntCounter,
    pub query_duration: Histogram,
    pub propagated_messages_total: IntCounter,
}

impl StateMetrics {
    fn new(prefix: &str, help: &StateHelp, reg: &Registry) -> Self {
        let name = |suffix: &str| format!("alertmanager_{prefix}_{suffix}");
        let m = Self {
            gc_duration: Arc::new(Summary::new(&name("gc_duration_seconds"), help.gc)),
            snapshot_duration: Arc::new(Summary::new(
                &name("snapshot_duration_seconds"),
                help.snapshot,
            )),
            snapshot_size: must(prefix, Gauge::new(name("snapshot_size_bytes"), help.size)),
            maintenance_total: must(
                prefix,
                IntCounter::new(name("maintenance_total"), help.maintenance),
            ),
            maintenance_errors_total: must(
                prefix,
                IntCounter::new(name("maintenance_errors_total"), help.maintenance_errors),
            ),
            queries_total: must(prefix, IntCounter::new(name("queries_total"), help.queries)),
            query_errors_total: must(
                prefix,
                IntCounter::new(name("query_errors_total"), help.query_errors),
            ),
            query_duration: must(
                prefix,
                Histogram::with_opts(
                    HistogramOpts::new(name("query_duration_seconds"), help.query_duration)
                        .buckets(DEF_BUCKETS.to_vec()),
                ),
            ),
            propagated_messages_total: must(
                prefix,
                IntCounter::new(name("gossip_messages_propagated_total"), help.propagated),
            ),
        };
        let _ = reg.register(Box::new(SharedSummary(Arc::clone(&m.gc_duration))));
        let _ = reg.register(Box::new(SharedSummary(Arc::clone(&m.snapshot_duration))));
        let _ = reg.register(Box::new(m.snapshot_size.clone()));
        let _ = reg.register(Box::new(m.maintenance_total.clone()));
        let _ = reg.register(Box::new(m.maintenance_errors_total.clone()));
        let _ = reg.register(Box::new(m.queries_total.clone()));
        let _ = reg.register(Box::new(m.query_errors_total.clone()));
        let _ = reg.register(Box::new(m.query_duration.clone()));
        let _ = reg.register(Box::new(m.propagated_messages_total.clone()));
        m
    }

    /// Go `runMaintenance`: count the run, record the snapshot size and
    /// count a failure.
    pub fn observe_maintenance(&self, result: &Result<u64, String>) {
        self.maintenance_total.inc();
        match result {
            Ok(size) => self.snapshot_size.set(*size as f64),
            Err(_) => {
                self.snapshot_size.set(0.0);
                self.maintenance_errors_total.inc();
            }
        }
    }
}

struct StateHelp {
    gc: &'static str,
    snapshot: &'static str,
    size: &'static str,
    maintenance: &'static str,
    maintenance_errors: &'static str,
    queries: &'static str,
    query_errors: &'static str,
    query_duration: &'static str,
    propagated: &'static str,
}

const NFLOG_HELP: StateHelp = StateHelp {
    gc: "Duration of the last notification log garbage collection cycle.",
    snapshot: "Duration of the last notification log snapshot.",
    size: "Size of the last notification log snapshot in bytes.",
    maintenance: "How many maintenances were executed for the notification log.",
    maintenance_errors: "How many maintenances were executed for the notification log that failed.",
    queries: "Number of notification log queries were received.",
    query_errors: "Number notification log received queries that failed.",
    query_duration: "Duration of notification log query evaluation.",
    propagated: "Number of received gossip messages that have been further gossiped.",
};

const SILENCES_HELP: StateHelp = StateHelp {
    gc: "Duration of the last silence garbage collection cycle.",
    snapshot: "Duration of the last silence snapshot.",
    size: "Size of the last silence snapshot in bytes.",
    maintenance: "How many maintenances were executed for silences.",
    maintenance_errors: "How many maintenances were executed for silences that failed.",
    queries: "How many silence queries were received.",
    query_errors: "How many silence received queries did not succeed.",
    query_duration: "Duration of silence query evaluation.",
    propagated: "Number of received gossip messages that have been further gossiped.",
};

/// Go `notify.possibleFailureReasonCategory`.
pub const FAILURE_REASONS: &[&str] = &[
    "other",
    "clientError",
    "serverError",
    "contextCanceled",
    "contextDeadlineExceeded",
    "authError",
    "rateLimited",
];

/// Go `notify.NewMetrics` + `InitializeFor` integrations.
pub const INTEGRATIONS: &[&str] = &[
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
    "discord",
    "webex",
    "msteams",
    "msteamsv2",
    "incidentio",
    "jira",
    "rocketchat",
    "mattermost",
];

pub const SUPPRESSED_REASON_SILENCE: &str = "silence";
pub const SUPPRESSED_REASON_INHIBITION: &str = "inhibition";
pub const SUPPRESSED_REASON_MUTE_TIME_INTERVAL: &str = "mute_time_interval";
pub const SUPPRESSED_REASON_ACTIVE_TIME_INTERVAL: &str = "active_time_interval";

/// Go `notify.Metrics`.
pub struct NotifyMetrics {
    pub notifications_total: IntCounterVec,
    pub notifications_failed_total: IntCounterVec,
    pub notification_requests_total: IntCounterVec,
    pub notification_requests_failed_total: IntCounterVec,
    pub notifications_suppressed_total: IntCounterVec,
    pub notification_latency_seconds: HistogramVec,
}

impl NotifyMetrics {
    fn new(reg: &Registry) -> Self {
        let vec = |name: &str, help: &str, labels: &[&str]| {
            must(name, IntCounterVec::new(Opts::new(name, help), labels))
        };
        let m = Self {
            notifications_total: vec(
                "alertmanager_notifications_total",
                "The total number of attempted notifications.",
                &["integration"],
            ),
            notifications_failed_total: vec(
                "alertmanager_notifications_failed_total",
                "The total number of failed notifications.",
                &["integration", "reason"],
            ),
            notification_requests_total: vec(
                "alertmanager_notification_requests_total",
                "The total number of attempted notification requests.",
                &["integration"],
            ),
            notification_requests_failed_total: vec(
                "alertmanager_notification_requests_failed_total",
                "The total number of failed notification requests.",
                &["integration"],
            ),
            notifications_suppressed_total: vec(
                "alertmanager_notifications_suppressed_total",
                "The total number of notifications suppressed for being silenced, inhibited, outside of active time intervals or within muted time intervals.",
                &["reason"],
            ),
            notification_latency_seconds: must(
                "alertmanager_notification_latency_seconds",
                HistogramVec::new(
                    HistogramOpts::new(
                        "alertmanager_notification_latency_seconds",
                        "The latency of notifications in seconds.",
                    )
                    .buckets(vec![1.0, 5.0, 10.0, 15.0, 20.0]),
                    &["integration"],
                ),
            ),
        };
        for integration in INTEGRATIONS {
            m.notifications_total.with_label_values(&[integration]);
            m.notification_requests_total
                .with_label_values(&[integration]);
            m.notification_requests_failed_total
                .with_label_values(&[integration]);
            m.notification_latency_seconds
                .with_label_values(&[integration]);
            for reason in FAILURE_REASONS {
                m.notifications_failed_total
                    .with_label_values(&[integration, reason]);
            }
        }
        let _ = reg.register(Box::new(m.notifications_total.clone()));
        let _ = reg.register(Box::new(m.notifications_failed_total.clone()));
        let _ = reg.register(Box::new(m.notification_requests_total.clone()));
        let _ = reg.register(Box::new(m.notification_requests_failed_total.clone()));
        let _ = reg.register(Box::new(m.notifications_suppressed_total.clone()));
        let _ = reg.register(Box::new(m.notification_latency_seconds.clone()));
        m
    }

    pub fn suppressed(&self, reason: &str, count: usize) {
        if count > 0 {
            self.notifications_suppressed_total
                .with_label_values(&[reason])
                .inc_by(count as u64);
        }
    }
}

/// Go `dispatch.DispatcherMetrics`. One instance per tenant, shared by every
/// dispatcher the tenant's config reloads create.
pub struct DispatcherMetrics {
    pub processing_duration: Arc<Summary>,
    pub aggr_group_limit_reached: IntCounter,
}

impl DispatcherMetrics {
    fn new(reg: &Registry) -> Self {
        let m = Self {
            processing_duration: Arc::new(Summary::new(
                "alertmanager_dispatcher_alert_processing_duration_seconds",
                "Summary of latencies for the processing of alerts.",
            )),
            aggr_group_limit_reached: must(
                "aggregation_group_limit_reached",
                IntCounter::new(
                    "alertmanager_dispatcher_aggregation_group_limit_reached_total",
                    "Number of times when dispatcher failed to create new aggregation group due to limit.",
                ),
            ),
        };
        let _ = reg.register(Box::new(SharedSummary(Arc::clone(&m.processing_duration))));
        let _ = reg.register(Box::new(m.aggr_group_limit_reached.clone()));
        m
    }
}

/// Go `api/metrics.Alerts` for API v2.
pub struct ApiMetrics {
    pub firing: Counter,
    pub resolved: Counter,
    pub invalid: Counter,
}

impl ApiMetrics {
    fn new(reg: &Registry) -> Self {
        let received = must(
            "alerts_received",
            CounterVec::new(
                Opts::new(
                    "alertmanager_alerts_received_total",
                    "The total number of received alerts.",
                )
                .const_label("version", "v2"),
                &["status"],
            ),
        );
        let invalid = must(
            "alerts_invalid",
            Counter::with_opts(
                Opts::new(
                    "alertmanager_alerts_invalid_total",
                    "The total number of received alerts that were invalid.",
                )
                .const_label("version", "v2"),
            ),
        );
        let _ = reg.register(Box::new(received.clone()));
        let _ = reg.register(Box::new(invalid.clone()));
        Self {
            firing: received.with_label_values(&["firing"]),
            resolved: received.with_label_values(&["resolved"]),
            invalid,
        }
    }
}

/// Everything a tenant Alertmanager registers in its per-tenant registry.
pub struct TenantMetrics {
    pub registry: Arc<Registry>,
    pub config_hash: Gauge,
    pub rate_limited_notifications: IntCounterVec,
    pub get_concurrency_exceeded: IntCounter,
    pub api: ApiMetrics,
    pub dispatcher: DispatcherMetrics,
    pub nflog: StateMetrics,
    pub silences: StateMetrics,
    pub notify: NotifyMetrics,
    pub insert_limited: IntCounter,
}

impl TenantMetrics {
    pub fn new() -> Self {
        let registry = Arc::new(Registry::new());
        let config_hash = must(
            "config_hash",
            Gauge::new(
                "alertmanager_config_hash",
                "Hash of the currently loaded alertmanager configuration. Note that this is not a cryptographically strong hash.",
            ),
        );
        let rate_limited_notifications = must(
            "rate_limited",
            IntCounterVec::new(
                Opts::new(
                    "alertmanager_notification_rate_limited_total",
                    "Number of rate-limited notifications per integration.",
                ),
                &["integration"],
            ),
        );
        let get_concurrency_exceeded = must(
            "get_concurrency_exceeded",
            IntCounter::with_opts(
                Opts::new(
                    "alertmanager_http_concurrency_limit_exceeded_total",
                    "Total number of times an HTTP request failed because the concurrency limit was reached.",
                )
                .const_label("method", "get"),
            ),
        );
        let _ = registry.register(Box::new(get_concurrency_exceeded.clone()));
        let insert_limited = must(
            "insert_limited",
            IntCounter::new(
                "alertmanager_alerts_insert_limited_total",
                "Number of failures to insert new alerts to in-memory alert store.",
            ),
        );
        let _ = registry.register(Box::new(config_hash.clone()));
        let _ = registry.register(Box::new(rate_limited_notifications.clone()));
        let _ = registry.register(Box::new(insert_limited.clone()));
        Self {
            config_hash,
            rate_limited_notifications,
            get_concurrency_exceeded,
            api: ApiMetrics::new(&registry),
            dispatcher: DispatcherMetrics::new(&registry),
            nflog: StateMetrics::new("nflog", &NFLOG_HELP, &registry),
            silences: StateMetrics::new("silences", &SILENCES_HELP, &registry),
            notify: NotifyMetrics::new(&registry),
            insert_limited,
            registry,
        }
    }

    pub fn register(&self, collector: impl Collector + 'static) {
        let _ = self.registry.register(Box::new(collector));
    }
}

impl Default for TenantMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Go `md5HashAsMetricValue`: the first 6 bytes of the MD5 sum, little
/// endian, as a float (fits the 52-bit mantissa).
pub fn md5_hash_as_metric_value(data: &[u8]) -> f64 {
    use md5::Digest;
    let sum = md5::Md5::digest(data);
    let mut bytes = [0u8; 8];
    bytes[..6].copy_from_slice(&sum[..6]);
    u64::from_le_bytes(bytes) as f64
}
