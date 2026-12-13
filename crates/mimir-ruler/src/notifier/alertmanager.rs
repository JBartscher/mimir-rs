//! Per-tenant Alertmanager notifier.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/notifier.go
//! (buildNotifierConfig, amConfigWithSD), pkg/ruler/service_discovery.go,
//! pkg/ruler/manager.go (getOrCreateNotifier) and
//! github.com/prometheus/prometheus/notifier (Manager, sendLoop, alertsToOpenAPIAlerts)
//! plus rules.SendAlerts.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::Notify;

use super::notifier_config::AlertmanagerClientConfig;
use crate::engine::{table_link_for_expression, Alert};

pub const ERR_SIMULTANEOUS_BASIC_AUTH_AND_OAUTH: &str =
    "cannot use both Basic Auth and OAuth2 at the same time";

/// rules.NotifyFunc.
#[async_trait]
pub trait AlertNotifier: Send + Sync {
    async fn send(&self, user: &str, expr: &str, alerts: &[Alert]);
}

/// notifier.Alert as built by rules.SendAlerts.
#[derive(Clone, Debug, PartialEq)]
pub struct NotifierAlert {
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    pub starts_at_ms: i64,
    pub ends_at_ms: i64,
    pub generator_url: String,
}

impl NotifierAlert {
    /// rules.SendAlerts: StartsAt is FiredAt, EndsAt is ResolvedAt when set
    /// and ValidUntil otherwise.
    pub fn from_rule_alert(alert: &Alert, external_url: &str, expr: &str) -> Self {
        let to_map = |l: &mimir_tsdb::labels::Labels| {
            let mut m = BTreeMap::new();
            l.range(|k, v| {
                m.insert(k.to_string(), v.to_string());
            });
            m
        };
        Self {
            labels: to_map(&alert.labels),
            annotations: to_map(&alert.annotations),
            starts_at_ms: alert.fired_at_ms,
            ends_at_ms: if alert.resolved_at_ms != 0 {
                alert.resolved_at_ms
            } else {
                alert.valid_until_ms
            },
            generator_url: format!("{external_url}{}", table_link_for_expression(expr)),
        }
    }
}

/// strfmt.DateTime JSON: RFC3339 with milliseconds; 0 is Go's zero time.
pub fn format_strfmt_datetime(ms: i64) -> String {
    if ms == 0 {
        return "0001-01-01T00:00:00.000Z".into();
    }
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
        .map(|t| t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
        .unwrap_or_else(|| "0001-01-01T00:00:00.000Z".into())
}

/// models.PostableAlerts as serialized by go-openapi: annotations (omitempty),
/// endsAt, startsAt, generatorURL (omitempty), labels.
pub fn encode_postable_alerts(alerts: &[NotifierAlert]) -> Vec<u8> {
    let mut out = String::from("[");
    for (i, a) in alerts.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('{');
        if !a.annotations.is_empty() {
            out.push_str("\"annotations\":");
            out.push_str(&serde_json::to_string(&a.annotations).unwrap_or_else(|_| "{}".into()));
            out.push(',');
        }
        out.push_str(&format!(
            "\"endsAt\":\"{}\",\"startsAt\":\"{}\"",
            format_strfmt_datetime(a.ends_at_ms),
            format_strfmt_datetime(a.starts_at_ms)
        ));
        if !a.generator_url.is_empty() {
            out.push_str(",\"generatorURL\":");
            out.push_str(&serde_json::to_string(&a.generator_url).unwrap_or_default());
        }
        out.push_str(",\"labels\":");
        out.push_str(&serde_json::to_string(&a.labels).unwrap_or_else(|_| "{}".into()));
        out.push('}');
    }
    out.push(']');
    out.into_bytes()
}

/// One configured Alertmanager entry of the comma separated URL list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlertmanagerTarget {
    /// Empty for a static target, otherwise "dns", "dnssrv" or "dnssrvnoa".
    pub qtype: String,
    pub scheme: String,
    pub host: String,
    pub path_prefix: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl AlertmanagerTarget {
    /// notifier postPath: path.Join("/", prefix, "/api/v2/alerts").
    pub fn post_path(&self) -> String {
        clean_path(&format!("/{}/api/v2/alerts", self.path_prefix))
    }

    pub fn url_for(&self, host: &str) -> String {
        format!("{}://{}{}", self.scheme, host, self.post_path())
    }
}

fn clean_path(p: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            s => parts.push(s),
        }
    }
    format!("/{}", parts.join("/"))
}

/// sanitizedAlertmanagerURL for every entry of `alertmanager_url`.
pub fn parse_alertmanager_urls(am_url: &str) -> Result<Vec<AlertmanagerTarget>, String> {
    if am_url.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for raw in am_url.split(',') {
        let (qtype, rest) = match raw.split_once('+') {
            Some((q, r)) => (q, r),
            None => ("", raw),
        };
        if !matches!(qtype, "" | "dns" | "dnssrv" | "dnssrvnoa") {
            return Err(format!("invalid DNS service discovery prefix {qtype:?}"));
        }
        let parsed = url::Url::parse(rest).map_err(|e| format!("parse {rest:?}: {e}"))?;
        let host = match (parsed.host_str(), parsed.port()) {
            (Some(h), Some(p)) => format!("{h}:{p}"),
            (Some(h), None) => h.to_string(),
            _ => String::new(),
        };
        if host.is_empty() {
            return Err(format!("improperly formatted alertmanager URL {rest:?} (maybe the scheme is missing?); see DNS Service Discovery docs"));
        }
        let path = if parsed.path() == "/" && !rest.trim_end_matches(['?', '#']).ends_with('/') {
            String::new()
        } else {
            percent_encoding::percent_decode_str(parsed.path())
                .decode_utf8_lossy()
                .into_owned()
        };
        out.push(AlertmanagerTarget {
            qtype: qtype.to_string(),
            scheme: parsed.scheme().to_string(),
            host,
            path_prefix: path,
            username: (!parsed.username().is_empty()).then(|| {
                percent_encoding::percent_decode_str(parsed.username())
                    .decode_utf8_lossy()
                    .into_owned()
            }),
            password: parsed.password().map(|p| {
                percent_encoding::percent_decode_str(p)
                    .decode_utf8_lossy()
                    .into_owned()
            }),
        });
    }
    Ok(out)
}

#[derive(Clone, Debug)]
pub struct NotifierOptions {
    pub queue_capacity: usize,
    pub max_batch_size: usize,
    pub timeout: Duration,
    pub refresh_interval: Duration,
    pub user_agent: String,
}

impl Default for NotifierOptions {
    fn default() -> Self {
        Self {
            queue_capacity: 10_000,
            max_batch_size: 256,
            timeout: Duration::from_secs(10),
            refresh_interval: Duration::from_secs(60),
            user_agent: format!("Prometheus/{}", env!("CARGO_PKG_VERSION")),
        }
    }
}

#[derive(Clone)]
pub struct NotifierMetrics {
    pub latency_histogram: prometheus::HistogramVec,
    pub errors: prometheus::CounterVec,
    pub sent: prometheus::CounterVec,
    pub dropped: prometheus::CounterVec,
    pub queue_length: prometheus::GaugeVec,
    pub queue_capacity: prometheus::GaugeVec,
    pub alertmanagers_discovered: prometheus::GaugeVec,
}

impl NotifierMetrics {
    pub fn new(registry: Option<&prometheus::Registry>) -> Self {
        let counter = |name: &str, help: &str| {
            prometheus::CounterVec::new(prometheus::Opts::new(name, help), &["user", "alertmanager"]).unwrap_or_else(|_| std::process::abort())
        };
        let m = Self {
            latency_histogram: prometheus::HistogramVec::new(
                prometheus::HistogramOpts::new(
                    "cortex_prometheus_notifications_latency_histogram_seconds",
                    "Latency histogram for sending alert notifications.",
                )
                .buckets(vec![0.01, 0.1, 1.0, 10.0]),
                &["user", "alertmanager"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            errors: counter("cortex_prometheus_notifications_errors_total", "Total number of sent alerts affected by errors."),
            sent: counter("cortex_prometheus_notifications_sent_total", "Total number of alerts sent."),
            dropped: counter("cortex_prometheus_notifications_dropped_total", "Total number of alerts dropped due to errors when sending to Alertmanager."),
            queue_length: prometheus::GaugeVec::new(
                prometheus::Opts::new("cortex_prometheus_notifications_queue_length", "The number of alert notifications in the queue."),
                &["user", "alertmanager"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            queue_capacity: prometheus::GaugeVec::new(
                prometheus::Opts::new("cortex_prometheus_notifications_queue_capacity", "The capacity of the alert notifications queue."),
                &["user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            alertmanagers_discovered: prometheus::GaugeVec::new(
                prometheus::Opts::new("cortex_prometheus_notifications_alertmanagers_discovered", "The number of alertmanagers discovered and active."),
                &["user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
        };
        if let Some(r) = registry {
            let _ = r.register(Box::new(m.latency_histogram.clone()));
            let _ = r.register(Box::new(m.errors.clone()));
            let _ = r.register(Box::new(m.sent.clone()));
            let _ = r.register(Box::new(m.dropped.clone()));
            let _ = r.register(Box::new(m.queue_length.clone()));
            let _ = r.register(Box::new(m.queue_capacity.clone()));
            let _ = r.register(Box::new(m.alertmanagers_discovered.clone()));
        }
        m
    }
}

struct SendLoop {
    user: String,
    url: String,
    queue: Mutex<VecDeque<NotifierAlert>>,
    has_work: Notify,
}

struct TenantNotifier {
    targets: Vec<AlertmanagerTarget>,
    basic_auth: Option<(String, String)>,
    resolved: Mutex<HashMap<usize, (Instant, Vec<String>)>>,
    loops: Mutex<HashMap<String, Arc<SendLoop>>>,
}

pub type ClientConfigProvider = Arc<dyn Fn(&str) -> AlertmanagerClientConfig + Send + Sync>;

/// The ruler's per-tenant notifier manager.
pub struct AlertmanagerNotifier {
    client: reqwest::Client,
    opts: NotifierOptions,
    configs: ClientConfigProvider,
    external_url: String,
    metrics: NotifierMetrics,
    tenants: Mutex<HashMap<String, Arc<TenantNotifier>>>,
    dns: Arc<mimir_ring::dns::Provider>,
}

impl AlertmanagerNotifier {
    pub fn new(
        opts: NotifierOptions,
        external_url: String,
        configs: ClientConfigProvider,
        registry: Option<&prometheus::Registry>,
    ) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(opts.timeout)
            .build()
            .map_err(|e| e.to_string())?;
        let dns = mimir_ring::dns::Provider::new(
            &mimir_ring::dns::ResolverType("golang".into()),
            0,
            None,
            "",
            HashMap::new(),
        )
        .map_err(|e| e.to_string())?;
        Ok(Self {
            client,
            opts,
            configs,
            external_url,
            metrics: NotifierMetrics::new(registry),
            tenants: Mutex::new(HashMap::new()),
            dns: Arc::new(dns),
        })
    }

    pub fn metrics(&self) -> &NotifierMetrics {
        &self.metrics
    }

    fn tenant(&self, user: &str) -> Result<Arc<TenantNotifier>, String> {
        if let Some(t) = self.tenants.lock().get(user) {
            return Ok(Arc::clone(t));
        }
        let cfg = (self.configs)(user);
        let targets = parse_alertmanager_urls(&cfg.alertmanager_url)?;
        let n = &cfg.notifier;
        let basic_auth = if !n.basic_auth.username.is_empty() || !n.basic_auth.password.is_empty() {
            Some((n.basic_auth.username.clone(), n.basic_auth.password.clone()))
        } else {
            None
        };
        if !n.oauth2.client_id.is_empty() {
            if basic_auth.is_some() || targets.iter().any(|t| t.username.is_some()) {
                return Err(ERR_SIMULTANEOUS_BASIC_AUTH_AND_OAUTH.into());
            }
            return Err("OAuth2 Alertmanager client authentication is not supported by mimir-rs yet".into());
        }
        self.metrics
            .queue_capacity
            .with_label_values(&[user])
            .set(self.opts.queue_capacity as f64);
        let tenant = Arc::new(TenantNotifier {
            targets,
            basic_auth,
            resolved: Mutex::new(HashMap::new()),
            loops: Mutex::new(HashMap::new()),
        });
        self.tenants.lock().insert(user.to_string(), Arc::clone(&tenant));
        Ok(tenant)
    }

    async fn urls(&self, tenant: &TenantNotifier) -> Vec<(usize, String)> {
        let mut out = Vec::new();
        for (i, target) in tenant.targets.iter().enumerate() {
            if target.qtype.is_empty() {
                out.push((i, target.url_for(&target.host)));
                continue;
            }
            let fresh = tenant
                .resolved
                .lock()
                .get(&i)
                .filter(|(at, _)| at.elapsed() < self.opts.refresh_interval)
                .map(|(_, hosts)| hosts.clone());
            let hosts = match fresh {
                Some(hosts) => hosts,
                None => {
                    let name = format!("{}+{}", target.qtype, target.host);
                    let dns = mimir_ring::dns::Provider::clone_provider(&self.dns);
                    match dns.resolve(&[name]).await {
                        Ok(()) => {
                            let hosts = dns.addresses();
                            tenant.resolved.lock().insert(i, (Instant::now(), hosts.clone()));
                            hosts
                        }
                        Err(err) => {
                            tracing::error!(%err, host = %target.host, "Alertmanager DNS service discovery failed");
                            tenant
                                .resolved
                                .lock()
                                .get(&i)
                                .map(|(_, h)| h.clone())
                                .unwrap_or_default()
                        }
                    }
                }
            };
            for host in hosts {
                out.push((i, target.url_for(&host)));
            }
        }
        out
    }

    fn send_loop(self: &Arc<Self>, user: &str, tenant: &Arc<TenantNotifier>, idx: usize, url: &str) -> Arc<SendLoop> {
        if let Some(l) = tenant.loops.lock().get(url) {
            return Arc::clone(l);
        }
        let send_loop = Arc::new(SendLoop {
            user: user.to_string(),
            url: url.to_string(),
            queue: Mutex::new(VecDeque::new()),
            has_work: Notify::new(),
        });
        tenant.loops.lock().insert(url.to_string(), Arc::clone(&send_loop));
        self.metrics.queue_length.with_label_values(&[user, url]).set(0.0);
        self.metrics.sent.with_label_values(&[user, url]);
        self.metrics.errors.with_label_values(&[user, url]);
        self.metrics.dropped.with_label_values(&[user, url]);
        let target = tenant.targets[idx].clone();
        let auth = tenant
            .basic_auth
            .clone()
            .or_else(|| target.username.clone().map(|u| (u, target.password.clone().unwrap_or_default())));
        let this = Arc::clone(self);
        let l = Arc::clone(&send_loop);
        tokio::spawn(async move {
            loop {
                l.has_work.notified().await;
                loop {
                    let batch: Vec<NotifierAlert> = {
                        let mut q = l.queue.lock();
                        let n = q.len().min(this.opts.max_batch_size.max(1));
                        let batch = q.drain(..n).collect();
                        this.metrics.queue_length.with_label_values(&[&l.user, &l.url]).set(q.len() as f64);
                        batch
                    };
                    if batch.is_empty() {
                        break;
                    }
                    if !this.send_all(&l, &batch, auth.as_ref()).await {
                        this.metrics.dropped.with_label_values(&[&l.user, &l.url]).inc_by(batch.len() as f64);
                    }
                }
            }
        });
        send_loop
    }

    async fn send_all(&self, l: &SendLoop, alerts: &[NotifierAlert], auth: Option<&(String, String)>) -> bool {
        let begin = Instant::now();
        let mut req = self
            .client
            .post(&l.url)
            .timeout(self.opts.timeout)
            .header("User-Agent", &self.opts.user_agent)
            .header("Content-Type", "application/json")
            .header("X-Scope-OrgID", &l.user)
            .body(encode_postable_alerts(alerts));
        if let Some((user, pass)) = auth {
            req = req.basic_auth(user, Some(pass));
        }
        let result = match req.send().await {
            Ok(resp) if resp.status().is_success() => Ok(()),
            Ok(resp) => Err(format!("bad response status {}", resp.status())),
            Err(e) => Err(e.to_string()),
        };
        match result {
            Ok(()) => {
                self.metrics
                    .latency_histogram
                    .with_label_values(&[&l.user, &l.url])
                    .observe(begin.elapsed().as_secs_f64());
                self.metrics.sent.with_label_values(&[&l.user, &l.url]).inc_by(alerts.len() as f64);
                true
            }
            Err(err) => {
                tracing::error!(user = %l.user, alertmanager = %l.url, count = alerts.len(), %err, "Error sending alerts");
                self.metrics.errors.with_label_values(&[&l.user, &l.url]).inc_by(alerts.len() as f64);
                false
            }
        }
    }

    /// notifier.Manager.Send for one tenant.
    pub async fn send_notifier_alerts(self: &Arc<Self>, user: &str, alerts: Vec<NotifierAlert>) {
        if alerts.is_empty() {
            return;
        }
        let tenant = match self.tenant(user) {
            Ok(t) => t,
            Err(err) => {
                tracing::error!(user, %err, "unable to create notifier");
                return;
            }
        };
        let urls = self.urls(&tenant).await;
        self.metrics
            .alertmanagers_discovered
            .with_label_values(&[user])
            .set(urls.len() as f64);
        for (idx, url) in urls {
            let l = self.send_loop(user, &tenant, idx, &url);
            let mut dropped = 0usize;
            {
                let mut q = l.queue.lock();
                let cap = self.opts.queue_capacity;
                let mut batch: Vec<NotifierAlert> = alerts.clone();
                if batch.len() > cap {
                    dropped += batch.len() - cap;
                    batch.drain(..batch.len() - cap);
                }
                let over = (q.len() + batch.len()).saturating_sub(cap);
                if over > 0 {
                    dropped += over;
                    q.drain(..over);
                }
                q.extend(batch);
                self.metrics.queue_length.with_label_values(&[user, &url]).set(q.len() as f64);
            }
            if dropped > 0 {
                tracing::warn!(user, count = dropped, "Alert notification queue full, dropping alerts");
                self.metrics.dropped.with_label_values(&[user, &url]).inc_by(dropped as f64);
            }
            l.has_work.notify_one();
        }
    }

    /// Drops the tenant's notifier (removeUsersIf / user manager stop).
    pub fn remove_tenant(&self, user: &str) {
        self.tenants.lock().remove(user);
    }
}

/// Adapter used by the scheduler: rules.SendAlerts(notifier, externalURL).
pub struct SharedNotifier(pub Arc<AlertmanagerNotifier>);

#[async_trait]
impl AlertNotifier for SharedNotifier {
    async fn send(&self, user: &str, expr: &str, alerts: &[Alert]) {
        let converted = alerts
            .iter()
            .map(|a| NotifierAlert::from_rule_alert(a, &self.0.external_url, expr))
            .collect();
        self.0.send_notifier_alerts(user, converted).await;
    }
}
