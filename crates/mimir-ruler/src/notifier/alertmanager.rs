//! Per-tenant Alertmanager notifier.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/notifier.go
//! (buildNotifierConfig, amConfigWithSD), pkg/ruler/service_discovery.go,
//! pkg/ruler/manager.go (getOrCreateNotifier) and
//! github.com/prometheus/prometheus/notifier (Manager, sendLoop, alertsToOpenAPIAlerts)
//! plus rules.SendAlerts.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::{watch, Notify};
use tokio::task::{AbortHandle, JoinHandle};

use super::notifier_config::{AlertmanagerClientConfig, Config as NotifierConfig, OAuth2Config};
use crate::engine::{table_link_for_expression, Alert};

pub const ERR_SIMULTANEOUS_BASIC_AUTH_AND_OAUTH: &str =
    "cannot use both Basic Auth and OAuth2 at the same time";

/// rules.NotifyFunc.
#[async_trait]
pub trait AlertNotifier: Send + Sync {
    async fn send(&self, user: &str, expr: &str, alerts: &[Alert]);

    /// Drains queued alert notifications and joins background sender tasks
    /// bounded by `timeout`.
    async fn shutdown(&self, _timeout: Duration) {}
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LoopStop {
    Running,
    Drain,
    Cancel,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct HttpClientCacheKey {
    tls_enabled: bool,
    cert_path: String,
    key_path: String,
    ca_path: String,
    server_name: String,
    insecure_skip_verify: bool,
    proxy_url: String,
}

impl HttpClientCacheKey {
    fn from_config(cfg: &NotifierConfig) -> Self {
        Self {
            tls_enabled: cfg.tls_enabled,
            cert_path: cfg.tls.cert_path.clone(),
            key_path: cfg.tls.key_path.clone(),
            ca_path: cfg.tls.ca_path.clone(),
            server_name: cfg.tls.server_name.clone(),
            insecure_skip_verify: cfg.tls.insecure_skip_verify,
            proxy_url: cfg.proxy_url.clone(),
        }
    }
}

struct CachedOAuth2Token {
    access_token: String,
    expires_at: Option<Instant>,
}

struct OAuth2TokenManager {
    cfg: OAuth2Config,
    cached: tokio::sync::Mutex<Option<CachedOAuth2Token>>,
}

impl OAuth2TokenManager {
    fn new(cfg: OAuth2Config) -> Self {
        Self {
            cfg,
            cached: tokio::sync::Mutex::new(None),
        }
    }

    async fn access_token(
        &self,
        client: &reqwest::Client,
        timeout: Duration,
    ) -> Result<String, String> {
        let mut guard = self.cached.lock().await;
        if let Some(ref cached) = *guard {
            let valid = cached
                .expires_at
                .is_none_or(|exp| Instant::now() + Duration::from_secs(10) < exp);
            if valid {
                return Ok(cached.access_token.clone());
            }
        }
        let mut form: Vec<(String, String)> = vec![("grant_type".into(), "client_credentials".into())];
        if !self.cfg.scopes.is_empty() {
            form.push(("scope".into(), self.cfg.scopes.join(" ")));
        }
        for (k, v) in &self.cfg.endpoint_params.0 {
            form.push((k.clone(), v.clone()));
        }
        let mut req = client.post(&self.cfg.token_url).timeout(timeout);
        if self.cfg.client_secret.is_empty() {
            form.push(("client_id".into(), self.cfg.client_id.clone()));
        } else {
            req = req.basic_auth(&self.cfg.client_id, Some(&self.cfg.client_secret));
        }
        let resp = req
            .form(&form)
            .send()
            .await
            .map_err(|e| format!("oauth2 token request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "oauth2 token endpoint returned status {}",
                resp.status()
            ));
        }
        let body: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| format!("failed to parse oauth2 token response: {e}"))?;
        let token = body
            .get("access_token")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "oauth2 token response missing access_token".to_string())?
            .to_string();
        let expires_at = body
            .get("expires_in")
            .and_then(|v| v.as_u64())
            .filter(|&secs| secs > 0)
            .map(|secs| Instant::now() + Duration::from_secs(secs));
        *guard = Some(CachedOAuth2Token {
            access_token: token.clone(),
            expires_at,
        });
        Ok(token)
    }
}

struct ActiveLoopGuard(Arc<AtomicUsize>);

impl ActiveLoopGuard {
    fn new(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for ActiveLoopGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct SendLoop {
    user: String,
    url: String,
    queue: Mutex<VecDeque<NotifierAlert>>,
    has_work: Notify,
    stop_tx: watch::Sender<LoopStop>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl SendLoop {
    fn cancel(&self) {
        let _ = self.stop_tx.send(LoopStop::Cancel);
        self.has_work.notify_one();
    }
}

struct SendLoopWorker {
    client: reqwest::Client,
    opts: NotifierOptions,
    metrics: NotifierMetrics,
    auth: Option<(String, String)>,
    oauth2: Option<Arc<OAuth2TokenManager>>,
}

impl SendLoopWorker {
    async fn send_all(&self, l: &SendLoop, alerts: &[NotifierAlert]) -> bool {
        let begin = Instant::now();
        let mut req = self
            .client
            .post(&l.url)
            .timeout(self.opts.timeout)
            .header("User-Agent", &self.opts.user_agent)
            .header("Content-Type", "application/json")
            .header("X-Scope-OrgID", &l.user)
            .body(encode_postable_alerts(alerts));
        if let Some(ref oauth2) = self.oauth2 {
            match oauth2.access_token(&self.client, self.opts.timeout).await {
                Ok(token) => {
                    req = req.bearer_auth(token);
                }
                Err(err) => {
                    tracing::error!(user = %l.user, alertmanager = %l.url, count = alerts.len(), %err, "Error acquiring OAuth2 token for Alertmanager");
                    self.metrics
                        .errors
                        .with_label_values(&[&l.user, &l.url])
                        .inc_by(alerts.len() as f64);
                    return false;
                }
            }
        } else if let Some((user, pass)) = self.auth.as_ref() {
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
                self.metrics
                    .sent
                    .with_label_values(&[&l.user, &l.url])
                    .inc_by(alerts.len() as f64);
                true
            }
            Err(err) => {
                tracing::error!(user = %l.user, alertmanager = %l.url, count = alerts.len(), %err, "Error sending alerts");
                self.metrics
                    .errors
                    .with_label_values(&[&l.user, &l.url])
                    .inc_by(alerts.len() as f64);
                false
            }
        }
    }
}

async fn wait_for_cancel(stop_rx: &mut watch::Receiver<LoopStop>) {
    loop {
        if *stop_rx.borrow() == LoopStop::Cancel {
            return;
        }
        if stop_rx.changed().await.is_err() {
            return;
        }
    }
}

async fn run_send_loop(
    worker: SendLoopWorker,
    l: Arc<SendLoop>,
    mut stop_rx: watch::Receiver<LoopStop>,
    active_loops: Arc<AtomicUsize>,
) {
    let _guard = ActiveLoopGuard::new(active_loops);
    loop {
        loop {
            if *stop_rx.borrow() == LoopStop::Cancel {
                return;
            }
            let batch: Vec<NotifierAlert> = {
                let mut q = l.queue.lock();
                let n = q.len().min(worker.opts.max_batch_size.max(1));
                let batch = q.drain(..n).collect();
                worker
                    .metrics
                    .queue_length
                    .with_label_values(&[&l.user, &l.url])
                    .set(q.len() as f64);
                batch
            };
            if batch.is_empty() {
                break;
            }
            let sent = tokio::select! {
                ok = worker.send_all(&l, &batch) => ok,
                _ = wait_for_cancel(&mut stop_rx) => return,
            };
            if !sent {
                worker
                    .metrics
                    .dropped
                    .with_label_values(&[&l.user, &l.url])
                    .inc_by(batch.len() as f64);
            }
        }
        match *stop_rx.borrow() {
            LoopStop::Running => {}
            LoopStop::Drain | LoopStop::Cancel => return,
        }
        tokio::select! {
            _ = l.has_work.notified() => {}
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() == LoopStop::Cancel {
                    return;
                }
            }
        }
    }
}

struct TenantNotifier {
    cfg: AlertmanagerClientConfig,
    client: reqwest::Client,
    targets: Vec<AlertmanagerTarget>,
    basic_auth: Option<(String, String)>,
    oauth2: Option<Arc<OAuth2TokenManager>>,
    resolved: Mutex<HashMap<usize, (Instant, Vec<String>)>>,
    loops: Mutex<HashMap<String, Arc<SendLoop>>>,
}

impl TenantNotifier {
    fn cancel_all_loops(&self) {
        for (_, l) in self.loops.lock().drain() {
            l.cancel();
        }
    }
}

pub type ClientConfigProvider = Arc<dyn Fn(&str) -> AlertmanagerClientConfig + Send + Sync>;

pub type DnsResolveFn = Arc<dyn Fn(&str, &str) -> Result<Vec<String>, String> + Send + Sync>;

/// The ruler's per-tenant notifier manager.
pub struct AlertmanagerNotifier {
    opts: NotifierOptions,
    configs: ClientConfigProvider,
    external_url: String,
    metrics: NotifierMetrics,
    clients: Mutex<HashMap<HttpClientCacheKey, reqwest::Client>>,
    tenants: Mutex<HashMap<String, Arc<TenantNotifier>>>,
    dns: Arc<mimir_ring::dns::Provider>,
    dns_override: Option<DnsResolveFn>,
    active_loops: Arc<AtomicUsize>,
}

impl Drop for AlertmanagerNotifier {
    fn drop(&mut self) {
        for (_, tenant) in self.tenants.lock().drain() {
            tenant.cancel_all_loops();
        }
    }
}

impl AlertmanagerNotifier {
    pub fn new(
        opts: NotifierOptions,
        external_url: String,
        configs: ClientConfigProvider,
        registry: Option<&prometheus::Registry>,
    ) -> Result<Self, String> {
        let dns = mimir_ring::dns::Provider::new(
            &mimir_ring::dns::ResolverType("golang".into()),
            0,
            None,
            "",
            HashMap::new(),
        )
        .map_err(|e| e.to_string())?;
        Ok(Self {
            opts,
            configs,
            external_url,
            metrics: NotifierMetrics::new(registry),
            clients: Mutex::new(HashMap::new()),
            tenants: Mutex::new(HashMap::new()),
            dns: Arc::new(dns),
            dns_override: None,
            active_loops: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn with_dns_resolver(mut self, resolver: DnsResolveFn) -> Self {
        self.dns_override = Some(resolver);
        self
    }

    pub fn metrics(&self) -> &NotifierMetrics {
        &self.metrics
    }

    /// Number of currently running background alert `send_loop` tasks.
    pub fn active_send_loops(&self) -> usize {
        self.active_loops.load(Ordering::Relaxed)
    }

    /// Number of cached HTTP clients (one per distinct TLS/proxy configuration).
    pub fn cached_client_count(&self) -> usize {
        self.clients.lock().len()
    }

    fn http_client_for(&self, cfg: &NotifierConfig) -> Result<reqwest::Client, String> {
        let key = HttpClientCacheKey::from_config(cfg);
        if let Some(existing) = self.clients.lock().get(&key) {
            return Ok(existing.clone());
        }
        let mut builder = reqwest::Client::builder().timeout(self.opts.timeout);
        if !cfg.proxy_url.is_empty() {
            let proxy = reqwest::Proxy::all(&cfg.proxy_url)
                .map_err(|e| format!("invalid proxy_url {:?}: {e}", cfg.proxy_url))?;
            builder = builder.proxy(proxy);
        }
        if cfg.tls_enabled {
            let has_custom_tls = !cfg.tls.ca_path.is_empty()
                || !cfg.tls.cert_path.is_empty()
                || !cfg.tls.key_path.is_empty()
                || cfg.tls.insecure_skip_verify
                || !cfg.tls.server_name.is_empty();
            if has_custom_tls {
                let tls_cfg = mimir_common::tls::ClientConfig {
                    cert_path: cfg.tls.cert_path.clone(),
                    key_path: cfg.tls.key_path.clone(),
                    ca_path: cfg.tls.ca_path.clone(),
                    server_name: cfg.tls.server_name.clone(),
                    insecure_skip_verify: cfg.tls.insecure_skip_verify,
                    cipher_suites: String::new(),
                    min_version: String::new(),
                };
                let resolved = tls_cfg.get_tls_config().map_err(|e| e.to_string())?;
                builder = builder.use_preconfigured_tls((*resolved.config).clone());
            }
        }
        let client = builder.build().map_err(|e| e.to_string())?;
        self.clients.lock().insert(key, client.clone());
        Ok(client)
    }

    fn tenant(&self, user: &str) -> Result<Arc<TenantNotifier>, String> {
        let cfg = (self.configs)(user);
        if let Some(existing) = self.tenants.lock().get(user) {
            if existing.cfg == cfg {
                return Ok(Arc::clone(existing));
            }
        }
        let targets = parse_alertmanager_urls(&cfg.alertmanager_url)?;
        let n = &cfg.notifier;
        let basic_auth = if !n.basic_auth.username.is_empty() || !n.basic_auth.password.is_empty() {
            Some((n.basic_auth.username.clone(), n.basic_auth.password.clone()))
        } else {
            None
        };
        let oauth2_enabled = !n.oauth2.client_id.is_empty() || !n.oauth2.token_url.is_empty();
        let oauth2 = if oauth2_enabled {
            if basic_auth.is_some() || targets.iter().any(|t| t.username.is_some()) {
                return Err(ERR_SIMULTANEOUS_BASIC_AUTH_AND_OAUTH.into());
            }
            if n.oauth2.client_id.is_empty() || n.oauth2.token_url.is_empty() {
                return Err("OAuth2 configuration requires both client_id and token_url".into());
            }
            Some(Arc::new(OAuth2TokenManager::new(n.oauth2.clone())))
        } else {
            None
        };
        let client = self.http_client_for(n)?;
        self.metrics
            .queue_capacity
            .with_label_values(&[user])
            .set(self.opts.queue_capacity as f64);
        let tenant = Arc::new(TenantNotifier {
            cfg,
            client,
            targets,
            basic_auth,
            oauth2,
            resolved: Mutex::new(HashMap::new()),
            loops: Mutex::new(HashMap::new()),
        });
        let previous = self
            .tenants
            .lock()
            .insert(user.to_string(), Arc::clone(&tenant));
        if let Some(previous) = previous {
            previous.cancel_all_loops();
        }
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
                    let resolved = if let Some(ref resolver) = self.dns_override {
                        resolver(&target.qtype, &target.host)
                    } else {
                        let name = format!("{}+{}", target.qtype, target.host);
                        let dns = mimir_ring::dns::Provider::clone_provider(&self.dns);
                        dns.resolve(&[name])
                            .await
                            .map(|()| dns.addresses())
                            .map_err(|e| e.to_string())
                    };
                    match resolved {
                        Ok(hosts) => {
                            tenant
                                .resolved
                                .lock()
                                .insert(i, (Instant::now(), hosts.clone()));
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

    fn prune_stale_loops(&self, tenant: &TenantNotifier, active_urls: &HashSet<&str>) {
        let mut loops = tenant.loops.lock();
        let stale: Vec<String> = loops
            .keys()
            .filter(|url| !active_urls.contains(url.as_str()))
            .cloned()
            .collect();
        for url in stale {
            if let Some(l) = loops.remove(&url) {
                l.cancel();
            }
        }
    }

    fn send_loop(
        &self,
        user: &str,
        tenant: &Arc<TenantNotifier>,
        idx: usize,
        url: &str,
    ) -> Arc<SendLoop> {
        if let Some(l) = tenant.loops.lock().get(url) {
            return Arc::clone(l);
        }
        let (stop_tx, stop_rx) = watch::channel(LoopStop::Running);
        let send_loop = Arc::new(SendLoop {
            user: user.to_string(),
            url: url.to_string(),
            queue: Mutex::new(VecDeque::new()),
            has_work: Notify::new(),
            stop_tx,
            handle: Mutex::new(None),
        });
        tenant
            .loops
            .lock()
            .insert(url.to_string(), Arc::clone(&send_loop));
        self.metrics
            .queue_length
            .with_label_values(&[user, url])
            .set(0.0);
        self.metrics.sent.with_label_values(&[user, url]);
        self.metrics.errors.with_label_values(&[user, url]);
        self.metrics.dropped.with_label_values(&[user, url]);
        let target = tenant.targets[idx].clone();
        let auth = tenant.basic_auth.clone().or_else(|| {
            target
                .username
                .clone()
                .map(|u| (u, target.password.clone().unwrap_or_default()))
        });
        let worker = SendLoopWorker {
            client: tenant.client.clone(),
            opts: self.opts.clone(),
            metrics: self.metrics.clone(),
            auth,
            oauth2: tenant.oauth2.clone(),
        };
        let handle = tokio::spawn(run_send_loop(
            worker,
            Arc::clone(&send_loop),
            stop_rx,
            Arc::clone(&self.active_loops),
        ));
        *send_loop.handle.lock() = Some(handle);
        send_loop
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
        let active_urls: HashSet<&str> = urls.iter().map(|(_, u)| u.as_str()).collect();
        self.prune_stale_loops(&tenant, &active_urls);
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
                self.metrics
                    .queue_length
                    .with_label_values(&[user, &url])
                    .set(q.len() as f64);
            }
            if dropped > 0 {
                tracing::warn!(user, count = dropped, "Alert notification queue full, dropping alerts");
                self.metrics
                    .dropped
                    .with_label_values(&[user, &url])
                    .inc_by(dropped as f64);
            }
            l.has_work.notify_one();
        }
    }

    /// Drops the tenant's notifier and cancels its background send loops.
    pub fn remove_tenant(&self, user: &str) {
        if let Some(tenant) = self.tenants.lock().remove(user) {
            tenant.cancel_all_loops();
        }
    }

    /// Gracefully drains all queued alert notifications and joins every
    /// background `send_loop` task, bounded by `timeout`.
    pub async fn shutdown(&self, timeout: Duration) {
        let tenants: Vec<Arc<TenantNotifier>> =
            self.tenants.lock().drain().map(|(_, t)| t).collect();
        let mut handles = Vec::new();
        let mut stop_txs = Vec::new();
        let mut abort_handles: Vec<AbortHandle> = Vec::new();
        for tenant in tenants {
            let loops: Vec<Arc<SendLoop>> =
                tenant.loops.lock().drain().map(|(_, l)| l).collect();
            for l in loops {
                let _ = l.stop_tx.send(LoopStop::Drain);
                l.has_work.notify_one();
                stop_txs.push(l.stop_tx.clone());
                if let Some(handle) = l.handle.lock().take() {
                    abort_handles.push(handle.abort_handle());
                    handles.push(handle);
                }
            }
        }
        if handles.is_empty() {
            return;
        }
        if tokio::time::timeout(timeout, futures::future::join_all(handles))
            .await
            .is_err()
        {
            for tx in stop_txs {
                let _ = tx.send(LoopStop::Cancel);
            }
            for abort_handle in abort_handles {
                abort_handle.abort();
            }
        }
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

    async fn shutdown(&self, timeout: Duration) {
        self.0.shutdown(timeout).await;
    }
}
