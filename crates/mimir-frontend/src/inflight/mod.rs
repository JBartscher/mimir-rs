//! Per-tenant peak in-flight request collector.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/inflight/inflight.go.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use prometheus::core::{Collector, Desc};
use prometheus::{GaugeVec, Opts};

/// Identifies one in-flight request to a MaxInflightCollector.
pub type InflightRequest = u64;

const TYPE_HELP: &str = "The type label is \"http\" for requests entering the query-frontend, or \"dispatched\" for the sub-requests sent on to query-schedulers.";
pub const COUNT_NAME: &str = "cortex_query_frontend_max_inflight_requests";
pub const AGE_NAME: &str = "cortex_query_frontend_max_inflight_request_age_seconds";

pub fn count_help() -> String {
    format!("Peak number of concurrent in-flight requests for a tenant since the last metric collection (reset on each scrape). {TYPE_HELP}")
}

pub fn age_help() -> String {
    format!("Greatest age reached by an in-flight request for a tenant since the last metric collection (reset on each scrape). Requests that finished within the window are included. {TYPE_HELP}")
}

#[derive(Debug, Clone, Copy)]
struct Entry {
    tenant: usize,
    start: Instant,
}

#[derive(Debug, Default)]
struct TenantInflight {
    current: i64,
    max_count: i64,
    max_age: Duration,
}

#[derive(Debug, Default)]
struct State {
    next_id: InflightRequest,
    entries: HashMap<InflightRequest, Entry>,
    tenant_ids: HashMap<String, usize>,
    tenants: Vec<TenantInflight>,
    free: Vec<usize>,
}

type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;

struct Inner {
    scrape: Mutex<()>,
    state: Mutex<State>,
    now: Clock,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Go MaxInflightCollector.
#[derive(Clone)]
pub struct MaxInflightCollector {
    count: GaugeVec,
    age: GaugeVec,
    inner: Arc<Inner>,
}

impl MaxInflightCollector {
    /// Go NewMaxInflightCollector.
    pub fn new(request_type: &str) -> Self {
        Self::with_clock(request_type, Instant::now)
    }

    pub fn with_clock(
        request_type: &str,
        now: impl Fn() -> Instant + Send + Sync + 'static,
    ) -> Self {
        Self {
            count: gauge(COUNT_NAME, &count_help(), request_type),
            age: gauge(AGE_NAME, &age_help(), request_type),
            inner: Arc::new(Inner {
                scrape: Mutex::new(()),
                state: Mutex::new(State::default()),
                now: Arc::new(now),
            }),
        }
    }

    /// Go Add.
    pub fn add(&self, tenant_id: &str) -> InflightRequest {
        let mut state = lock(&self.inner.state);
        let tenant = match state.tenant_ids.get(tenant_id).copied() {
            Some(idx) => idx,
            None => match state.free.pop() {
                Some(idx) => {
                    state.tenants[idx] = TenantInflight::default();
                    state.tenant_ids.insert(tenant_id.to_string(), idx);
                    idx
                }
                None => {
                    state.tenants.push(TenantInflight::default());
                    let idx = state.tenants.len() - 1;
                    state.tenant_ids.insert(tenant_id.to_string(), idx);
                    idx
                }
            },
        };
        state.next_id += 1;
        let id = state.next_id;
        state.entries.insert(
            id,
            Entry {
                tenant,
                start: (self.inner.now)(),
            },
        );
        let t = &mut state.tenants[tenant];
        t.current += 1;
        t.max_count = t.max_count.max(t.current);
        id
    }

    /// Go Remove. Idempotent.
    pub fn remove(&self, id: InflightRequest) {
        let mut state = lock(&self.inner.state);
        let Some(entry) = state.entries.remove(&id) else {
            return;
        };
        let age = (self.inner.now)().saturating_duration_since(entry.start);
        let t = &mut state.tenants[entry.tenant];
        t.current -= 1;
        if age > t.max_age {
            t.max_age = age;
        }
    }

    /// Test helper mirroring Go's access to the tenants map.
    pub fn tenant_count(&self) -> usize {
        lock(&self.inner.state).tenant_ids.len()
    }

    pub fn contains_tenant(&self, tenant_id: &str) -> bool {
        lock(&self.inner.state).tenant_ids.contains_key(tenant_id)
    }

    /// Go Collect: fold in running query ages and publish per-tenant peaks.
    pub fn collect(&self) {
        let _scrape = lock(&self.inner.scrape);
        self.refresh();
    }

    fn refresh(&self) {
        let mut state = lock(&self.inner.state);
        let now = (self.inner.now)();
        let entries: Vec<(usize, std::time::Instant)> = state
            .entries
            .values()
            .map(|e| (e.tenant, e.start))
            .collect();
        for (tenant, start) in entries {
            let age = now.saturating_duration_since(start);
            let t = &mut state.tenants[tenant];
            if age > t.max_age {
                t.max_age = age;
            }
        }
        let tenant_ids: Vec<(String, usize)> = state
            .tenant_ids
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        let mut peaks = Vec::with_capacity(tenant_ids.len());
        let mut remove = Vec::new();
        for (tenant_id, idx) in tenant_ids {
            let t = &mut state.tenants[idx];
            peaks.push((tenant_id.clone(), t.max_count, t.max_age));
            if t.current == 0 {
                *t = TenantInflight::default();
                remove.push((tenant_id.clone(), idx));
            } else {
                t.max_count = t.current;
                t.max_age = Duration::ZERO;
            }
        }
        for (tenant_id, idx) in remove {
            state.tenant_ids.remove(&tenant_id);
            state.free.push(idx);
        }
        drop(state);

        self.count.reset();
        self.age.reset();
        for (tenant_id, max_count, max_age) in peaks {
            self.count
                .with_label_values(&[&tenant_id])
                .set(max_count as f64);
            self.age
                .with_label_values(&[&tenant_id])
                .set(max_age.as_secs_f64());
        }
    }

    pub fn register(&self, registry: &prometheus::Registry) -> Result<(), prometheus::Error> {
        registry.register(Box::new(self.clone()))
    }

    pub fn count(&self) -> &GaugeVec {
        &self.count
    }

    pub fn age(&self) -> &GaugeVec {
        &self.age
    }
}

impl Collector for MaxInflightCollector {
    fn desc(&self) -> Vec<&Desc> {
        let mut desc = self.count.desc();
        desc.extend(self.age.desc());
        desc
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let _scrape = lock(&self.inner.scrape);
        self.refresh();
        let mut families = self.count.collect();
        families.extend(self.age.collect());
        families
    }
}

fn gauge(name: &str, help: &str, request_type: &str) -> GaugeVec {
    match GaugeVec::new(
        Opts::new(name, help).const_label("type", request_type),
        &["user"],
    ) {
        Ok(g) => g,
        Err(_) => match GaugeVec::new(Opts::new(name, help), &["user"]) {
            Ok(g) => g,
            Err(_) => GaugeVec::new(Opts::new("invalid", "invalid"), &["user"])
                .unwrap_or_else(|_| std::process::abort()),
        },
    }
}
