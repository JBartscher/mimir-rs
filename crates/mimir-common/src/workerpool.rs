//! Tenant-fair compute worker pool (pkg/util/workerpool).
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/util/workerpool/pool.go
//! - github.com/grafana/mimir/pkg/util/workerpool/pool_test.go (tests below)
//! - github.com/grafana/mimir/pkg/queue/max_queue_length.go (`MaxQueueLengthGauge`)
//! - dequeue order of github.com/grafana/mimir/pkg/queue (tree queue: root level selects the
//!   queue dimension by `workerID % len(dimensions)`, second level round-robins tenants starting
//!   after the worker's last served tenant index).
//!
//! Tasks run on dedicated OS threads (Go: worker goroutines), so CPU-bound work does not occupy
//! async runtime workers. Tasks are pulled from per-tenant, per-dimension FIFO queues so one tenant
//! flooding the pool cannot starve another tenant's tasks. The Go queue is uncapped
//! (`math.MaxInt32` per tenant), so `mimir_workerpool_discarded_requests_total` never increments.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::native_histogram::{
    HistogramOpts as NativeHistogramOpts, HistogramVec as NativeHistogramVec, SingleHistogram,
};
use parking_lot::{Condvar, Mutex};
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{CounterVec, GaugeVec, Opts, Registry};
use tracing::error;

/// Go: `workerpool.ErrPoolStopped` / `queue.ErrInvalidTenantID`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitError {
    /// Go: `workerpool.ErrPoolStopped` ("worker pool is stopped").
    PoolStopped,
    /// Go: `queue.ErrInvalidTenantID` ("invalid tenant id").
    InvalidTenantId,
}

impl std::fmt::Display for SubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PoolStopped => f.write_str("worker pool is stopped"),
            Self::InvalidTenantId => f.write_str("invalid tenant id"),
        }
    }
}

impl std::error::Error for SubmitError {}

type TaskFn = Box<dyn FnOnce() -> Option<Box<dyn FnOnce() + Send>> + Send + 'static>;

struct Task {
    dimension: String,
    tenant: String,
    f: TaskFn,
}

#[derive(Default)]
struct QueueState {
    stopped: bool,
    /// Dimension order (Go: `ConsumerWorkerQueuePriorityAlgo.nodeOrder`).
    dim_order: Vec<String>,
    /// Per dimension: per tenant FIFO.
    dims: HashMap<String, HashMap<String, VecDeque<Task>>>,
    /// Tenant slots (Go: `tenantIDOrder`); `None` marks a free slot.
    tenant_order: Vec<Option<String>>,
    tenant_slot: HashMap<String, usize>,
    tenant_items: HashMap<String, usize>,
    total: usize,
}

impl QueueState {
    fn enqueue(&mut self, task: Task) {
        if !self.tenant_slot.contains_key(&task.tenant) {
            let slot = match self.tenant_order.iter().position(Option::is_none) {
                Some(i) => {
                    self.tenant_order[i] = Some(task.tenant.clone());
                    i
                }
                None => {
                    self.tenant_order.push(Some(task.tenant.clone()));
                    self.tenant_order.len() - 1
                }
            };
            self.tenant_slot.insert(task.tenant.clone(), slot);
        }
        *self.tenant_items.entry(task.tenant.clone()).or_default() += 1;
        if !self.dims.contains_key(&task.dimension) {
            self.dim_order.push(task.dimension.clone());
        }
        self.dims
            .entry(task.dimension.clone())
            .or_default()
            .entry(task.tenant.clone())
            .or_default()
            .push_back(task);
        self.total += 1;
    }

    /// Dequeues the next task for `worker_id`, given the worker's last served tenant slot.
    fn dequeue(&mut self, worker_id: usize, last_tenant_idx: &mut Option<usize>) -> Option<Task> {
        if self.total == 0 || self.dim_order.is_empty() {
            return None;
        }
        let dim_idx = worker_id % self.dim_order.len();
        let dim_name = self.dim_order[dim_idx].clone();
        let dim = self.dims.get_mut(&dim_name)?;

        let n = self.tenant_order.len();
        let start = last_tenant_idx.map_or(0, |i| i + 1);
        let mut chosen = None;
        for k in 0..n {
            let idx = (start + k) % n;
            if let Some(ref t) = self.tenant_order[idx] {
                if dim.get(t).is_some_and(|q| !q.is_empty()) {
                    chosen = Some((idx, t.clone()));
                    break;
                }
            }
        }
        let (idx, tenant) = chosen?;
        *last_tenant_idx = Some(idx);

        let q = dim.get_mut(&tenant)?;
        let task = q.pop_front()?;
        if q.is_empty() {
            dim.remove(&tenant);
        }
        if dim.is_empty() {
            self.dims.remove(&dim_name);
            self.dim_order.remove(dim_idx);
        }
        self.total -= 1;
        let remaining = self.tenant_items.get_mut(&tenant).map(|c| {
            *c -= 1;
            *c
        });
        if remaining == Some(0) {
            self.tenant_items.remove(&tenant);
            if let Some(slot) = self.tenant_slot.remove(&tenant) {
                self.tenant_order[slot] = None;
            }
            while matches!(self.tenant_order.last(), Some(None)) {
                self.tenant_order.pop();
            }
        }
        Some(task)
    }
}

struct Shared {
    state: Mutex<QueueState>,
    cv: Condvar,
}

#[derive(Default)]
struct TenantDepth {
    current: usize,
    max: usize,
}

/// Go: `queue.MaxQueueLengthGauge`.
pub struct MaxQueueLengthGauge {
    desc: Desc,
    tenants: Mutex<HashMap<String, TenantDepth>>,
}

impl MaxQueueLengthGauge {
    pub fn new(name: &str, help: &str, const_labels: HashMap<String, String>) -> Self {
        let desc = match Desc::new(
            name.to_string(),
            help.to_string(),
            vec!["user".to_string()],
            const_labels,
        ) {
            Ok(desc) => desc,
            Err(err) => panic!("invalid max queue length desc: {err}"),
        };
        Self {
            desc,
            tenants: Mutex::new(HashMap::new()),
        }
    }

    pub fn inc(&self, tenant: &str) {
        let mut t = self.tenants.lock();
        let d = t.entry(tenant.to_string()).or_default();
        d.current += 1;
        if d.current > d.max {
            d.max = d.current;
        }
    }

    pub fn dec(&self, tenant: &str) {
        let mut t = self.tenants.lock();
        if let Some(d) = t.get_mut(tenant) {
            if d.current > 0 {
                d.current -= 1;
            }
        }
    }

    pub fn delete_tenant(&self, tenant: &str) {
        self.tenants.lock().remove(tenant);
    }
}

impl Collector for MaxQueueLengthGauge {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let peaks: Vec<(String, usize)> = {
            let mut t = self.tenants.lock();
            t.iter_mut()
                .map(|(k, d)| {
                    let p = (k.clone(), d.max);
                    d.max = d.current;
                    p
                })
                .collect()
        };
        if peaks.is_empty() {
            return Vec::new();
        }
        let mut metrics = Vec::with_capacity(peaks.len());
        for (tenant, max) in peaks {
            let mut g = prometheus::proto::Gauge::default();
            g.set_value(max as f64);
            let mut m = prometheus::proto::Metric::default();
            m.set_gauge(g);
            let mut labels = self.desc.const_label_pairs.to_vec();
            let mut lp = prometheus::proto::LabelPair::default();
            lp.set_name("user".to_string());
            lp.set_value(tenant);
            labels.push(lp);
            labels.sort_by(|a, b| a.get_name().cmp(b.get_name()));
            m.set_label(labels.into());
            metrics.push(m);
        }
        let mut mf = MetricFamily::default();
        mf.set_name(self.desc.fq_name.clone());
        mf.set_help(self.desc.help.clone());
        mf.set_field_type(prometheus::proto::MetricType::GAUGE);
        mf.set_metric(metrics.into());
        vec![mf]
    }
}

struct PoolMetrics {
    queue_length: GaugeVec,
    max_queue_length: Arc<MaxQueueLengthGauge>,
    discarded: CounterVec,
    enqueue_duration: SingleHistogram,
    task_duration: NativeHistogramVec,
}

/// Go: `workerpool.Pool`.
pub struct Pool {
    name: String,
    workers: usize,
    shared: Arc<Shared>,
    metrics: Arc<PoolMetrics>,
    handles: Mutex<Vec<JoinHandle<()>>>,
}

/// Go: `runtime.GOMAXPROCS(0)` default (cgroup-aware CPU count), clamped to `[2, 16]`
/// so 16-vCPU pods are never bottlenecked while unconstrained 24+ core hosts do not spawn
/// excessive idle worker threads.
fn default_workers() -> usize {
    crate::cached_available_parallelism().clamp(2, 16)
}

impl Pool {
    /// Go: `workerpool.New(Config{Size: size}, name, reg, logger)`. `name` becomes the `pool`
    /// const label. Workers start with [`Pool::start`].
    pub fn new(size: i64, name: &str, reg: Option<&Registry>) -> Result<Arc<Self>, String> {
        if size < 0 {
            return Err("worker pool size must be >= 0".to_string());
        }
        let workers = if size == 0 {
            default_workers()
        } else {
            size as usize
        };
        let const_labels: HashMap<String, String> = [("pool".to_string(), name.to_string())]
            .into_iter()
            .collect();

        let queue_length = GaugeVec::new(
            Opts::new(
                "mimir_workerpool_queue_length",
                "Number of work items queued in the worker pool, per tenant.",
            )
            .const_labels(const_labels.clone()),
            &["user"],
        )
        .map_err(|e| e.to_string())?;
        let max_queue_length = Arc::new(MaxQueueLengthGauge::new(
            "mimir_workerpool_max_queue_length",
            "Maximum number of work items observed in a tenant's queue since the last metric collection (reset on each scrape). Captures the true peak queue depth between scrapes.",
            const_labels.clone(),
        ));
        let discarded = CounterVec::new(
            Opts::new(
                "mimir_workerpool_discarded_requests_total",
                "Total number of work items discarded by the worker pool because the tenant's queue was full.",
            )
            .const_labels(const_labels.clone()),
            &["user"],
        )
        .map_err(|e| e.to_string())?;
        // Go declares these as native-only histograms (no classic buckets): the classic exposition
        // only carries the +Inf bucket, sum and count, while protobuf exposition carries native buckets.
        let enqueue_duration = SingleHistogram::new(
            NativeHistogramOpts::new(
                "mimir_workerpool_enqueue_duration_seconds",
                "Time spent enqueueing work items into the worker pool.",
            )
            .const_label("pool", name)
            .native(1.1, 100, Duration::from_secs(3600)),
        )
        .map_err(|e| e.to_string())?;
        let task_duration = NativeHistogramVec::new(
            NativeHistogramOpts::new(
                "mimir_workerpool_task_duration_seconds",
                "Time taken to execute work items in the worker pool, per task dimension.",
            )
            .const_label("pool", name)
            .native(1.1, 100, Duration::from_secs(3600)),
            &["dimension"],
        )
        .map_err(|e| e.to_string())?;

        if let Some(r) = reg {
            r.register(Box::new(queue_length.clone()))
                .map_err(|e| e.to_string())?;
            r.register(Box::new(ArcCollector(Arc::clone(&max_queue_length))))
                .map_err(|e| e.to_string())?;
            r.register(Box::new(discarded.clone()))
                .map_err(|e| e.to_string())?;
            r.register(Box::new(enqueue_duration.clone()))
                .map_err(|e| e.to_string())?;
            r.register(Box::new(task_duration.clone()))
                .map_err(|e| e.to_string())?;
        }

        Ok(Arc::new(Self {
            name: name.to_string(),
            workers,
            shared: Arc::new(Shared {
                state: Mutex::new(QueueState::default()),
                cv: Condvar::new(),
            }),
            metrics: Arc::new(PoolMetrics {
                queue_length,
                max_queue_length,
                discarded,
                enqueue_duration,
                task_duration,
            }),
            handles: Mutex::new(Vec::new()),
        }))
    }

    pub fn workers(&self) -> usize {
        self.workers
    }

    pub fn worker_count(&self) -> usize {
        self.handles.lock().len()
    }

    #[doc(hidden)]
    pub fn init_tenant_metrics_for_test(&self, tenant: &str) {
        self.metrics
            .queue_length
            .with_label_values(&[tenant])
            .set(0.0);
        self.metrics.discarded.with_label_values(&[tenant]).inc();
    }

    pub fn is_stopped(&self) -> bool {
        self.shared.state.lock().stopped
    }

    /// Go: `starting()`: launches every worker. Idempotent.
    pub fn start(&self) -> Result<(), String> {
        self.start_with_cancelled_context(false)
    }

    /// Starts the pool. A cancelled context aborts startup without leaving
    /// workers or queue state behind.
    pub fn start_with_cancelled_context(&self, cancelled: bool) -> Result<(), String> {
        if cancelled {
            self.shared.state.lock().stopped = true;
            self.shared.cv.notify_all();
            return Err("context canceled".to_string());
        }
        let mut handles = self.handles.lock();
        if !handles.is_empty() {
            return Ok(());
        }
        if self.shared.state.lock().stopped {
            return Err(SubmitError::PoolStopped.to_string());
        }
        for worker_id in 0..self.workers {
            let shared = Arc::clone(&self.shared);
            let metrics = Arc::clone(&self.metrics);
            let h = std::thread::Builder::new()
                .name(format!("{}-{worker_id}", self.name))
                .spawn(move || worker_loop(worker_id, &shared, &metrics))
                .map_err(|e| format!("registering worker pool worker: {e}"))?;
            handles.push(h);
        }
        Ok(())
    }

    /// Go: `stopping()`: stops the queue (queued tasks are still drained) and waits for workers.
    /// Blocking; call from a blocking context.
    pub fn stop(&self) {
        {
            let mut st = self.shared.state.lock();
            st.stopped = true;
        }
        self.shared.cv.notify_all();
        let handles = std::mem::take(&mut *self.handles.lock());
        for h in handles {
            if h.join().is_err() {
                error!(pool = %self.name, "worker pool worker panicked");
            }
        }
    }

    /// Go: `Submit(dimension, tenantID, fn)`.
    pub fn submit(
        &self,
        dimension: &str,
        tenant_id: &str,
        f: impl FnOnce() + Send + 'static,
    ) -> Result<(), SubmitError> {
        self.submit_inner(dimension, tenant_id, move || {
            f();
            None
        })
    }

    /// Like [`Pool::submit`], but invokes `done(result)` *after*
    /// `mimir_workerpool_task_duration_seconds` has been recorded for the task.
    ///
    /// Callers that signal completion or drop channel senders from `done` are guaranteed that
    /// the duration observation is already visible to Prometheus scrapes when the signal arrives.
    pub fn submit_with_done<R: Send + 'static>(
        &self,
        dimension: &str,
        tenant_id: &str,
        f: impl FnOnce() -> R + Send + 'static,
        done: impl FnOnce(R) + Send + 'static,
    ) -> Result<(), SubmitError> {
        self.submit_inner(dimension, tenant_id, move || {
            let res = f();
            Some(Box::new(move || done(res)) as Box<dyn FnOnce() + Send>)
        })
    }

    fn submit_inner(
        &self,
        dimension: &str,
        tenant_id: &str,
        f: impl FnOnce() -> Option<Box<dyn FnOnce() + Send>> + Send + 'static,
    ) -> Result<(), SubmitError> {
        let start = Instant::now();
        let res = {
            let mut st = self.shared.state.lock();
            if st.stopped {
                Err(SubmitError::PoolStopped)
            } else if tenant_id.is_empty() {
                // Go: pkg/queue/queue_broker.go enqueueItemBack rejects tenantID == "" with ErrInvalidTenantID.
                Err(SubmitError::InvalidTenantId)
            } else {
                st.enqueue(Task {
                    dimension: dimension.to_string(),
                    tenant: tenant_id.to_string(),
                    f: Box::new(f),
                });
                self.metrics
                    .queue_length
                    .with_label_values(&[tenant_id])
                    .inc();
                self.metrics.max_queue_length.inc(tenant_id);
                Ok(())
            }
        };
        if res.is_ok() {
            self.shared.cv.notify_one();
        }
        self.metrics
            .enqueue_duration
            .observe(start.elapsed().as_secs_f64());
        res
    }

    /// Go: `RemoveTenant(tenantID)`: deletes the per-tenant metric series.
    pub fn remove_tenant(&self, tenant_id: &str) {
        let _ = self.metrics.queue_length.remove_label_values(&[tenant_id]);
        self.metrics.max_queue_length.delete_tenant(tenant_id);
        let _ = self.metrics.discarded.remove_label_values(&[tenant_id]);
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.shared.state.lock().stopped = true;
        self.shared.cv.notify_all();
    }
}

struct ArcCollector(Arc<MaxQueueLengthGauge>);

impl Collector for ArcCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.0.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.0.collect()
    }
}

fn worker_loop(worker_id: usize, shared: &Shared, metrics: &PoolMetrics) {
    let mut last_tenant_idx: Option<usize> = None;
    loop {
        let task = {
            let mut st = shared.state.lock();
            loop {
                if let Some(t) = st.dequeue(worker_id, &mut last_tenant_idx) {
                    break t;
                }
                if st.stopped {
                    return;
                }
                shared.cv.wait(&mut st);
            }
        };
        metrics
            .queue_length
            .with_label_values(&[&task.tenant])
            .dec();
        metrics.max_queue_length.dec(&task.tenant);
        let start = Instant::now();
        // A panicking task is not recovered in Go: it crashes the process.
        let post = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(task.f)) {
            Ok(post) => post,
            Err(_) => std::process::abort(),
        };
        metrics
            .task_duration
            .with_label_values(&[&task.dimension])
            .observe(start.elapsed().as_secs_f64());
        if let Some(done) = post {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(done)).is_err() {
                std::process::abort();
            }
        }
    }
}
