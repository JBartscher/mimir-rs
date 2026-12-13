//! Compactor scheduler Prometheus metrics.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/metrics.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;

use parking_lot::Mutex;
use prometheus::{Counter, CounterVec, Gauge, GaugeVec, Opts, Registry};

use super::job::{CompactionJob, TrackedCompactionJob, TrackedJob, TrackedPlanJob, PLAN_JOB_ID};
use super::lane_policy::{Lane, LanePolicy};

pub const JOB_TYPE_PLAN: &str = "plan";
pub const JOB_TYPE_COMPACTION: &str = "compaction";
pub const COMPACTION_TYPE_SPLIT: &str = "split";
pub const COMPACTION_TYPE_MERGE: &str = "merge";

fn gauge_vec(name: &str, help: &str, labels: &[&str]) -> GaugeVec {
    match GaugeVec::new(Opts::new(name, help), labels) {
        Ok(metric) => metric,
        Err(_) => fallback_gauge_vec(),
    }
}

fn fallback_gauge_vec() -> GaugeVec {
    match GaugeVec::new(Opts::new("mimir_invalid_metric", "invalid metric"), &[]) {
        Ok(metric) => metric,
        Err(err) => {
            tracing::error!(error = %err, "failed to create fallback scheduler gauge vec");
            std::process::abort()
        }
    }
}

fn fallback_gauge() -> Gauge {
    match Gauge::with_opts(Opts::new("mimir_invalid_metric", "invalid metric")) {
        Ok(metric) => metric,
        Err(err) => {
            tracing::error!(error = %err, "failed to create fallback scheduler gauge");
            std::process::abort()
        }
    }
}

fn fallback_counter_vec() -> CounterVec {
    match CounterVec::new(Opts::new("mimir_invalid_metric", "invalid metric"), &[]) {
        Ok(metric) => metric,
        Err(err) => {
            tracing::error!(error = %err, "failed to create fallback scheduler counter vec");
            std::process::abort()
        }
    }
}

fn fallback_counter() -> Counter {
    match Counter::with_opts(Opts::new("mimir_invalid_metric", "invalid metric")) {
        Ok(metric) => metric,
        Err(err) => {
            tracing::error!(error = %err, "failed to create fallback scheduler counter");
            std::process::abort()
        }
    }
}

fn register<C: prometheus::core::Collector + Clone + 'static>(reg: Option<&Registry>, metric: C) {
    if let Some(reg) = reg {
        let _ = reg.register(Box::new(metric));
    }
}

pub trait LanePolicySource {
    fn all_lanes(&self) -> Vec<Lane>;
    fn compaction_lanes(&self) -> Vec<Lane>;
    fn lane_for_job(&self, job: &dyn TrackedJob) -> Lane;
}

impl LanePolicySource for Arc<dyn LanePolicy> {
    fn all_lanes(&self) -> Vec<Lane> {
        self.as_ref().all_lanes()
    }

    fn compaction_lanes(&self) -> Vec<Lane> {
        self.as_ref().compaction_lanes()
    }

    fn lane_for_job(&self, job: &dyn TrackedJob) -> Lane {
        self.as_ref().lane_for_job(job)
    }
}

impl<T: LanePolicy + ?Sized> LanePolicySource for &T {
    fn all_lanes(&self) -> Vec<Lane> {
        (*self).all_lanes()
    }

    fn compaction_lanes(&self) -> Vec<Lane> {
        (*self).compaction_lanes()
    }

    fn lane_for_job(&self, job: &dyn TrackedJob) -> Lane {
        (*self).lane_for_job(job)
    }
}

impl<T: LanePolicy + ?Sized> LanePolicySource for Box<T> {
    fn all_lanes(&self) -> Vec<Lane> {
        self.as_ref().all_lanes()
    }

    fn compaction_lanes(&self) -> Vec<Lane> {
        self.as_ref().compaction_lanes()
    }

    fn lane_for_job(&self, job: &dyn TrackedJob) -> Lane {
        self.as_ref().lane_for_job(job)
    }
}

pub struct SchedulerMetrics {
    pub(crate) pending_jobs: GaugeVec,
    pub(crate) pending_jobs_by_user: GaugeVec,
    pub(crate) pending_jobs_last_empty: Gauge,
    pub(crate) lane_pending_jobs_last_empty: HashMap<Lane, Gauge>,
    pub(crate) incomplete_jobs_bytes: GaugeVec,
    pub(crate) incomplete_split_bytes: HashMap<Lane, Gauge>,
    pub(crate) incomplete_merge_bytes: HashMap<Lane, Gauge>,
    pub(crate) active_jobs: GaugeVec,
    pub(crate) active_jobs_by_user: GaugeVec,
    pub(crate) jobs_completed: CounterVec,
    pub(crate) repeated_job_failures: Counter,
    pub(crate) compaction_lanes: Vec<Lane>,
    pub(crate) lane_for_plan: Lane,
    pub(crate) lane_for_compaction: Lane,
}

impl SchedulerMetrics {
    pub fn new_tracker_metrics_for_tenant(&self, tenant: &str) -> TrackerMetrics {
        let split_bytes = self
            .compaction_lanes
            .iter()
            .map(|lane| (*lane, 0))
            .collect();
        let merge_bytes = self
            .compaction_lanes
            .iter()
            .map(|lane| (*lane, 0))
            .collect();
        let queue = QueueMetrics {
            pending_jobs_by_user: self.pending_jobs_by_user.with_label_values(&[tenant]),
            active_jobs_by_user: self.active_jobs_by_user.with_label_values(&[tenant]),
            pending_plan_jobs: self.pending_jobs.with_label_values(&[JOB_TYPE_PLAN]),
            pending_compaction_jobs: self.pending_jobs.with_label_values(&[JOB_TYPE_COMPACTION]),
            active_plan_jobs: self.active_jobs.with_label_values(&[JOB_TYPE_PLAN]),
            active_compaction_jobs: self.active_jobs.with_label_values(&[JOB_TYPE_COMPACTION]),
            incomplete_split_bytes: self.incomplete_split_bytes.clone(),
            incomplete_merge_bytes: self.incomplete_merge_bytes.clone(),
            pending_jobs_by_user_vec: self.pending_jobs_by_user.clone(),
            active_jobs_by_user_vec: self.active_jobs_by_user.clone(),
            tenant: tenant.to_owned(),
            lane_for_job: LaneClassifier {
                lane_for_plan: self.lane_for_plan,
                lane_for_compaction: self.lane_for_compaction,
            },
            state: Mutex::new(QueueMetricsState {
                split_bytes,
                merge_bytes,
                ..QueueMetricsState::default()
            }),
        };
        TrackerMetrics {
            queue,
            repeated_job_failures: self.repeated_job_failures.clone(),
        }
    }
}

pub fn new_scheduler_metrics(
    reg: Option<&Registry>,
    lane_policy: impl LanePolicySource,
) -> SchedulerMetrics {
    let all_lanes = lane_policy.all_lanes();
    let compaction_lanes = lane_policy.compaction_lanes();
    let lane_for_plan = lane_policy.lane_for_job(&TrackedPlanJob::new(SystemTime::UNIX_EPOCH));
    let lane_for_compaction = lane_policy.lane_for_job(&TrackedCompactionJob::new(
        "",
        CompactionJob::new(Vec::new(), false),
        0,
        0,
        SystemTime::UNIX_EPOCH,
    ));

    let pending_jobs = gauge_vec(
        "cortex_compactor_scheduler_pending_jobs",
        "The number of queued pending jobs.",
        &["job_type"],
    );
    let pending_jobs_by_user = gauge_vec(
        "cortex_compactor_scheduler_pending_jobs_by_user",
        "The number of queued pending jobs, broken down by user.",
        &["user"],
    );
    let pending_jobs_last_empty = match Gauge::with_opts(Opts::new(
        "cortex_compactor_scheduler_pending_jobs_last_empty_timestamp_seconds",
        "Unix timestamp of the last time there were no pending jobs remaining.",
    )) {
        Ok(metric) => metric,
        Err(_) => fallback_gauge(),
    };
    let incomplete_jobs_bytes = gauge_vec(
        "cortex_compactor_scheduler_incomplete_compaction_jobs_bytes",
        "The total bytes of blocks in compaction jobs that have not yet completed (pending or active).",
        &["compaction_type", "lane"],
    );
    let active_jobs = gauge_vec(
        "cortex_compactor_scheduler_active_jobs",
        "The number of jobs active in workers.",
        &["job_type"],
    );
    let active_jobs_by_user = gauge_vec(
        "cortex_compactor_scheduler_active_jobs_by_user",
        "The number of jobs active in workers, broken down by user.",
        &["user"],
    );
    let jobs_completed = match CounterVec::new(
        Opts::new(
            "cortex_compactor_scheduler_jobs_completed_total",
            "Total number of jobs successfully completed by workers.",
        ),
        &["job_type"],
    ) {
        Ok(metric) => metric,
        Err(_) => fallback_counter_vec(),
    };
    let repeated_job_failures = match Counter::with_opts(Opts::new(
        "cortex_compactor_scheduler_repeated_job_failures_total",
        "Total number of failures for jobs that exceeded the repeated failure threshold.",
    )) {
        Ok(metric) => metric,
        Err(_) => fallback_counter(),
    };
    let lane_last_empty = gauge_vec(
        "cortex_compactor_scheduler_lane_pending_jobs_last_empty_timestamp_seconds",
        "Unix timestamp of the last time there were no pending jobs remaining in this lane.",
        &["lane"],
    );

    // Pre-initialize job type labels so we get zeros instead of no data.
    jobs_completed.with_label_values(&[JOB_TYPE_PLAN]);
    jobs_completed.with_label_values(&[JOB_TYPE_COMPACTION]);
    pending_jobs.with_label_values(&[JOB_TYPE_PLAN]);
    pending_jobs.with_label_values(&[JOB_TYPE_COMPACTION]);
    active_jobs.with_label_values(&[JOB_TYPE_PLAN]);
    active_jobs.with_label_values(&[JOB_TYPE_COMPACTION]);

    let lane_pending_jobs_last_empty = all_lanes
        .iter()
        .map(|lane| {
            (
                *lane,
                lane_last_empty.with_label_values(&[&lane.to_string()]),
            )
        })
        .collect();

    let mut incomplete_split_bytes = HashMap::new();
    let mut incomplete_merge_bytes = HashMap::new();
    for lane in &compaction_lanes {
        incomplete_split_bytes.insert(
            *lane,
            incomplete_jobs_bytes.with_label_values(&[COMPACTION_TYPE_SPLIT, &lane.to_string()]),
        );
        incomplete_merge_bytes.insert(
            *lane,
            incomplete_jobs_bytes.with_label_values(&[COMPACTION_TYPE_MERGE, &lane.to_string()]),
        );
    }

    register(reg, pending_jobs.clone());
    register(reg, pending_jobs_by_user.clone());
    register(reg, pending_jobs_last_empty.clone());
    register(reg, lane_last_empty.clone());
    register(reg, incomplete_jobs_bytes.clone());
    register(reg, active_jobs.clone());
    register(reg, active_jobs_by_user.clone());
    register(reg, jobs_completed.clone());
    register(reg, repeated_job_failures.clone());

    SchedulerMetrics {
        pending_jobs,
        pending_jobs_by_user,
        pending_jobs_last_empty,
        lane_pending_jobs_last_empty,
        incomplete_jobs_bytes,
        incomplete_split_bytes,
        incomplete_merge_bytes,
        active_jobs,
        active_jobs_by_user,
        jobs_completed,
        repeated_job_failures,
        compaction_lanes,
        lane_for_plan,
        lane_for_compaction,
    }
}

pub struct TrackerMetrics {
    pub queue: QueueMetrics,
    pub repeated_job_failures: Counter,
}

impl TrackerMetrics {
    /// Deletes all per-tenant label values and subtracts this tenant's
    /// contribution from shared gauges. Must be called when a tenant is removed.
    pub fn clear(&self) {
        self.queue.clear();
    }
}

#[derive(Clone)]
struct LaneClassifier {
    lane_for_plan: Lane,
    lane_for_compaction: Lane,
}

impl LaneClassifier {
    fn lane_for(&self, job: &dyn TrackedJob) -> Lane {
        if job.id() == PLAN_JOB_ID {
            self.lane_for_plan
        } else {
            self.lane_for_compaction
        }
    }
}

#[derive(Debug, Default)]
struct QueueMetricsState {
    split_bytes: HashMap<Lane, u64>,
    merge_bytes: HashMap<Lane, u64>,
    pending_plan_count: i64,
    pending_compaction_count: i64,
    active_plan_count: i64,
    active_compaction_count: i64,
}

pub struct QueueMetrics {
    pending_jobs_by_user: Gauge,
    active_jobs_by_user: Gauge,
    pending_plan_jobs: Gauge,
    pending_compaction_jobs: Gauge,
    active_plan_jobs: Gauge,
    active_compaction_jobs: Gauge,
    incomplete_split_bytes: HashMap<Lane, Gauge>,
    incomplete_merge_bytes: HashMap<Lane, Gauge>,
    pending_jobs_by_user_vec: GaugeVec,
    active_jobs_by_user_vec: GaugeVec,
    tenant: String,
    lane_for_job: LaneClassifier,
    state: Mutex<QueueMetricsState>,
}

impl QueueMetrics {
    pub fn pending(&self, job: &dyn TrackedJob) {
        let is_plan = job.id() == PLAN_JOB_ID;
        let lane = self.lane_for_job.lane_for(job);
        let mut state = self.state.lock();
        inc_pending(self, &mut state, is_plan);
        add_bytes(self, &mut state, job, lane);
    }

    pub fn leased(&self, job: &dyn TrackedJob) {
        let is_plan = job.id() == PLAN_JOB_ID;
        let mut state = self.state.lock();
        dec_pending(self, &mut state, is_plan);
        inc_active(self, &mut state, is_plan);
    }

    pub fn recover(&self, pending: &[&dyn TrackedJob], leased: &[&dyn TrackedJob]) {
        for job in pending {
            self.pending(*job);
        }
        let mut state = self.state.lock();
        for job in leased {
            let is_plan = job.id() == PLAN_JOB_ID;
            let lane = self.lane_for_job.lane_for(*job);
            inc_active(self, &mut state, is_plan);
            add_bytes(self, &mut state, *job, lane);
        }
    }

    pub fn recover_arcs(
        &self,
        pending: &[std::sync::Arc<dyn TrackedJob>],
        leased: &[std::sync::Arc<dyn TrackedJob>],
    ) {
        for job in pending {
            self.pending(job.as_ref());
        }
        let mut state = self.state.lock();
        for job in leased {
            let is_plan = job.id() == PLAN_JOB_ID;
            let lane = self.lane_for_job.lane_for(job.as_ref());
            inc_active(self, &mut state, is_plan);
            add_bytes(self, &mut state, job.as_ref(), lane);
        }
    }

    pub fn revive(&self, job: &dyn TrackedJob) {
        let is_plan = job.id() == PLAN_JOB_ID;
        let mut state = self.state.lock();
        dec_active(self, &mut state, is_plan);
        inc_pending(self, &mut state, is_plan);
    }

    pub fn complete(&self, job: &dyn TrackedJob) {
        let is_plan = job.id() == PLAN_JOB_ID;
        let lane = self.lane_for_job.lane_for(job);
        let mut state = self.state.lock();
        dec_active(self, &mut state, is_plan);
        sub_bytes(self, &mut state, job, lane);
    }

    pub fn drop_pending(&self, job: &dyn TrackedJob) {
        let is_plan = job.id() == PLAN_JOB_ID;
        let lane = self.lane_for_job.lane_for(job);
        let mut state = self.state.lock();
        dec_pending(self, &mut state, is_plan);
        sub_bytes(self, &mut state, job, lane);
    }

    pub fn clear(&self) {
        let mut state = self.state.lock();
        for (lane, bytes) in state.split_bytes.drain() {
            if let Some(gauge) = self.incomplete_split_bytes.get(&lane) {
                gauge.sub(bytes as f64);
            }
        }
        for (lane, bytes) in state.merge_bytes.drain() {
            if let Some(gauge) = self.incomplete_merge_bytes.get(&lane) {
                gauge.sub(bytes as f64);
            }
        }
        self.pending_plan_jobs.sub(state.pending_plan_count as f64);
        self.pending_compaction_jobs
            .sub(state.pending_compaction_count as f64);
        self.active_plan_jobs.sub(state.active_plan_count as f64);
        self.active_compaction_jobs
            .sub(state.active_compaction_count as f64);
        state.pending_plan_count = 0;
        state.pending_compaction_count = 0;
        state.active_plan_count = 0;
        state.active_compaction_count = 0;
        let _ = self
            .pending_jobs_by_user_vec
            .remove_label_values(&[&self.tenant]);
        let _ = self
            .active_jobs_by_user_vec
            .remove_label_values(&[&self.tenant]);
    }
}

fn job_bytes(job: &dyn TrackedJob) -> Option<(bool, u64)> {
    let response = job.to_lease_response("");
    let spec = response.spec?;
    let compaction = spec.job?;
    Some((compaction.split, compaction.total_blocks_bytes))
}

fn add_bytes(
    queue: &QueueMetrics,
    state: &mut QueueMetricsState,
    job: &dyn TrackedJob,
    lane: Lane,
) {
    if let Some((split, bytes)) = job_bytes(job) {
        if split {
            *state.split_bytes.entry(lane).or_default() += bytes;
            if let Some(gauge) = queue.incomplete_split_bytes.get(&lane) {
                gauge.add(bytes as f64);
            }
        } else {
            *state.merge_bytes.entry(lane).or_default() += bytes;
            if let Some(gauge) = queue.incomplete_merge_bytes.get(&lane) {
                gauge.add(bytes as f64);
            }
        }
    }
}

fn sub_bytes(
    queue: &QueueMetrics,
    state: &mut QueueMetricsState,
    job: &dyn TrackedJob,
    lane: Lane,
) {
    if let Some((split, bytes)) = job_bytes(job) {
        if split {
            let entry = state.split_bytes.entry(lane).or_default();
            *entry = entry.saturating_sub(bytes);
            if let Some(gauge) = queue.incomplete_split_bytes.get(&lane) {
                gauge.sub(bytes as f64);
            }
        } else {
            let entry = state.merge_bytes.entry(lane).or_default();
            *entry = entry.saturating_sub(bytes);
            if let Some(gauge) = queue.incomplete_merge_bytes.get(&lane) {
                gauge.sub(bytes as f64);
            }
        }
    }
}

fn inc_pending(queue: &QueueMetrics, state: &mut QueueMetricsState, is_plan: bool) {
    queue.pending_jobs_by_user.inc();
    if is_plan {
        queue.pending_plan_jobs.inc();
        state.pending_plan_count += 1;
    } else {
        queue.pending_compaction_jobs.inc();
        state.pending_compaction_count += 1;
    }
}

fn dec_pending(queue: &QueueMetrics, state: &mut QueueMetricsState, is_plan: bool) {
    queue.pending_jobs_by_user.dec();
    if is_plan {
        queue.pending_plan_jobs.dec();
        state.pending_plan_count -= 1;
    } else {
        queue.pending_compaction_jobs.dec();
        state.pending_compaction_count -= 1;
    }
}

fn inc_active(queue: &QueueMetrics, state: &mut QueueMetricsState, is_plan: bool) {
    queue.active_jobs_by_user.inc();
    if is_plan {
        queue.active_plan_jobs.inc();
        state.active_plan_count += 1;
    } else {
        queue.active_compaction_jobs.inc();
        state.active_compaction_count += 1;
    }
}

fn dec_active(queue: &QueueMetrics, state: &mut QueueMetricsState, is_plan: bool) {
    queue.active_jobs_by_user.dec();
    if is_plan {
        queue.active_plan_jobs.dec();
        state.active_plan_count -= 1;
    } else {
        queue.active_compaction_jobs.dec();
        state.active_compaction_count -= 1;
    }
}

impl SchedulerMetrics {
    pub fn pending_jobs_last_empty(&self) -> prometheus::Gauge {
        self.pending_jobs_last_empty.clone()
    }

    pub fn lane_pending_jobs_last_empty(&self) -> HashMap<Lane, prometheus::Gauge> {
        self.lane_pending_jobs_last_empty.clone()
    }

    pub fn jobs_completed(&self) -> prometheus::CounterVec {
        self.jobs_completed.clone()
    }

    pub fn repeated_job_failures(&self) -> prometheus::Counter {
        self.repeated_job_failures.clone()
    }

    pub fn pending_jobs(&self) -> prometheus::GaugeVec {
        self.pending_jobs.clone()
    }

    pub fn active_jobs(&self) -> prometheus::GaugeVec {
        self.active_jobs.clone()
    }

    pub fn pending_jobs_by_user(&self) -> prometheus::GaugeVec {
        self.pending_jobs_by_user.clone()
    }

    pub fn active_jobs_by_user(&self) -> prometheus::GaugeVec {
        self.active_jobs_by_user.clone()
    }

    pub fn incomplete_jobs_bytes(&self) -> prometheus::GaugeVec {
        self.incomplete_jobs_bytes.clone()
    }
}

impl QueueMetrics {
    pub fn recover_jobs(&self, pending: &[Arc<dyn TrackedJob>], leased: &[Arc<dyn TrackedJob>]) {
        self.recover_arcs(pending, leased);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::job::CompactionJob;
    use crate::scheduler::lane_policy::SimpleLanePolicy;

    fn metric_value(gauge: &Gauge) -> f64 {
        gauge.get()
    }

    #[test]
    fn queue_metrics_track_pending_active_and_bytes() {
        let policy = SimpleLanePolicy::new();
        let metrics = new_scheduler_metrics(None, &policy);
        let tracker = metrics.new_tracker_metrics_for_tenant("tenant");
        let compaction = TrackedCompactionJob::new(
            "job",
            CompactionJob::new(vec![vec![1]], true),
            0,
            1234,
            SystemTime::now(),
        );
        let plan = TrackedPlanJob::new(SystemTime::now());

        tracker.queue.pending(&plan);
        tracker.queue.pending(&compaction);
        assert_eq!(metric_value(&tracker.queue.pending_plan_jobs), 1.0);
        assert_eq!(metric_value(&tracker.queue.pending_compaction_jobs), 1.0);
        assert_eq!(metric_value(&tracker.queue.pending_jobs_by_user), 2.0);
        assert_eq!(
            metric_value(&tracker.queue.incomplete_split_bytes[&Lane::Compaction]),
            1234.0
        );

        tracker.queue.leased(&plan);
        assert_eq!(metric_value(&tracker.queue.pending_plan_jobs), 0.0);
        assert_eq!(metric_value(&tracker.queue.active_plan_jobs), 1.0);

        tracker.queue.revive(&plan);
        assert_eq!(metric_value(&tracker.queue.active_plan_jobs), 0.0);
        assert_eq!(metric_value(&tracker.queue.pending_plan_jobs), 1.0);

        tracker.queue.leased(&plan);
        tracker.queue.complete(&plan);
        assert_eq!(metric_value(&tracker.queue.pending_plan_jobs), 0.0);
        assert_eq!(metric_value(&tracker.queue.active_plan_jobs), 0.0);
        tracker.queue.drop_pending(&compaction);
        assert_eq!(metric_value(&tracker.queue.pending_compaction_jobs), 0.0);
        assert_eq!(
            metric_value(&tracker.queue.incomplete_split_bytes[&Lane::Compaction]),
            0.0
        );
    }

    #[test]
    fn tracker_clear_subtracts_shared_gauges_and_removes_tenant_labels() {
        let policy = SimpleLanePolicy::new();
        let metrics = new_scheduler_metrics(None, &policy);
        let tracker = metrics.new_tracker_metrics_for_tenant("tenant");
        let compaction = TrackedCompactionJob::new(
            "job",
            CompactionJob::new(vec![vec![1]], false),
            0,
            4321,
            SystemTime::now(),
        );
        let plan = TrackedPlanJob::new(SystemTime::now());
        tracker.queue.recover(&[], &[&plan as &dyn TrackedJob]);
        tracker.queue.pending(&compaction);

        tracker.clear();
        assert_eq!(metric_value(&tracker.queue.pending_compaction_jobs), 0.0);
        assert_eq!(metric_value(&tracker.queue.active_plan_jobs), 0.0);
        assert_eq!(
            metric_value(&tracker.queue.incomplete_merge_bytes[&Lane::Compaction]),
            0.0
        );
        assert!(metrics
            .pending_jobs_by_user
            .remove_label_values(&["tenant"])
            .is_err());
    }

    #[test]
    fn metric_names_and_labels_match_upstream() -> Result<(), Box<dyn std::error::Error>> {
        use prometheus::Encoder;
        let registry = Registry::new();
        let policy = SimpleLanePolicy::new();
        let metrics = new_scheduler_metrics(Some(&registry), &policy);
        let _tracker = metrics.new_tracker_metrics_for_tenant("tenant-a");
        let mut buffer = Vec::new();
        prometheus::TextEncoder::new().encode(&registry.gather(), &mut buffer)?;
        let text = String::from_utf8(buffer)?;
        for name in [
            "cortex_compactor_scheduler_pending_jobs",
            "cortex_compactor_scheduler_pending_jobs_by_user",
            "cortex_compactor_scheduler_pending_jobs_last_empty_timestamp_seconds",
            "cortex_compactor_scheduler_lane_pending_jobs_last_empty_timestamp_seconds",
            "cortex_compactor_scheduler_incomplete_compaction_jobs_bytes",
            "cortex_compactor_scheduler_active_jobs",
            "cortex_compactor_scheduler_active_jobs_by_user",
            "cortex_compactor_scheduler_jobs_completed_total",
            "cortex_compactor_scheduler_repeated_job_failures_total",
        ] {
            assert!(text.contains(name), "missing metric {name}");
        }
        assert!(text.contains("job_type=\"plan\""));
        assert!(text.contains("job_type=\"compaction\""));
        assert!(text.contains("lane=\"plan\""));
        assert!(text.contains("lane=\"compaction\""));
        assert!(text.contains("user=\"tenant-a\""));
        assert!(text.contains("compaction_type=\"split\""));
        assert!(text.contains("compaction_type=\"merge\""));
        Ok(())
    }
}
