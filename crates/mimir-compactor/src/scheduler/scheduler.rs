//! Compactor scheduler gRPC service and lifecycle.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/scheduler.go.

#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use mimir_common::services::{
    start_and_await_running, stop_and_await_terminated, ManagedBasicService, RunningFn,
    ServiceContext, ServiceError, StartingFn, StoppingFn,
};
use mimir_proto::compactorschedulerpb::compactor_scheduler_server::{
    CompactorScheduler as CompactorSchedulerRpc, CompactorSchedulerServer,
};
use mimir_proto::compactorschedulerpb::{
    JobType, LeaseJobRequest, LeaseJobResponse, PlannedJobsRequest, PlannedJobsResponse,
    UpdateCompactionJobRequest, UpdateJobResponse, UpdatePlanJobRequest, UpdateType,
};
use mimir_storage::BucketClient;
use parking_lot::Mutex;
use prometheus::Registry;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use super::config::Config;
use super::job::{CompactionJob, TrackedCompactionJob, RESERVED_JOB_ID_LEN};
use super::job_tracker::{Clock, JobTracker, SystemClock};
use super::lane_policy::LanePolicy;
use super::metrics::{SchedulerMetrics, JOB_TYPE_COMPACTION, JOB_TYPE_PLAN};
use super::persistence::{
    job_persistence_manager_factory, JobPersistenceManager, PersistenceError, TenantAllowList,
};
use super::rotator::Rotator;
use super::tenant_discovery::TenantDiscoverer;

fn err_failed_abandoning_job() -> mimir_proto::tonic::Status {
    mimir_proto::tonic::Status::internal("failed to abandon job")
}
fn err_failed_cancel_lease() -> mimir_proto::tonic::Status {
    mimir_proto::tonic::Status::internal("failed to cancel job lease")
}
fn err_failed_completing_job() -> mimir_proto::tonic::Status {
    mimir_proto::tonic::Status::internal("failed to complete job")
}
fn err_failed_leasing_job() -> mimir_proto::tonic::Status {
    mimir_proto::tonic::Status::internal("failed to lease job")
}
fn err_lease_not_found() -> mimir_proto::tonic::Status {
    mimir_proto::tonic::Status::not_found("lease was not found")
}
fn err_invalid_lanes() -> mimir_proto::tonic::Status {
    mimir_proto::tonic::Status::invalid_argument("the requested lanes were invalid")
}
fn err_missing_key() -> mimir_proto::tonic::Status {
    mimir_proto::tonic::Status::invalid_argument("missing required job key")
}
fn err_not_running() -> mimir_proto::tonic::Status {
    mimir_proto::tonic::Status::unavailable(
        "the compactor scheduler is not currently running (starting or shutting down)",
    )
}

#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    #[error("failed recovering state: {0}")]
    Recover(String),
    #[error("unable to start compactor scheduler subservices: {0}")]
    Start(String),
    #[error("compactor scheduler subservices not healthy: {0}")]
    Healthy(String),
    #[error("{0}")]
    Persistence(#[from] PersistenceError),
    #[error("{0}")]
    LanePolicy(String),
    #[error("failed to stop compactor scheduler: {0}")]
    Stop(String),
}

impl From<SchedulerError> for ServiceError {
    fn from(value: SchedulerError) -> Self {
        ServiceError::failure(value.to_string())
    }
}

struct BackgroundTasks {
    handles: Mutex<Vec<JoinHandle<()>>>,
}

impl BackgroundTasks {
    fn new() -> Self {
        Self {
            handles: Mutex::new(Vec::new()),
        }
    }

    fn push(&self, handle: JoinHandle<()>) {
        self.handles.lock().push(handle);
    }

    fn stop(&self) {
        for handle in self.handles.lock().drain(..) {
            handle.abort();
        }
    }
}

struct SchedulerState {
    cfg: Config,
    lane_policy: Arc<dyn LanePolicy>,
    allow_list: TenantAllowList,
    jpm: Arc<dyn JobPersistenceManager>,
    rotator: Arc<Rotator>,
    tenant_discoverer: Arc<TenantDiscoverer>,
    metrics: Arc<SchedulerMetrics>,
    clock: Mutex<Arc<dyn Clock>>,
    running: AtomicBool,
    background: BackgroundTasks,
}

impl SchedulerState {
    fn create_job_tracker(
        &self,
        tenant: String,
        persister: Arc<dyn super::persistence::JobPersister>,
        compaction_jobs: Vec<TrackedCompactionJob>,
        plan_job: Option<super::job::TrackedPlanJob>,
    ) -> Arc<JobTracker> {
        let tracker = Arc::new(JobTracker::new(
            persister,
            tenant.clone(),
            self.clock.lock().clone(),
            self.lane_policy.clone(),
            self.cfg.max_leases(),
            self.cfg.repeated_failure_report_threshold(),
            self.metrics.new_tracker_metrics_for_tenant(&tenant),
        ));
        tracker.recover_from(compaction_jobs, plan_job);
        tracker
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }
}

pub struct Scheduler {
    state: Arc<SchedulerState>,
    service: Arc<ManagedBasicService>,
    registerer: Option<Registry>,
}

pub type CompactorScheduler = Scheduler;

impl Scheduler {
    /// Builds a scheduler using an explicit persistence manager and bucket.
    pub fn new_compactor_scheduler(
        compactor_cfg: &crate::config::Config,
        cfg: Config,
        allow_list: TenantAllowList,
        bucket: BucketClient,
        jpm: Arc<dyn JobPersistenceManager>,
        registerer: Option<&Registry>,
    ) -> Result<Arc<Self>, SchedulerError> {
        let lane_policy = super::lane_policy::new_lane_policy(&cfg.lane_policy)
            .map_err(SchedulerError::LanePolicy)?;
        let lane_policy: Arc<dyn LanePolicy> = Arc::from(lane_policy);
        let metrics = Arc::new(super::metrics::new_scheduler_metrics(
            registerer,
            lane_policy.as_ref(),
        ));
        let rotator = Arc::new(Rotator::new(
            cfg.lease_duration(),
            cfg.planning_interval(),
            compactor_cfg
                .first_level_compaction_wait_period
                .as_std()
                .unwrap_or_default(),
            cfg.maintenance_interval(),
            cfg.intervals_before_lease_expiration(),
            cfg.intervals_before_cold_start_planning(),
            lane_policy.clone(),
            metrics.pending_jobs_last_empty.clone(),
            metrics.lane_pending_jobs_last_empty.clone(),
        ));
        let tenant_discoverer = Arc::new(TenantDiscoverer::new(
            &cfg,
            lane_policy.clone(),
            allow_list.clone(),
            rotator.clone(),
            bucket,
            jpm.clone(),
            metrics.clone(),
        ));
        let state = Arc::new(SchedulerState {
            cfg,
            lane_policy,
            allow_list,
            jpm,
            rotator,
            tenant_discoverer,
            metrics,
            clock: Mutex::new(Arc::new(SystemClock)),
            running: AtomicBool::new(false),
            background: BackgroundTasks::new(),
        });
        let service = Self::build_service(state.clone());
        Ok(Arc::new(Self {
            state,
            service,
            registerer: registerer.cloned(),
        }))
    }

    /// Builds a scheduler with the persistence backend selected by cfg.
    pub fn new(
        compactor_cfg: &crate::config::Config,
        cfg: Config,
        bucket: BucketClient,
        registerer: Option<&Registry>,
    ) -> Result<Arc<Self>, SchedulerError> {
        let allow_list = TenantAllowList::new(
            &compactor_cfg.enabled_tenants,
            &compactor_cfg.disabled_tenants,
        );
        let jpm = job_persistence_manager_factory(&cfg)?;
        Self::new_compactor_scheduler(compactor_cfg, cfg, allow_list, bucket, jpm, registerer)
    }

    fn build_service(state: Arc<SchedulerState>) -> Arc<ManagedBasicService> {
        let start_state = state.clone();
        let start_fn: StartingFn = Box::new(move |_ctx| {
            let state = start_state.clone();
            Box::pin(async move { Self::start_state(state).await.map_err(ServiceError::from) })
        });

        let run_state = state.clone();
        let running_fn: RunningFn = Box::new(move |ctx| {
            let state = run_state.clone();
            Box::pin(async move {
                state.running.store(true, Ordering::Release);
                ctx.canceled().await;
                Ok(())
            })
        });

        let stop_state = state;
        let stopping_fn: StoppingFn = Box::new(move |_err| {
            let state = stop_state.clone();
            Box::pin(async move {
                state.running.store(false, Ordering::Release);
                state.background.stop();
                state.rotator.prepare_for_shutdown();
                state.jpm.close().map_err(|err| {
                    error!(error = %err, "failed to close persistence manager");
                    ServiceError::failure(err.to_string())
                })
            })
        });

        ManagedBasicService::new(Some(start_fn), Some(running_fn), Some(stopping_fn))
            .with_name("compactor-scheduler")
    }

    async fn start_state(state: Arc<SchedulerState>) -> Result<(), SchedulerError> {
        let recovered = state
            .jpm
            .recover_all(&state.allow_list)
            .map_err(|err| SchedulerError::Recover(err.to_string()))?;
        let mut trackers = HashMap::new();
        for (tenant, recovered_tenant) in recovered {
            let (_, persister, compaction_jobs, plan_job) = recovered_tenant.into_parts();
            let tracker =
                state.create_job_tracker(tenant.clone(), persister, compaction_jobs, plan_job);
            trackers.insert(tenant, tracker);
        }
        state
            .rotator
            .recover_from(trackers.clone(), state.jpm.creation_time());
        state.tenant_discoverer.recover_from(&trackers);

        state
            .tenant_discoverer
            .start()
            .await
            .map_err(|err| SchedulerError::Start(err.to_string()))?;
        state.rotator.run_maintenance_iteration();

        let maintenance_state = state.clone();
        let maintenance_interval = state.rotator.maintenance_interval();
        state.background.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(maintenance_interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                maintenance_state.rotator.run_maintenance_iteration();
            }
        }));

        let discovery_state = state.clone();
        let discovery_interval = state.tenant_discoverer.tenant_discovery_interval();
        state.background.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(discovery_interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                discovery_state.tenant_discoverer.iter().await;
            }
        }));
        Ok(())
    }

    pub fn service(&self) -> &Arc<ManagedBasicService> {
        &self.service
    }

    pub async fn start_and_await_running(&self) -> Result<(), ServiceError> {
        start_and_await_running(ServiceContext::background(), self.service.as_ref()).await
    }

    pub async fn stop_and_await_terminated(&self) -> Result<(), ServiceError> {
        stop_and_await_terminated(ServiceContext::background(), self.service.as_ref()).await
    }

    pub fn cfg(&self) -> &Config {
        &self.state.cfg
    }

    pub fn rotator(&self) -> &Arc<Rotator> {
        &self.state.rotator
    }

    pub fn metrics(&self) -> &Arc<SchedulerMetrics> {
        &self.state.metrics
    }

    pub fn tenant_discoverer(&self) -> &Arc<TenantDiscoverer> {
        &self.state.tenant_discoverer
    }

    pub fn lane_policy(&self) -> &Arc<dyn LanePolicy> {
        &self.state.lane_policy
    }

    pub fn jpm(&self) -> &Arc<dyn JobPersistenceManager> {
        &self.state.jpm
    }

    pub fn is_running(&self) -> bool {
        self.state.is_running()
    }

    pub fn registerer(&self) -> Option<&Registry> {
        self.registerer.as_ref()
    }

    pub fn set_clock(&self, clock: Arc<dyn Clock>) {
        *self.state.clock.lock() = clock.clone();
        self.state.rotator.set_clock_shared(clock.clone());
        self.state.tenant_discoverer.set_clock_shared(clock);
    }

    pub fn clock(&self) -> Arc<dyn Clock> {
        self.state.clock.lock().clone()
    }

    pub fn allow_list(&self) -> &TenantAllowList {
        &self.state.allow_list
    }

    pub fn lease_job(
        &self,
        req: &LeaseJobRequest,
    ) -> Result<LeaseJobResponse, mimir_proto::tonic::Status> {
        let lanes = self
            .state
            .lane_policy
            .lanes_for_request(req)
            .map_err(|err| {
                error!(error = %err, "invalid lanes in request");
                err_invalid_lanes()
            })?;
        let (response, _) = self.state.rotator.lease_job(&lanes).map_err(|err| {
            error!(error = %err, "failed leasing job");
            err_failed_leasing_job()
        })?;
        match response {
            Some(response) => {
                if let (Some(spec), Some(key)) = (&response.spec, &response.key) {
                    info!(
                        user = spec.tenant,
                        job_type = ?JobType::try_from(spec.job_type),
                        id = key.id,
                        epoch = key.epoch,
                        worker = req.worker_id,
                        "leased job"
                    );
                }
                Ok(response)
            }
            None => Ok(LeaseJobResponse::default()),
        }
    }

    pub fn planned_jobs(
        &self,
        req: &PlannedJobsRequest,
    ) -> Result<PlannedJobsResponse, mimir_proto::tonic::Status> {
        let Some(key) = req.key.as_ref() else {
            return Err(err_missing_key());
        };
        if !self.state.is_running() {
            return Err(err_not_running());
        }

        info!(
            user = req.tenant,
            epoch = key.epoch,
            job_count = req.jobs.len(),
            "received plan results"
        );

        let now = self.state.clock.lock().now();
        let mut jobs = Vec::with_capacity(req.jobs.len());
        let mut id_set = std::collections::HashSet::with_capacity(req.jobs.len());
        for (index, job) in req.jobs.iter().enumerate() {
            let Some(compaction) = job.job.as_ref() else {
                return Err(mimir_proto::tonic::Status::invalid_argument(format!(
                    "planned job \"{}\" is missing required job field",
                    job.id
                )));
            };
            if job.id.len() == RESERVED_JOB_ID_LEN {
                warn!(
                    user = req.tenant,
                    id = job.id,
                    "ignoring planned job with an internally reserved ID length"
                );
                continue;
            }
            if !id_set.insert(job.id.clone()) {
                warn!(
                    user = req.tenant,
                    id = job.id,
                    "ignoring planned job with a duplicated job ID"
                );
                continue;
            }
            jobs.push(Arc::new(TrackedCompactionJob::new(
                job.id.clone(),
                CompactionJob::new(compaction.block_ids.clone(), compaction.split),
                u32::try_from(index).unwrap_or(u32::MAX).saturating_add(1),
                compaction.total_blocks_bytes,
                now,
            )));
        }

        let (_, found) = self
            .state
            .rotator
            .offer_compaction_jobs(&req.tenant, jobs, key.epoch)
            .map_err(|err| {
                error!(error = %err, "failed offering result of plan job");
                err_failed_completing_job()
            })?;
        if !found {
            return Err(if self.state.is_running() {
                err_lease_not_found()
            } else {
                err_not_running()
            });
        }
        self.state
            .metrics
            .jobs_completed
            .with_label_values(&[JOB_TYPE_PLAN])
            .inc();
        Ok(PlannedJobsResponse {})
    }

    pub fn update_plan_job(
        &self,
        req: &UpdatePlanJobRequest,
    ) -> Result<UpdateJobResponse, mimir_proto::tonic::Status> {
        let Some(key) = req.key.as_ref() else {
            return Err(err_missing_key());
        };
        if !self.state.is_running() {
            return Err(err_not_running());
        }
        let update = UpdateType::try_from(req.update).unwrap_or(UpdateType::UPDATE_TYPE_UNKNOWN);
        match update {
            UpdateType::UPDATE_TYPE_IN_PROGRESS => {
                if self
                    .state
                    .rotator
                    .renew_job_lease(&req.tenant, &key.id, key.epoch)
                {
                    return Ok(UpdateJobResponse {});
                }
            }
            UpdateType::UPDATE_TYPE_ABANDON => {
                let removed = self
                    .state
                    .rotator
                    .remove_job(&req.tenant, &key.id, key.epoch, false)
                    .map_err(|err| {
                        error!(error = %err, "failed plan job abandon");
                        err_failed_abandoning_job()
                    })?;
                if removed {
                    return Ok(UpdateJobResponse {});
                }
            }
            UpdateType::UPDATE_TYPE_REASSIGN | UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN => {
                let interrupted = update == UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN;
                let canceled = self
                    .state
                    .rotator
                    .cancel_job_lease(&req.tenant, &key.id, key.epoch, interrupted)
                    .map_err(|err| {
                        error!(error = %err, "failed plan job cancel");
                        err_failed_cancel_lease()
                    })?;
                if canceled {
                    return Ok(UpdateJobResponse {});
                }
            }
            _ => return Err(invalid_update_type(update)),
        }

        if !self.state.is_running() {
            return Err(err_not_running());
        }
        Err(err_lease_not_found())
    }

    pub fn update_compaction_job(
        &self,
        req: &UpdateCompactionJobRequest,
    ) -> Result<UpdateJobResponse, mimir_proto::tonic::Status> {
        let Some(key) = req.key.as_ref() else {
            return Err(err_missing_key());
        };
        if !self.state.is_running() {
            return Err(err_not_running());
        }
        let update = UpdateType::try_from(req.update).unwrap_or(UpdateType::UPDATE_TYPE_UNKNOWN);
        match update {
            UpdateType::UPDATE_TYPE_IN_PROGRESS => {
                if self
                    .state
                    .rotator
                    .renew_job_lease(&req.tenant, &key.id, key.epoch)
                {
                    return Ok(UpdateJobResponse {});
                }
            }
            UpdateType::UPDATE_TYPE_COMPLETE => {
                let removed = self
                    .state
                    .rotator
                    .remove_job(&req.tenant, &key.id, key.epoch, true)
                    .map_err(|err| {
                        error!(error = %err, "failed compaction job completion");
                        err_failed_completing_job()
                    })?;
                if removed {
                    self.state
                        .metrics
                        .jobs_completed
                        .with_label_values(&[JOB_TYPE_COMPACTION])
                        .inc();
                    return Ok(UpdateJobResponse {});
                }
            }
            UpdateType::UPDATE_TYPE_ABANDON => {
                let removed = self
                    .state
                    .rotator
                    .remove_job(&req.tenant, &key.id, key.epoch, false)
                    .map_err(|err| {
                        error!(error = %err, "failed compaction job abandon");
                        err_failed_abandoning_job()
                    })?;
                if removed {
                    return Ok(UpdateJobResponse {});
                }
            }
            UpdateType::UPDATE_TYPE_REASSIGN | UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN => {
                let interrupted = update == UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN;
                let canceled = self
                    .state
                    .rotator
                    .cancel_job_lease(&req.tenant, &key.id, key.epoch, interrupted)
                    .map_err(|err| {
                        error!(error = %err, "failed compaction job cancel");
                        err_failed_cancel_lease()
                    })?;
                if canceled {
                    return Ok(UpdateJobResponse {});
                }
            }
            _ => return Err(invalid_update_type(update)),
        }

        if !self.state.is_running() {
            return Err(err_not_running());
        }
        Err(err_lease_not_found())
    }
}

fn invalid_update_type(update: UpdateType) -> mimir_proto::tonic::Status {
    mimir_proto::tonic::Status::invalid_argument(format!(
        "update type was not recognized: {update:?}"
    ))
}

#[async_trait::async_trait]
impl CompactorSchedulerRpc for Scheduler {
    async fn lease_job(
        &self,
        request: mimir_proto::tonic::Request<LeaseJobRequest>,
    ) -> Result<mimir_proto::tonic::Response<LeaseJobResponse>, mimir_proto::tonic::Status> {
        self.lease_job(request.get_ref())
            .map(mimir_proto::tonic::Response::new)
    }

    async fn planned_jobs(
        &self,
        request: mimir_proto::tonic::Request<PlannedJobsRequest>,
    ) -> Result<mimir_proto::tonic::Response<PlannedJobsResponse>, mimir_proto::tonic::Status> {
        self.planned_jobs(request.get_ref())
            .map(mimir_proto::tonic::Response::new)
    }

    async fn update_plan_job(
        &self,
        request: mimir_proto::tonic::Request<UpdatePlanJobRequest>,
    ) -> Result<mimir_proto::tonic::Response<UpdateJobResponse>, mimir_proto::tonic::Status> {
        self.update_plan_job(request.get_ref())
            .map(mimir_proto::tonic::Response::new)
    }

    async fn update_compaction_job(
        &self,
        request: mimir_proto::tonic::Request<UpdateCompactionJobRequest>,
    ) -> Result<mimir_proto::tonic::Response<UpdateJobResponse>, mimir_proto::tonic::Status> {
        self.update_compaction_job(request.get_ref())
            .map(mimir_proto::tonic::Response::new)
    }
}

pub fn compactor_scheduler_server(
    scheduler: Arc<Scheduler>,
) -> CompactorSchedulerServer<Scheduler> {
    CompactorSchedulerServer::from_arc(scheduler)
}
