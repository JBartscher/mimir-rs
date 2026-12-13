//! Fair per-lane rotation across tenant job trackers.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/rotator.go.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_proto::compactorschedulerpb::LeaseJobResponse;
use parking_lot::{Mutex, RwLock};
use prometheus::Gauge;
use tracing::{info, warn};

use super::job::TrackedCompactionJob;
use super::job_tracker::JobTracker;
use super::lane_policy::{Lane, LanePolicy, LaneTransition, RotationTransition};
use super::persistence::PersistenceError;

struct LaneRotation {
    tenants: Vec<String>,
    cursor: usize,
}

impl LaneRotation {
    fn new() -> Self {
        Self {
            tenants: Vec::new(),
            cursor: 0,
        }
    }

    fn advance(&mut self) -> Option<usize> {
        if self.tenants.is_empty() {
            return None;
        }
        if self.cursor >= self.tenants.len() {
            self.cursor = 0;
        }
        let current = self.cursor;
        self.cursor = (self.cursor + 1) % self.tenants.len();
        Some(current)
    }

    fn push(&mut self, tenant: String) {
        self.tenants.push(tenant);
        if self.tenants.len() == 1 {
            self.cursor = 0;
        }
    }

    fn remove(&mut self, tenant: &str) {
        let Some(index) = self
            .tenants
            .iter()
            .position(|candidate| candidate == tenant)
        else {
            return;
        };
        let was_cursor = index == self.cursor;
        self.tenants.remove(index);
        if self.tenants.is_empty() {
            self.cursor = 0;
        } else if was_cursor {
            self.cursor %= self.tenants.len();
        } else if index < self.cursor {
            self.cursor -= 1;
        }
    }
}

struct TenantRotationState {
    tracker: Arc<JobTracker>,
    lanes: HashSet<Lane>,
}

struct RotatorState {
    tenant_state_map: HashMap<String, TenantRotationState>,
    lane_rotations: HashMap<Lane, LaneRotation>,
    intervals_before_lease_expiration: usize,
    intervals_before_cold_start_planning: usize,
}

pub struct Rotator {
    lease_duration: Duration,
    planning_interval: Duration,
    compaction_wait_period: Duration,
    maintenance_interval: Duration,
    clock: RwLock<Arc<dyn super::job_tracker::Clock>>,
    pending_jobs_last_empty: Gauge,
    lane_pending_jobs_last_empty: HashMap<Lane, Gauge>,
    state: Mutex<RotatorState>,
}

impl Rotator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        lease_duration: Duration,
        planning_interval: Duration,
        compaction_wait_period: Duration,
        maintenance_interval: Duration,
        intervals_before_lease_expiration: usize,
        intervals_before_cold_start_planning: usize,
        lane_policy: Arc<dyn LanePolicy>,
        pending_jobs_last_empty: Gauge,
        lane_pending_jobs_last_empty: HashMap<Lane, Gauge>,
    ) -> Self {
        let lane_rotations = lane_policy
            .all_lanes()
            .into_iter()
            .map(|lane| (lane, LaneRotation::new()))
            .collect();
        Self {
            lease_duration,
            planning_interval,
            compaction_wait_period,
            maintenance_interval,
            clock: RwLock::new(Arc::new(super::job_tracker::SystemClock)),
            pending_jobs_last_empty,
            lane_pending_jobs_last_empty,
            state: Mutex::new(RotatorState {
                tenant_state_map: HashMap::new(),
                lane_rotations,
                intervals_before_lease_expiration,
                intervals_before_cold_start_planning,
            }),
        }
    }

    pub fn set_clock(&self, clock: Arc<dyn super::job_tracker::Clock>) {
        *self.clock.write() = clock;
    }

    pub fn set_clock_shared(self: &Arc<Self>, clock: Arc<dyn super::job_tracker::Clock>) {
        self.set_clock(clock);
    }

    pub fn maintenance_interval(&self) -> Duration {
        self.maintenance_interval
    }

    pub fn intervals_before_cold_start_planning(&self) -> usize {
        self.state.lock().intervals_before_cold_start_planning
    }

    pub fn intervals_before_lease_expiration(&self) -> usize {
        self.state.lock().intervals_before_lease_expiration
    }

    pub fn tenants(&self) -> Vec<String> {
        self.state.lock().tenant_state_map.keys().cloned().collect()
    }

    pub fn non_empty_lanes_for(&self, tenant: &str) -> Vec<Lane> {
        let state = self.state.lock();
        state
            .tenant_state_map
            .get(tenant)
            .map(|tenant| {
                tenant
                    .lanes
                    .iter()
                    .copied()
                    .filter(|lane| !tenant.tracker.is_pending_empty(*lane))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn run_maintenance_iteration(&self) -> bool {
        let mut state = self.state.lock();
        let expire_leases = if state.intervals_before_lease_expiration > 0 {
            state.intervals_before_lease_expiration -= 1;
            info!(
                intervals_remaining = state.intervals_before_lease_expiration,
                "lease expiration will not be enforced this maintenance interval to provide cushion between restarts"
            );
            false
        } else {
            true
        };
        let plan = if state.intervals_before_cold_start_planning > 0 {
            state.intervals_before_cold_start_planning -= 1;
            info!(
                intervals_remaining = state.intervals_before_cold_start_planning,
                "planning will not be performed this maintenance interval to prevent possible job duplication"
            );
            false
        } else {
            true
        };
        drop(state);

        if plan || expire_leases {
            self.maintenance(expire_leases, plan);
        }
        true
    }

    pub fn prepare_for_shutdown(&self) {
        let mut state = self.state.lock();
        state.tenant_state_map.clear();
        for rotation in state.lane_rotations.values_mut() {
            rotation.tenants.clear();
            rotation.cursor = 0;
        }
    }

    pub fn recover_from(
        &self,
        job_trackers: HashMap<String, Arc<JobTracker>>,
        creation_time: SystemTime,
    ) {
        let mut state = self.state.lock();
        if state.intervals_before_cold_start_planning > 0 {
            let elapsed = self
                .clock
                .read()
                .now()
                .duration_since(creation_time)
                .unwrap_or_default();
            let full_delay = self
                .maintenance_interval
                .saturating_mul(state.intervals_before_cold_start_planning as u32);
            if elapsed >= full_delay {
                state.intervals_before_cold_start_planning = 0;
            } else {
                let remaining = full_delay - elapsed;
                let intervals = ceil_duration(remaining, self.maintenance_interval)
                    .min(state.intervals_before_cold_start_planning);
                state.intervals_before_cold_start_planning = intervals;
            }
        }

        for (tenant, tracker) in job_trackers {
            let lanes = tracker.non_empty_lanes();
            state.tenant_state_map.insert(
                tenant.clone(),
                TenantRotationState {
                    tracker,
                    lanes: HashSet::new(),
                },
            );
            for lane in lanes {
                Self::add_to_rotation_locked(&mut state, lane, &tenant);
            }
        }
        Self::record_empty_queues_locked(
            &state,
            &self.pending_jobs_last_empty,
            &self.lane_pending_jobs_last_empty,
            self.clock.read().now(),
        );
    }

    pub fn lease_job(
        &self,
        lanes: &[Lane],
    ) -> Result<(Option<LeaseJobResponse>, bool), PersistenceError> {
        let mut state = self.state.lock();
        for lane in lanes {
            let (tenants, start) = {
                let Some(rotation) = state.lane_rotations.get_mut(lane) else {
                    continue;
                };
                if rotation.tenants.is_empty() {
                    continue;
                }
                let Some(start) = rotation.advance() else {
                    continue;
                };
                (rotation.tenants.clone(), start)
            };
            let length = tenants.len();
            for offset in 0..length {
                let tenant = tenants[(start + offset) % length].clone();
                let tracker = state
                    .tenant_state_map
                    .get(&tenant)
                    .map(|tenant_state| tenant_state.tracker.clone());
                let Some(tracker) = tracker else {
                    continue;
                };
                let (response, became_empty) = tracker.lease(*lane)?;
                if let Some(response) = response {
                    if became_empty {
                        if let Some(rotation) = state.lane_rotations.get_mut(lane) {
                            rotation.remove(&tenant);
                        }
                        if let Some(tenant_state) = state.tenant_state_map.get_mut(&tenant) {
                            tenant_state.lanes.remove(lane);
                        }
                        let now = self.clock.read().now();
                        Self::record_empty_queues_locked(
                            &state,
                            &self.pending_jobs_last_empty,
                            &self.lane_pending_jobs_last_empty,
                            now,
                        );
                    }
                    return Ok((Some(response), true));
                }
            }
        }
        Ok((None, false))
    }

    pub fn renew_job_lease(&self, tenant: &str, key: &str, epoch: i64) -> bool {
        let state = self.state.lock();
        state
            .tenant_state_map
            .get(tenant)
            .is_some_and(|tenant_state| tenant_state.tracker.renew_lease(key, epoch))
    }

    pub fn cancel_job_lease(
        &self,
        tenant: &str,
        key: &str,
        epoch: i64,
        interrupted: bool,
    ) -> Result<bool, PersistenceError> {
        let mut state = self.state.lock();
        let Some(tracker) = state
            .tenant_state_map
            .get(tenant)
            .map(|tenant_state| tenant_state.tracker.clone())
        else {
            return Ok(false);
        };
        let (canceled, became_pending) = tracker.cancel_lease(key, epoch, interrupted)?;
        if let Some(lane) = became_pending {
            let already_in_rotation = state
                .tenant_state_map
                .get(tenant)
                .is_some_and(|tenant_state| tenant_state.lanes.contains(&lane));
            if !already_in_rotation && !tracker.is_pending_empty(lane) {
                Self::add_to_rotation_locked(&mut state, lane, tenant);
            }
        }
        Ok(canceled)
    }

    pub fn offer_compaction_jobs(
        &self,
        tenant: &str,
        jobs: Vec<Arc<TrackedCompactionJob>>,
        plan_job_epoch: i64,
    ) -> Result<(usize, bool), PersistenceError> {
        let mut state = self.state.lock();
        let Some(tracker) = state
            .tenant_state_map
            .get(tenant)
            .map(|tenant_state| tenant_state.tracker.clone())
        else {
            return Ok((0, false));
        };
        let result = tracker.offer_compaction_jobs(jobs, plan_job_epoch)?;
        for transition in result.transitions {
            self.apply_transition(&mut state, tenant, transition);
        }
        Ok((result.accepted, result.found))
    }

    pub fn remove_job(
        &self,
        tenant: &str,
        key: &str,
        epoch: i64,
        complete: bool,
    ) -> Result<bool, PersistenceError> {
        let mut state = self.state.lock();
        let Some(tracker) = state
            .tenant_state_map
            .get(tenant)
            .map(|tenant_state| tenant_state.tracker.clone())
        else {
            return Ok(false);
        };
        let (removed, emptied) = tracker.remove(key, epoch, complete)?;
        if let Some(lane) = emptied {
            if let Some(rotation) = state.lane_rotations.get_mut(&lane) {
                rotation.remove(tenant);
            }
            if let Some(tenant_state) = state.tenant_state_map.get_mut(tenant) {
                tenant_state.lanes.remove(&lane);
            }
            Self::record_empty_queues_locked(
                &state,
                &self.pending_jobs_last_empty,
                &self.lane_pending_jobs_last_empty,
                self.clock.read().now(),
            );
        }
        Ok(removed)
    }

    pub fn add_tenant(&self, tenant: String, job_tracker: Arc<JobTracker>) {
        let mut state = self.state.lock();
        if state.tenant_state_map.contains_key(&tenant) {
            return;
        }
        let lanes = job_tracker.non_empty_lanes();
        state.tenant_state_map.insert(
            tenant.clone(),
            TenantRotationState {
                tracker: job_tracker,
                lanes: HashSet::new(),
            },
        );
        for lane in lanes {
            Self::add_to_rotation_locked(&mut state, lane, &tenant);
        }
    }

    pub fn force_tenant_into_lane_for_test(&self, tenant: String, lane: Lane) {
        let mut state = self.state.lock();
        if !state.tenant_state_map.contains_key(&tenant) {
            return;
        }
        if let Some(rotation) = state.lane_rotations.get_mut(&lane) {
            if !rotation
                .tenants
                .iter()
                .any(|candidate| candidate == &tenant)
            {
                rotation.push(tenant.clone());
            }
        }
        if let Some(tenant_state) = state.tenant_state_map.get_mut(&tenant) {
            tenant_state.lanes.insert(lane);
        }
    }

    pub fn remove_tenant(&self, tenant: &str) -> Option<Arc<JobTracker>> {
        let mut state = self.state.lock();
        let tenant_state = state.tenant_state_map.remove(tenant)?;
        for lane in tenant_state.lanes {
            if let Some(rotation) = state.lane_rotations.get_mut(&lane) {
                rotation.remove(tenant);
            }
        }
        Self::record_empty_queues_locked(
            &state,
            &self.pending_jobs_last_empty,
            &self.lane_pending_jobs_last_empty,
            self.clock.read().now(),
        );
        Some(tenant_state.tracker)
    }

    pub fn maintenance(&self, enforce_lease_expiration: bool, plan: bool) {
        self.maintenance_with_context(None, enforce_lease_expiration, plan);
    }

    pub fn maintenance_with_context(
        &self,
        ctx: Option<&mimir_common::services::ServiceContext>,
        enforce_lease_expiration: bool,
        plan: bool,
    ) {
        if ctx.is_some_and(|ctx| ctx.is_canceled()) {
            return;
        }
        let state = self.state.lock();
        let mut add_rotation_for = Vec::new();
        for (tenant, tenant_state) in &state.tenant_state_map {
            if ctx.is_some_and(|ctx| ctx.is_canceled()) {
                return;
            }
            match tenant_state.tracker.maintenance(
                self.lease_duration,
                enforce_lease_expiration,
                plan,
                self.planning_interval,
                self.compaction_wait_period,
            ) {
                Ok(lanes) => {
                    for lane in lanes {
                        add_rotation_for.push((tenant.clone(), lane));
                    }
                }
                Err(err) => {
                    warn!(tenant, error = %err, "background maintenance failed for job tracker");
                }
            }
        }
        drop(state);

        let mut state = self.state.lock();
        for (tenant, lane) in add_rotation_for {
            let already_in_rotation = state
                .tenant_state_map
                .get(&tenant)
                .is_some_and(|tenant_state| tenant_state.lanes.contains(&lane));
            if !already_in_rotation {
                let pending = state
                    .tenant_state_map
                    .get(&tenant)
                    .is_some_and(|tenant_state| !tenant_state.tracker.is_pending_empty(lane));
                if pending {
                    Self::add_to_rotation_locked(&mut state, lane, &tenant);
                }
            }
        }
        Self::record_empty_queues_locked(
            &state,
            &self.pending_jobs_last_empty,
            &self.lane_pending_jobs_last_empty,
            self.clock.read().now(),
        );
    }

    pub fn possibly_remove_from_rotation(&self, lane: Lane, tenant: &str) {
        let mut state = self.state.lock();
        let Some(tenant_state) = state.tenant_state_map.get(tenant) else {
            return;
        };
        if !tenant_state.lanes.contains(&lane) || !tenant_state.tracker.is_pending_empty(lane) {
            return;
        }
        if let Some(rotation) = state.lane_rotations.get_mut(&lane) {
            rotation.remove(tenant);
        }
        if let Some(tenant_state) = state.tenant_state_map.get_mut(tenant) {
            tenant_state.lanes.remove(&lane);
        }
        Self::record_empty_queues_locked(
            &state,
            &self.pending_jobs_last_empty,
            &self.lane_pending_jobs_last_empty,
            self.clock.read().now(),
        );
    }

    pub fn record_empty_queues(&self) {
        let state = self.state.lock();
        Self::record_empty_queues_locked(
            &state,
            &self.pending_jobs_last_empty,
            &self.lane_pending_jobs_last_empty,
            self.clock.read().now(),
        );
    }

    fn apply_transition(&self, state: &mut RotatorState, tenant: &str, transition: LaneTransition) {
        let tracker = state
            .tenant_state_map
            .get(tenant)
            .map(|tenant_state| tenant_state.tracker.clone());
        let Some(tracker) = tracker else {
            return;
        };
        match transition.kind {
            RotationTransition::AddTracker => {
                let already = state
                    .tenant_state_map
                    .get(tenant)
                    .is_some_and(|tenant_state| tenant_state.lanes.contains(&transition.lane));
                if !already && !tracker.is_pending_empty(transition.lane) {
                    Self::add_to_rotation_locked(state, transition.lane, tenant);
                }
            }
            RotationTransition::RemoveTracker => {
                let present = state
                    .tenant_state_map
                    .get(tenant)
                    .is_some_and(|tenant_state| tenant_state.lanes.contains(&transition.lane));
                if present && tracker.is_pending_empty(transition.lane) {
                    if let Some(rotation) = state.lane_rotations.get_mut(&transition.lane) {
                        rotation.remove(tenant);
                    }
                    if let Some(tenant_state) = state.tenant_state_map.get_mut(tenant) {
                        tenant_state.lanes.remove(&transition.lane);
                    }
                    Self::record_empty_queues_locked(
                        state,
                        &self.pending_jobs_last_empty,
                        &self.lane_pending_jobs_last_empty,
                        self.clock.read().now(),
                    );
                }
            }
        }
    }

    fn add_to_rotation_locked(state: &mut RotatorState, lane: Lane, tenant: &str) {
        let Some(rotation) = state.lane_rotations.get_mut(&lane) else {
            return;
        };
        if !rotation.tenants.iter().any(|candidate| candidate == tenant) {
            rotation.push(tenant.to_owned());
        }
        if let Some(tenant_state) = state.tenant_state_map.get_mut(tenant) {
            tenant_state.lanes.insert(lane);
        }
    }

    fn record_empty_queues_locked(
        state: &RotatorState,
        pending_jobs_last_empty: &Gauge,
        lane_pending_jobs_last_empty: &HashMap<Lane, Gauge>,
        now: SystemTime,
    ) {
        let timestamp = match now.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(duration) => duration.as_secs() as f64,
            Err(error) => -(error.duration().as_secs() as f64),
        };
        let mut all_empty = true;
        for (lane, rotation) in &state.lane_rotations {
            if !rotation.tenants.is_empty() {
                all_empty = false;
                continue;
            }
            if let Some(gauge) = lane_pending_jobs_last_empty.get(lane) {
                gauge.set(timestamp);
            }
        }
        if all_empty {
            pending_jobs_last_empty.set(timestamp);
        }
    }
}

fn ceil_duration(value: Duration, interval: Duration) -> usize {
    if interval.is_zero() {
        return 0;
    }
    let nanos = value.as_nanos().div_ceil(interval.as_nanos());
    usize::try_from(nanos).unwrap_or(usize::MAX)
}
