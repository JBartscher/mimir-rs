//! Scheduler lane assignment and rotation transitions.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/lane_policy.go.

use std::fmt;

use mimir_proto::compactorschedulerpb::{JobType, LeaseJobRequest};

use super::job::{TrackedJob, PLAN_JOB_ID};

pub const LANE_POLICY_SIMPLE: &str = "simple";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Lane {
    Plan,
    Compaction,
}

impl fmt::Display for Lane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plan => f.write_str("plan"),
            Self::Compaction => f.write_str("compaction"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RotationTransition {
    AddTracker,
    RemoveTracker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneTransition {
    pub lane: Lane,
    pub kind: RotationTransition,
}

impl LaneTransition {
    pub fn add(lane: Lane) -> Self {
        Self {
            lane,
            kind: RotationTransition::AddTracker,
        }
    }

    pub fn remove(lane: Lane) -> Self {
        Self {
            lane,
            kind: RotationTransition::RemoveTracker,
        }
    }
}

pub trait LanePolicy: Send + Sync {
    fn all_lanes(&self) -> Vec<Lane>;
    fn compaction_lanes(&self) -> Vec<Lane>;
    fn lane_for_job(&self, job: &dyn TrackedJob) -> Lane;
    fn lanes_for_request(&self, req: &LeaseJobRequest) -> Result<Vec<Lane>, String>;
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LanePolicyConfig {
    pub policy: String,
}

impl LanePolicyConfig {
    pub fn register_flags_with_prefix<T: 'static>(
        &self,
        prefix: &str,
        f: &mut mimir_config::FlagSet<T>,
        get: impl Fn(&T) -> &Self + Copy + 'static,
        get_mut: impl Fn(&mut T) -> &mut Self + Copy + 'static,
    ) {
        f.string_var(
            &format!("{prefix}.policy"),
            "simple",
            "The lane policy the compactor scheduler should use. Valid values: simple",
            move |t| &get(t).policy,
            move |t| &mut get_mut(t).policy,
        );
    }
}

pub fn new_lane_policy(cfg: &LanePolicyConfig) -> Result<Box<dyn LanePolicy>, String> {
    match cfg.policy.as_str() {
        LANE_POLICY_SIMPLE => Ok(Box::new(SimpleLanePolicy::new())),
        other => Err(format!("unrecognized lane policy: {other}")),
    }
}

#[derive(Clone, Debug)]
pub struct SimpleLanePolicy {
    all_lanes: Vec<Lane>,
    compaction_lanes: Vec<Lane>,
}

impl SimpleLanePolicy {
    pub fn new() -> Self {
        Self {
            all_lanes: vec![Lane::Plan, Lane::Compaction],
            compaction_lanes: vec![Lane::Compaction],
        }
    }
}

impl Default for SimpleLanePolicy {
    fn default() -> Self {
        Self::new()
    }
}

impl LanePolicy for SimpleLanePolicy {
    fn all_lanes(&self) -> Vec<Lane> {
        self.all_lanes.clone()
    }

    fn compaction_lanes(&self) -> Vec<Lane> {
        self.compaction_lanes.clone()
    }

    fn lane_for_job(&self, job: &dyn TrackedJob) -> Lane {
        if job.id() == PLAN_JOB_ID {
            Lane::Plan
        } else {
            Lane::Compaction
        }
    }

    fn lanes_for_request(&self, req: &LeaseJobRequest) -> Result<Vec<Lane>, String> {
        if req.lane_requests.is_empty() {
            return Ok(self.all_lanes.clone());
        }
        if req.lane_requests.len() > self.all_lanes.len() {
            return Err(format!(
                "at most {} lanes supported, provided {}",
                self.all_lanes.len(),
                req.lane_requests.len()
            ));
        }

        let mut lanes = Vec::with_capacity(req.lane_requests.len());
        for request in &req.lane_requests {
            let lane = match JobType::try_from(request.job_type) {
                Ok(JobType::JOB_TYPE_PLANNING) => Lane::Plan,
                Ok(JobType::JOB_TYPE_COMPACTION) => Lane::Compaction,
                _ => {
                    let job_type = JobType::try_from(request.job_type)
                        .map(|value| format!("{value:?}"))
                        .unwrap_or_else(|_| request.job_type.to_string());
                    return Err(format!("unknown job type in lane request: \"{job_type}\""));
                }
            };
            if lanes.contains(&lane) {
                let job_type = JobType::try_from(request.job_type)
                    .map(|value| format!("{value:?}"))
                    .unwrap_or_else(|_| request.job_type.to_string());
                return Err(format!("duplicate lane in request: \"{job_type}\""));
            }
            lanes.push(lane);
        }
        Ok(lanes)
    }
}

pub fn lane_policy_simple() -> Box<dyn LanePolicy> {
    Box::new(SimpleLanePolicy::new())
}
