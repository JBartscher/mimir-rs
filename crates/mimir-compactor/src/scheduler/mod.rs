//! Compactor scheduler.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler.

#![allow(clippy::module_inception)]

mod bbolt_format;
pub mod config;
pub mod job;
pub mod job_tracker;
pub mod lane_policy;
pub mod metrics;
pub mod persistence;
pub mod persistence_bbolt;
pub mod rotator;
pub mod scheduler;
pub mod tenant_discovery;

pub use config::{BboltConfig, Config, LanePolicyConfig, SchedulerClientConfig};
pub use job::{
    deserialize_compaction_job, deserialize_plan_job, CompactionJob, TrackedCompactionJob,
    TrackedJob, TrackedPlanJob, INFINITE_LEASES, PLAN_JOB_ID, RESERVED_JOB_ID_LEN,
};
pub use lane_policy::{
    new_lane_policy, Lane, LanePolicy, LaneTransition, RotationTransition, SimpleLanePolicy,
};
pub use persistence::{
    job_persistence_manager_factory, JobPersistenceManager, JobPersister, NopJobPersistenceManager,
    NopJobPersister,
};
pub use persistence_bbolt::{
    open_bbolt_job_persistence_manager, run_migration, shard_for_tenant,
    BboltJobPersistenceManager, BboltJobPersister, METADATA_BUCKET_NAME, METADATA_KEY,
};
pub use rotator::Rotator;
pub use scheduler::{CompactorScheduler, Scheduler};
pub use tenant_discovery::TenantDiscoverer;
