//! Compactor scheduler job persistence.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/persistence.go

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use thiserror::Error;

pub use super::job::TrackedJob;
use super::job::{TrackedCompactionJob, TrackedPlanJob};

/// Failure while reading, writing, or migrating persisted scheduler state.
#[derive(Debug, Error)]
pub enum PersistenceError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("protobuf encoding failed: {0}")]
    Encode(#[from] prost::EncodeError),
    #[error("protobuf decoding failed: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("invalid persistence configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid tenant: {0}")]
    InvalidTenant(String),
    #[error("corrupt persisted job: {0}")]
    CorruptJob(String),
    #[error("tenant bucket does not exist for {0}")]
    MissingBucket(String),
    #[error("shard migration failed: {0}")]
    Migration(String),
    #[error("{0}")]
    Message(String),
}

impl From<String> for PersistenceError {
    fn from(value: String) -> Self {
        Self::Message(value)
    }
}

/// Mirrors Grafana dskit's `util.AllowList`: empty enabled means allow all;
/// disabled always wins. A nil allow-list in Go also allows everything.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TenantAllowList {
    enabled: BTreeSet<String>,
    disabled: BTreeSet<String>,
}

impl TenantAllowList {
    pub fn allow_all() -> Self {
        Self::default()
    }

    pub fn new(enabled: &[String], disabled: &[String]) -> Self {
        Self {
            enabled: enabled.iter().cloned().collect(),
            disabled: disabled.iter().cloned().collect(),
        }
    }

    pub fn from_slices<S: AsRef<str>>(enabled: &[S], disabled: &[S]) -> Self {
        Self {
            enabled: enabled.iter().map(|v| v.as_ref().to_owned()).collect(),
            disabled: disabled.iter().map(|v| v.as_ref().to_owned()).collect(),
        }
    }

    pub fn allow(mut self, tenant: impl Into<String>) -> Self {
        self.enabled.insert(tenant.into());
        self
    }

    pub fn deny(mut self, tenant: impl Into<String>) -> Self {
        self.disabled.insert(tenant.into());
        self
    }

    pub fn is_allowed(&self, tenant: &str) -> bool {
        if !self.enabled.is_empty() && !self.enabled.contains(tenant) {
            return false;
        }
        !self.disabled.contains(tenant)
    }
}

/// Go `time.Time` is stored as Unix seconds. Zero `status_time` is Go's zero
/// `time.Time`, whose `Unix()` is -62135596800; callers should pass the
/// timestamp through verbatim to preserve compatibility.
pub(crate) fn system_time_to_unix(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_secs()).unwrap_or(i64::MAX),
    }
}

pub(crate) fn system_time_from_unix(seconds: i64) -> SystemTime {
    if seconds >= 0 {
        UNIX_EPOCH + Duration::from_secs(seconds as u64)
    } else {
        UNIX_EPOCH - Duration::from_secs(seconds.unsigned_abs())
    }
}

/// Builds the configured persistence backend, matching the Go
/// jobPersistenceManagerFactory switch.
pub fn job_persistence_manager_factory(
    cfg: &super::config::Config,
) -> Result<Arc<dyn JobPersistenceManager>, PersistenceError> {
    match cfg.persistence_type.as_str() {
        "bbolt" => Ok(Arc::new(
            super::persistence_bbolt::open_bbolt_job_persistence_manager(
                &cfg.bbolt.dir,
                cfg.bbolt.shard_count,
            )?,
        )),
        "none" => Ok(Arc::new(NopJobPersistenceManager)),
        other => Err(PersistenceError::InvalidConfig(format!(
            "unrecognized compactor scheduler persistence type: {other}"
        ))),
    }
}

pub use super::persistence_bbolt::BboltConfig;

pub trait JobPersister: Send + Sync {
    fn drop(&mut self) -> Result<(), PersistenceError>;
    fn drop_tenant(&self) -> Result<(), PersistenceError>;
    fn write_job(&self, job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError>;
    fn delete_job(&self, job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError>;
    fn write_and_delete_jobs(
        &self,
        writes: &[Arc<dyn TrackedJob>],
        deletes: &[Arc<dyn TrackedJob>],
    ) -> Result<(), PersistenceError>;
}

#[derive(Clone)]
pub struct RecoveredTenant {
    pub tenant: String,
    pub persister: Arc<dyn JobPersister>,
    pub compaction_jobs: Vec<TrackedCompactionJob>,
    pub plan_job: Option<TrackedPlanJob>,
}

impl RecoveredTenant {
    pub fn into_parts(
        self,
    ) -> (
        String,
        Arc<dyn JobPersister>,
        Vec<TrackedCompactionJob>,
        Option<TrackedPlanJob>,
    ) {
        (
            self.tenant,
            self.persister,
            self.compaction_jobs,
            self.plan_job,
        )
    }
}

pub trait JobPersistenceManager: Send + Sync {
    fn creation_time(&self) -> SystemTime;
    fn initialize_tenant(&self, tenant: &str) -> Result<Arc<dyn JobPersister>, PersistenceError>;
    fn recover_all(
        &self,
        allowed: &TenantAllowList,
    ) -> Result<BTreeMap<String, RecoveredTenant>, PersistenceError>;
    fn close(&self) -> Result<(), PersistenceError>;
}

pub type JobTrackerFactory<T> = dyn FnMut(
        String,
        Arc<dyn JobPersister>,
        Vec<TrackedCompactionJob>,
        Option<TrackedPlanJob>,
    ) -> Result<T, PersistenceError>
    + Send;

/// Recovers state and lets the scheduler core construct its own tracker type
/// without persistence depending on a concrete JobTracker.
pub fn recover_all_with_factory<T>(
    manager: &dyn JobPersistenceManager,
    allowed: &TenantAllowList,
    mut factory: impl FnMut(
        String,
        Arc<dyn JobPersister>,
        Vec<TrackedCompactionJob>,
        Option<TrackedPlanJob>,
    ) -> Result<T, PersistenceError>,
) -> Result<BTreeMap<String, T>, PersistenceError> {
    manager
        .recover_all(allowed)?
        .into_iter()
        .map(|(tenant, recovered)| {
            let value = factory(
                tenant.clone(),
                recovered.persister,
                recovered.compaction_jobs,
                recovered.plan_job,
            )?;
            Ok((tenant, value))
        })
        .collect()
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NopJobPersistenceManager;

impl JobPersistenceManager for NopJobPersistenceManager {
    fn creation_time(&self) -> SystemTime {
        SystemTime::now()
    }

    fn initialize_tenant(&self, _tenant: &str) -> Result<Arc<dyn JobPersister>, PersistenceError> {
        Ok(Arc::new(NopJobPersister))
    }

    fn recover_all(
        &self,
        _allowed: &TenantAllowList,
    ) -> Result<BTreeMap<String, RecoveredTenant>, PersistenceError> {
        Ok(BTreeMap::new())
    }

    fn close(&self) -> Result<(), PersistenceError> {
        Ok(())
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NopJobPersister;

impl JobPersister for NopJobPersister {
    fn drop(&mut self) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn drop_tenant(&self) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn write_job(&self, _job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn delete_job(&self, _job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn write_and_delete_jobs(
        &self,
        _writes: &[Arc<dyn TrackedJob>],
        _deletes: &[Arc<dyn TrackedJob>],
    ) -> Result<(), PersistenceError> {
        Ok(())
    }
}
