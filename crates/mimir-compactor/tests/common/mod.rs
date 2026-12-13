//! Shared helpers for compactor scheduler integration tests.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

use mimir_compactor::scheduler::job::{
    deserialize_compaction_job, deserialize_plan_job, CompactionJob, TrackedCompactionJob,
    TrackedPlanJob,
};
use mimir_compactor::scheduler::persistence::{
    JobPersistenceManager, JobPersister, RecoveredTenant, TenantAllowList, TrackedJob,
};
use mimir_compactor::scheduler::persistence_bbolt::{
    open_bbolt_job_persistence_manager, BboltJobPersistenceManager,
};
use mimir_proto::compactorschedulerpb::{
    CompactionJob as ProtoCompactionJob, StoredCompactionJob, StoredJobInfo, StoredJobStatus,
};
use prost::Message;

pub struct TestManager {
    _tempdir: tempfile::TempDir,
    pub shard_dir: PathBuf,
    pub manager: BboltJobPersistenceManager,
}

impl TestManager {
    pub fn open(shards: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let shard_dir = dir.path().join("shards");
        let manager = open_bbolt_job_persistence_manager(&shard_dir, shards).expect("open manager");
        Self {
            _tempdir: dir,
            shard_dir,
            manager,
        }
    }
}

pub fn allow_all() -> TenantAllowList {
    TenantAllowList::allow_all()
}

pub fn test_compaction_job(id: &str) -> TrackedCompactionJob {
    TrackedCompactionJob::new(
        id,
        CompactionJob::new(Vec::new(), false),
        1,
        0,
        SystemTime::now(),
    )
}

pub fn test_plan_job() -> TrackedPlanJob {
    TrackedPlanJob::new(SystemTime::now())
}

pub fn test_block_ids() -> Vec<Vec<u8>> {
    vec![vec![0x42; 16]]
}

pub fn unix(time: SystemTime) -> i64 {
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => d.as_secs() as i64,
        Err(e) => -(e.duration().as_secs() as i64),
    }
}

/// Builds a compaction job with fields that are not exposed by the public
/// constructor, then round-trips it through the same protobuf representation
/// used on disk.
#[allow(clippy::too_many_arguments)]
pub fn compaction_job_with_metadata(
    id: &str,
    creation_time: SystemTime,
    status: StoredJobStatus,
    status_time: SystemTime,
    num_leases: i32,
    epoch: i64,
    blocks: Vec<Vec<u8>>,
    is_split: bool,
    order: u32,
    total_block_bytes: u64,
) -> TrackedCompactionJob {
    let stored = StoredCompactionJob {
        info: Some(StoredJobInfo {
            creation_time: unix(creation_time),
            status: status as i32,
            status_time: unix(status_time),
            num_leases,
            epoch,
        }),
        job: Some(ProtoCompactionJob {
            block_ids: blocks,
            split: is_split,
            total_blocks_bytes: total_block_bytes,
        }),
        order,
    };
    deserialize_compaction_job(id.as_bytes(), &stored.encode_to_vec()).expect("deserialize job")
}

pub fn plan_job_with_metadata(
    creation_time: SystemTime,
    status: StoredJobStatus,
    status_time: SystemTime,
    num_leases: i32,
    epoch: i64,
) -> TrackedPlanJob {
    let info = StoredJobInfo {
        creation_time: unix(creation_time),
        status: status as i32,
        status_time: unix(status_time),
        num_leases,
        epoch,
    };
    deserialize_plan_job(&info.encode_to_vec()).expect("deserialize plan job")
}

pub fn write_job(persister: &Arc<dyn JobPersister>, job: Arc<dyn TrackedJob>) {
    persister.write_job(job).expect("write job");
}

pub fn recover(
    manager: &BboltJobPersistenceManager,
) -> std::collections::BTreeMap<String, RecoveredTenant> {
    manager.recover_all(&allow_all()).expect("recover")
}

pub fn assert_job_fields(written: &dyn TrackedJob, read: &dyn TrackedJob) {
    assert_eq!(written.id(), read.id());
    assert_eq!(unix(written.creation_time()), unix(read.creation_time()));
    assert_eq!(written.status(), read.status());
    assert_eq!(unix(written.status_time()), unix(read.status_time()));
    assert_eq!(written.num_leases(), read.num_leases());
    assert_eq!(written.epoch(), read.epoch());
}
