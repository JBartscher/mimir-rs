//! Embedded, file-backed persistence for compactor scheduler jobs.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/persistence_bbolt.go
//!
//! Shard files are real bbolt databases (see `bbolt_format`): a Go compactor
//! scheduler and this port can take over each other's volumes. Like
//! `bbolt.Open`, every shard holds an exclusive `flock` for as long as it is
//! open, so two schedulers can never write the same shard.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::Read;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use mimir_proto::compactorschedulerpb::PersistenceMetadata;
use parking_lot::{Mutex, RwLock};
use prost::Message;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::bbolt_format::{self, Buckets, Commit, Meta};
use super::job::{
    deserialize_compaction_job, deserialize_plan_job, TrackedCompactionJob, TrackedPlanJob,
};
use super::persistence::{
    system_time_from_unix, system_time_to_unix, JobPersistenceManager, JobPersister,
    PersistenceError, RecoveredTenant, TenantAllowList, TrackedJob,
};

pub const METADATA_BUCKET_NAME: &str = ".";
pub const METADATA_KEY: &str = "metadata";
pub const SHARD_FILE_PREFIX: &str = "bbolt_shard_";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BboltConfig {
    pub dir: String,
    pub shard_count: usize,
}

impl Default for BboltConfig {
    fn default() -> Self {
        Self {
            dir: "./data-compactor-scheduler".to_owned(),
            shard_count: 16,
        }
    }
}

impl BboltConfig {
    pub fn validate(&self) -> Result<(), PersistenceError> {
        if self.dir.is_empty() {
            return Err(PersistenceError::InvalidConfig(
                "compactor-scheduler.bbolt.dir must be set".to_owned(),
            ));
        }
        if self.shard_count < 1 {
            return Err(PersistenceError::InvalidConfig(
                "compactor-scheduler.bbolt.shard-count must be at least 1".to_owned(),
            ));
        }
        Ok(())
    }
}

type Bucket = bbolt_format::Bucket;
type OptionalBucket = Option<Bucket>;
pub(crate) type JobRecovery = (
    Vec<TrackedCompactionJob>,
    Option<TrackedPlanJob>,
    Vec<(Vec<u8>, PersistenceError)>,
);

#[derive(Debug)]
struct ShardState {
    file: Option<File>,
    page_size: usize,
    meta: Meta,
    used: Vec<bool>,
    buckets: Buckets,
}

#[derive(Debug)]
struct ShardStore {
    path: PathBuf,
    state: RwLock<ShardState>,
}

impl ShardStore {
    fn open(path: PathBuf) -> Result<Self, PersistenceError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(PersistenceError::Message(format!(
                    "failed to open shard {}: locked by another scheduler",
                    path.display()
                )));
            }
            Err(TryLockError::Error(err)) => return Err(PersistenceError::Io(err)),
        }
        if file.metadata()?.len() == 0 {
            file.write_all_at(
                &bbolt_format::initial_file(bbolt_format::DEFAULT_PAGE_SIZE),
                0,
            )?;
            file.sync_all()?;
        }
        let mut bytes = Vec::new();
        (&file).read_to_end(&mut bytes)?;
        let loaded = bbolt_format::load(&bytes).map_err(|err| {
            PersistenceError::Message(format!("failed to open shard {}: {err}", path.display()))
        })?;
        Ok(Self {
            path,
            state: RwLock::new(ShardState {
                file: Some(file),
                page_size: loaded.page_size,
                meta: loaded.meta,
                used: loaded.used,
                buckets: loaded.buckets,
            }),
        })
    }

    fn read<R>(&self, f: impl FnOnce(&Buckets) -> R) -> R {
        f(&self.state.read().buckets)
    }

    fn update<R>(
        &self,
        f: impl FnOnce(&mut Buckets) -> Result<R, PersistenceError>,
    ) -> Result<R, PersistenceError> {
        let mut state = self.state.write();
        if state.file.is_none() {
            return Err(PersistenceError::Message(format!(
                "shard {} is closed",
                self.path.display()
            )));
        }
        let mut next = state.buckets.clone();
        let result = f(&mut next)?;
        let commit = bbolt_format::plan_commit(state.page_size, &state.meta, &state.used, &next);
        if let Some(file) = state.file.as_ref() {
            write_commit(file, state.page_size, &commit)?;
        }
        state.meta = commit.meta;
        state.used = commit.used;
        state.buckets = next;
        Ok(result)
    }

    /// Releases the file lock; later writes fail.
    fn close(&self) {
        if let Some(file) = self.state.write().file.take() {
            let _ = file.unlock();
        }
    }
}

/// Copy-on-write commit: data pages first, then the alternate meta page, so a
/// crash leaves the previous meta (and its pages) intact.
fn write_commit(file: &File, page_size: usize, commit: &Commit) -> Result<(), PersistenceError> {
    let old_len = file.metadata()?.len();
    let new_len = commit.meta.pgid * page_size as u64;
    if old_len < new_len {
        file.set_len(new_len)?;
    }
    for (id, bytes) in &commit.pages {
        file.write_all_at(bytes, id * page_size as u64)?;
    }
    file.sync_data()?;
    file.write_all_at(
        &commit.meta.encode_page(),
        commit.meta.page_id() * page_size as u64,
    )?;
    file.sync_data()?;
    if old_len > new_len {
        file.set_len(new_len)?;
        file.sync_data()?;
    }
    Ok(())
}

impl ShardStore {
    fn bucket_names(&self) -> Vec<Vec<u8>> {
        self.read(|buckets| buckets.keys().cloned().collect())
    }

    fn read_bucket(&self, tenant: &str) -> Option<Bucket> {
        self.read(|buckets| buckets.get(tenant.as_bytes()).cloned())
    }

    fn create_bucket(&self, tenant: &str) -> Result<(), PersistenceError> {
        self.update(|buckets| {
            if buckets.contains_key(tenant.as_bytes()) {
                return Err(PersistenceError::Message(format!(
                    "bucket already exists: {tenant}"
                )));
            }
            buckets.insert(tenant.as_bytes().to_vec(), Bucket::new());
            Ok(())
        })
    }

    fn delete_bucket_bytes_if_exists(&self, name: &[u8]) -> Result<(), PersistenceError> {
        self.update(|buckets| {
            buckets.remove(name);
            Ok(())
        })
    }
}

fn sync_dir(path: &Path) -> Result<(), PersistenceError> {
    let dir = File::open(path)?;
    dir.sync_all()?;
    Ok(())
}

pub fn shard_file_path(dir: impl AsRef<Path>, index: usize) -> PathBuf {
    dir.as_ref().join(format!("{SHARD_FILE_PREFIX}{index:03}"))
}

pub fn metadata_bucket_name() -> &'static str {
    METADATA_BUCKET_NAME
}

pub fn count_shard_files(dir: impl AsRef<Path>) -> Result<usize, PersistenceError> {
    let entries = fs::read_dir(dir.as_ref()).map_err(PersistenceError::Io)?;
    let mut seen = BTreeSet::new();
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(raw) = name.strip_prefix(SHARD_FILE_PREFIX) else {
            continue;
        };
        let Ok(index) = raw.parse::<usize>() else {
            continue;
        };
        seen.insert(index);
    }
    for expected in 0..seen.len() {
        if !seen.contains(&expected) {
            return Err(PersistenceError::Migration(format!(
                "shard files are not contiguous: missing shard {expected}"
            )));
        }
    }
    Ok(seen.len())
}

pub fn jump_hash(key: u64, num_buckets: u32) -> u32 {
    let mut b: i64 = -1;
    let mut j: i64 = 0;
    let mut key = key;
    while j < i64::from(num_buckets) {
        b = j;
        key = key.wrapping_mul(2_862_933_555_777_941_757).wrapping_add(1);
        let divisor = ((key >> 33) + 1) as f64;
        j = ((b + 1) as f64 * ((1i64 << 31) as f64 / divisor)) as i64;
    }
    b.max(0) as u32
}

pub fn shard_for_tenant(tenant: &str, shard_count: usize) -> usize {
    shard_for_tenant_bytes(tenant.as_bytes(), shard_count)
}

pub fn shard_for_tenant_bytes(tenant: &[u8], shard_count: usize) -> usize {
    if shard_count == 0 {
        return 0;
    }
    let hash = xxh64(tenant);
    jump_hash(hash, shard_count as u32) as usize
}

// Inline xxhash64 (seed 0), matching github.com/cespare/xxhash/v2 used by Mimir.
fn xxh64(input: &[u8]) -> u64 {
    const P1: u64 = 0x9E3779B185EBCA87;
    const P2: u64 = 0xC2B2AE3D27D4EB4F;
    const P3: u64 = 0x165667B19E3779F9;
    const P4: u64 = 0x85EBCA77C2B2AE63;
    const P5: u64 = 0x27D4EB2F165667C5;

    fn round(acc: u64, input: u64) -> u64 {
        acc.wrapping_add(input.wrapping_mul(P2))
            .rotate_left(31)
            .wrapping_mul(P1)
    }
    fn merge_round(acc: u64, val: u64) -> u64 {
        (acc ^ round(0, val)).wrapping_mul(P1).wrapping_add(P4)
    }
    let len = input.len();
    let mut pos = 0usize;
    let mut h = if len >= 32 {
        let mut v1 = P1.wrapping_add(P2);
        let mut v2 = P2;
        let mut v3 = 0u64;
        let mut v4 = P1.wrapping_neg();
        while pos + 32 <= len {
            v1 = round(v1, u64::from_le_bytes(copy8(input, pos)));
            v2 = round(v2, u64::from_le_bytes(copy8(input, pos + 8)));
            v3 = round(v3, u64::from_le_bytes(copy8(input, pos + 16)));
            v4 = round(v4, u64::from_le_bytes(copy8(input, pos + 24)));
            pos += 32;
        }
        let mut h = v1
            .rotate_left(1)
            .wrapping_add(v2.rotate_left(7))
            .wrapping_add(v3.rotate_left(12))
            .wrapping_add(v4.rotate_left(18));
        h = merge_round(h, v1);
        h = merge_round(h, v2);
        h = merge_round(h, v3);
        h = merge_round(h, v4);
        h
    } else {
        P5
    };
    h = h.wrapping_add(len as u64);
    while pos + 8 <= len {
        let k1 = round(0, u64::from_le_bytes(copy8(input, pos)));
        h ^= k1;
        h = h.rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
        pos += 8;
    }
    if pos + 4 <= len {
        let k1 = u64::from(u32::from_le_bytes(copy4(input, pos)));
        h ^= k1.wrapping_mul(P1);
        h = h.rotate_left(23).wrapping_mul(P2).wrapping_add(P3);
        pos += 4;
    }
    while pos < len {
        h ^= u64::from(input[pos]).wrapping_mul(P5);
        h = h.rotate_left(11).wrapping_mul(P1);
        pos += 1;
    }
    h ^= h >> 33;
    h = h.wrapping_mul(P2);
    h ^= h >> 29;
    h = h.wrapping_mul(P3);
    h ^= h >> 32;
    h
}

fn copy8(input: &[u8], pos: usize) -> [u8; 8] {
    let mut out = [0u8; 8];
    if let Some(slice) = input.get(pos..pos + 8) {
        out.copy_from_slice(slice);
    }
    out
}

fn copy4(input: &[u8], pos: usize) -> [u8; 4] {
    let mut out = [0u8; 4];
    if let Some(slice) = input.get(pos..pos + 4) {
        out.copy_from_slice(slice);
    }
    out
}

#[derive(Clone)]
pub struct BboltJobPersister {
    shard: Arc<ShardStore>,
    name: Vec<u8>,
    write_lock: Arc<Mutex<()>>,
}

impl std::fmt::Debug for BboltJobPersister {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BboltJobPersister")
            .field("name", &String::from_utf8_lossy(&self.name))
            .finish()
    }
}

impl BboltJobPersister {
    fn new(shard: Arc<ShardStore>, name: Vec<u8>, write_lock: Arc<Mutex<()>>) -> Self {
        Self {
            shard,
            name,
            write_lock,
        }
    }

    pub fn tenant(&self) -> String {
        String::from_utf8_lossy(&self.name).into_owned()
    }

    pub fn job_ids(&self) -> Result<Vec<String>, PersistenceError> {
        let bucket = self.bucket()?;
        Ok(bucket
            .keys()
            .map(|key| String::from_utf8_lossy(key).into_owned())
            .collect())
    }

    fn bucket(&self) -> Result<Bucket, PersistenceError> {
        self.shard
            .read(|buckets| buckets.get(&self.name).cloned())
            .ok_or_else(|| {
                PersistenceError::MissingBucket(String::from_utf8_lossy(&self.name).into_owned())
            })
    }

    fn mutate(
        &self,
        f: impl FnOnce(&mut Bucket) -> Result<(), PersistenceError>,
    ) -> Result<(), PersistenceError> {
        let _guard = self.write_lock.lock();
        self.shard.update(|buckets| {
            let bucket = buckets.get_mut(&self.name).ok_or_else(|| {
                PersistenceError::MissingBucket(String::from_utf8_lossy(&self.name).into_owned())
            })?;
            f(bucket)
        })
    }

    pub fn drop_tenant(&self) -> Result<(), PersistenceError> {
        let _guard = self.write_lock.lock();
        self.shard.update(|buckets| {
            buckets.remove(&self.name).ok_or_else(|| {
                PersistenceError::MissingBucket(String::from_utf8_lossy(&self.name).into_owned())
            })?;
            Ok(())
        })
    }

    pub fn write_job_arc(&self, job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        self.write_job(job)
    }

    pub fn delete_job_arc(&self, job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        self.delete_job(job)
    }
}

impl JobPersister for BboltJobPersister {
    fn drop(&mut self) -> Result<(), PersistenceError> {
        self.drop_tenant()
    }

    fn drop_tenant(&self) -> Result<(), PersistenceError> {
        BboltJobPersister::drop_tenant(self)
    }

    fn write_job(&self, job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        let content = job.serialize()?;
        let key = job.id().as_bytes().to_vec();
        self.mutate(|bucket| {
            bucket.insert(key, content);
            Ok(())
        })
    }

    fn delete_job(&self, job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        let key = job.id().as_bytes().to_vec();
        self.mutate(|bucket| {
            bucket.remove(&key);
            Ok(())
        })
    }

    fn write_and_delete_jobs(
        &self,
        writes: &[Arc<dyn TrackedJob>],
        deletes: &[Arc<dyn TrackedJob>],
    ) -> Result<(), PersistenceError> {
        let mut serialized = Vec::with_capacity(writes.len());
        for job in writes {
            serialized.push((
                job.id().as_bytes().to_vec(),
                job.serialize().map_err(|e| {
                    PersistenceError::Message(format!("failed serializing a job: {e}"))
                })?,
            ));
        }
        let delete_keys: Vec<Vec<u8>> = deletes
            .iter()
            .map(|job| job.id().as_bytes().to_vec())
            .collect();
        self.mutate(|bucket| {
            for (key, content) in serialized {
                bucket.insert(key, content);
            }
            for key in delete_keys {
                bucket.remove(&key);
            }
            Ok(())
        })
    }
}

/// Opens (creating if needed) and locks shard files [existing.len(), end).
fn append_open_shards(
    existing: &mut Vec<Arc<ShardStore>>,
    dir: &Path,
    end: usize,
) -> Result<(), PersistenceError> {
    while existing.len() < end {
        let index = existing.len();
        existing.push(Arc::new(ShardStore::open(shard_file_path(dir, index))?));
    }
    Ok(())
}

fn close_and_delete_extra_shards(
    dir: &Path,
    shards: &mut Vec<Arc<ShardStore>>,
    target_count: usize,
) -> Result<(), PersistenceError> {
    while shards.len() > target_count {
        let shard = shards
            .pop()
            .ok_or_else(|| PersistenceError::Message("missing shard".to_owned()))?;
        shard.close();
        fs::remove_file(&shard.path)?;
    }
    sync_dir(dir)
}

pub struct BboltJobPersistenceManager {
    shards: Vec<Arc<ShardStore>>,
    meta: PersistenceMetadata,
    write_lock: Arc<Mutex<()>>,
}

impl std::fmt::Debug for BboltJobPersistenceManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BboltJobPersistenceManager")
            .field("shards", &self.shards.len())
            .field("meta", &self.meta)
            .finish()
    }
}

impl BboltJobPersistenceManager {
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    pub fn metadata(&self) -> &PersistenceMetadata {
        &self.meta
    }

    pub fn creation_time_unix(&self) -> i64 {
        self.meta.creation_time
    }

    pub fn has_tenant_bucket(&self, tenant: &str) -> bool {
        self.shard_for_tenant(tenant)
            .is_some_and(|shard| shard.read_bucket(tenant).is_some())
    }

    pub fn tenant_in_shard(&self, shard_index: usize, tenant: &str) -> bool {
        self.shards
            .get(shard_index)
            .is_some_and(|shard| shard.read_bucket(tenant).is_some())
    }

    pub fn tenant_job_ids(&self, tenant: &str) -> Result<Vec<String>, PersistenceError> {
        let shard = self
            .shard_for_tenant(tenant)
            .ok_or_else(|| PersistenceError::MissingBucket(tenant.to_owned()))?;
        let bucket = shard
            .read_bucket(tenant)
            .ok_or_else(|| PersistenceError::MissingBucket(tenant.to_owned()))?;
        Ok(bucket
            .keys()
            .map(|key| String::from_utf8_lossy(key).into_owned())
            .collect())
    }

    pub fn raw_job(&self, tenant: &str, key: &[u8]) -> Result<Option<Vec<u8>>, PersistenceError> {
        let shard = self
            .shard_for_tenant(tenant)
            .ok_or_else(|| PersistenceError::MissingBucket(tenant.to_owned()))?;
        Ok(shard
            .read_bucket(tenant)
            .and_then(|bucket| bucket.get(key).cloned()))
    }

    pub fn initialize_tenant_on_shard(
        &self,
        shard_index: usize,
        tenant: &str,
    ) -> Result<Arc<dyn JobPersister>, PersistenceError> {
        let shard = self
            .shards
            .get(shard_index)
            .ok_or_else(|| PersistenceError::Message(format!("shard {shard_index} missing")))?;
        if shard.read_bucket(tenant).is_some() {
            return Err(PersistenceError::Message(format!(
                "bucket already exists: {tenant}"
            )));
        }
        shard.create_bucket(tenant)?;
        Ok(Arc::new(BboltJobPersister::new(
            Arc::clone(shard),
            tenant.as_bytes().to_vec(),
            Arc::clone(&self.write_lock),
        )))
    }

    fn shard_for_tenant(&self, tenant: &str) -> Option<&Arc<ShardStore>> {
        self.shards.get(shard_for_tenant(tenant, self.shards.len()))
    }

    fn persister_for(&self, shard: &Arc<ShardStore>, tenant: &str) -> Arc<dyn JobPersister> {
        Arc::new(BboltJobPersister::new(
            Arc::clone(shard),
            tenant.as_bytes().to_vec(),
            Arc::clone(&self.write_lock),
        ))
    }
}

impl BboltJobPersistenceManager {
    pub fn put_raw_job(
        &self,
        tenant: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), PersistenceError> {
        let shard = self
            .shard_for_tenant(tenant)
            .ok_or_else(|| PersistenceError::MissingBucket(tenant.to_owned()))?;
        shard.update(|buckets| {
            let bucket = buckets
                .get_mut(tenant.as_bytes())
                .ok_or_else(|| PersistenceError::MissingBucket(tenant.to_owned()))?;
            bucket.insert(key.to_vec(), value.to_vec());
            Ok(())
        })
    }

    pub fn raw_job_in_shard(
        &self,
        shard_index: usize,
        tenant: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, PersistenceError> {
        Ok(self
            .shards
            .get(shard_index)
            .and_then(|shard| shard.read_bucket(tenant))
            .and_then(|bucket| bucket.get(key).cloned()))
    }

    pub fn create_bucket_on_shard(
        &self,
        shard_index: usize,
        tenant: &str,
    ) -> Result<(), PersistenceError> {
        let shard = self
            .shards
            .get(shard_index)
            .ok_or_else(|| PersistenceError::Message(format!("shard {shard_index} missing")))?;
        shard.create_bucket(tenant)
    }
}

impl JobPersistenceManager for BboltJobPersistenceManager {
    fn creation_time(&self) -> SystemTime {
        system_time_from_unix(self.meta.creation_time)
    }

    fn initialize_tenant(&self, tenant: &str) -> Result<Arc<dyn JobPersister>, PersistenceError> {
        let shard = self
            .shard_for_tenant(tenant)
            .ok_or_else(|| PersistenceError::Message("no shards available".to_owned()))?;
        shard.create_bucket(tenant)?;
        Ok(self.persister_for(shard, tenant))
    }

    fn recover_all(
        &self,
        allowed: &TenantAllowList,
    ) -> Result<BTreeMap<String, RecoveredTenant>, PersistenceError> {
        let mut recovered = BTreeMap::new();
        for shard in &self.shards {
            let buckets = shard.bucket_names();
            for name in buckets {
                let tenant = String::from_utf8_lossy(&name).into_owned();
                if tenant == METADATA_BUCKET_NAME {
                    continue;
                }
                if let Err(err) = mimir_common::tenant::valid_tenant_id_bytes(&name) {
                    warn!(tenant = %tenant, error = %err, "will delete shard bucket with invalid tenant name");
                    shard.delete_bucket_bytes_if_exists(&name)?;
                    continue;
                }
                if !allowed.is_allowed(&tenant) {
                    warn!(tenant = %tenant, "will delete shard bucket of tenant no longer allowed");
                    shard.delete_bucket_bytes_if_exists(&name)?;
                    continue;
                }

                let bucket = shard
                    .read_bucket(&tenant)
                    .ok_or_else(|| PersistenceError::MissingBucket(tenant.clone()))?;
                let (compaction_jobs, plan_job, corrupt_keys) = jobs_from_tenant_bucket(&bucket);
                if !corrupt_keys.is_empty() {
                    let keys: Vec<Vec<u8>> = corrupt_keys.into_iter().map(|(key, _)| key).collect();
                    shard.update(|buckets| {
                        if let Some(bucket) = buckets.get_mut(&name) {
                            for key in keys {
                                bucket.remove(&key);
                            }
                        }
                        Ok(())
                    })?;
                }

                let persister = self.persister_for(shard, &tenant);
                recovered.insert(
                    tenant.clone(),
                    RecoveredTenant {
                        tenant,
                        persister,
                        compaction_jobs,
                        plan_job,
                    },
                );
            }
        }
        Ok(recovered)
    }

    fn close(&self) -> Result<(), PersistenceError> {
        for shard in &self.shards {
            shard.close();
        }
        Ok(())
    }
}

pub(crate) fn jobs_from_tenant_bucket(bucket: &Bucket) -> JobRecovery {
    let mut compaction_jobs = Vec::new();
    let mut plan_job = None;
    let mut corrupt = Vec::new();
    for (key, value) in bucket {
        if key.len() == super::job::RESERVED_JOB_ID_LEN {
            match key.first().copied() {
                Some(b'p') => match deserialize_plan_job(value) {
                    Ok(job) => plan_job = Some(job),
                    Err(err) => corrupt.push((key.clone(), err)),
                },
                _ => corrupt.push((
                    key.clone(),
                    PersistenceError::CorruptJob("unknown key".to_owned()),
                )),
            }
        } else {
            match deserialize_compaction_job(key, value) {
                Ok(job) => compaction_jobs.push(job),
                Err(err) => corrupt.push((key.clone(), err)),
            }
        }
    }
    (compaction_jobs, plan_job, corrupt)
}

fn read_persistence_metadata(
    shard: &Arc<ShardStore>,
) -> Result<PersistenceMetadata, PersistenceError> {
    let value = shard.read(|buckets| {
        buckets
            .get(METADATA_BUCKET_NAME.as_bytes())
            .and_then(|bucket| bucket.get(METADATA_KEY.as_bytes()))
            .cloned()
    });
    match value {
        Some(bytes) => {
            PersistenceMetadata::decode(bytes.as_slice()).map_err(PersistenceError::Decode)
        }
        None => Ok(PersistenceMetadata::default()),
    }
}

fn write_shard_metadata(
    shard: &Arc<ShardStore>,
    meta: &PersistenceMetadata,
) -> Result<(), PersistenceError> {
    let bytes = meta.encode_to_vec();
    shard.update(|buckets| {
        buckets
            .entry(METADATA_BUCKET_NAME.as_bytes().to_vec())
            .or_default()
            .insert(METADATA_KEY.as_bytes().to_vec(), bytes);
        Ok(())
    })
}

fn open_shards(dir: &Path, end: usize) -> Result<Vec<Arc<ShardStore>>, PersistenceError> {
    let mut shards = Vec::with_capacity(end);
    append_open_shards(&mut shards, dir, end)?;
    Ok(shards)
}

/// Reads a raw key-value bucket snapshot from a shard file. Fails while another
/// open manager (or process) holds the shard lock.
pub fn read_raw_bucket(
    dir: impl AsRef<Path>,
    shard_index: usize,
    bucket_name: &[u8],
) -> Result<OptionalBucket, PersistenceError> {
    let store = ShardStore::open(shard_file_path(dir, shard_index))?;
    Ok(store.read(|buckets| buckets.get(bucket_name).cloned()))
}

/// Persists a raw key-value bucket to a shard file, replacing any existing bucket.
/// Fails while another open manager (or process) holds the shard lock.
pub fn write_raw_bucket(
    dir: impl AsRef<Path>,
    shard_index: usize,
    bucket_name: &[u8],
    bucket: BTreeMap<Vec<u8>, Vec<u8>>,
) -> Result<(), PersistenceError> {
    let store = ShardStore::open(shard_file_path(dir, shard_index))?;
    store.update(|buckets| {
        buckets.insert(bucket_name.to_vec(), bucket);
        Ok(())
    })
}

fn prepare(
    dir: &Path,
    target_count: usize,
) -> Result<(Vec<Arc<ShardStore>>, PersistenceMetadata), PersistenceError> {
    let existing_count = count_shard_files(dir)?;
    if existing_count == 0 {
        info!("no existing bbolt shard files found");
        let shards = open_shards(dir, target_count)?;
        sync_dir(dir)?;
        let meta = PersistenceMetadata {
            shard_count: target_count as u32,
            creation_time: now_unix(),
        };
        write_shard_metadata(&shards[0], &meta)?;
        return Ok((shards, meta));
    }

    let mut shards = open_shards(dir, existing_count)?;
    let mut meta = read_persistence_metadata(&shards[0])?;
    let meta_count = meta.shard_count as usize;
    if existing_count < meta_count {
        return Err(PersistenceError::Migration(format!(
            "expected at least {meta_count} shard files based on metadata but only found {existing_count}"
        )));
    }

    if meta_count == target_count && existing_count == target_count {
        info!(
            shard_count = target_count,
            "bbolt shard count matches target, no migration needed"
        );
        return Ok((shards, meta));
    }

    info!(
        stored_shard_count = meta.shard_count,
        target_shard_count = target_count,
        existing_count,
        "migrating bbolt shards"
    );
    shards = run_migration_shards(dir, shards, target_count, &mut meta)?;
    Ok((shards, meta))
}

/// Computes the stable shard assignment for a tenant without requiring a manager.
pub fn tenant_shard_file(dir: impl AsRef<Path>, tenant: &str, shard_count: usize) -> PathBuf {
    shard_file_path(dir, shard_for_tenant(tenant, shard_count))
}

/// Reads and decodes persisted metadata from shard 0, if present.
pub fn persistence_metadata_for_dir(
    dir: impl AsRef<Path>,
) -> Result<Option<PersistenceMetadata>, PersistenceError> {
    let path = shard_file_path(dir, 0);
    if !path.exists() {
        return Ok(None);
    }
    let store = Arc::new(ShardStore::open(path)?);
    Ok(Some(read_persistence_metadata(&store)?))
}

pub fn open_bbolt_job_persistence_manager(
    dir: impl AsRef<Path>,
    shard_count: usize,
) -> Result<BboltJobPersistenceManager, PersistenceError> {
    if shard_count < 1 {
        return Err(PersistenceError::InvalidConfig(
            "compactor-scheduler.bbolt.shard-count must be at least 1".to_owned(),
        ));
    }
    let dir = dir.as_ref();
    fs::create_dir_all(dir).map_err(|e| {
        PersistenceError::Message(format!("failed to create bbolt shard directory: {e}"))
    })?;
    let parent = dir.parent().filter(|p| !p.as_os_str().is_empty());
    sync_dir(parent.unwrap_or_else(|| Path::new(".")))
        .map_err(|e| PersistenceError::Message(format!("failed to sync parent directory: {e}")))?;
    let (shards, meta) = prepare(dir, shard_count)
        .map_err(|e| PersistenceError::Message(format!("failed to prepare bbolt shards: {e}")))?;
    Ok(BboltJobPersistenceManager {
        shards,
        meta,
        write_lock: Arc::new(Mutex::new(())),
    })
}

pub fn new_bbolt_job_persistence_manager(
    cfg: &BboltConfig,
) -> Result<BboltJobPersistenceManager, PersistenceError> {
    cfg.validate()?;
    open_bbolt_job_persistence_manager(&cfg.dir, cfg.shard_count)
}

pub fn run_migration(
    manager: &BboltJobPersistenceManager,
    target_count: usize,
) -> Result<BboltJobPersistenceManager, PersistenceError> {
    if target_count < 1 {
        return Err(PersistenceError::InvalidConfig(
            "target shard count must be at least 1".to_owned(),
        ));
    }
    let mut meta = manager.meta.clone();
    let dir = manager
        .shards
        .first()
        .and_then(|shard| shard.path.parent())
        .ok_or_else(|| PersistenceError::Message("no shards available".to_owned()))?
        .to_path_buf();
    let shards = run_migration_shards(&dir, manager.shards.clone(), target_count, &mut meta)?;
    Ok(BboltJobPersistenceManager {
        shards,
        meta,
        write_lock: Arc::clone(&manager.write_lock),
    })
}

fn run_migration_shards(
    dir: &Path,
    existing: Vec<Arc<ShardStore>>,
    target_count: usize,
    meta: &mut PersistenceMetadata,
) -> Result<Vec<Arc<ShardStore>>, PersistenceError> {
    let mut shards = existing;
    append_open_shards(&mut shards, dir, target_count)?;
    sync_dir(dir)?;
    if shards.len() > target_count {
        // Open all existing shards, including those that will be removed.
        append_open_shards(&mut shards, dir, meta.shard_count as usize)?;
    }

    let mut tenant_target = BTreeMap::<Vec<u8>, usize>::new();
    let mut placed = BTreeSet::<Vec<u8>>::new();
    let mut source = BTreeMap::<Vec<u8>, usize>::new();
    let mut to_delete = vec![Vec::<Vec<u8>>::new(); shards.len()];
    for (index, shard) in shards.iter().enumerate() {
        for name in shard.bucket_names() {
            if name.as_slice() == METADATA_BUCKET_NAME.as_bytes() {
                continue;
            }
            let tenant = String::from_utf8_lossy(&name).into_owned();
            let target = *tenant_target
                .entry(name.clone())
                .or_insert_with(|| shard_for_tenant(&tenant, target_count));
            if index == target {
                placed.insert(name);
            } else {
                source.insert(name.clone(), index);
                to_delete[index].push(name);
            }
        }
    }

    let mut copy_targets = vec![Vec::<Vec<u8>>::new(); shards.len()];
    for tenant in source.keys() {
        if placed.contains(tenant) {
            continue;
        }
        let target = tenant_target[tenant];
        copy_targets[target].push(tenant.clone());
    }

    for (target, tenants) in copy_targets.iter().enumerate() {
        if tenants.is_empty() {
            continue;
        }
        let mut copies = Vec::new();
        for tenant_name in tenants {
            let source_index = source[tenant_name];
            let bucket = shards[source_index]
                .read(|buckets| buckets.get(tenant_name).cloned())
                .unwrap_or_default();
            copies.push((tenant_name.clone(), bucket));
        }
        shards[target].update(|buckets| {
            for (tenant, bucket) in copies {
                buckets.insert(tenant, bucket);
            }
            Ok(())
        })?;
    }
    for (index, tenants) in to_delete.iter().enumerate() {
        if tenants.is_empty() {
            continue;
        }
        shards[index].update(|buckets| {
            for tenant in tenants {
                buckets.remove(tenant);
            }
            Ok(())
        })?;
    }

    meta.shard_count = target_count as u32;
    write_shard_metadata(&shards[0], meta)?;

    close_and_delete_extra_shards(dir, &mut shards, target_count)?;
    Ok(shards)
}

fn now_unix() -> i64 {
    system_time_to_unix(SystemTime::now())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::UNIX_EPOCH;

    #[test]
    fn xxh64_matches_known_vectors() {
        assert_eq!(xxh64(b""), 0xef46db3751d8e999);
        assert_eq!(xxh64(b"foo"), 0x33bf00a859c4ba3f);
    }

    #[test]
    fn metadata_bucket_is_invalid_tenant() {
        assert!(mimir_common::tenant::valid_tenant_id(METADATA_BUCKET_NAME).is_err());
    }

    #[test]
    fn shard_hash_is_in_range() {
        for tenant in ["foo", "bar", "baz"] {
            assert_eq!(shard_for_tenant(tenant, 1), 0);
            for shards in [2usize, 3, 16] {
                assert!(shard_for_tenant(tenant, shards) < shards);
            }
        }
    }

    const LOCK_HOLDER_ENV: &str = "MIMIR_BBOLT_LOCK_HOLDER";

    #[test]
    fn shard_files_are_bbolt_databases() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manager = open_bbolt_job_persistence_manager(dir.path(), 1).expect("open");
        manager.initialize_tenant("tenant").expect("tenant");
        manager.close().expect("close");

        let bytes = fs::read(shard_file_path(dir.path(), 0)).expect("read shard");
        assert_eq!(&bytes[16..20], &[0xED, 0xDA, 0x0C, 0xED]);
        let loaded = bbolt_format::load(&bytes).expect("bbolt load");
        assert!(loaded.buckets.contains_key(b"tenant".as_slice()));
        assert!(loaded.buckets.contains_key(METADATA_BUCKET_NAME.as_bytes()));
    }

    #[test]
    fn second_open_of_a_live_shard_is_rejected_until_close() {
        let dir = tempfile::tempdir().expect("tempdir");
        let first = open_bbolt_job_persistence_manager(dir.path(), 2).expect("open");
        let persister = first.initialize_tenant("tenant").expect("tenant");

        let err = open_bbolt_job_persistence_manager(dir.path(), 2).expect_err("must be locked");
        assert!(err.to_string().contains("locked"), "{err}");
        assert!(read_raw_bucket(dir.path(), 0, b"tenant").is_err());
        assert!(persistence_metadata_for_dir(dir.path()).is_err());

        drop(persister);
        first.close().expect("close");
        let second = open_bbolt_job_persistence_manager(dir.path(), 2).expect("reopen");
        assert!(second.has_tenant_bucket("tenant"));
        assert!(
            first.initialize_tenant("late").is_err(),
            "closed manager must not write"
        );
    }

    #[test]
    fn dropping_a_manager_releases_its_locks() {
        let dir = tempfile::tempdir().expect("tempdir");
        drop(open_bbolt_job_persistence_manager(dir.path(), 3).expect("open"));
        open_bbolt_job_persistence_manager(dir.path(), 3).expect("reopen after drop");
    }

    #[test]
    fn migration_holds_every_shard_lock_until_it_finishes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let manager = open_bbolt_job_persistence_manager(dir.path(), 1).expect("open");
        manager.initialize_tenant("tenant").expect("tenant");
        let scaled = run_migration(&manager, 3).expect("scale up");
        assert_eq!(scaled.shard_count(), 3);
        for index in 0..3 {
            assert!(
                ShardStore::open(shard_file_path(dir.path(), index)).is_err(),
                "shard {index} must stay locked while the manager is alive"
            );
        }
        let shrunk = run_migration(&scaled, 1).expect("scale down");
        assert!(ShardStore::open(shard_file_path(dir.path(), 0)).is_err());
        assert!(!shard_file_path(dir.path(), 1).exists());
        assert!(shrunk.has_tenant_bucket("tenant"));
    }

    #[test]
    fn lock_holder_child() {
        let Ok(path) = std::env::var(LOCK_HOLDER_ENV) else {
            return;
        };
        let store = ShardStore::open(PathBuf::from(path)).expect("child open");
        println!("LOCKED");
        let mut sink = Vec::new();
        let _ = std::io::stdin().read_to_end(&mut sink);
        drop(store);
    }

    #[test]
    fn shard_lock_excludes_another_process() {
        use std::io::{BufRead, BufReader};
        use std::process::{Command, Stdio};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = shard_file_path(dir.path(), 0);
        let mut child = Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "scheduler::persistence_bbolt::tests::lock_holder_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(LOCK_HOLDER_ENV, &path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn lock holder");
        let mut stdout = BufReader::new(child.stdout.take().expect("child stdout"));
        let mut locked = false;
        let mut line = String::new();
        while stdout.read_line(&mut line).expect("child line") > 0 {
            if line.contains("LOCKED") {
                locked = true;
                break;
            }
            line.clear();
        }
        assert!(locked, "child never reported holding the lock");

        let err = open_bbolt_job_persistence_manager(dir.path(), 1).expect_err("child holds lock");
        assert!(err.to_string().contains("locked"), "{err}");

        drop(child.stdin.take());
        let mut rest = String::new();
        stdout.read_to_string(&mut rest).expect("child output");
        assert!(child.wait().expect("child exit").success(), "{rest}");
        open_bbolt_job_persistence_manager(dir.path(), 1).expect("open after child exit");
    }

    #[test]
    fn unix_epoch_helpers_round_trip() {
        let before = UNIX_EPOCH - std::time::Duration::from_secs(62_135_596_800);
        assert_eq!(system_time_from_unix(system_time_to_unix(before)), before);
        assert_eq!(system_time_to_unix(UNIX_EPOCH), 0);
    }
}
