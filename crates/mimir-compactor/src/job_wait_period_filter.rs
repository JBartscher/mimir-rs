//! Ported from github.com/grafana/mimir/pkg/compactor/job_wait_period_filter.go

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_storage::shipper::BlockMeta;
use mimir_storage::{BucketClient, BucketError, ObjectAttributes, META_FILENAME};

use crate::job::Job;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InterleavedBlock {
    pub job_idx: usize,
    pub meta: BlockMeta,
}

#[derive(Debug)]
pub struct JobWaitPeriodResult {
    pub block: Option<BlockMeta>,
    pub err: Option<BucketError>,
}

impl JobWaitPeriodResult {
    fn elapsed() -> Self {
        Self {
            block: None,
            err: None,
        }
    }
}

#[async_trait]
pub trait BlockAttributesProvider: Send + Sync {
    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketError>;
}

#[async_trait]
impl BlockAttributesProvider for BucketClient {
    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketError> {
        BucketClient::attributes(self, name).await
    }
}

#[async_trait]
impl<T: BlockAttributesProvider + ?Sized> BlockAttributesProvider for Arc<T> {
    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketError> {
        (**self).attributes(name).await
    }
}

#[derive(Clone)]
pub struct JobWaitPeriodFilter<B> {
    wait_period_ns: i64,
    ooo_wait_period_ns: i64,
    skip_future_max_time: bool,
    concurrency: usize,
    bucket: B,
}

impl<B: BlockAttributesProvider> JobWaitPeriodFilter<B> {
    pub fn new(
        wait_period_secs: i64,
        ooo_wait_period_secs: i64,
        skip_future_max_time: bool,
        concurrency: usize,
        bucket: B,
    ) -> Self {
        Self {
            wait_period_ns: wait_period_secs.saturating_mul(NANOS_PER_SEC),
            ooo_wait_period_ns: ooo_wait_period_secs.saturating_mul(NANOS_PER_SEC),
            skip_future_max_time,
            concurrency,
            bucket,
        }
    }

    /// Go `newJobWaitPeriodFilter` with `time.Duration` wait periods (nanosecond precision).
    pub fn from_durations(
        wait_period: Duration,
        ooo_wait_period: Duration,
        skip_future_max_time: bool,
        concurrency: usize,
        bucket: B,
    ) -> Self {
        Self {
            wait_period_ns: duration_ns(wait_period),
            ooo_wait_period_ns: duration_ns(ooo_wait_period),
            skip_future_max_time,
            concurrency,
            bucket,
        }
    }

    pub async fn filter(&self, jobs: Vec<Job>) -> Result<Vec<Job>, BucketError> {
        let results = jobs_wait_period_elapsed_ns(
            &jobs,
            self.wait_period_ns,
            self.ooo_wait_period_ns,
            self.skip_future_max_time,
            &self.bucket,
            self.concurrency,
        )
        .await?;

        Ok(jobs
            .into_iter()
            .zip(results)
            .filter_map(|(job, result)| {
                if result.block.is_some() || result.err.is_some() {
                    None
                } else {
                    Some(job)
                }
            })
            .collect())
    }
}

const NANOS_PER_SEC: i64 = 1_000_000_000;

fn duration_ns(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}

pub async fn jobs_wait_period_elapsed<B: BlockAttributesProvider + ?Sized>(
    jobs: &[Job],
    wait_period_secs: i64,
    ooo_wait_period_secs: i64,
    skip_future_max_time: bool,
    bucket: &B,
    max_concurrency: usize,
) -> Result<Vec<JobWaitPeriodResult>, BucketError> {
    jobs_wait_period_elapsed_ns(
        jobs,
        wait_period_secs.saturating_mul(NANOS_PER_SEC),
        ooo_wait_period_secs.saturating_mul(NANOS_PER_SEC),
        skip_future_max_time,
        bucket,
        max_concurrency,
    )
    .await
}

/// Go `jobsWaitPeriodElapsed` with nanosecond wait periods, compared against `time.Now()`.
pub async fn jobs_wait_period_elapsed_ns<B: BlockAttributesProvider + ?Sized>(
    jobs: &[Job],
    wait_period_ns: i64,
    ooo_wait_period_ns: i64,
    skip_future_max_time: bool,
    bucket: &B,
    max_concurrency: usize,
) -> Result<Vec<JobWaitPeriodResult>, BucketError> {
    let now_unix_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(duration_ns)
        .unwrap_or(0);
    jobs_wait_period_elapsed_at(
        jobs,
        wait_period_ns,
        ooo_wait_period_ns,
        now_unix_ns,
        skip_future_max_time,
        bucket,
        max_concurrency,
    )
    .await
}

/// `jobs_wait_period_elapsed_ns` evaluated at `now_unix_ns`.
pub async fn jobs_wait_period_elapsed_at<B: BlockAttributesProvider + ?Sized>(
    jobs: &[Job],
    wait_period_ns: i64,
    ooo_wait_period_ns: i64,
    now_unix_ns: i64,
    skip_future_max_time: bool,
    bucket: &B,
    max_concurrency: usize,
) -> Result<Vec<JobWaitPeriodResult>, BucketError> {
    let mut results: Vec<JobWaitPeriodResult> = jobs
        .iter()
        .map(|_| JobWaitPeriodResult::elapsed())
        .collect();

    if wait_period_ns <= 0 && ooo_wait_period_ns <= 0 {
        return Ok(results);
    }

    // Keep the interleaving order: once a block excludes a job, later blocks
    // from that same job are skipped.
    let mut done = vec![false; jobs.len()];
    let _ = max_concurrency;
    for interleaved in interleave_job_blocks(jobs) {
        if done[interleaved.job_idx] {
            continue;
        }

        match block_wait_period_elapsed_ns(
            &interleaved.meta,
            wait_period_ns,
            ooo_wait_period_ns,
            now_unix_ns,
            skip_future_max_time,
            bucket,
        )
        .await
        {
            Ok(true) => {}
            Ok(false) => {
                done[interleaved.job_idx] = true;
                results[interleaved.job_idx] = JobWaitPeriodResult {
                    block: Some(interleaved.meta),
                    err: None,
                };
            }
            Err(err) => {
                done[interleaved.job_idx] = true;
                results[interleaved.job_idx] = JobWaitPeriodResult {
                    block: Some(interleaved.meta),
                    err: Some(err),
                };
            }
        }
    }

    Ok(results)
}

/// Go `blockWaitPeriodElapsed`: both comparisons are `time.Time.After` at nanosecond precision.
pub async fn block_wait_period_elapsed_ns<B: BlockAttributesProvider + ?Sized>(
    meta: &BlockMeta,
    wait_period_ns: i64,
    ooo_wait_period_ns: i64,
    now_unix_ns: i64,
    skip_future_max_time: bool,
    bucket: &B,
) -> Result<bool, BucketError> {
    let mut block_wait_period = wait_period_ns;
    if meta.out_of_order || meta.compaction.from_out_of_order() {
        block_wait_period = ooo_wait_period_ns;
    }

    if block_wait_period <= 0 {
        return Ok(true);
    }

    let threshold_ns = now_unix_ns.saturating_sub(block_wait_period);
    let attrs = bucket
        .attributes(&format!("{}/{META_FILENAME}", meta.ulid))
        .await?;

    if attrs.last_modified_unix_secs.saturating_mul(NANOS_PER_SEC) > threshold_ns {
        return Ok(false);
    }

    if skip_future_max_time && meta.max_time.saturating_mul(1_000_000) > threshold_ns {
        return Ok(false);
    }

    Ok(true)
}

pub fn interleave_job_blocks(jobs: &[Job]) -> Vec<InterleavedBlock> {
    let mut job_metas: Vec<Option<&[BlockMeta]>> = vec![None; jobs.len()];
    let mut active: Vec<usize> = Vec::new();
    let mut total = 0;

    for (idx, job) in jobs.iter().enumerate() {
        if job.min_compaction_level() > 1 {
            continue;
        }
        if !job.metas().is_empty() {
            job_metas[idx] = Some(job.metas());
            active.push(idx);
            total += job.metas().len();
        }
    }

    let mut blocks = Vec::with_capacity(total);
    for block_in_job in 0.. {
        if active.is_empty() {
            break;
        }
        let mut idx = 0;
        while idx < active.len() {
            let job_idx = active[idx];
            let metas = job_metas[job_idx].unwrap_or(&[]);
            blocks.push(InterleavedBlock {
                job_idx,
                meta: metas[block_in_job].clone(),
            });
            if block_in_job + 1 == metas.len() {
                active.remove(idx);
            } else {
                idx += 1;
            }
        }
    }

    blocks
}
