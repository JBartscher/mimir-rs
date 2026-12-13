//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/blocks/mark/mark.go.

use std::io::{BufRead, BufReader, Read};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use mimir_common::tenant::valid_tenant_id;
use mimir_storage::bucket::BucketClient;
use mimir_storage::shipper::{
    DeletionMark, NoCompactMark, NoCompactReason, DELETION_MARK_FILENAME, NO_COMPACT_MARK_FILENAME,
};
use mimir_storage::tsdb_blocks::block::markers::MARKERS_PATHNAME;
use ulid::Ulid;

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

use super::bucket_config::{logger, standard_bucket};
use super::list::block_on;

const DEFAULT_CONCURRENCY: i64 = 16;
const DEFAULT_BLOCKS_FILE: &str = "-";
const DEFAULT_META_PRESENCE_POLICY: &str = "skip-block";

pub const DELETION_MARK: &str = "deletion";
pub const NO_COMPACT_MARK: &str = "no-compact";

/// Go path.Join over slash-separated object storage paths.
pub fn join_path(parts: &[&str]) -> String {
    let mut segments: Vec<&str> = Vec::new();
    for part in parts {
        for segment in part.split('/') {
            match segment {
                "" | "." => {}
                ".." => {
                    segments.pop();
                }
                _ => segments.push(segment),
            }
        }
    }
    segments.join("/")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputBlock {
    pub tenant_id: String,
    pub block_id: Ulid,
}

pub fn local_mark_path(tenant_id: &str, block_id: &str, suffix: &str) -> String {
    join_path(&[tenant_id, block_id, suffix])
}

pub fn global_mark_path(tenant_id: &str, block_id: &str, suffix: &str) -> String {
    join_path(&[tenant_id, MARKERS_PATHNAME, &format!("{block_id}-{suffix}")])
}

pub fn meta_path(tenant_id: &str, block_id: &str) -> String {
    join_path(&[tenant_id, block_id, "meta.json"])
}

pub type MarkerBytes = Box<dyn Fn(Ulid) -> Result<Vec<u8>> + Send + Sync>;

/// Returns a marker builder and the marker filename suffix for mark_type.
pub fn marker_bytes_func(mark_type: &str, details: &str) -> Result<(MarkerBytes, String)> {
    match mark_type {
        NO_COMPACT_MARK => {
            let details = details.to_string();
            Ok((
                Box::new(move |id| {
                    let marker = NoCompactMark {
                        id,
                        version: 1,
                        details: details.clone(),
                        no_compact_time: now_unix_secs(),
                        reason: NoCompactReason::Manual,
                    };
                    Ok(serde_json::to_vec(&marker)?)
                }),
                NO_COMPACT_MARK_FILENAME.to_string(),
            ))
        }
        DELETION_MARK => {
            let details = details.to_string();
            Ok((
                Box::new(move |id| {
                    let marker = DeletionMark {
                        id,
                        version: 1,
                        details: details.clone(),
                        deletion_time: now_unix_secs(),
                    };
                    Ok(serde_json::to_vec(&marker)?)
                }),
                DELETION_MARK_FILENAME.to_string(),
            ))
        }
        _ => Err(anyhow!(
            "invalid mark type (must be no-compact or deletion): {mark_type:?}"
        )),
    }
}

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Go metaPresence: returns true when the block must be skipped.
pub async fn meta_presence(
    policy: &str,
    bucket: &BucketClient,
    tenant_id: &str,
    block_id: &str,
) -> Result<bool> {
    match policy {
        "none" => Ok(false),
        "skip-block" => Ok(!bucket.exists(&meta_path(tenant_id, block_id)).await?),
        "require" => {
            let name = meta_path(tenant_id, block_id);
            if !bucket.exists(&name).await? {
                return Err(anyhow!("block's metadata did not exist: {name}"));
            }
            Ok(false)
        }
        _ => Err(anyhow!("unrecognized meta-presence-policy: {policy:?}")),
    }
}

pub fn validate_meta_presence_policy(policy: &str) -> Result<()> {
    match policy {
        "none" | "skip-block" | "require" => Ok(()),
        _ => Err(anyhow!("unrecognized meta-presence-policy: {policy:?}")),
    }
}

pub async fn add_marks_func(
    bucket: &BucketClient,
    blocks: &[InputBlock],
    index: usize,
    marker_bytes: &MarkerBytes,
    suffix: &str,
    dry_run: bool,
) -> Result<()> {
    let tenant_id = &blocks[index].tenant_id;
    let block = blocks[index].block_id;
    let block_str = block.to_string();
    let bytes = marker_bytes(block)?;

    let local_path = local_mark_path(tenant_id, &block_str, suffix);
    let global_path = global_mark_path(tenant_id, &block_str, suffix);

    if dry_run {
        eprintln!("would upload mark to {local_path}");
        eprintln!("would upload global mark to {global_path}");
        return Ok(());
    }

    // Local mark first, global mark second to follow write ordering.
    bucket.upload(&local_path, bytes.clone()).await?;
    bucket.upload(&global_path, bytes).await?;
    Ok(())
}

pub async fn remove_marks_func(
    bucket: &BucketClient,
    blocks: &[InputBlock],
    index: usize,
    suffix: &str,
    dry_run: bool,
) -> Result<()> {
    let tenant_id = &blocks[index].tenant_id;
    let block_id = blocks[index].block_id.to_string();
    let local_path = local_mark_path(tenant_id, &block_id, suffix);
    let global_path = global_mark_path(tenant_id, &block_id, suffix);

    if dry_run {
        eprintln!("would delete global mark at {global_path}");
        eprintln!("would delete mark at {local_path}");
        return Ok(());
    }

    // Global mark deleted first, local mark deleted second to follow write ordering.
    for path in [global_path, local_path] {
        match bucket.delete(&path).await {
            Ok(()) => {}
            Err(err) if err.is_not_found() => {}
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}

/// Executes all jobs concurrently, returning the first index that did not succeed.
pub async fn for_each_job_success_until<F, Fut>(
    num_jobs: usize,
    concurrency: usize,
    f: F,
) -> (usize, Result<()>)
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    let succeeded: Vec<Arc<AtomicBool>> = (0..num_jobs)
        .map(|_| Arc::new(AtomicBool::new(false)))
        .collect();
    let f = Arc::new(f);
    let next = Arc::new(AtomicUsize::new(0));
    let first_err = Arc::new(tokio::sync::Mutex::new(None::<anyhow::Error>));
    let workers = concurrency.max(1).min(num_jobs.max(1));

    let mut handles = Vec::new();
    for _ in 0..workers {
        let succeeded = succeeded.clone();
        let f = Arc::clone(&f);
        let next = Arc::clone(&next);
        let first_err = Arc::clone(&first_err);
        handles.push(tokio::spawn(async move {
            loop {
                if first_err.lock().await.is_some() {
                    return;
                }
                let idx = next.fetch_add(1, Ordering::SeqCst);
                if idx >= num_jobs {
                    return;
                }
                match f(idx).await {
                    Ok(()) => succeeded[idx].store(true, Ordering::SeqCst),
                    Err(err) => {
                        let mut slot = first_err.lock().await;
                        if slot.is_none() {
                            *slot = Some(err);
                        }
                        return;
                    }
                }
            }
        }));
    }
    for handle in handles {
        let _ = handle.await;
    }

    let first_failed = succeeded
        .iter()
        .position(|s| !s.load(Ordering::SeqCst))
        .unwrap_or(num_jobs);
    let err = first_err.lock().await.take();
    match err {
        Some(err) => (first_failed, Err(err)),
        None => (num_jobs, Ok(())),
    }
}

pub fn parse_block(tenant: &str, block: &str) -> Result<InputBlock> {
    let id =
        Ulid::from_string(block).map_err(|_| anyhow!("failed to parse a ULID from: {block:?}"))?;
    Ok(InputBlock {
        tenant_id: tenant.to_string(),
        block_id: id,
    })
}

pub fn parse_tenant_block_line(line: &str) -> Result<InputBlock> {
    let Some((tenant_id, block_string)) = line.split_once('/') else {
        return Err(anyhow!(
            "invalid block format. when --tenant is empty each block must look like tenantID/blockID, found: {line}"
        ));
    };
    valid_tenant_id(tenant_id)
        .map_err(|err| anyhow!("tenantID parsed from {line} is invalid: {err}"))?;
    let block_string = block_string.strip_suffix('/').unwrap_or(block_string);
    parse_block(tenant_id, block_string)
}

pub fn read_blocks<R: Read>(reader: R, tenant: &str) -> Result<Vec<InputBlock>> {
    let mut blocks = Vec::new();
    for line in BufReader::new(reader).lines() {
        let line = line?;
        let block = if tenant.is_empty() {
            parse_tenant_block_line(&line)?
        } else {
            parse_block(tenant, &line)?
        };
        blocks.push(block);
    }
    Ok(blocks)
}

pub fn get_blocks(blocks: &[String], file_path: &str, tenant_id: &str) -> Result<Vec<InputBlock>> {
    if !blocks.is_empty() {
        return read_blocks(blocks.join("\n").as_bytes(), tenant_id);
    }
    let file = std::fs::File::open(file_path)?;
    read_blocks(file, tenant_id)
}

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let mark_type = ctx.flag("mark-type");
    let tenant = ctx.flag("tenant");
    let blocks_file = if ctx.has("blocks-file") {
        ctx.flag("blocks-file")
    } else {
        DEFAULT_BLOCKS_FILE
    };
    let concurrency = if ctx.has("concurrency") {
        ctx.int("concurrency")
    } else {
        DEFAULT_CONCURRENCY
    };
    let resume_index = if ctx.has("resume-index") {
        ctx.int("resume-index")
    } else {
        0
    };
    let meta_policy = if ctx.has("meta-presence-policy") {
        ctx.flag("meta-presence-policy")
    } else {
        DEFAULT_META_PRESENCE_POLICY
    };
    let dry_run = ctx.bool("dry-run");
    let remove = ctx.bool("remove");
    let details = ctx.flag("details");
    let blocks_arg = ctx.flags("blocks");

    if mark_type.is_empty() {
        return Err(anyhow!(
            "flags did not pass validation: -mark-type is required"
        ));
    }
    if !tenant.is_empty() {
        if let Err(err) = valid_tenant_id(tenant) {
            return Err(anyhow!(
                "flags did not pass validation: -tenant is invalid: {err}"
            ));
        }
    }
    if blocks_file.is_empty() && blocks_arg.is_empty() {
        return Err(anyhow!(
            "flags did not pass validation: one of -blocks or -blocks-file must be specified"
        ));
    }
    if concurrency < 1 {
        return Err(anyhow!(
            "flags did not pass validation: -concurrency must be positive"
        ));
    }
    if resume_index < 0 {
        return Err(anyhow!(
            "flags did not pass validation: -resume-index must be non-negative"
        ));
    }

    // flagext.StringSliceCSV: each --blocks value is a comma-separated list.
    let blocks_csv: Vec<String> = blocks_arg
        .iter()
        .flat_map(|value| {
            if value.is_empty() {
                Vec::new()
            } else {
                value.split(',').map(str::to_string).collect()
            }
        })
        .collect();
    let blocks = get_blocks(&blocks_csv, blocks_file, tenant)
        .map_err(|err| anyhow!("failed to read blocks to mark: {err}"))?;

    let bucket = standard_bucket(ctx)?;
    let logger = logger(ctx);

    if resume_index as usize >= blocks.len() {
        return Err(anyhow!(
            "invalid resume index {resume_index} for {} blocks",
            blocks.len()
        ));
    } else if resume_index > 0 {
        logger.info(
            "skipping blocks due to resume",
            &[
                ("resumeIndex", resume_index.to_string()),
                ("numBlocks", blocks.len().to_string()),
            ],
        );
    }
    let blocks = &blocks[resume_index as usize..];
    if blocks.is_empty() {
        logger.warn("no blocks, nothing marked", &[]);
        return Ok(());
    }

    let (marker_bytes, suffix) = match marker_bytes_func(mark_type, details) {
        Ok(value) => value,
        Err(err) => return Err(anyhow!("failed to handle marker type: {err}")),
    };
    if let Err(err) = validate_meta_presence_policy(meta_policy) {
        return Err(anyhow!("failed to handle meta validation policy: {err}"));
    }

    let dry_run_marker = dry_run;
    let remove_marker = remove;
    let suffix = suffix.clone();
    let tenant = tenant.to_string();
    let meta_policy = meta_policy.to_string();
    let marker_bytes = std::sync::Arc::new(marker_bytes);
    let blocks = blocks.to_vec();
    let concurrency = concurrency as usize;
    let logger_for_jobs = logger.clone();
    let result = block_on(async move {
        let (until, result) = for_each_job_success_until(blocks.len(), concurrency, move |idx| {
            let bucket = bucket.clone();
            let blocks = blocks.clone();
            let marker_bytes = std::sync::Arc::clone(&marker_bytes);
            let suffix = suffix.clone();
            let tenant = tenant.clone();
            let meta_policy = meta_policy.clone();
            let logger = logger_for_jobs.clone();
            async move {
                let block = &blocks[idx];
                let block_str = block.block_id.to_string();
                let skip =
                    meta_presence(&meta_policy, &bucket, &block.tenant_id, &block_str).await?;
                if skip {
                    logger.info(
                        &format!(
                            "skipping block because its meta.json was not found: {}/{}",
                            block.tenant_id, block_str
                        ),
                        &[],
                    );
                    return Ok(());
                }
                if remove_marker {
                    remove_marks_logged(&bucket, &blocks, idx, &suffix, dry_run_marker, &logger)
                        .await
                } else {
                    add_marks_logged(
                        &bucket,
                        &blocks,
                        idx,
                        &marker_bytes,
                        &suffix,
                        dry_run_marker,
                        &logger,
                        &tenant,
                    )
                    .await
                }
            }
        })
        .await;
        if let Err(err) = result {
            let resume = resume_index + until as i64;
            return Err(anyhow!(
                "encountered a failure (resume with -resume-index={resume}): {err}"
            ));
        }
        Ok(())
    });
    result
}

#[allow(clippy::too_many_arguments)]
async fn add_marks_logged(
    bucket: &BucketClient,
    blocks: &[InputBlock],
    index: usize,
    marker_bytes: &MarkerBytes,
    suffix: &str,
    dry_run: bool,
    logger: &crate::log::Logger,
    _tenant: &str,
) -> Result<()> {
    let block = blocks[index].block_id;
    let block_str = block.to_string();
    let bytes = marker_bytes(block)?;
    let local_path = local_mark_path(&blocks[index].tenant_id, &block_str, suffix);
    let global_path = global_mark_path(&blocks[index].tenant_id, &block_str, suffix);
    if dry_run {
        logger.info(&format!("would upload mark to {local_path}"), &[]);
        logger.info(&format!("would upload global mark to {global_path}"), &[]);
        return Ok(());
    }
    // Local mark first, global mark second to follow write ordering.
    for path in [&local_path, &global_path] {
        bucket.upload(path, bytes.clone()).await?;
        logger.info(&format!("uploaded mark to {path}"), &[]);
    }
    Ok(())
}

async fn remove_marks_logged(
    bucket: &BucketClient,
    blocks: &[InputBlock],
    index: usize,
    suffix: &str,
    dry_run: bool,
    logger: &crate::log::Logger,
) -> Result<()> {
    let block_id = blocks[index].block_id.to_string();
    let local_path = local_mark_path(&blocks[index].tenant_id, &block_id, suffix);
    let global_path = global_mark_path(&blocks[index].tenant_id, &block_id, suffix);
    if dry_run {
        logger.info(&format!("would delete global mark at {global_path}"), &[]);
        logger.info(&format!("would delete mark at {local_path}"), &[]);
        return Ok(());
    }
    // Global mark deleted first, local mark deleted second to follow write ordering.
    for path in [global_path, local_path] {
        match bucket.delete(&path).await {
            Ok(()) => logger.info(&format!("deleted mark at {path}"), &[]),
            Err(err) if err.is_not_found() => logger.info(
                &format!("deleted mark, but it was not present at {path}"),
                &[],
            ),
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}
