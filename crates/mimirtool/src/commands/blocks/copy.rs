//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/blocks/copy/copy.go.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use mimir_common::tenant::valid_tenant_id;
use mimir_storage::bucket::BucketClient;
use mimir_storage::shipper::{BlockMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::block::markers::{
    is_deletion_mark_filename, is_no_compact_mark_filename, no_compact_mark_filepath,
    MARKERS_PATHNAME,
};
use tokio::sync::Semaphore;
use ulid::Ulid;

use crate::client::backfill::BucketReader;
use crate::env_var::EnvVarNames;
use crate::kingpin::Context;
use crate::log::Logger;

use super::bucket_config::{
    logger, objtools_backend, objtools_bucket, parse_time_flag, validate_objtools, PrefixedLogger,
};
use super::list::block_on;

const BACKFILL_BACKEND: &str = "backfill";
const COPIED_MARK_FILENAME: &str = "copied";

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let logger = logger(ctx);
    let cfg = CopyConfig::from_context(ctx);
    cfg.validate(ctx)?;
    let user_mapping = cfg.parse_user_mapping()?;

    if cfg.clear_copy_markers {
        block_on(clear_copy_markers(ctx, cfg.clone(), logger.clone()))
            .map_err(|err| anyhow!("failed to clear copy markers: {err}"))?;
        logger.info("finished clearing copy markers", &[]);
        return Ok(());
    }

    let metrics = Arc::new(CopyMetrics::default());
    logger.info(
        &format!("HTTP server listening on {}", cfg.http_listen),
        &[],
    );

    let _ = PrefixedLogger::new;
    let success = block_on(run_copy(
        ctx,
        cfg.clone(),
        user_mapping.clone(),
        logger.clone(),
        metrics,
    ));
    if cfg.copy_period <= Duration::ZERO {
        if success {
            return Ok(());
        }
        return Err(anyhow!("failed to copy blocks"));
    }
    if cfg.copy_period > Duration::ZERO {
        let period = cfg.copy_period;
        loop {
            std::thread::sleep(period);
            let _ = block_on(run_copy(
                ctx,
                cfg.clone(),
                user_mapping.clone(),
                logger.clone(),
                Arc::new(CopyMetrics::default()),
            ));
        }
    }
    #[allow(unreachable_code)]
    Ok(())
}

#[derive(Clone, Default)]
struct CopyConfig {
    destination_backend: String,
    backfill_address: String,
    backfill_id: String,
    backfill_key: String,
    backfill_auth_token: String,
    backfill_sleep_time: Duration,
    min_block_duration: Duration,
    min_time: Option<i64>,
    max_time: Option<i64>,
    tenant_concurrency: usize,
    block_concurrency: usize,
    copy_period: Duration,
    enabled_users: BTreeSet<String>,
    disabled_users: BTreeSet<String>,
    user_mapping_raw: Vec<String>,
    dry_run: bool,
    skip_no_compact_block_duration_check: bool,
    clear_copy_markers: bool,
    http_listen: String,
    _client_side_copy: bool,
}

impl CopyConfig {
    fn from_context(ctx: &Context) -> Self {
        let csv = |name: &str| -> BTreeSet<String> {
            ctx.flag(name)
                .split(',')
                .filter(|v| !v.is_empty())
                .map(str::to_string)
                .collect()
        };
        Self {
            destination_backend: objtools_backend(ctx, "destination"),
            backfill_address: ctx.flag("backfill.address").to_string(),
            backfill_id: ctx.flag("backfill.id").to_string(),
            backfill_key: ctx.flag("backfill.key").to_string(),
            backfill_auth_token: ctx.flag("backfill.auth-token").to_string(),
            backfill_sleep_time: if ctx.has("backfill.sleep-time") {
                ctx.duration("backfill.sleep-time")
            } else {
                Duration::from_secs(20)
            },
            min_block_duration: ctx.duration("min-block-duration"),
            min_time: parse_time_flag(ctx.flag("min-time")),
            max_time: parse_time_flag(ctx.flag("max-time")),
            tenant_concurrency: if ctx.has("tenant-concurrency") {
                ctx.int("tenant-concurrency").max(0) as usize
            } else {
                5
            },
            block_concurrency: if ctx.has("block-concurrency") {
                ctx.int("block-concurrency").max(0) as usize
            } else {
                5
            },
            copy_period: ctx.duration("copy-period"),
            enabled_users: csv("enabled-users"),
            disabled_users: csv("disabled-users"),
            user_mapping_raw: if ctx.has("user-mapping") {
                ctx.flag("user-mapping")
                    .split(',')
                    .map(str::to_string)
                    .collect()
            } else {
                Vec::new()
            },
            dry_run: ctx.bool("dry-run"),
            skip_no_compact_block_duration_check: ctx.bool("skip-no-compact-block-duration-check"),
            clear_copy_markers: ctx.bool("clear-copy-markers"),
            http_listen: if ctx.has("http-listen-address") {
                ctx.flag("http-listen-address").to_string()
            } else {
                ":8080".to_string()
            },
            _client_side_copy: ctx.bool("client-side-copy"),
        }
    }

    fn is_backfill(&self) -> bool {
        self.destination_backend == BACKFILL_BACKEND
    }

    fn validate(&self, ctx: &Context) -> Result<()> {
        if self.clear_copy_markers {
            validate_objtools(ctx, "source", false)?;
        } else if self.is_backfill() {
            validate_objtools(ctx, "source", false)?;
            if self.backfill_address.is_empty() {
                return Err(anyhow!(
                    "-backfill.address is required when -destination.backend is set to backfill"
                ));
            }
            if self.backfill_id.is_empty() {
                return Err(anyhow!(
                    "-backfill.id is required when -destination.backend is set to backfill"
                ));
            }
            if let Err(err) = valid_tenant_id(&self.backfill_id) {
                return Err(anyhow!("-backfill.id is invalid: {err}"));
            }
            if !self.backfill_key.is_empty() && !self.backfill_auth_token.is_empty() {
                return Err(anyhow!(
                    "at most one of -backfill.key and -backfill.auth-token can be set"
                ));
            }
            if !self.user_mapping_raw.is_empty() {
                return Err(anyhow!(
                    "-user-mapping cannot be used with -destination.backend=backfill"
                ));
            }
        } else {
            validate_objtools(ctx, "source", false)?;
            validate_objtools(ctx, "destination", false)?;
        }
        if self.tenant_concurrency < 1 {
            return Err(anyhow!("-tenant-concurrency must be positive"));
        }
        if self.block_concurrency < 1 {
            return Err(anyhow!("-block-concurrency must be positive"));
        }
        if self.copy_period < Duration::ZERO {
            return Err(anyhow!("-copy-period must be non-negative"));
        }
        Ok(())
    }

    fn parse_user_mapping(&self) -> Result<BTreeMap<String, String>> {
        let mut mapping = BTreeMap::new();
        for entry in &self.user_mapping_raw {
            let parts: Vec<&str> = entry.split(':').collect();
            if parts.len() != 2 || parts.contains(&"") {
                return Err(anyhow!("invalid user mapping: {entry}"));
            }
            for id in &parts {
                valid_tenant_id(id).map_err(|err| anyhow!(err.to_string()))?;
            }
            if mapping.contains_key(parts[0]) {
                return Err(anyhow!(
                    "multiple user mappings for source user: {}",
                    parts[0]
                ));
            }
            mapping.insert(parts[0].to_string(), parts[1].to_string());
        }
        Ok(mapping)
    }
}

#[derive(Default)]
struct CopyMetrics {
    cycles_succeeded: AtomicU64,
    cycles_failed: AtomicU64,
    blocks_copied: AtomicU64,
    blocks_copy_failed: AtomicU64,
    blocks_already_exist: AtomicU64,
    blocks_invalid: AtomicU64,
}

async fn run_copy(
    ctx: &Context,
    cfg: CopyConfig,
    user_mapping: BTreeMap<String, String>,
    logger: Logger,
    metrics: Arc<CopyMetrics>,
) -> bool {
    match copy_blocks(ctx, &cfg, &user_mapping, &logger, &metrics).await {
        Ok(()) => {
            metrics.cycles_succeeded.fetch_add(1, Ordering::Relaxed);
            logger.info(
                "finished copying blocks",
                &[("dryRun", cfg.dry_run.to_string())],
            );
            true
        }
        Err(err) => {
            metrics.cycles_failed.fetch_add(1, Ordering::Relaxed);
            logger.error(
                "failed to copy blocks",
                &[
                    ("err", err.to_string()),
                    ("dryRun", cfg.dry_run.to_string()),
                ],
            );
            false
        }
    }
}

async fn copy_blocks(
    ctx: &Context,
    cfg: &CopyConfig,
    user_mapping: &BTreeMap<String, String>,
    logger: &Logger,
    metrics: &Arc<CopyMetrics>,
) -> Result<()> {
    let (source_bucket, copier) = make_copier(ctx, cfg, logger).await?;
    let tenants = list_tenants(&source_bucket)
        .await
        .map_err(|err| anyhow!("failed to list tenants: {err}"))?;
    let semaphore = Arc::new(Semaphore::new(cfg.tenant_concurrency));
    let mut handles = Vec::new();
    for tenant in tenants {
        if !allowed(&cfg.enabled_users, &cfg.disabled_users, &tenant) {
            continue;
        }
        let destination = if cfg.is_backfill() {
            cfg.backfill_id.clone()
        } else {
            user_mapping
                .get(&tenant)
                .cloned()
                .unwrap_or_else(|| tenant.clone())
        };
        let source = source_bucket.clone();
        let copier = copier.clone();
        let cfg = cfg.clone();
        let logger = logger.clone();
        let metrics = Arc::clone(metrics);
        let semaphore = Arc::clone(&semaphore);
        handles.push(tokio::spawn(async move {
            let _permit = semaphore.acquire_owned().await.ok();
            copy_tenant(
                source,
                copier,
                &cfg,
                &tenant,
                &destination,
                &logger,
                &metrics,
            )
            .await
        }));
    }
    wait_all(handles).await
}

async fn wait_all(handles: Vec<tokio::task::JoinHandle<Result<()>>>) -> Result<()> {
    let mut first_err = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(anyhow!(err.to_string()));
                }
            }
        }
    }
    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

#[derive(Clone)]
struct Copier {
    name: String,
    dest: Option<BucketClient>,
    backfill: Option<BackfillTarget>,
}

#[derive(Clone)]
struct BackfillTarget {
    address: String,
    id: String,
    key: String,
    auth_token: String,
    sleep_time: Duration,
}

async fn make_copier(
    ctx: &Context,
    cfg: &CopyConfig,
    _logger: &Logger,
) -> Result<(BucketClient, Copier)> {
    let source = objtools_bucket(ctx, "source")?;
    if cfg.is_backfill() {
        return Ok((
            source,
            Copier {
                name: BACKFILL_BACKEND.to_string(),
                dest: None,
                backfill: Some(BackfillTarget {
                    address: cfg.backfill_address.clone(),
                    id: cfg.backfill_id.clone(),
                    key: cfg.backfill_key.clone(),
                    auth_token: cfg.backfill_auth_token.clone(),
                    sleep_time: cfg.backfill_sleep_time,
                }),
            },
        ));
    }
    let dest = objtools_bucket(ctx, "destination")?;
    Ok((
        source,
        Copier {
            name: dest.name().to_string(),
            dest: Some(dest),
            backfill: None,
        },
    ))
}

async fn copy_tenant(
    source: BucketClient,
    copier: Copier,
    cfg: &CopyConfig,
    source_tenant: &str,
    destination_tenant: &str,
    logger: &Logger,
    metrics: &Arc<CopyMetrics>,
) -> Result<()> {
    let blocks = match list_blocks_for_tenant(&source, source_tenant).await {
        Ok(blocks) => blocks,
        Err(err) => {
            logger.error(
                "failed to list blocks for tenant",
                &[
                    ("sourceTenantID", source_tenant.to_string()),
                    ("destinationTenantID", destination_tenant.to_string()),
                    ("err", err.to_string()),
                ],
            );
            return Err(anyhow!(
                "failed to list blocks for tenant {source_tenant}: {err}"
            ));
        }
    };
    let markers = match list_block_markers_for_tenant(&source, source_tenant, &copier.name).await {
        Ok(markers) => markers,
        Err(err) => {
            logger.error(
                "failed to list blocks markers for tenant",
                &[
                    ("sourceTenantID", source_tenant.to_string()),
                    ("destinationTenantID", destination_tenant.to_string()),
                    ("err", err.to_string()),
                ],
            );
            return Err(anyhow!(
                "failed to list block markers for tenant {source_tenant}: {err}"
            ));
        }
    };
    let semaphore = Arc::new(Semaphore::new(cfg.block_concurrency));
    let mut handles = Vec::new();
    for block_id in blocks {
        let block_markers = markers.get(&block_id).cloned().unwrap_or_default();
        let source = source.clone();
        let copier = copier.clone();
        let cfg = cfg.clone();
        let logger = logger.clone();
        let metrics = Arc::clone(metrics);
        let semaphore = Arc::clone(&semaphore);
        let source_tenant = source_tenant.to_string();
        let destination_tenant = destination_tenant.to_string();
        handles.push(tokio::spawn(async move {
            let _permit = semaphore.acquire_owned().await.ok();
            copy_block(
                &source,
                &copier,
                &cfg,
                &source_tenant,
                &destination_tenant,
                block_id,
                block_markers,
                &logger,
                &metrics,
            )
            .await
        }));
    }
    wait_all(handles).await
}

#[derive(Clone, Default)]
struct BlockMarkers {
    deletion: bool,
    copied: bool,
    no_compact: bool,
}

#[allow(clippy::too_many_arguments)]
async fn copy_block(
    source: &BucketClient,
    copier: &Copier,
    cfg: &CopyConfig,
    source_tenant: &str,
    destination_tenant: &str,
    block_id: Ulid,
    markers: BlockMarkers,
    logger: &Logger,
    metrics: &Arc<CopyMetrics>,
) -> Result<()> {
    if markers.copied {
        logger.debug(
            "skipping block because it has been copied already",
            &[("block", block_id.to_string())],
        );
        return Ok(());
    }
    if let Some(min) = cfg.min_time {
        if (block_id.timestamp_ms() as i64) < min {
            logger.debug(
                "skipping block, block creation time is lower than the configured min time filter",
                &[
                    ("block", block_id.to_string()),
                    ("configured_min_time", format_time(min)),
                    (
                        "block_creation_time",
                        format_time(block_id.timestamp_ms() as i64),
                    ),
                ],
            );
            return Ok(());
        }
    }
    let meta = match load_meta_json_file(source, source_tenant, block_id).await {
        Ok(meta) => meta,
        Err(err) => {
            logger.error(
                "skipping block, failed to read meta.json file",
                &[("block", block_id.to_string()), ("err", err.to_string())],
            );
            return Err(err);
        }
    };
    let block_min_time = format_time(meta.min_time);
    let block_max_time = format_time(meta.max_time);
    if markers.deletion {
        logger.debug(
            "skipping block because it is marked for deletion",
            &[
                ("block", block_id.to_string()),
                ("block_min_time", block_min_time),
                ("block_max_time", block_max_time),
            ],
        );
        return Ok(());
    }
    if let Some(min) = cfg.min_time {
        if meta.min_time < min {
            logger.debug(
                "skipping block, block min time is less than the configured min time filter",
                &[
                    ("block", block_id.to_string()),
                    ("block_min_time", block_min_time),
                    ("block_max_time", block_max_time),
                    ("configured_min_time", format_time(min)),
                ],
            );
            return Ok(());
        }
    }
    if let Some(max) = cfg.max_time {
        if meta.max_time > max {
            logger.debug(
                "skipping block, block max time is greater than the configured max time filter",
                &[
                    ("block", block_id.to_string()),
                    ("block_min_time", block_min_time),
                    ("block_max_time", block_max_time),
                    ("configured_max_time", format_time(max)),
                ],
            );
            return Ok(());
        }
    }
    let skip_duration = cfg.skip_no_compact_block_duration_check && markers.no_compact;
    if !skip_duration && cfg.min_block_duration > Duration::ZERO {
        let duration = Duration::from_millis((meta.max_time - meta.min_time).max(0) as u64);
        if duration < cfg.min_block_duration {
            logger.debug(
                "skipping block, block duration is less than the configured minimum duration",
                &[
                    ("block", block_id.to_string()),
                    ("block_min_time", block_min_time),
                    ("block_max_time", block_max_time),
                    ("block_duration", format_duration(duration)),
                    (
                        "configured_min_duration",
                        format_duration(cfg.min_block_duration),
                    ),
                ],
            );
            return Ok(());
        }
    }
    if cfg.dry_run {
        logger.info(
            "would copy block, but skipping due to dry-run",
            &[
                ("block", block_id.to_string()),
                ("block_min_time", block_min_time.clone()),
                ("block_max_time", block_max_time.clone()),
            ],
        );
        return Ok(());
    }
    logger.info(
        "copying block",
        &[
            ("block", block_id.to_string()),
            ("block_min_time", block_min_time.clone()),
            ("block_max_time", block_max_time.clone()),
        ],
    );

    let result = copier
        .copy_block(
            source,
            source_tenant,
            destination_tenant,
            block_id,
            &markers,
        )
        .await;
    match result {
        Ok(()) => {
            metrics.blocks_copied.fetch_add(1, Ordering::Relaxed);
            logger.info(
                "block copied successfully",
                &[
                    ("block", block_id.to_string()),
                    ("block_min_time", block_min_time.clone()),
                    ("block_max_time", block_max_time.clone()),
                ],
            );
        }
        Err(err) if err.to_string() == "block already exists" => {
            metrics.blocks_already_exist.fetch_add(1, Ordering::Relaxed);
            logger.info(
                "block already exists on destination, writing copy marker",
                &[
                    ("block", block_id.to_string()),
                    ("block_min_time", block_min_time.clone()),
                    ("block_max_time", block_max_time.clone()),
                ],
            );
        }
        Err(err) if err.to_string().starts_with("block is invalid") => {
            metrics.blocks_invalid.fetch_add(1, Ordering::Relaxed);
            logger.warn(
                "block is permanently invalid and will not be accepted, writing copy marker to skip",
                &[
                    ("block", block_id.to_string()),
                    ("block_min_time", block_min_time.clone()),
                    ("block_max_time", block_max_time.clone()),
                    ("err", err.to_string()),
                ],
            );
        }
        Err(err) => {
            metrics.blocks_copy_failed.fetch_add(1, Ordering::Relaxed);
            logger.error(
                "failed to copy block",
                &[
                    ("block", block_id.to_string()),
                    ("block_min_time", block_min_time.clone()),
                    ("block_max_time", block_max_time.clone()),
                    ("err", err.to_string()),
                ],
            );
            return Err(err);
        }
    }
    if let Err(err) = upload_copied_marker(source, source_tenant, block_id, &copier.name).await {
        logger.error(
            "failed to upload copied-marker file for block",
            &[("block", block_id.to_string()), ("err", err.to_string())],
        );
        return Err(err);
    }
    Ok(())
}

impl Copier {
    async fn copy_block(
        &self,
        source: &BucketClient,
        source_tenant: &str,
        destination_tenant: &str,
        block_id: Ulid,
        markers: &BlockMarkers,
    ) -> Result<()> {
        if let Some(target) = &self.backfill {
            let bucket = BucketClientReader {
                bucket: source.with_prefix(source_tenant),
            };
            let client = crate::client::client::MimirClient::new(crate::client::client::Config {
                address: target.address.clone(),
                id: target.id.clone(),
                key: target.key.clone(),
                auth_token: target.auth_token.clone(),
                ..Default::default()
            })
            .map_err(anyhow::Error::msg)?;
            return match client.backfill_block(&bucket, block_id, target.sleep_time) {
                Ok(()) => Ok(()),
                Err(err) if err == "conflict with current state of target resource" => {
                    Err(anyhow!("block already exists"))
                }
                Err(err) => Err(anyhow!(err)),
            };
        }
        let dest = self
            .dest
            .as_ref()
            .ok_or_else(|| anyhow!("destination bucket is missing"))?;
        let exists = dest
            .exists(&format!("{destination_tenant}/{block_id}/{META_FILENAME}"))
            .await
            .map_err(|err| {
                anyhow!("failed to check if block already exists on destination: {err}")
            })?;
        if exists {
            return Err(anyhow!("block already exists"));
        }
        copy_single_block(
            source,
            dest,
            source_tenant,
            destination_tenant,
            block_id,
            markers,
        )
        .await
    }
}

async fn copy_single_block(
    source: &BucketClient,
    dest: &BucketClient,
    source_tenant: &str,
    destination_tenant: &str,
    block_id: Ulid,
    markers: &BlockMarkers,
) -> Result<()> {
    let prefix = format!("{source_tenant}/{block_id}");
    let mut paths = source.list_all(&prefix).await.map_err(|err| {
        anyhow!("copySingleBlock: failed to list block files for {source_tenant}/{block_id}: {err}")
    })?;
    let length = paths.len();
    for i in (0..length).rev() {
        if paths[i].ends_with(META_FILENAME) {
            paths.swap(i, length - 1);
            break;
        }
    }
    if markers.no_compact {
        paths.push(format!(
            "{source_tenant}/{}",
            no_compact_mark_filepath(block_id)
        ));
    }
    let cross_tenant = source_tenant != destination_tenant;
    for full_path in paths {
        let destination_name = if cross_tenant {
            let after = full_path.strip_prefix(source_tenant).ok_or_else(|| {
                anyhow!(
                    "unexpected object path that does not begin with sourceTenantID: path={full_path}, sourceTenantID={source_tenant}"
                )
            })?;
            format!("{destination_tenant}{after}")
        } else {
            full_path.clone()
        };
        let data = source
            .download(&full_path)
            .await
            .map_err(|err| anyhow!("copySingleBlock: failed to copy {full_path}: {err}"))?;
        if let Err(err) = dest.upload(&destination_name, data).await {
            return Err(anyhow!(
                "copySingleBlock: failed to copy {full_path}: {err}"
            ));
        }
    }
    Ok(())
}

async fn upload_copied_marker(
    source: &BucketClient,
    tenant: &str,
    block_id: Ulid,
    target_bucket: &str,
) -> Result<()> {
    let object = format!(
        "{tenant}/{}",
        copied_to_bucket_mark_filename(block_id, target_bucket)
    );
    source
        .upload(&object, Vec::new())
        .await
        .map_err(|err| anyhow!("uploadCopiedMarkerFile: {err}"))
}

fn copied_to_bucket_mark_filename(block_id: Ulid, target_bucket: &str) -> String {
    format!("{MARKERS_PATHNAME}/{block_id}-{COPIED_MARK_FILENAME}-{target_bucket}")
}

fn is_copied_to_bucket_mark_filename(name: &str) -> Option<(Ulid, String)> {
    let mut parts = name.splitn(3, '-');
    let first = parts.next()?;
    let second = parts.next()?;
    let target = parts.next()?;
    if second != COPIED_MARK_FILENAME {
        return None;
    }
    let id = Ulid::from_string(first).ok()?;
    Some((id, target.to_string()))
}

async fn list_tenants(bucket: &BucketClient) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for name in bucket.iter_dir("").await? {
        names.push(name.trim_end_matches('/').to_string());
    }
    Ok(names)
}

async fn list_blocks_for_tenant(bucket: &BucketClient, tenant: &str) -> Result<Vec<Ulid>> {
    let mut blocks = Vec::new();
    for name in bucket.iter_dir(tenant).await? {
        let base = name.trim_end_matches('/').rsplit('/').next().unwrap_or("");
        if let Ok(id) = Ulid::from_string(base) {
            blocks.push(id);
        }
    }
    Ok(blocks)
}

async fn list_block_markers_for_tenant(
    bucket: &BucketClient,
    tenant: &str,
    destination_bucket: &str,
) -> Result<BTreeMap<Ulid, BlockMarkers>> {
    let prefix = format!("{tenant}/{MARKERS_PATHNAME}");
    let mut result: BTreeMap<Ulid, BlockMarkers> = BTreeMap::new();
    for name in bucket.iter_dir(&prefix).await? {
        let marker = name.trim_end_matches('/').rsplit('/').next().unwrap_or("");
        let (id, deletion) = is_deletion_mark_filename(marker);
        if deletion {
            result.entry(id).or_default().deletion = true;
        }
        let (id, no_compact) = is_no_compact_mark_filename(marker);
        if no_compact {
            result.entry(id).or_default().no_compact = true;
        }
        if let Some((id, target)) = is_copied_to_bucket_mark_filename(marker) {
            if target == destination_bucket {
                result.entry(id).or_default().copied = true;
            }
        }
    }
    Ok(result)
}

async fn load_meta_json_file(
    bucket: &BucketClient,
    tenant: &str,
    block_id: Ulid,
) -> Result<BlockMeta> {
    let object = format!("{tenant}/{block_id}/{META_FILENAME}");
    let bytes = bucket
        .download(&object)
        .await
        .map_err(|err| anyhow!("failed to read {object}: {err}"))?;
    serde_json::from_slice(&bytes).map_err(|err| anyhow!("read {object}: {err}"))
}

async fn clear_copy_markers(ctx: &Context, cfg: CopyConfig, logger: Logger) -> Result<()> {
    let source = objtools_bucket(ctx, "source")?;
    let tenants = list_tenants(&source)
        .await
        .map_err(|err| anyhow!("failed to list tenants: {err}"))?;
    let semaphore = Arc::new(Semaphore::new(cfg.tenant_concurrency));
    let mut handles = Vec::new();
    for tenant in tenants {
        if !allowed(&cfg.enabled_users, &cfg.disabled_users, &tenant) {
            continue;
        }
        let source = source.clone();
        let cfg = cfg.clone();
        let logger = logger.clone();
        let semaphore = Arc::clone(&semaphore);
        handles.push(tokio::spawn(async move {
            let _permit = semaphore.acquire_owned().await.ok();
            let prefix = format!("{tenant}/{MARKERS_PATHNAME}");
            let names = match source.iter_dir(&prefix).await {
                Ok(names) => names,
                Err(err) => {
                    return Err(anyhow!("failed to list markers for tenant {tenant}: {err}"));
                }
            };
            for name in names {
                let marker = name.trim_end_matches('/').rsplit('/').next().unwrap_or("");
                if is_copied_to_bucket_mark_filename(marker).is_none() {
                    continue;
                }
                let object = format!("{prefix}/{marker}");
                if cfg.dry_run {
                    logger.info(
                        "would delete copy marker, but skipping due to dry-run",
                        &[("tenantID", tenant.clone()), ("marker", object.clone())],
                    );
                    continue;
                }
                logger.info(
                    "deleting copy marker",
                    &[("tenantID", tenant.clone()), ("marker", object.clone())],
                );
                if let Err(err) = source.delete(&object).await {
                    logger.error(
                        "failed to delete copy marker",
                        &[
                            ("tenantID", tenant.clone()),
                            ("marker", object.clone()),
                            ("err", err.to_string()),
                        ],
                    );
                    return Err(anyhow!("failed to delete copy marker {object}: {err}"));
                }
            }
            Ok(())
        }));
    }
    wait_all(handles).await
}

fn allowed(enabled: &BTreeSet<String>, disabled: &BTreeSet<String>, tenant: &str) -> bool {
    if !enabled.is_empty() && !enabled.contains(tenant) {
        return false;
    }
    if disabled.contains(tenant) {
        return false;
    }
    true
}

fn format_time(ms: i64) -> String {
    super::bucket_config::format_rfc3339_ms(ms)
}

fn format_duration(duration: Duration) -> String {
    mimir_config::format_go_duration(duration.as_nanos().min(i64::MAX as u128) as i64)
}

struct BucketClientReader {
    bucket: BucketClient,
}

impl BucketReader for BucketClientReader {
    fn get(&self, name: &str) -> Result<Vec<u8>, String> {
        block_on(self.bucket.download(name))
            .map(|b| b.to_vec())
            .map_err(|err| err.to_string())
    }

    fn attributes(&self, name: &str) -> Result<crate::client::backfill::ObjectAttributes, String> {
        block_on(self.bucket.attributes(name))
            .map(|attrs| crate::client::backfill::ObjectAttributes {
                size: attrs.size as i64,
            })
            .map_err(|err| err.to_string())
    }

    fn iter(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(&str) -> Result<(), String>,
    ) -> Result<(), String> {
        for name in block_on(self.bucket.list_all(prefix)).map_err(|err| err.to_string())? {
            visit(&name)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copied_marker_round_trip() {
        let id = Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        let path = copied_to_bucket_mark_filename(id, "bucket-a");
        assert_eq!(path, "markers/01ARZ3NDEKTSV4RRFFQ69G5FAV-copied-bucket-a");
        assert_eq!(
            is_copied_to_bucket_mark_filename("01ARZ3NDEKTSV4RRFFQ69G5FAV-copied-bucket-a"),
            Some((id, "bucket-a".to_string()))
        );
        assert!(is_copied_to_bucket_mark_filename("bad").is_none());
    }

    #[test]
    fn csv_and_user_filters() {
        let enabled: BTreeSet<String> = ["a".to_string()].into();
        let disabled: BTreeSet<String> = ["b".to_string()].into();
        assert!(allowed(&enabled, &disabled, "a"));
        assert!(!allowed(&enabled, &disabled, "b"));
        assert!(!allowed(&enabled, &disabled, "c"));
        assert!(allowed(&BTreeSet::new(), &BTreeSet::new(), "c"));
    }

    #[test]
    fn objtools_validation_errors() {
        let mut ctx = Context::new(Vec::new());
        ctx.set_flag("source.backend", "s3", true);
        let err = validate_objtools(&ctx, "source", false).unwrap_err();
        assert_eq!(err.to_string(), "s3.source.bucket-name is missing");
        ctx.set_flag("s3.source.bucket-name", "bucket", true);
        ctx.set_flag("s3.source.endpoint", "endpoint", true);
        ctx.set_flag("s3.source.access-key-id", "a", true);
        let err = validate_objtools(&ctx, "source", false).unwrap_err();
        assert!(err.to_string().contains("must be set together"));
    }

    #[test]
    fn marker_helpers_match_upstream() {
        let id = Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        assert_eq!(
            is_copied_to_bucket_mark_filename("01ARZ3NDEKTSV4RRFFQ69G5FAV-copied-b"),
            Some((id, "b".to_string()))
        );
    }
}
