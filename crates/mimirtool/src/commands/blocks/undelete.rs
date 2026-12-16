//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/blocks/undelete/undelete.go.

use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use mimir_storage::bucket::BucketClient;
use mimir_storage::shipper::{BlockMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::block::markers::{
    deletion_mark_filepath, is_deletion_mark_filename, is_no_compact_mark_filename,
    no_compact_mark_filepath, MARKERS_PATHNAME,
};
use ulid::Ulid;

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

use super::bucket_config::{
    logger, objtools_backend, objtools_bucket, objtools_bucket_config, validate_objtools,
};
use super::list::block_on;
use super::s3_versions::{S3Versions, S3VersionsConfig};

/// The bucket `blocks undelete` works on: plain object operations through `BucketClient` plus
/// version-aware operations that `BucketClient` cannot express.
pub struct UndeleteBucket {
    pub bucket: BucketClient,
    pub versions: S3Versions,
}

#[derive(Clone, Debug)]
struct UndeleteConfig {
    blocks_from: String,
    input_file: String,
    include_tenants: Vec<String>,
    exclude_tenants: Vec<String>,
    allow_version_delete: bool,
    dry_run: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionInfo {
    pub version_id: String,
    pub is_current: bool,
    pub is_delete_marker: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    pub object_name: String,
    pub last_modified: SystemTime,
    pub size: i64,
    pub info: VersionInfo,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GlobalMarkerState {
    pub delete_marker_exists: bool,
    pub no_compact_marker_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreInfo {
    pub shadowing_delete_markers: Vec<Version>,
    pub target: Version,
}

pub fn get_blocks_from_json<R: Read>(
    reader: R,
    filter: impl Fn(&str) -> bool,
) -> Result<BTreeMap<String, Vec<Ulid>>> {
    let raw: HashMap<String, Vec<String>> = serde_json::from_reader(reader)?;
    let mut result = BTreeMap::new();
    for (tenant, blocks) in raw {
        if !filter(&tenant) {
            continue;
        }
        let mut ids = Vec::with_capacity(blocks.len());
        for block in blocks {
            let id = Ulid::from_string(&block).map_err(|err| {
                anyhow!("failed to parse a string={block} as a ULID for tenant={tenant}: {err}")
            })?;
            ids.push(id);
        }
        result.insert(tenant, ids);
    }
    Ok(result)
}

pub fn get_blocks_from_lines<R: Read>(
    reader: R,
    filter: impl Fn(&str) -> bool,
) -> Result<BTreeMap<String, Vec<Ulid>>> {
    use std::io::BufRead;

    let mut result: BTreeMap<String, Vec<Ulid>> = BTreeMap::new();
    for line in std::io::BufReader::new(reader).lines() {
        let line = line?;
        let Some((tenant, block_string)) = line.split_once('/') else {
            return Err(anyhow!(
                "no / separating tenant and block in line formatted file: {line}"
            ));
        };
        if !filter(tenant) {
            continue;
        }
        let block_string = block_string.strip_suffix('/').unwrap_or(block_string);
        let id = Ulid::from_string(block_string).map_err(|err| {
            anyhow!("failed to parse a string={block_string} as a ULID for tenant={tenant}: {err}")
        })?;
        result.entry(tenant.to_string()).or_default().push(id);
    }
    Ok(result)
}

pub async fn list_global_markers(
    bucket: &BucketClient,
    tenant_id: &str,
) -> Result<BTreeMap<Ulid, GlobalMarkerState>> {
    let prefix = format!("{tenant_id}/{MARKERS_PATHNAME}");
    let mut result = BTreeMap::new();
    for name in bucket.list_all(&prefix).await? {
        let marker = name
            .strip_prefix(&format!("{prefix}/"))
            .unwrap_or(name.as_str());
        let (id, is_deletion) = is_deletion_mark_filename(marker);
        let (id2, is_no_compact) = is_no_compact_mark_filename(marker);
        if is_deletion {
            result
                .entry(id)
                .or_insert_with(GlobalMarkerState::default)
                .delete_marker_exists = true;
        }
        if is_no_compact {
            result
                .entry(id2)
                .or_insert_with(GlobalMarkerState::default)
                .no_compact_marker_exists = true;
        }
    }
    Ok(result)
}

pub fn version_to_restore(
    versions: &[Version],
    target_size: Option<i64>,
) -> (Option<&Version>, bool) {
    let mut target: Option<&Version> = None;
    for version in versions {
        if version.info.is_delete_marker || target_size.is_some_and(|size| version.size != size) {
            continue;
        }
        if version.info.is_current {
            return (None, true);
        }
        if target.is_none_or(|current| version.last_modified > current.last_modified) {
            target = Some(version);
        }
    }
    (target, target.is_some())
}

pub fn delete_markers_shadowing_target(versions: &[Version], target: &Version) -> Vec<Version> {
    let mut shadowing = Vec::new();
    for version in versions {
        if version.last_modified < target.last_modified
            || version.info.version_id == target.info.version_id
        {
            continue;
        }
        if !version.info.is_delete_marker {
            return Vec::new();
        }
        shadowing.push(version.clone());
    }
    shadowing
}

pub fn build_restore(
    versions: &[Version],
    target: Version,
    allow_version_delete: bool,
) -> RestoreInfo {
    let shadowing_delete_markers = if allow_version_delete {
        delete_markers_shadowing_target(versions, &target)
    } else {
        Vec::new()
    };
    RestoreInfo {
        shadowing_delete_markers,
        target,
    }
}

pub async fn restore<'a>(
    bucket: impl Into<Option<&'a UndeleteBucket>>,
    restore_info: &RestoreInfo,
    dry_run: bool,
) -> Result<()> {
    let bucket = bucket.into();
    if restore_info.shadowing_delete_markers.is_empty() {
        if !dry_run {
            restore_version(required_bucket(bucket)?, &restore_info.target).await?;
        }
        return Ok(());
    }

    for delete_marker in &restore_info.shadowing_delete_markers {
        if !dry_run {
            delete_version(required_bucket(bucket)?, delete_marker).await?;
        }
    }
    Ok(())
}

pub async fn handle_delete_markers<'a>(
    bucket: impl Into<Option<&'a UndeleteBucket>>,
    tenant_id: &str,
    block_id: Ulid,
    global_state: &GlobalMarkerState,
    versions: &HashMap<String, Vec<Version>>,
    dry_run: bool,
) -> Result<bool> {
    let bucket = bucket.into();
    let local_path = format!(
        "{tenant_id}/{block_id}/{}",
        mimir_storage::shipper::DELETION_MARK_FILENAME
    );
    let global_path = format!("{tenant_id}/{}", deletion_mark_filepath(block_id));

    let local_exists = versions.get(&local_path).is_some_and(|versions| {
        let (version, ok) = version_to_restore(versions, None);
        version.is_none() && ok
    });

    let mut delete_targets = Vec::new();
    if local_exists {
        delete_targets.push(local_path);
    }
    if global_state.delete_marker_exists {
        delete_targets.push(global_path);
    }

    for object_name in &delete_targets {
        if !dry_run {
            required_bucket(bucket)?.bucket.delete(object_name).await?;
        }
    }
    Ok(!delete_targets.is_empty())
}

pub async fn handle_no_compact_marker<'a>(
    bucket: impl Into<Option<&'a UndeleteBucket>>,
    tenant_id: &str,
    block_id: Ulid,
    global_state: &GlobalMarkerState,
    versions: &HashMap<String, Vec<Version>>,
    dry_run: bool,
) -> Result<bool> {
    let bucket = bucket.into();
    let local_path = format!(
        "{tenant_id}/{block_id}/{}",
        mimir_storage::shipper::NO_COMPACT_MARK_FILENAME
    );
    let Some(local_versions) = versions.get(&local_path) else {
        return Ok(false);
    };

    let (version_to_restore, ok) = version_to_restore(local_versions, None);
    if !ok {
        return Err(anyhow!(
            "a version existed for a local no-compact marker, but it was not restorable"
        ));
    }

    if let Some(version) = version_to_restore {
        if !dry_run {
            restore_version(required_bucket(bucket)?, version).await?;
        }
    }

    if !global_state.no_compact_marker_exists && !dry_run {
        let bucket = &required_bucket(bucket)?.bucket;
        let global_path = format!("{tenant_id}/{}", no_compact_mark_filepath(block_id));
        let body = bucket.download(&local_path).await?;
        bucket.upload(&global_path, body).await?;
    }

    Ok(version_to_restore.is_some() || !global_state.no_compact_marker_exists)
}

pub fn get_meta_version(versions: &[Version]) -> Result<(Option<&Version>, bool)> {
    let (version, ok) = version_to_restore(versions, None);
    if !ok {
        return Err(anyhow!(
            "the requested meta file does not have a restorable version"
        ));
    }
    Ok((version, version.is_none()))
}

pub fn targets_to_restore(
    meta: &BlockMeta,
    versions: &HashMap<String, Vec<Version>>,
    block_prefix: &str,
    allow_version_delete: bool,
) -> Result<Vec<RestoreInfo>> {
    let mut restores = Vec::new();
    for file in &meta.thanos.files {
        if file.rel_path.ends_with(META_FILENAME) {
            continue;
        }
        let name = format!("{block_prefix}/{}", file.rel_path);
        let versions = versions.get(&name).ok_or_else(|| {
            anyhow!(
                "block {block_prefix} had no versions for needed file {}",
                file.rel_path
            )
        })?;
        let (version, ok) = version_to_restore(versions, Some(file.size_bytes));
        if !ok {
            return Err(anyhow!(
                "block {block_prefix} contained versions for {}, but none were restorable",
                file.rel_path
            ));
        }
        if let Some(version) = version {
            restores.push(build_restore(
                versions,
                version.clone(),
                allow_version_delete,
            ));
        }
    }
    Ok(restores)
}

fn required_bucket(bucket: Option<&UndeleteBucket>) -> Result<&UndeleteBucket> {
    bucket.ok_or_else(|| anyhow!("a bucket is required when not performing a dry run"))
}

async fn restore_version(bucket: &UndeleteBucket, version: &Version) -> Result<()> {
    bucket
        .versions
        .restore_version(&version.object_name, &version.info)
        .await
        .map_err(|err| {
            anyhow!(
                "failed to restore object {} with version {}: {err}",
                version.object_name,
                version.info.version_id
            )
        })
}

async fn delete_version(bucket: &UndeleteBucket, version: &Version) -> Result<()> {
    bucket
        .versions
        .delete_version(&version.object_name, &version.info.version_id)
        .await
        .map_err(|err| {
            anyhow!(
                "failed to remove an S3 delete marker from object {} with version {}: {err}",
                version.object_name,
                version.info.version_id
            )
        })
}

fn unix_time(seconds: i64, nanos: u32) -> SystemTime {
    if seconds >= 0 {
        UNIX_EPOCH + std::time::Duration::new(seconds as u64, nanos)
    } else {
        UNIX_EPOCH - std::time::Duration::new(seconds.unsigned_abs(), nanos)
    }
}

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let backend = objtools_backend(ctx, "");
    let allow_version_delete = (if ctx.has("allow-version-delete") {
        ctx.bool("allow-version-delete")
    } else {
        true
    }) && backend == "s3";
    let cfg = UndeleteConfig {
        blocks_from: ctx.flag("blocks-from").to_string(),
        input_file: if ctx.has("input-file") {
            ctx.flag("input-file").to_string()
        } else {
            "-".to_string()
        },
        include_tenants: ctx
            .flags("include-tenants")
            .iter()
            .flat_map(|v| v.split(','))
            .filter(|v| !v.is_empty())
            .map(str::to_string)
            .collect(),
        exclude_tenants: ctx
            .flags("exclude-tenants")
            .iter()
            .flat_map(|v| v.split(','))
            .filter(|v| !v.is_empty())
            .map(str::to_string)
            .collect(),
        allow_version_delete,
        dry_run: ctx.bool("dry-run"),
    };
    validate_objtools(ctx, "", false)?;
    if backend != "s3" {
        return Err(anyhow!(
            "blocks undelete needs object versions, which are only supported for the s3 backend (got {backend:?})"
        ));
    }
    let logger = logger(ctx);
    let bucket = objtools_bucket(ctx, "")?;
    let s3 = objtools_bucket_config(ctx, "").backend_cfg.s3;
    let versions = S3Versions::new(&S3VersionsConfig {
        bucket_name: s3.bucket_name,
        endpoint: s3.endpoint,
        region: s3.region,
        secure: !s3.insecure,
        access_key_id: s3.access_key_id,
        secret_access_key: s3.secret_access_key,
    })?;
    let bucket = UndeleteBucket { bucket, versions };
    block_on(async move { run_inner(bucket, cfg, logger).await })
}

async fn run_inner(
    bucket: UndeleteBucket,
    cfg: UndeleteConfig,
    logger: crate::log::Logger,
) -> Result<()> {
    let blocks = get_blocks(&bucket.versions, &cfg)
        .await
        .map_err(|err| anyhow!("failed to get blocks: {err}"))?;
    undelete_blocks(
        &bucket,
        blocks,
        cfg.allow_version_delete,
        cfg.dry_run,
        &logger,
    )
    .await;
    Ok(())
}

async fn get_blocks(
    versions: &S3Versions,
    cfg: &UndeleteConfig,
) -> Result<BTreeMap<String, Vec<Ulid>>> {
    let filter = |tenant: &str| {
        if !cfg.include_tenants.is_empty() && !cfg.include_tenants.iter().any(|t| t == tenant) {
            return false;
        }
        !cfg.exclude_tenants.iter().any(|t| t == tenant)
    };
    let from = cfg.blocks_from.to_ascii_lowercase();
    if from == "json" || from == "lines" {
        let reader: Box<dyn Read> = if cfg.input_file == "-" {
            Box::new(std::io::stdin())
        } else {
            Box::new(std::fs::File::open(&cfg.input_file)?)
        };
        return if from == "json" {
            get_blocks_from_json(reader, filter)
        } else {
            get_blocks_from_lines(reader, filter)
        };
    }
    match from.as_str() {
        "listing" => get_blocks_from_listing(versions, filter).await,
        "" => Err(anyhow!("providing --blocks-from is required")),
        _ => Err(anyhow!(
            "unrecognized --blocks-from value: {}",
            cfg.blocks_from
        )),
    }
}

/// Versioned listings, so tenants and blocks whose objects are all hidden behind delete markers
/// are still found.
async fn get_blocks_from_listing(
    versions: &S3Versions,
    filter: impl Fn(&str) -> bool,
) -> Result<BTreeMap<String, Vec<Ulid>>> {
    let tenants = list_tenants(versions)
        .await
        .map_err(|err| anyhow!("failed while listing tenants: {err}"))?;
    let mut result = BTreeMap::new();
    for tenant in tenants {
        if !filter(&tenant) {
            continue;
        }
        let blocks = list_blocks_for_tenant(versions, &tenant)
            .await
            .map_err(|err| anyhow!("failed while listing blocks for tenant {tenant}: {err}"))?;
        result.insert(tenant, blocks);
    }
    Ok(result)
}

async fn list_tenants(versions: &S3Versions) -> Result<Vec<String>> {
    let listing = versions.list_dir_versions("").await?;
    Ok(listing
        .objects
        .into_iter()
        .chain(listing.prefixes)
        .map(|name| name.trim_end_matches('/').to_string())
        .collect())
}

async fn list_blocks_for_tenant(versions: &S3Versions, tenant: &str) -> Result<Vec<Ulid>> {
    let prefix = format!("{tenant}/");
    let listing = versions
        .list_dir_versions(tenant)
        .await
        .map_err(|err| anyhow!("failed while listing for block prefixes: {err}"))?;
    let mut blocks = Vec::new();
    for name in listing.prefixes {
        let name = name.strip_prefix(&prefix).ok_or_else(|| {
            anyhow!("failed while listing for block prefixes: prefix result {name} does not start with {prefix}")
        })?;
        if let Ok(id) = Ulid::from_string(name.trim_end_matches('/')) {
            blocks.push(id);
        }
    }
    Ok(blocks)
}

async fn undelete_blocks(
    bucket: &UndeleteBucket,
    blocks: BTreeMap<String, Vec<Ulid>>,
    allow_version_delete: bool,
    dry_run: bool,
    logger: &crate::log::Logger,
) {
    let mut succeeded = 0usize;
    let mut not_needed = 0usize;
    let mut failed = 0usize;
    for (tenant, block_ids) in blocks {
        let markers = match list_global_markers(&bucket.bucket, &tenant).await {
            Ok(markers) => markers,
            Err(err) => {
                logger.error(
                    "failed to list global markers for tenant, failing all blocks for this tenant",
                    &[("tenant", tenant.clone()), ("err", err.to_string())],
                );
                failed += block_ids.len();
                continue;
            }
        };
        for block_id in block_ids {
            let block_logger = logger.clone();
            match undelete_block(
                bucket,
                &tenant,
                block_id,
                markers.get(&block_id).cloned().unwrap_or_default(),
                allow_version_delete,
                dry_run,
            )
            .await
            {
                Ok(true) => {
                    succeeded += 1;
                    if !dry_run {
                        block_logger.info(
                            "successfully undeleted block",
                            &[("tenant", tenant.clone()), ("block", block_id.to_string())],
                        );
                    }
                }
                Ok(false) => {
                    not_needed += 1;
                    block_logger.info(
                        "block did not need to be undeleted",
                        &[("tenant", tenant.clone()), ("block", block_id.to_string())],
                    );
                }
                Err(err) => {
                    failed += 1;
                    block_logger.error(
                        "failed to undelete block",
                        &[
                            ("tenant", tenant.clone()),
                            ("block", block_id.to_string()),
                            ("err", err.to_string()),
                        ],
                    );
                }
            }
        }
    }
    logger.info(
        "undelete operations summary",
        &[
            ("succeeded", succeeded.to_string()),
            ("notNeeded", not_needed.to_string()),
            ("failed", failed.to_string()),
            ("dryRun", dry_run.to_string()),
        ],
    );
}

async fn undelete_block(
    bucket: &UndeleteBucket,
    tenant: &str,
    block_id: Ulid,
    global_state: GlobalMarkerState,
    allow_version_delete: bool,
    dry_run: bool,
) -> Result<bool> {
    let block_prefix = format!("{tenant}/{block_id}");
    let listed = bucket
        .versions
        .list_versions(&block_prefix)
        .await
        .map_err(|err| anyhow!("failed listing versions: {err}"))?;
    let mut obj_versions: HashMap<String, Vec<Version>> = HashMap::new();
    for version in listed {
        obj_versions
            .entry(version.object_name.clone())
            .or_default()
            .push(version);
    }
    let meta_name = format!("{block_prefix}/{META_FILENAME}");
    let meta_versions = obj_versions.get(&meta_name).cloned().unwrap_or_default();
    let (meta, meta_version) = get_meta(bucket, &meta_name, &meta_versions)
        .await
        .map_err(|err| anyhow!("failed reading the block meta file: {err}"))?;
    let mut restore_infos =
        targets_to_restore(&meta, &obj_versions, &block_prefix, allow_version_delete)
            .map_err(|err| anyhow!("failed getting target versions to restore: {err}"))?;
    if let Some(meta_version) = meta_version {
        restore_infos.push(build_restore(
            &meta_versions,
            meta_version,
            allow_version_delete,
        ));
    }
    for restore_info in &restore_infos {
        restore(Some(bucket), restore_info, dry_run).await?;
    }
    let markers_modified = handle_markers(
        bucket,
        tenant,
        block_id,
        &global_state,
        &obj_versions,
        dry_run,
    )
    .await?;
    Ok(!restore_infos.is_empty() || markers_modified)
}

async fn get_meta(
    bucket: &UndeleteBucket,
    path: &str,
    versions: &[Version],
) -> Result<(BlockMeta, Option<Version>)> {
    let (meta_version, ok) = version_to_restore(versions, None);
    if !ok {
        return Err(anyhow!(
            "the path {path} does not have a restorable meta file"
        ));
    }
    let version_id = meta_version
        .map(|v| v.info.version_id.clone())
        .unwrap_or_default();
    let bytes = bucket
        .versions
        .get(path, &version_id)
        .await
        .map_err(|err| {
            anyhow!("failed to get metadata at {path} with version {version_id}: {err}")
        })?;
    let meta = serde_json::from_slice(&bytes).map_err(|err| {
        anyhow!("failed to decode metadata at {path} with version {version_id}: {err}")
    })?;
    Ok((meta, meta_version.cloned()))
}

async fn handle_markers(
    bucket: &UndeleteBucket,
    tenant: &str,
    block_id: Ulid,
    global_state: &GlobalMarkerState,
    versions: &HashMap<String, Vec<Version>>,
    dry_run: bool,
) -> Result<bool> {
    let deleted = handle_delete_markers(
        Some(bucket),
        tenant,
        block_id,
        global_state,
        versions,
        dry_run,
    )
    .await?;
    let wrote = handle_no_compact_marker(
        Some(bucket),
        tenant,
        block_id,
        global_state,
        versions,
        dry_run,
    )
    .await?;
    Ok(deleted || wrote)
}

#[allow(dead_code)]
fn _keep_time_constructor_used() -> SystemTime {
    unix_time(0, 0)
}

#[cfg(test)]
mod tests {
    use super::super::s3_versions::mock::MockS3;
    use super::*;

    const BLOCK: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

    fn meta_json(index_size: i64) -> Vec<u8> {
        format!(
            r#"{{"ulid":"{BLOCK}","minTime":0,"maxTime":10,"version":1,"thanos":{{"files":[{{"rel_path":"index","size_bytes":{index_size}}},{{"rel_path":"chunks/000001","size_bytes":7}},{{"rel_path":"meta.json"}}]}}}}"#
        )
        .into_bytes()
    }

    /// A block whose meta.json, index and chunk are all hidden behind delete markers.
    fn deleted_block(mock: &MockS3, index_size: i64) {
        mock.put(&format!("t/{BLOCK}/index"), b"12345", 10);
        mock.put(&format!("t/{BLOCK}/chunks/000001"), b"1234567", 10);
        mock.put(&format!("t/{BLOCK}/meta.json"), &meta_json(index_size), 10);
        for name in ["index", "chunks/000001", "meta.json"] {
            mock.put_delete_marker(&format!("t/{BLOCK}/{name}"), 30);
        }
    }

    fn bucket(mock: &MockS3) -> UndeleteBucket {
        UndeleteBucket {
            bucket: BucketClient::new_in_memory("unused"),
            versions: S3Versions::new(&S3VersionsConfig {
                bucket_name: "bkt".to_string(),
                endpoint: mock.endpoint.clone(),
                region: String::new(),
                secure: false,
                access_key_id: "AKIDEXAMPLE".to_string(),
                secret_access_key: "secret".to_string(),
            })
            .unwrap(),
        }
    }

    async fn undelete(mock: &MockS3, allow_version_delete: bool, dry_run: bool) -> Result<bool> {
        undelete_block(
            &bucket(mock),
            "t",
            Ulid::from_string(BLOCK).unwrap(),
            GlobalMarkerState::default(),
            allow_version_delete,
            dry_run,
        )
        .await
    }

    #[tokio::test]
    async fn removes_the_delete_markers_hiding_a_block() {
        let mock = MockS3::start("bkt", 3);
        deleted_block(&mock, 5);
        assert!(mock.current(&format!("t/{BLOCK}/meta.json")).is_none());
        assert!(undelete(&mock, true, false).await.unwrap());
        assert_eq!(
            Some(b"12345".to_vec()),
            mock.current(&format!("t/{BLOCK}/index"))
        );
        assert_eq!(
            Some(b"1234567".to_vec()),
            mock.current(&format!("t/{BLOCK}/chunks/000001"))
        );
        assert_eq!(
            Some(meta_json(5)),
            mock.current(&format!("t/{BLOCK}/meta.json"))
        );
        let mutations = mock.mutations();
        assert_eq!(3, mutations.len(), "{mutations:?}");
        assert!(
            mutations.iter().all(|m| m.starts_with("DELETE ")),
            "{mutations:?}"
        );
        assert!(
            mutations.last().unwrap().contains("meta.json"),
            "meta is restored last: {mutations:?}"
        );
    }

    #[tokio::test]
    async fn restores_versions_by_copy_when_marker_deletion_is_not_allowed() {
        let mock = MockS3::start("bkt", 0);
        deleted_block(&mock, 5);
        assert!(undelete(&mock, false, false).await.unwrap());
        assert_eq!(
            Some(b"12345".to_vec()),
            mock.current(&format!("t/{BLOCK}/index"))
        );
        assert_eq!(
            Some(meta_json(5)),
            mock.current(&format!("t/{BLOCK}/meta.json"))
        );
        let mutations = mock.mutations();
        assert_eq!(3, mutations.len(), "{mutations:?}");
        assert!(
            mutations.iter().all(|m| m.starts_with("PUT ")),
            "{mutations:?}"
        );
        assert!(
            mutations.last().unwrap().contains("meta.json"),
            "{mutations:?}"
        );
    }

    #[tokio::test]
    async fn dry_run_changes_nothing() {
        let mock = MockS3::start("bkt", 0);
        deleted_block(&mock, 5);
        assert!(undelete(&mock, true, true).await.unwrap());
        assert!(mock.mutations().is_empty());
        assert!(mock.current(&format!("t/{BLOCK}/meta.json")).is_none());
    }

    #[tokio::test]
    async fn a_version_with_the_wrong_size_is_not_restorable() {
        let mock = MockS3::start("bkt", 0);
        deleted_block(&mock, 99);
        let err = undelete(&mock, true, false).await.unwrap_err().to_string();
        assert!(err.contains("none were restorable"), "{err}");
        assert!(mock.mutations().is_empty());
    }

    #[tokio::test]
    async fn a_block_without_any_versions_is_an_error() {
        let mock = MockS3::start("bkt", 0);
        let err = undelete(&mock, true, false).await.unwrap_err().to_string();
        assert!(err.contains("restorable meta file"), "{err}");
    }

    #[tokio::test]
    async fn an_intact_block_needs_no_undelete() {
        let mock = MockS3::start("bkt", 0);
        mock.put(&format!("t/{BLOCK}/index"), b"12345", 10);
        mock.put(&format!("t/{BLOCK}/chunks/000001"), b"1234567", 10);
        mock.put(&format!("t/{BLOCK}/meta.json"), &meta_json(5), 10);
        assert!(!undelete(&mock, true, false).await.unwrap());
        assert!(mock.mutations().is_empty());
    }

    fn listing_config(include: &[&str], exclude: &[&str]) -> UndeleteConfig {
        UndeleteConfig {
            blocks_from: "listing".to_string(),
            input_file: String::new(),
            include_tenants: include.iter().map(|t| t.to_string()).collect(),
            exclude_tenants: exclude.iter().map(|t| t.to_string()).collect(),
            allow_version_delete: true,
            dry_run: false,
        }
    }

    #[tokio::test]
    async fn listing_discovers_a_tenant_and_block_that_only_exist_as_delete_marked_versions() {
        let mock = MockS3::start("bkt", 2);
        deleted_block(&mock, 5);
        mock.put("t/not-a-block/file", b"x", 10);
        assert!(mock.current(&format!("t/{BLOCK}/meta.json")).is_none());
        let bucket = bucket(&mock);
        let blocks = get_blocks(&bucket.versions, &listing_config(&[], &[]))
            .await
            .unwrap();
        assert_eq!(
            BTreeMap::from([("t".to_string(), vec![Ulid::from_string(BLOCK).unwrap()])]),
            blocks
        );
        // A non-versioned listing sees nothing of the deleted block.
        assert!(bucket.bucket.iter_dir("").await.unwrap().is_empty());

        undelete_blocks(&bucket, blocks, true, false, &crate::log::Logger::default()).await;
        assert_eq!(
            Some(b"12345".to_vec()),
            mock.current(&format!("t/{BLOCK}/index"))
        );
        assert_eq!(
            Some(b"1234567".to_vec()),
            mock.current(&format!("t/{BLOCK}/chunks/000001"))
        );
        assert_eq!(
            Some(meta_json(5)),
            mock.current(&format!("t/{BLOCK}/meta.json"))
        );
    }

    #[tokio::test]
    async fn listing_restores_oversized_objects_with_multipart_copy() {
        let mock = MockS3::start("bkt", 0);
        deleted_block(&mock, 5);
        let mut bucket = bucket(&mock);
        bucket.versions = bucket.versions.with_max_single_copy_size(4);
        let blocks = get_blocks(&bucket.versions, &listing_config(&[], &[]))
            .await
            .unwrap();
        undelete_blocks(
            &bucket,
            blocks,
            false,
            false,
            &crate::log::Logger::default(),
        )
        .await;
        assert_eq!(
            Some(b"12345".to_vec()),
            mock.current(&format!("t/{BLOCK}/index"))
        );
        assert_eq!(
            Some(b"1234567".to_vec()),
            mock.current(&format!("t/{BLOCK}/chunks/000001"))
        );
        assert_eq!(
            Some(meta_json(5)),
            mock.current(&format!("t/{BLOCK}/meta.json"))
        );
        let log = mock.state.lock().unwrap().log.clone();
        assert!(
            log.iter()
                .any(|line| line.contains("part=2 range=bytes=4-4")),
            "5 byte objects are copied in 4 byte parts: {log:?}"
        );
    }

    #[tokio::test]
    async fn listing_applies_the_tenant_filters() {
        let mock = MockS3::start("bkt", 0);
        deleted_block(&mock, 5);
        mock.put_delete_marker("other/01ARZ3NDEKTSV4RRFFQ69G5FAW/meta.json", 30);
        let bucket = bucket(&mock);
        let tenants = |include: &[&str], exclude: &[&str]| {
            let config = listing_config(include, exclude);
            let versions = &bucket.versions;
            async move {
                get_blocks(versions, &config)
                    .await
                    .unwrap()
                    .into_keys()
                    .collect::<Vec<_>>()
            }
        };
        assert_eq!(vec!["other", "t"], tenants(&[], &[]).await);
        assert_eq!(vec!["t"], tenants(&["t"], &[]).await);
        assert_eq!(vec!["other"], tenants(&[], &["t"]).await);
    }
}
