//! Block marker writes and block deletion through the global markers bucket.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/block/global_markers_bucket_client.go
//! - github.com/grafana/mimir/pkg/storage/tsdb/block/block.go (MarkForDeletion, MarkForNoCompact, Delete)
//!
//! Go wraps the compactor bucket with `block.BucketWithGlobalMarkers` (pkg/compactor/compactor.go),
//! so every block-local marker written or deleted by the compactor and the blocks cleaner is
//! mirrored under `markers/`. The Rust `BucketClient` is a concrete type, so the compactor routes
//! its marker operations through these helpers instead.

use bytes::Bytes;
use mimir_storage::shipper::{
    DeletionMark, NoCompactMark, NoCompactReason, ShipperError, DELETION_MARK_FILENAME,
    DELETION_MARK_VERSION_1, META_FILENAME, NO_COMPACT_MARK_FILENAME, NO_COMPACT_MARK_VERSION_1,
};
use mimir_storage::tsdb_blocks::block::markers::GlobalMarkersBucket;
use mimir_storage::{BucketClient, BucketError};
use prometheus::Counter;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{debug, info, warn};
use ulid::Ulid;

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Go `block.MarkForDeletion` on a `BucketWithGlobalMarkers` bucket.
pub async fn mark_for_deletion(
    bucket: &BucketClient,
    id: Ulid,
    details: &str,
    marked_for_deletion: Option<&Counter>,
) -> Result<(), ShipperError> {
    let bkt = GlobalMarkersBucket::new(bucket.clone());
    let deletion_mark_file = format!("{id}/{DELETION_MARK_FILENAME}");
    if bkt.exists(&deletion_mark_file).await? {
        warn!(block = %id, file = %deletion_mark_file, "requested to mark for deletion, but file already exists; this should not happen; investigate");
        return Ok(());
    }
    let mark = DeletionMark {
        id,
        version: DELETION_MARK_VERSION_1,
        details: details.to_string(),
        deletion_time: now_unix_secs(),
    };
    let encoded = serde_json::to_vec(&mark)?;
    bkt.upload(&deletion_mark_file, &encoded).await?;
    if let Some(c) = marked_for_deletion {
        c.inc();
    }
    info!(block = %id, "block has been marked for deletion");
    Ok(())
}

/// Go `block.MarkForNoCompact` on a `BucketWithGlobalMarkers` bucket.
pub async fn mark_for_no_compact(
    bucket: &BucketClient,
    id: Ulid,
    reason: NoCompactReason,
    details: &str,
    marked_for_no_compact: &[&Counter],
) -> Result<(), ShipperError> {
    let bkt = GlobalMarkersBucket::new(bucket.clone());
    let marker_file = format!("{id}/{NO_COMPACT_MARK_FILENAME}");
    if bkt.exists(&marker_file).await? {
        warn!(block = %id, file = %marker_file, "requested to mark for no compaction, but file already exists");
        return Ok(());
    }
    let mark = NoCompactMark {
        id,
        version: NO_COMPACT_MARK_VERSION_1,
        details: details.to_string(),
        no_compact_time: now_unix_secs(),
        reason,
    };
    let encoded = serde_json::to_vec(&mark)?;
    bkt.upload(&marker_file, &encoded).await?;
    for c in marked_for_no_compact {
        c.inc();
    }
    info!(block = %id, "block has been marked for no compaction");
    Ok(())
}

/// Go `block.Delete` on a `BucketWithGlobalMarkers` bucket: deletes meta.json first, then every
/// other block object (mirroring block-local marker deletes to `markers/`), and the deletion mark
/// last, only when both copies of it exist.
pub async fn delete_block(bucket: &BucketClient, id: Ulid) -> Result<(), BucketError> {
    let bkt = GlobalMarkersBucket::new(bucket.clone());
    let meta_file = format!("{id}/{META_FILENAME}");
    let deletion_mark_file = format!("{id}/{DELETION_MARK_FILENAME}");

    if bkt.exists(&meta_file).await? {
        bkt.delete(&meta_file).await?;
        debug!(file = %meta_file, bucket = bucket.name(), "deleted file");
    }

    for name in bkt.list_all(&id.to_string()).await? {
        if name.ends_with('/') || name == meta_file || name == deletion_mark_file {
            continue;
        }
        bkt.delete(&name).await?;
        debug!(file = %name, bucket = bucket.name(), "deleted file");
    }

    if bkt.exists(&deletion_mark_file).await? {
        bkt.delete(&deletion_mark_file).await?;
        debug!(file = %deletion_mark_file, bucket = bucket.name(), "deleted file");
    }
    Ok(())
}

/// Go `globalMarkersBucket.Upload` for callers holding raw marker bytes.
pub async fn upload(bucket: &BucketClient, name: &str, data: Bytes) -> Result<(), BucketError> {
    GlobalMarkersBucket::new(bucket.clone())
        .upload(name, &data)
        .await
}
