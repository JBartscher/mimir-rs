//! Ported from github.com/grafana/mimir/pkg/storegateway/metadata_fetcher_filters.go

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_storage::tsdb_blocks::block::fetcher::{
    IgnoreDeletionMarkFilter as UpstreamIgnoreDeletionMarkFilter, MetaFetcherError,
    MetadataFilter as UpstreamMetadataFilter, MARKED_FOR_DELETION_META,
};
use mimir_storage::tsdb_blocks::bucketindex::Index;
use mimir_storage::{BlockMeta, DeletionMark};
use prometheus::GaugeVec;
use ulid::Ulid;

pub const MIN_TIME_EXCLUDED_META: &str = "min-time-excluded";

/// MetadataFilter matching Thanos' MetadataFilter signature used by the metadata fetcher.
#[async_trait]
pub trait MetadataFilter: Send + Sync {
    fn as_any(&self) -> &dyn std::any::Any;
    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError>;

    async fn filter_with_bucket_index(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        _idx: &Index,
        synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        self.filter(metas, synced).await
    }
}

/// Like Thanos' IgnoreDeletionMarkFilter, but can also be used when the bucket index is available.
pub struct IgnoreDeletionMarkFilter {
    upstream: UpstreamIgnoreDeletionMarkFilter,
    delay: Duration,
    deletion_mark_map: parking_lot::Mutex<Option<HashMap<Ulid, DeletionMark>>>,
}

impl IgnoreDeletionMarkFilter {
    pub fn new(bucket: mimir_storage::BucketClient, delay: Duration, concurrency: usize) -> Self {
        Self {
            upstream: UpstreamIgnoreDeletionMarkFilter::new(bucket, delay, concurrency),
            delay,
            deletion_mark_map: parking_lot::Mutex::new(None),
        }
    }

    pub fn deletion_mark_blocks(&self) -> HashMap<Ulid, DeletionMark> {
        if let Some(marks) = self.deletion_mark_map.lock().as_ref() {
            return marks.clone();
        }
        self.upstream.deletion_mark_blocks()
    }

    pub async fn filter_with_bucket_index(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        idx: &Index,
        synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        let mut marks: HashMap<Ulid, DeletionMark> =
            HashMap::with_capacity(idx.block_deletion_marks.len());
        for mark in idx.block_deletion_marks.iter() {
            marks.insert(mark.id, mark.thanos_deletion_mark());
        }
        *self.deletion_mark_map.lock() = Some(marks.clone());

        let now = SystemTime::now();
        for mark in marks.values() {
            if !metas.contains_key(&mark.id) {
                continue;
            }
            let deletion_time = if mark.deletion_time >= 0 {
                UNIX_EPOCH + Duration::from_secs(mark.deletion_time as u64)
            } else {
                UNIX_EPOCH - Duration::from_secs(mark.deletion_time.unsigned_abs())
            };
            let age = now.duration_since(deletion_time).unwrap_or(Duration::ZERO);
            if age > self.delay {
                synced.with_label_values(&[MARKED_FOR_DELETION_META]).inc();
                metas.remove(&mark.id);
            }
        }
        Ok(())
    }
}

#[async_trait]
impl MetadataFilter for IgnoreDeletionMarkFilter {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        UpstreamMetadataFilter::filter(&self.upstream, metas, synced).await
    }

    async fn filter_with_bucket_index(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        idx: &Index,
        synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        IgnoreDeletionMarkFilter::filter_with_bucket_index(self, metas, idx, synced).await
    }
}

/// Filters out blocks that contain the most recent data (based on block MinTime).
pub struct MinTimeMetaFilter {
    limit: Duration,
}

impl MinTimeMetaFilter {
    pub fn new(limit: Duration) -> Self {
        Self { limit }
    }
}

#[async_trait]
impl MetadataFilter for MinTimeMetaFilter {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &GaugeVec,
    ) -> Result<(), MetaFetcherError> {
        if self.limit.is_zero() {
            return Ok(());
        }

        let limit_ms = SystemTime::now()
            .checked_sub(self.limit)
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or(i64::MIN);

        let ids: Vec<Ulid> = metas
            .values()
            .filter(|m| m.min_time >= limit_ms)
            .map(|m| m.ulid)
            .collect();
        for id in ids {
            synced.with_label_values(&[MIN_TIME_EXCLUDED_META]).inc();
            metas.remove(&id);
        }
        Ok(())
    }
}
