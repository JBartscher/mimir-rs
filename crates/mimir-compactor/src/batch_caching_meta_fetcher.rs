//! Batch caching meta fetcher.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/batch_caching_meta_fetcher.go

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{stream, StreamExt};
use prometheus::GaugeVec;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use mimir_storage::bucket::{BucketClient, BucketError};
use mimir_storage::shipper::{BlockMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::block::fetcher::{
    FetcherMetrics, MetaFetcherError, MetadataFilter, CORRUPTED_META, FAILED_META, LOADED_META,
    MARKED_FOR_DELETION_META, MARKED_FOR_NO_COMPACTION_META, NO_META,
};
use mimir_storage::tsdb_blocks::block::markers::{
    is_deletion_mark_filename, is_no_compact_mark_filename, MARKERS_PATHNAME,
};
use mimir_storage::tsdb_blocks::bucketcache::{content_key, CacheHandle};

/// Minimal bucket surface needed by the batch meta fetcher.
#[async_trait]
pub trait MetaFetcherBucket: Send + Sync {
    async fn get(&self, name: &str) -> Result<Bytes, BucketError>;
    async fn iter(&self, dir: &str) -> Result<Vec<String>, BucketError>;
}

#[async_trait]
impl MetaFetcherBucket for BucketClient {
    async fn get(&self, name: &str) -> Result<Bytes, BucketError> {
        self.download(name).await
    }

    async fn iter(&self, dir: &str) -> Result<Vec<String>, BucketError> {
        self.iter_dir(dir).await
    }
}

#[async_trait]
impl<T: MetaFetcherBucket + ?Sized> MetaFetcherBucket for Arc<T> {
    async fn get(&self, name: &str) -> Result<Bytes, BucketError> {
        (**self).get(name).await
    }

    async fn iter(&self, dir: &str) -> Result<Vec<String>, BucketError> {
        (**self).iter(dir).await
    }
}

#[derive(Debug, Error)]
pub enum BatchCachingMetaFetcherError {
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error("block metadata not found in bucket for {id}: {source}")]
    MetaNotFound { id: Ulid, source: MetaFetcherError },
    #[error("corrupted block metadata for {id}: {source}")]
    MetaCorrupted { id: Ulid, source: MetaFetcherError },
    #[error("failed to get block metadata from bucket for {id}: {source}")]
    Get { id: Ulid, source: BucketError },
    #[error("filter metas: {0}")]
    Filter(#[from] MetaFetcherError),
    #[error("metrics: {0}")]
    Metrics(#[from] prometheus::Error),
}

impl BatchCachingMetaFetcherError {
    pub fn is_meta_not_found(&self) -> bool {
        matches!(self, Self::MetaNotFound { .. })
    }

    pub fn is_meta_corrupted(&self) -> bool {
        matches!(self, Self::MetaCorrupted { .. })
    }
}

pub type BatchCachingMetaFetcherResult<T> = Result<T, BatchCachingMetaFetcherError>;

#[derive(Debug, Default)]
struct FetchStats {
    total_loads: usize,
    cached_loads: AtomicUsize,
    no_meta: AtomicU64,
    corrupted: AtomicU64,
    failed: AtomicU64,
}

impl FetchStats {
    fn update_metrics(&self, metrics: &FetcherMetrics) {
        metrics.loads.inc_by(self.total_loads as f64);
        metrics
            .cached_loads
            .inc_by(self.cached_loads.load(Ordering::Relaxed) as f64);
        metrics
            .synced
            .with_label_values(&[NO_META])
            .set(self.no_meta.load(Ordering::Relaxed) as f64);
        metrics
            .synced
            .with_label_values(&[CORRUPTED_META])
            .set(self.corrupted.load(Ordering::Relaxed) as f64);
        metrics
            .synced
            .with_label_values(&[FAILED_META])
            .set(self.failed.load(Ordering::Relaxed) as f64);
    }
}

struct InnerFetchOutcome {
    metas: HashMap<Ulid, BlockMeta>,
    stats: Arc<FetchStats>,
    result: BatchCachingMetaFetcherResult<()>,
}

/// Fetches block metadata from a batch GetMulti cache with fallback to object storage.
pub struct BatchCachingMetaFetcher {
    bucket: Arc<dyn MetaFetcherBucket>,
    cache: Option<CacheHandle>,
    tenant: String,
    concurrency: usize,
    content_ttl: Duration,
    cache_bucket_id: String,
}

impl BatchCachingMetaFetcher {
    pub fn new<B: MetaFetcherBucket + 'static>(
        user_bucket: B,
        cache: Option<CacheHandle>,
        tenant: impl Into<String>,
        concurrency: usize,
        content_ttl: Duration,
        cache_bucket_id: impl Into<String>,
    ) -> Self {
        Self {
            bucket: Arc::new(user_bucket),
            cache,
            tenant: tenant.into(),
            concurrency,
            content_ttl,
            cache_bucket_id: cache_bucket_id.into(),
        }
    }

    pub fn meta_cache_key(&self, block_id: Ulid) -> String {
        let name = if self.tenant.is_empty() {
            format!("{block_id}/{META_FILENAME}")
        } else {
            format!(
                "{}/{block_id}/{META_FILENAME}",
                self.tenant.trim_matches('/')
            )
        };
        content_key(&self.cache_bucket_id, &name)
    }

    fn meta_object_name(&self, block_id: Ulid) -> String {
        format!("{block_id}/{META_FILENAME}")
    }

    pub async fn fetch_compactable_metas_from_listing(
        &self,
        max_lookback: Duration,
        filters: &[Arc<dyn MetadataFilter>],
        metrics: &FetcherMetrics,
    ) -> BatchCachingMetaFetcherResult<HashMap<Ulid, BlockMeta>> {
        let start = Instant::now();
        metrics.syncs.inc();
        let result = self
            .fetch_compactable_metas_from_listing_inner(max_lookback, filters, metrics)
            .await;
        metrics.sync_duration.observe(start.elapsed().as_secs_f64());
        if result.is_err() {
            metrics.sync_failures.inc();
        }
        result
    }

    async fn fetch_compactable_metas_from_listing_inner(
        &self,
        max_lookback: Duration,
        filters: &[Arc<dyn MetadataFilter>],
        metrics: &FetcherMetrics,
    ) -> BatchCachingMetaFetcherResult<HashMap<Ulid, BlockMeta>> {
        let (block_ids, no_compact) = self.discover_blocks(max_lookback, &metrics.synced).await?;
        let outcome = self
            .inner_fetch_metas(&block_ids, false, true, &metrics.synced, filters)
            .await;
        outcome.stats.update_metrics(metrics);
        outcome.result?;

        let mut metas = outcome.metas;
        let before = metas.len();
        for id in &no_compact {
            metas.remove(id);
        }
        metrics
            .synced
            .with_label_values(&[MARKED_FOR_NO_COMPACTION_META])
            .set((before - metas.len()) as f64);
        metrics
            .synced
            .with_label_values(&[LOADED_META])
            .set(metas.len() as f64);
        Ok(metas)
    }

    pub async fn fetch_metas_from_ids(
        &self,
        block_ids: &[Ulid],
        filters: &[Arc<dyn MetadataFilter>],
    ) -> BatchCachingMetaFetcherResult<HashMap<Ulid, BlockMeta>> {
        let noop_metrics = FetcherMetrics::new(None)?;
        let outcome = self
            .inner_fetch_metas(block_ids, true, false, &noop_metrics.synced, filters)
            .await;
        outcome.result?;
        Ok(outcome.metas)
    }

    async fn inner_fetch_metas(
        &self,
        block_ids: &[Ulid],
        fail_on_not_found_or_corrupt: bool,
        cache_content: bool,
        synced: &GaugeVec,
        filters: &[Arc<dyn MetadataFilter>],
    ) -> InnerFetchOutcome {
        let stats = Arc::new(FetchStats {
            total_loads: block_ids.len(),
            ..FetchStats::default()
        });
        if block_ids.is_empty() {
            return InnerFetchOutcome {
                metas: HashMap::new(),
                stats,
                result: Ok(()),
            };
        }

        let (mut metas, misses) = self.fetch_from_cache(block_ids);
        stats.cached_loads.store(metas.len(), Ordering::Relaxed);
        let stats_for_fetch = Arc::clone(&stats);
        if misses.is_empty() {
            let result = self.run_filters(&mut metas, synced, filters).await;
            return InnerFetchOutcome {
                metas,
                stats,
                result,
            };
        }

        let concurrency = self.concurrency.max(1);
        let fetched: Vec<_> = stream::iter(misses)
            .map(|(id, cache_key)| {
                let stats = Arc::clone(&stats_for_fetch);
                async move {
                    self.fetch_one(id, cache_key, fail_on_not_found_or_corrupt, &stats)
                        .await
                }
            })
            .buffer_unordered(concurrency)
            .collect()
            .await;

        let mut first_error = None;
        for outcome in fetched {
            match outcome {
                Ok(Some((id, cache_key, meta, data))) => {
                    if cache_content {
                        if let Some(cache) = &self.cache {
                            cache.set_async(cache_key, data.to_vec(), self.content_ttl);
                        }
                    }
                    metas.insert(id, meta);
                }
                Ok(None) => {}
                Err(err) => {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
            }
        }
        if let Some(err) = first_error {
            return InnerFetchOutcome {
                metas,
                stats,
                result: Err(err),
            };
        }

        let result = self.run_filters(&mut metas, synced, filters).await;
        InnerFetchOutcome {
            metas,
            stats,
            result,
        }
    }

    async fn fetch_one(
        &self,
        id: Ulid,
        cache_key: String,
        fail_on_not_found_or_corrupt: bool,
        stats: &FetchStats,
    ) -> BatchCachingMetaFetcherResult<Option<(Ulid, String, BlockMeta, Bytes)>> {
        let data = match self.bucket.get(&self.meta_object_name(id)).await {
            Ok(data) => data,
            Err(err) if err.is_not_found() => {
                stats.no_meta.fetch_add(1, Ordering::Relaxed);
                if fail_on_not_found_or_corrupt {
                    return Err(BatchCachingMetaFetcherError::MetaNotFound {
                        id,
                        source: MetaFetcherError::MetaNotFound,
                    });
                }
                return Ok(None);
            }
            Err(err) => {
                stats.failed.fetch_add(1, Ordering::Relaxed);
                return Err(BatchCachingMetaFetcherError::Get { id, source: err });
            }
        };

        let meta: BlockMeta = match serde_json::from_slice(&data) {
            Ok(meta) => meta,
            Err(err) => {
                stats.corrupted.fetch_add(1, Ordering::Relaxed);
                if fail_on_not_found_or_corrupt {
                    return Err(BatchCachingMetaFetcherError::MetaCorrupted {
                        id,
                        source: MetaFetcherError::Json(err),
                    });
                }
                warn!(block = %id, %err, "corrupted block meta, skipping");
                return Ok(None);
            }
        };
        Ok(Some((id, cache_key, meta, data)))
    }

    async fn run_filters(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &GaugeVec,
        filters: &[Arc<dyn MetadataFilter>],
    ) -> BatchCachingMetaFetcherResult<()> {
        for filter in filters {
            filter
                .filter(metas, synced)
                .await
                .map_err(BatchCachingMetaFetcherError::Filter)?;
        }
        Ok(())
    }

    fn fetch_from_cache(
        &self,
        block_ids: &[Ulid],
    ) -> (HashMap<Ulid, BlockMeta>, Vec<(Ulid, String)>) {
        let mut metas = HashMap::new();
        let Some(cache) = &self.cache else {
            return (
                metas,
                block_ids.iter().map(|id| (*id, String::new())).collect(),
            );
        };

        let keys: Vec<String> = block_ids
            .iter()
            .map(|id| self.meta_cache_key(*id))
            .collect();
        let hits = cache.get_multi(&keys);
        let mut misses = Vec::new();
        for (id, key) in block_ids.iter().zip(keys) {
            let Some(data) = hits.get(&key) else {
                misses.push((*id, key));
                continue;
            };
            let meta: BlockMeta = match serde_json::from_slice(data) {
                Ok(meta) => meta,
                Err(err) => {
                    warn!(block = %id, %err, "corrupted cache entry for block meta, will fetch from storage");
                    misses.push((*id, key));
                    continue;
                }
            };
            if meta.ulid != *id {
                warn!(block = %id, "ULID mismatch on cached metadata entry, skipping");
                misses.push((*id, key));
                continue;
            }
            metas.insert(*id, meta);
        }
        (metas, misses)
    }

    async fn discover_blocks(
        &self,
        max_lookback: Duration,
        synced: &GaugeVec,
    ) -> BatchCachingMetaFetcherResult<(Vec<Ulid>, HashSet<Ulid>)> {
        let min_allowed_block_id = if max_lookback.is_zero() {
            None
        } else {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .saturating_sub(max_lookback.as_millis());
            Some(Ulid::from_parts(now_ms.min(u64::MAX as u128) as u64, 0))
        };

        let (block_entries, marker_entries) = futures::future::join(
            self.bucket.iter(""),
            self.bucket.iter(&format!("{MARKERS_PATHNAME}/")),
        )
        .await;

        let mut lookback_excluded = 0.0;
        let mut block_ids = Vec::new();
        for name in block_entries? {
            let name = name.trim_end_matches('/');
            let top_level = name.split('/').next().unwrap_or(name);
            let Ok(id) = Ulid::from_string(top_level) else {
                continue;
            };
            if let Some(min) = min_allowed_block_id {
                if id < min {
                    lookback_excluded += 1.0;
                    continue;
                }
            }
            block_ids.push(id);
        }

        let mut deletion_marks = HashSet::new();
        let mut no_compact_marks = HashSet::new();
        for name in marker_entries.map_err(BatchCachingMetaFetcherError::Bucket)? {
            let base = name.rsplit('/').next().unwrap_or(&name);
            let (id, is_deletion) = is_deletion_mark_filename(base);
            if is_deletion {
                deletion_marks.insert(id);
                continue;
            }
            let (id, is_no_compact) = is_no_compact_mark_filename(base);
            if is_no_compact {
                no_compact_marks.insert(id);
            }
        }

        let before = block_ids.len();
        block_ids.retain(|id| !deletion_marks.contains(id));
        synced
            .with_label_values(&[MARKED_FOR_DELETION_META])
            .set((before - block_ids.len()) as f64);
        synced
            .with_label_values(&[
                mimir_storage::tsdb_blocks::block::fetcher::LOOKBACK_EXCLUDED_META,
            ])
            .set(lookback_excluded);

        Ok((block_ids, no_compact_marks))
    }
}
