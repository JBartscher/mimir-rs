//! Bucket-index backed blocks finder.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/blocks_finder_bucket_index.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::errors::BUCKET_INDEX_TOO_OLD;
use mimir_storage::tsdb_blocks::bucketindex::{
    Block, Blocks, BucketIndexError, Loader, LoaderConfig, Metadata,
};
use mimir_storage::BucketClient;
use thiserror::Error;

pub const ERR_BUCKET_INDEX_BLOCKS_FINDER_NOT_RUNNING: &str =
    "bucket index blocks finder is not running";
pub const ERR_INVALID_BLOCKS_RANGE: &str = "invalid blocks time range";

#[derive(Clone, Debug)]
pub struct BucketIndexBlocksFinderConfig {
    pub index_loader: LoaderConfig,
    pub max_stale_period: Duration,
    pub ignore_deletion_marks_delay: Duration,
}

impl Default for BucketIndexBlocksFinderConfig {
    fn default() -> Self {
        Self {
            index_loader: LoaderConfig::default(),
            max_stale_period: Duration::from_secs(60 * 60),
            ignore_deletion_marks_delay: Duration::from_secs(60 * 60),
        }
    }
}

#[derive(Debug, Error)]
pub enum BlocksFinderError {
    #[error("{0}")]
    NotRunning(&'static str),
    #[error("{0}")]
    InvalidRange(&'static str),
    #[error("{0}")]
    TooOld(String),
    #[error(transparent)]
    BucketIndex(#[from] BucketIndexError),
}

impl BlocksFinderError {
    pub fn is_index_corrupted(&self) -> bool {
        matches!(self, Self::BucketIndex(err) if err.is_index_corrupted())
    }

    pub fn is_index_not_found(&self) -> bool {
        matches!(self, Self::BucketIndex(err) if err.is_index_not_found())
    }
}

/// Finds blocks in the bucket by looking up the tenant bucket index.
pub struct BucketIndexBlocksFinder {
    pub cfg: BucketIndexBlocksFinderConfig,
    loader: Arc<Loader>,
    running: AtomicBool,
}

struct BucketIndexLabeledCollector {
    child: prometheus::Registry,
    labels: Vec<(String, String)>,
    descs: Vec<prometheus::core::Desc>,
}

impl BucketIndexLabeledCollector {
    fn new(child: prometheus::Registry, labels: Vec<(String, String)>) -> Self {
        let const_labels: HashMap<String, String> = labels.iter().cloned().collect();
        let mut descs = Vec::new();
        for family in child.gather() {
            let existing: Vec<String> = family
                .get_metric()
                .first()
                .map(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .map(|label| label.get_name().to_string())
                        .collect()
                })
                .unwrap_or_default();
            let variable: Vec<String> = existing
                .into_iter()
                .filter(|name| !const_labels.contains_key(name))
                .collect();
            if let Ok(desc) = prometheus::core::Desc::new(
                family.get_name().to_string(),
                family.get_help().to_string(),
                variable,
                const_labels.clone(),
            ) {
                descs.push(desc);
            }
        }
        Self {
            child,
            labels,
            descs,
        }
    }
}

impl prometheus::core::Collector for BucketIndexLabeledCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let mut families = self.child.gather();
        for family in &mut families {
            for metric in family.mut_metric() {
                let existing: Vec<String> = metric
                    .get_label()
                    .iter()
                    .map(|label| label.get_name().to_string())
                    .collect();
                for (name, value) in &self.labels {
                    if existing.iter().any(|existing| existing == name) {
                        continue;
                    }
                    let mut pair = prometheus::proto::LabelPair::default();
                    pair.set_name(name.clone());
                    pair.set_value(value.clone());
                    metric.mut_label().push(pair);
                }
                metric
                    .mut_label()
                    .sort_by(|a, b| a.get_name().cmp(b.get_name()));
            }
        }
        families
    }
}

impl BucketIndexBlocksFinder {
    pub fn new(
        cfg: BucketIndexBlocksFinderConfig,
        bucket: BucketClient,
        _logger: Option<Arc<dyn mimir_common::logging::Logger>>,
        registry: Option<&prometheus::Registry>,
    ) -> Result<Self, BucketIndexError> {
        let bucket_label = bucket.name().to_string();
        Self::new_with_component(cfg, bucket, &bucket_label, "querier", _logger, registry)
    }

    pub fn new_with_component(
        cfg: BucketIndexBlocksFinderConfig,
        bucket: BucketClient,
        bucket_label: &str,
        component: &str,
        _logger: Option<Arc<dyn mimir_common::logging::Logger>>,
        registry: Option<&prometheus::Registry>,
    ) -> Result<Self, BucketIndexError> {
        let loader = if let Some(parent) = registry {
            let child = prometheus::Registry::new();
            let loader = Loader::for_bucket(cfg.index_loader, &bucket, Some(&child))?;
            let collector = BucketIndexLabeledCollector::new(
                child,
                vec![
                    ("bucket".to_string(), bucket_label.to_string()),
                    ("component".to_string(), component.to_string()),
                ],
            );
            parent
                .register(Box::new(collector))
                .map_err(|err| BucketIndexError::Metrics(err.to_string()))?;
            loader
        } else {
            Loader::for_bucket(cfg.index_loader, &bucket, None)?
        };
        Ok(Self {
            loader: Arc::new(loader),
            cfg,
            running: AtomicBool::new(false),
        })
    }

    pub fn state(&self) -> &'static str {
        if self.running.load(Ordering::SeqCst) {
            "Running"
        } else {
            "New"
        }
    }

    pub fn start(&self) {
        if self.running.swap(true, Ordering::SeqCst) {
            return;
        }
        self.loader.start();
    }

    pub async fn stop(&self) {
        if !self.running.swap(false, Ordering::SeqCst) {
            return;
        }
        self.loader.stop().await;
    }

    pub fn loader(&self) -> &Loader {
        &self.loader
    }

    pub async fn get_blocks(
        &self,
        user_id: &str,
        min_t: i64,
        max_t: i64,
    ) -> Result<(Blocks, Option<Metadata>), BlocksFinderError> {
        if !self.running.load(Ordering::SeqCst) {
            return Err(BlocksFinderError::NotRunning(
                ERR_BUCKET_INDEX_BLOCKS_FINDER_NOT_RUNNING,
            ));
        }
        if max_t < min_t {
            return Err(BlocksFinderError::InvalidRange(ERR_INVALID_BLOCKS_RANGE));
        }

        let idx = match self.loader.get_index(user_id).await {
            Ok(idx) => idx,
            Err(err) if err.is_index_not_found() => return Ok((Blocks::default(), None)),
            Err(err) => return Err(err.into()),
        };

        let updated_at = unix_time(idx.get_updated_at());
        if SystemTime::now()
            .duration_since(updated_at)
            .map(|elapsed| elapsed > self.cfg.max_stale_period)
            .unwrap_or(false)
        {
            return Err(BlocksFinderError::TooOld(new_bucket_index_too_old_error(
                idx.get_updated_at(),
                self.cfg.max_stale_period,
            )));
        }

        let mut matching_blocks: HashMap<ulid::Ulid, Block> = HashMap::new();
        for block in idx.blocks.iter() {
            if block.within(min_t, max_t) {
                matching_blocks.insert(block.id, block.clone());
            }
        }

        let now = SystemTime::now();
        for mark in idx.block_deletion_marks.iter() {
            let marked_at = unix_time(mark.get_deletion_time());
            if now
                .duration_since(marked_at)
                .map(|elapsed| elapsed > self.cfg.ignore_deletion_marks_delay)
                .unwrap_or(false)
            {
                matching_blocks.remove(&mark.id);
            }
        }

        let mut blocks = Blocks::default();
        blocks.0.reserve(matching_blocks.len());
        for (_, block) in matching_blocks {
            blocks.0.push(block);
        }
        Ok((blocks, Some(idx.metadata())))
    }
}

fn unix_time(secs: i64) -> SystemTime {
    if secs >= 0 {
        UNIX_EPOCH + Duration::from_secs(secs as u64)
    } else {
        UNIX_EPOCH - Duration::from_secs(secs.unsigned_abs())
    }
}

pub fn new_bucket_index_too_old_error(updated_at: i64, max_stale_period: Duration) -> String {
    let updated_at = mimir_common::logging::format_rfc3339_nano_utc(unix_time(updated_at));
    let max_stale_period = mimir_config::format_go_duration(
        i64::try_from(max_stale_period.as_nanos()).unwrap_or(i64::MAX),
    );
    BUCKET_INDEX_TOO_OLD.message(&format!(
        "the bucket index is too old. It was last updated at {updated_at}, which exceeds the maximum allowed staleness period of {max_stale_period}"
    ))
}
