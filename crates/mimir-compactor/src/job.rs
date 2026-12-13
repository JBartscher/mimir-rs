//! Ported from github.com/grafana/mimir/pkg/compactor/job.go

use std::collections::BTreeMap;
use std::fmt;

use mimir_storage::shipper::BlockMeta;
use ulid::Ulid;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Job {
    user_id: String,
    key: String,
    labels: BTreeMap<String, String>,
    resolution: i64,
    metas_by_min_time: Vec<BlockMeta>,
    use_splitting: bool,
    sharding_key: String,
    split_num_shards: u32,
}

impl Job {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        user_id: impl Into<String>,
        key: impl Into<String>,
        labels: BTreeMap<String, String>,
        resolution: i64,
        use_splitting: bool,
        split_num_shards: u32,
        sharding_key: impl Into<String>,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            key: key.into(),
            labels,
            resolution,
            metas_by_min_time: Vec::new(),
            use_splitting,
            sharding_key: sharding_key.into(),
            split_num_shards,
        }
    }

    pub fn user_id(&self) -> &str {
        &self.user_id
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn append_meta(&mut self, meta: BlockMeta) -> Result<(), String> {
        if self.labels != meta.thanos.labels {
            return Err("block and group labels do not match".to_string());
        }
        if self.resolution != meta.thanos.downsample.resolution {
            return Err("block and group resolution do not match".to_string());
        }

        self.metas_by_min_time.push(meta);
        self.metas_by_min_time.sort_by_key(|m| m.min_time);
        Ok(())
    }

    pub fn ids(&self) -> Vec<Ulid> {
        let mut ids: Vec<Ulid> = self.metas_by_min_time.iter().map(|m| m.ulid).collect();
        ids.sort();
        ids
    }

    pub fn min_time(&self) -> i64 {
        self.metas_by_min_time
            .first()
            .map(|m| m.min_time)
            .unwrap_or(i64::MAX)
    }

    pub fn max_time(&self) -> i64 {
        self.metas_by_min_time
            .iter()
            .map(|m| m.max_time)
            .max()
            .unwrap_or(i64::MIN)
    }

    pub fn min_compaction_level(&self) -> i64 {
        self.metas_by_min_time
            .iter()
            .map(|m| i64::from(m.compaction.level))
            .min()
            .unwrap_or(i64::MAX)
    }

    pub fn metas(&self) -> &[BlockMeta] {
        &self.metas_by_min_time
    }

    pub fn labels(&self) -> &BTreeMap<String, String> {
        &self.labels
    }

    pub fn resolution(&self) -> i64 {
        self.resolution
    }

    pub fn use_splitting(&self) -> bool {
        self.use_splitting
    }

    pub fn splitting_shards(&self) -> u32 {
        self.split_num_shards
    }

    pub fn sharding_key(&self) -> &str {
        &self.sharding_key
    }
}

impl fmt::Display for Job {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (minTime: {} maxTime: {})",
            self.key(),
            self.min_time(),
            self.max_time()
        )
    }
}

pub type JobError = String;
