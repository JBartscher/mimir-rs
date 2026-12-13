//! Ported from github.com/grafana/mimir/pkg/compactor/split_merge_job.go

use std::collections::BTreeMap;
use std::fmt;

use mimir_storage::shipper::BlockMeta;
use mimir_storage::tsdb_blocks::block::validation::COMPACTOR_SHARD_ID_EXTERNAL_LABEL;

pub const COMPACTOR_SHARD_ID_LABEL: &str = COMPACTOR_SHARD_ID_EXTERNAL_LABEL;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CompactionStage {
    Split,
    Merge,
}

impl fmt::Display for CompactionStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Split => f.write_str("split"),
            Self::Merge => f.write_str("merge"),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlocksGroup {
    pub range_start: i64,
    pub range_end: i64,
    pub blocks: Vec<BlockMeta>,
}

impl BlocksGroup {
    pub fn overlaps(&self, other: &BlocksGroup) -> bool {
        self.range_start < other.range_end && other.range_start < self.range_end
    }

    pub fn range_length(&self) -> i64 {
        self.range_end - self.range_start
    }

    pub fn min_time(&self) -> i64 {
        self.blocks.first().map(|b| b.min_time).unwrap_or(i64::MAX)
    }

    pub fn max_time(&self) -> i64 {
        self.blocks
            .iter()
            .map(|b| b.max_time)
            .max()
            .unwrap_or(i64::MIN)
    }

    pub fn max_compaction_level(&self) -> i64 {
        self.blocks
            .iter()
            .map(|b| i64::from(b.compaction.level))
            .max()
            .unwrap_or(i64::MIN)
    }

    pub fn get_non_sharded_blocks(&self) -> Vec<BlockMeta> {
        self.blocks
            .iter()
            .filter(|b| {
                b.thanos
                    .labels
                    .get(COMPACTOR_SHARD_ID_LABEL)
                    .is_none_or(|v| v.is_empty())
            })
            .cloned()
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitMergeJob {
    pub user_id: String,
    pub blocks_group: BlocksGroup,
    pub stage: CompactionStage,
    pub shard_id: String,
}

impl SplitMergeJob {
    pub fn sharding_key(&self) -> String {
        format!(
            "{}-{}-{}-{}-{}",
            self.user_id,
            self.stage,
            self.blocks_group.range_start,
            self.blocks_group.range_end,
            self.shard_id
        )
    }

    pub fn conflicts(&self, other: &SplitMergeJob) -> bool {
        if self.user_id != other.user_id || !self.blocks_group.overlaps(&other.blocks_group) {
            return false;
        }

        if let (Some(mine), Some(theirs)) = (
            self.blocks_group.blocks.first(),
            other.blocks_group.blocks.first(),
        ) {
            if labels_without_shard(&mine.thanos.labels)
                != labels_without_shard(&theirs.thanos.labels)
            {
                return false;
            }
            if mine.thanos.downsample != theirs.thanos.downsample {
                return false;
            }
        }

        if self.stage != other.stage {
            return true;
        }

        self.shard_id == other.shard_id
    }

    pub fn range_start(&self) -> i64 {
        self.blocks_group.range_start
    }

    pub fn range_end(&self) -> i64 {
        self.blocks_group.range_end
    }

    pub fn blocks(&self) -> &[BlockMeta] {
        &self.blocks_group.blocks
    }
}

impl fmt::Display for SplitMergeJob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut blocks: Vec<String> = self
            .blocks_group
            .blocks
            .iter()
            .map(|block| {
                format!(
                    "{} (min time: {}, max time: {})",
                    block.ulid, block.min_time, block.max_time
                )
            })
            .collect();
        blocks.sort();

        write!(
            f,
            "stage: {}, range start: {}, range end: {}, shard: {}, blocks: {}",
            self.stage,
            self.blocks_group.range_start,
            self.blocks_group.range_end,
            self.shard_id,
            blocks.join(",")
        )
    }
}

pub fn labels_without_shard(labels: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    labels
        .iter()
        .filter(|(name, _)| name.as_str() != COMPACTOR_SHARD_ID_LABEL)
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}
