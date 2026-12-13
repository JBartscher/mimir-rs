//! Ported from github.com/grafana/mimir/pkg/mimirtool/backfill/verify/verify.go.

use crate::backfill::verify::types::{BlockMeta, BlockRef, COMPACTOR_SHARD_ID_EXTERNAL_LABEL};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockShard {
    pub id: String,
    pub index: u64,
    pub count: u64,
}

#[derive(Clone, Debug)]
pub struct ShardedRef {
    pub index: usize,
    pub shard: BlockShard,
}

pub fn parse_block_shard(meta: &BlockMeta) -> BlockShard {
    let value = meta
        .thanos
        .labels
        .get(COMPACTOR_SHARD_ID_EXTERNAL_LABEL)
        .cloned()
        .unwrap_or_default();
    match parse_shard_id_label_value(&value) {
        Some((index, count)) => BlockShard {
            id: value,
            index,
            count,
        },
        None => BlockShard::default(),
    }
}

pub fn parse_shard_id_label_value(value: &str) -> Option<(u64, u64)> {
    let (index, count) = value.split_once("_of_")?;
    if index.is_empty() || count.is_empty() {
        return None;
    }
    let index: u64 = index.parse().ok()?;
    let count: u64 = count.parse().ok()?;
    if count == 0 {
        return None;
    }
    Some((index, count))
}

pub fn new_sharded_refs(blocks: &[BlockRef]) -> Vec<ShardedRef> {
    blocks
        .iter()
        .enumerate()
        .map(|(index, block)| ShardedRef {
            index,
            shard: parse_block_shard(&block.meta),
        })
        .collect()
}

pub fn compare_block_shards(a: &BlockShard, b: &BlockShard) -> std::cmp::Ordering {
    a.count.cmp(&b.count).then(a.index.cmp(&b.index))
}

pub fn shard_label(shard: &BlockShard) -> String {
    if shard.count == 0 {
        "unsharded block".to_string()
    } else {
        format!("block in shard {}", shard.id)
    }
}

#[derive(Clone, Debug, Default)]
pub struct ShardMix {
    pub kind: ShardMixKind,
    pub counts: usize,
    pub min_count: u64,
    pub max_count: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ShardMixKind {
    #[default]
    None,
    Unsharded,
    Counts,
}

impl ShardMix {
    pub fn mixed(&self) -> bool {
        self.kind != ShardMixKind::None
    }

    pub fn message(&self) -> String {
        match self.kind {
            ShardMixKind::Unsharded => "mixes unsharded and sharded blocks".to_string(),
            ShardMixKind::Counts => format!(
                "mixes {} different shard counts between {} and {}",
                self.counts, self.min_count, self.max_count
            ),
            ShardMixKind::None => "does not mix shard counts".to_string(),
        }
    }
}

pub fn classify_shard_mix(refs: &[ShardedRef]) -> ShardMix {
    if refs.is_empty() {
        return ShardMix::default();
    }
    let first = &refs[0].shard;
    let last = &refs[refs.len() - 1].shard;
    if first.count == last.count {
        return ShardMix::default();
    }
    if first.count == 0 {
        return ShardMix {
            kind: ShardMixKind::Unsharded,
            ..Default::default()
        };
    }
    let mut counts = 1;
    for pair in refs.windows(2) {
        if pair[0].shard.count != pair[1].shard.count {
            counts += 1;
        }
    }
    ShardMix {
        kind: ShardMixKind::Counts,
        counts,
        min_count: first.count,
        max_count: last.count,
    }
}
