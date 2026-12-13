//! Ported from github.com/grafana/mimir/pkg/compactor/split_merge_planner.go

use mimir_storage::shipper::BlockMeta;

use crate::split_merge_grouper::get_range_start;

#[derive(Clone, Debug)]
pub struct SplitAndMergePlanner {
    ranges: Vec<i64>,
}

impl SplitAndMergePlanner {
    pub fn new(ranges: Vec<i64>) -> Self {
        Self { ranges }
    }

    pub fn ranges(&self) -> &[i64] {
        &self.ranges
    }

    pub fn plan(&self, metas_by_min_time: &[BlockMeta]) -> Result<Vec<BlockMeta>, String> {
        if metas_by_min_time.is_empty() {
            return Ok(Vec::new());
        }

        let Some(&largest_range) = self.ranges.last() else {
            return Err("no compaction ranges configured".to_string());
        };
        let range_start = get_range_start(metas_by_min_time[0].min_time, largest_range);
        let range_end = range_start + largest_range;

        for block in metas_by_min_time {
            if block.min_time < range_start || block.max_time > range_end {
                return Err(format!(
                    "block {} with time range {}:{} is outside the largest expected range {}:{}",
                    block.ulid, block.min_time, block.max_time, range_start, range_end
                ));
            }
        }

        Ok(metas_by_min_time.to_vec())
    }
}
