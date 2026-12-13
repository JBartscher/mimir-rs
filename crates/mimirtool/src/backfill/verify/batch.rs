//! Ported from github.com/grafana/mimir/pkg/mimirtool/backfill/verify/duplicateday.go
//! and overlappingblock.go.

use crate::backfill::verify::report::Report;
use crate::backfill::verify::shard::{
    classify_shard_mix, compare_block_shards, new_sharded_refs, shard_label, ShardedRef,
};
use crate::backfill::verify::types::BlockRef;
use crate::backfill::verify::verifiers::{
    format_day, utc_day_of, DuplicateDayVerifier, OverlappingBlockVerifier,
};

pub trait BatchVerifier: Send + Sync {
    fn name(&self) -> String;
    fn verify(&self, blocks: &[BlockRef], report: &mut Report) -> Result<(), String>;
}

impl DuplicateDayVerifier {
    pub fn verify_batch(&self, blocks: &[BlockRef], report: &mut Report) -> Result<(), String> {
        if blocks.len() < 2 {
            return Ok(());
        }
        let mut refs = new_sharded_refs(blocks);
        refs.sort_by(|a, b| {
            utc_day_of(blocks[a.index].meta.min_time)
                .cmp(&utc_day_of(blocks[b.index].meta.min_time))
                .then(compare_block_shards(&a.shard, &b.shard))
                .then(blocks[a.index].meta.ulid.cmp(&blocks[b.index].meta.ulid))
        });
        let mut flagged = 0;
        let mut flagged_days = 0;
        let mut start = 0;
        while start < refs.len() {
            let day = utc_day_of(blocks[refs[start].index].meta.min_time);
            let mut end = start + 1;
            while end < refs.len() && utc_day_of(blocks[refs[end].index].meta.min_time) == day {
                end += 1;
            }
            let group = &mut refs[start..end];
            start = end;
            if group.len() < 2 {
                continue;
            }
            let mix = classify_shard_mix(group);
            let mut count = 0;
            if mix.mixed() {
                for item in group.iter() {
                    let block = &blocks[item.index];
                    report.add(
                        &block.meta.ulid,
                        "duplicate-day",
                        &block.dir,
                        &item.shard.id,
                        format!(
                            "{} covers UTC day {}, which {}",
                            shard_label(&item.shard),
                            format_day(day),
                            mix.message()
                        ),
                    );
                }
                count = group.len();
            } else {
                group.sort_by(|a, b| compare_block_shards(&a.shard, &b.shard));
                let mut shard_start = 0;
                while shard_start < group.len() {
                    let mut shard_end = shard_start + 1;
                    while shard_end < group.len()
                        && compare_block_shards(&group[shard_start].shard, &group[shard_end].shard)
                            == std::cmp::Ordering::Equal
                    {
                        shard_end += 1;
                    }
                    if shard_end - shard_start > 1 {
                        for item in &group[shard_start..shard_end] {
                            let block = &blocks[item.index];
                            report.add(
                                &block.meta.ulid,
                                "duplicate-day",
                                &block.dir,
                                &item.shard.id,
                                format!(
                                    "{} covers UTC day {}, which is also covered by {} other block(s)",
                                    shard_label(&item.shard),
                                    format_day(day),
                                    shard_end - shard_start - 1
                                ),
                            );
                        }
                        count += shard_end - shard_start;
                    }
                    shard_start = shard_end;
                }
            }
            if count > 0 {
                flagged += count;
                flagged_days += 1;
            }
        }
        if flagged == 0 {
            Ok(())
        } else {
            Err(format!(
                "{flagged} block(s) share a UTC day with another block, across {flagged_days} day(s)"
            ))
        }
    }
}

impl BatchVerifier for DuplicateDayVerifier {
    fn name(&self) -> String {
        "duplicate-day".to_string()
    }

    fn verify(&self, blocks: &[BlockRef], report: &mut Report) -> Result<(), String> {
        self.verify_batch(blocks, report)
    }
}

impl OverlappingBlockVerifier {
    pub fn verify_batch(&self, blocks: &[BlockRef], report: &mut Report) -> Result<(), String> {
        if blocks.len() < 2 {
            return Ok(());
        }
        let mut refs = new_sharded_refs(blocks);
        refs.sort_by(|a, b| compare_by_time(blocks, a, b));
        let mut regions = 0;
        let mut overlapping = 0;
        let mut start = 0;
        let mut current_max = blocks[refs[0].index].meta.max_time;
        let mut runs = Vec::new();
        for index in 1..refs.len() {
            let meta = &blocks[refs[index].index].meta;
            if meta.min_time < current_max {
                current_max = current_max.max(meta.max_time);
                continue;
            }
            if index - start > 1 {
                runs.push((start, index));
            }
            start = index;
            current_max = meta.max_time;
        }
        if refs.len() - start > 1 {
            runs.push((start, refs.len()));
        }
        for (run_start, run_end) in runs {
            let (r, b) = check_region(blocks, &mut refs[run_start..run_end], report);
            regions += r;
            overlapping += b;
        }
        if regions == 0 {
            Ok(())
        } else {
            Err(format!(
                "{overlapping} block(s) overlap another block, across {regions} region(s)"
            ))
        }
    }
}

impl BatchVerifier for OverlappingBlockVerifier {
    fn name(&self) -> String {
        "overlapping-block".to_string()
    }

    fn verify(&self, blocks: &[BlockRef], report: &mut Report) -> Result<(), String> {
        self.verify_batch(blocks, report)
    }
}

fn compare_by_time(blocks: &[BlockRef], a: &ShardedRef, b: &ShardedRef) -> std::cmp::Ordering {
    let a = &blocks[a.index].meta;
    let b = &blocks[b.index].meta;
    a.min_time
        .cmp(&b.min_time)
        .then(a.max_time.cmp(&b.max_time))
        .then(a.ulid.cmp(&b.ulid))
}

fn check_region(
    blocks: &[BlockRef],
    region: &mut [ShardedRef],
    report: &mut Report,
) -> (usize, usize) {
    let region_min = region
        .iter()
        .map(|item| blocks[item.index].meta.min_time)
        .min()
        .unwrap_or(0);
    let region_max = region
        .iter()
        .map(|item| blocks[item.index].meta.max_time)
        .max()
        .unwrap_or(0);
    region.sort_by(|a, b| {
        compare_block_shards(&a.shard, &b.shard).then(compare_by_time(blocks, a, b))
    });
    let mix = classify_shard_mix(region);
    if mix.mixed() {
        for item in region.iter() {
            let block = &blocks[item.index];
            report.add(
                &block.meta.ulid,
                "overlapping-block",
                &block.dir,
                &item.shard.id,
                format!(
                    "{} [minTime={}, maxTime={}) is in overlap region [{}, {}), which {}",
                    shard_label(&item.shard),
                    block.meta.min_time,
                    block.meta.max_time,
                    region_min,
                    region_max,
                    mix.message()
                ),
            );
        }
        return (1, region.len());
    }
    let mut regions = 0;
    let mut overlapping = 0;
    let mut start = 0;
    while start < region.len() {
        let mut end = start + 1;
        while end < region.len()
            && compare_block_shards(&region[start].shard, &region[end].shard)
                == std::cmp::Ordering::Equal
        {
            end += 1;
        }
        if end - start > 1 {
            let group = &mut region[start..end];
            group.sort_by(|a, b| compare_by_time(blocks, a, b));
            let mut group_runs = Vec::new();
            let mut run_start = 0;
            let mut current_max = blocks[group[0].index].meta.max_time;
            for index in 1..group.len() {
                let meta = &blocks[group[index].index].meta;
                if meta.min_time < current_max {
                    current_max = current_max.max(meta.max_time);
                    continue;
                }
                if index - run_start > 1 {
                    group_runs.push((run_start, index));
                }
                run_start = index;
                current_max = meta.max_time;
            }
            if group.len() - run_start > 1 {
                group_runs.push((run_start, group.len()));
            }
            for (run_start, run_end) in group_runs {
                let run = &mut group[run_start..run_end];
                run.sort_by(|a, b| compare_by_time(blocks, a, b));
                record_run(blocks, run, report);
                regions += 1;
                overlapping += run.len();
            }
        }
        start = end;
    }
    (regions, overlapping)
}

fn record_run(blocks: &[BlockRef], run: &mut [ShardedRef], report: &mut Report) {
    let region_min = run
        .iter()
        .map(|item| blocks[item.index].meta.min_time)
        .min()
        .unwrap_or(0);
    let region_max = run
        .iter()
        .map(|item| blocks[item.index].meta.max_time)
        .max()
        .unwrap_or(0);
    for item in run.iter() {
        let block = &blocks[item.index];
        report.add(
            &block.meta.ulid,
            "overlapping-block",
            &block.dir,
            &item.shard.id,
            format!(
                "{} [minTime={}, maxTime={}) overlaps {} other block(s) in region [{}, {})",
                shard_label(&item.shard),
                block.meta.min_time,
                block.meta.max_time,
                run.len() - 1,
                region_min,
                region_max
            ),
        );
    }
}
