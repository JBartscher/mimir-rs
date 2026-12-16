#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

//! Upstream split-and-merge grouper tests.

use std::collections::BTreeMap;

use mimir_compactor::split_merge_grouper::{
    effective_shard_count, group_blocks_by_range, group_blocks_by_shard_id, is_ooo_block,
    plan_compaction, plan_splitting, StaticConfigProvider,
};
use mimir_compactor::split_merge_job::{BlocksGroup, CompactionStage, SplitMergeJob};
use mimir_storage::shipper::{BlockMeta, BlockMetaCompaction, ThanosMeta};
use mimir_storage::{
    hash_block_id, OUT_OF_ORDER_EXTERNAL_LABEL, OUT_OF_ORDER_EXTERNAL_LABEL_VALUE,
};
use ulid::Ulid;

const USER: &str = "user-1";

fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

fn meta(id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta::default(),
    }
}

fn level(id: Ulid, min_time: i64, max_time: i64, level: i32) -> BlockMeta {
    BlockMeta {
        compaction: BlockMetaCompaction {
            level,
            ..Default::default()
        },
        ..meta(id, min_time, max_time)
    }
}

fn ooo(meta: BlockMeta) -> BlockMeta {
    let mut meta = meta;
    meta.thanos.labels.insert(
        OUT_OF_ORDER_EXTERNAL_LABEL.to_string(),
        OUT_OF_ORDER_EXTERNAL_LABEL_VALUE.to_string(),
    );
    meta
}

fn sharded(id: Ulid, min_time: i64, max_time: i64, shard: &str) -> BlockMeta {
    let mut meta = meta(id, min_time, max_time);
    meta.thanos
        .labels
        .insert("__compactor_shard_id__".to_string(), shard.to_string());
    meta
}

fn labelled(id: Ulid, min_time: i64, max_time: i64, pairs: &[(&str, &str)]) -> BlockMeta {
    let mut meta = meta(id, min_time, max_time);
    for (name, value) in pairs {
        meta.thanos
            .labels
            .insert((*name).to_string(), (*value).to_string());
    }
    meta
}

fn group(range_start: i64, range_end: i64, blocks: Vec<BlockMeta>) -> BlocksGroup {
    BlocksGroup {
        range_start,
        range_end,
        blocks,
    }
}

fn merge_job(
    shard_id: &str,
    range_start: i64,
    range_end: i64,
    blocks: Vec<BlockMeta>,
) -> SplitMergeJob {
    SplitMergeJob {
        user_id: USER.to_string(),
        stage: CompactionStage::Merge,
        shard_id: shard_id.to_string(),
        blocks_group: group(range_start, range_end, blocks),
    }
}

fn split_job(
    shard_id: &str,
    range_start: i64,
    range_end: i64,
    blocks: Vec<BlockMeta>,
) -> SplitMergeJob {
    SplitMergeJob {
        user_id: USER.to_string(),
        stage: CompactionStage::Split,
        shard_id: shard_id.to_string(),
        blocks_group: group(range_start, range_end, blocks),
    }
}

fn cfg(shard: i64, ooo_shard: i64, split_groups: i64) -> StaticConfigProvider {
    let mut cfg = StaticConfigProvider::default();
    cfg.split_and_merge_shards.insert(USER.to_string(), shard);
    cfg.ooo_split_and_merge_shards
        .insert(USER.to_string(), ooo_shard);
    cfg.split_groups.insert(USER.to_string(), split_groups);
    cfg
}

fn assert_jobs(mut actual: Vec<SplitMergeJob>, mut expected: Vec<SplitMergeJob>) {
    let key = |job: &SplitMergeJob| {
        (
            job.sharding_key(),
            job.blocks()
                .iter()
                .map(|b| (b.ulid, b.min_time, b.max_time))
                .collect::<Vec<_>>(),
        )
    };
    let mut actual_keys: Vec<_> = actual.drain(..).map(|j| key(&j)).collect();
    let mut expected_keys: Vec<_> = expected.drain(..).map(|j| key(&j)).collect();
    actual_keys.sort();
    expected_keys.sort();
    assert_eq!(expected_keys, actual_keys);
}

// Upstream: pkg/compactor/split_merge_grouper_test.go::TestEffectiveShardCount
#[test]
fn TestEffectiveShardCount() {
    let block1 = meta(id(1), 0, 20);
    let block2 = meta(id(2), 0, 20);
    let ooo1 = ooo(block1.clone());
    let ooo2 = ooo(block2.clone());

    let cases = [
        (4, 2, vec![], 4),
        (4, 2, vec![block1.clone(), block2.clone()], 4),
        (4, 2, vec![ooo1.clone(), ooo2.clone()], 2),
        (4, 0, vec![ooo1, ooo2], 4),
    ];

    for (shard, ooo_shard, blocks, expected) in cases {
        assert_eq!(
            expected,
            effective_shard_count(&blocks, USER, &cfg(shard, ooo_shard, 0))
        );
    }
    assert!(is_ooo_block(&ooo(meta(id(1), 0, 0))));
    assert!(!is_ooo_block(&meta(id(1), 0, 0)));
}

// Upstream: pkg/compactor/split_merge_grouper_test.go::TestGroupBlocksByRange
#[test]
fn TestGroupBlocksByRange() {
    let b = |min, max| meta(Ulid::nil(), min, max);

    let cases: Vec<(i64, Vec<BlockMeta>, Vec<BlocksGroup>)> = vec![
        (20, vec![], vec![]),
        (20, vec![b(10, 20)], vec![group(0, 20, vec![b(10, 20)])]),
        (
            20,
            vec![b(10, 15), b(40, 60)],
            vec![
                group(0, 20, vec![b(10, 15)]),
                group(40, 60, vec![b(40, 60)]),
            ],
        ),
        (
            20,
            vec![b(10, 15), b(10, 20), b(40, 60), b(50, 55)],
            vec![
                group(0, 20, vec![b(10, 15), b(10, 20)]),
                group(40, 60, vec![b(40, 60), b(50, 55)]),
            ],
        ),
        (
            20,
            vec![b(0, 20), b(0, 40), b(10, 20), b(20, 30)],
            vec![
                group(0, 20, vec![b(0, 20), b(10, 20)]),
                group(20, 40, vec![b(20, 30)]),
            ],
        ),
        (
            40,
            vec![b(0, 20), b(0, 40), b(10, 20), b(20, 30)],
            vec![group(0, 40, vec![b(0, 20), b(0, 40), b(10, 20), b(20, 30)])],
        ),
    ];

    for (time_range, blocks, expected) in cases {
        assert_eq!(expected, group_blocks_by_range(&blocks, time_range));
    }
}

// Upstream: pkg/compactor/split_merge_grouper_test.go::TestGroupBlocksByShardID
#[test]
fn TestGroupBlocksByShardID() {
    let block1 = sharded(id(1), 0, 0, "1");
    let block2 = sharded(id(2), 0, 0, "2");
    let block3 = sharded(id(3), 0, 0, "1");
    let block4 = meta(id(4), 0, 0);

    assert!(group_blocks_by_shard_id(&[]).is_empty());

    let grouped = group_blocks_by_shard_id(std::slice::from_ref(&block1));
    assert_eq!(vec![block1.clone()], grouped["1"]);

    let grouped = group_blocks_by_shard_id(std::slice::from_ref(&block4));
    assert_eq!(vec![block4.clone()], grouped[""]);

    let grouped = group_blocks_by_shard_id(&[
        block1.clone(),
        block2.clone(),
        block3.clone(),
        block4.clone(),
    ]);
    assert_eq!(vec![block1, block3], grouped["1"]);
    assert_eq!(vec![block2], grouped["2"]);
    assert_eq!(vec![block4], grouped[""]);
}

// Upstream: pkg/compactor/split_merge_grouper_test.go::TestPlanSplitting
#[test]
fn TestPlanSplitting() {
    let block1 = sharded(id(1), 0, 0, "1_of_2");
    let block2 = meta(id(2), 0, 0);
    let block3 = meta(id(3), 0, 0);
    let block4 = meta(id(4), 0, 0);
    let block5 = sharded(id(5), 0, 0, "1_of_2");

    let cases: Vec<(BlocksGroup, u32, Vec<SplitMergeJob>)> = vec![
        (BlocksGroup::default(), 2, vec![]),
        (
            group(10, 20, vec![block1.clone(), sharded(id(2), 0, 0, "2_of_2")]),
            2,
            vec![],
        ),
        (
            group(10, 20, vec![block1.clone(), block2.clone()]),
            2,
            vec![split_job(
                &format!("{}_of_2", hash_block_id(block2.ulid) % 2 + 1),
                10,
                20,
                vec![block2.clone()],
            )],
        ),
        (
            group(
                10,
                20,
                vec![
                    block1,
                    block2.clone(),
                    block3.clone(),
                    block4.clone(),
                    block5,
                ],
            ),
            2,
            vec![
                split_job("1_of_2", 10, 20, vec![block3]),
                split_job("2_of_2", 10, 20, vec![block2, block4]),
            ],
        ),
    ];

    for (blocks, split_groups, expected) in cases {
        assert_jobs(plan_splitting(USER, &blocks, split_groups), expected);
    }
}

// Upstream: pkg/compactor/split_merge_grouper_test.go::TestPlanCompaction
#[test]
fn TestPlanCompaction() {
    let block1 = id(1);
    let block2 = id(2);
    let block3 = id(3);
    let block4 = id(4);
    let block5 = id(5);
    let block6 = id(6);
    let block7 = id(7);
    let block8 = id(8);
    let block9 = id(9);
    let block10 = id(10);

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let now_rounded = now_ms - now_ms.rem_euclid(600_000);
    let mins = |n: i64| now_rounded + n * 60_000;
    let minute_ranges = vec![600_000, 1_200_000, 2_400_000];

    struct Case {
        name: &'static str,
        ranges: Vec<i64>,
        shard: i64,
        ooo_shard: i64,
        split_groups: i64,
        blocks: Vec<BlockMeta>,
        expected: Vec<SplitMergeJob>,
    }

    let cases = vec![
        Case {
            name: "no input blocks",
            ranges: vec![20],
            shard: 0,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![],
            expected: vec![],
        },
        Case {
            name: "single block == smallest range",
            ranges: vec![20, 40],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![meta(block1, 0, 20)],
            expected: vec![split_job("1_of_1", 0, 20, vec![meta(block1, 0, 20)])],
        },
        Case {
            name: "single block < smallest range",
            ranges: vec![20, 40],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![meta(block1, 10, 20)],
            expected: vec![split_job("1_of_1", 0, 20, vec![meta(block1, 10, 20)])],
        },
        Case {
            name: "single block == smallest range but shards 0",
            ranges: vec![20, 40],
            shard: 0,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![meta(block1, 0, 20)],
            expected: vec![],
        },
        Case {
            name: "merge and split multiple 1st level blocks in same range",
            ranges: vec![10, 20],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![meta(block1, 10, 20), meta(block2, 10, 20)],
            expected: vec![split_job(
                "1_of_1",
                10,
                20,
                vec![meta(block1, 10, 20), meta(block2, 10, 20)],
            )],
        },
        Case {
            name: "merge and split multiple 1st level blocks in different ranges",
            ranges: vec![10, 20],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                meta(block1, 0, 10),
                meta(block2, 0, 10),
                meta(block3, 10, 20),
                meta(block4, 10, 20),
            ],
            expected: vec![
                split_job(
                    "1_of_1",
                    0,
                    10,
                    vec![meta(block1, 0, 10), meta(block2, 0, 10)],
                ),
                split_job(
                    "1_of_1",
                    10,
                    20,
                    vec![meta(block3, 10, 20), meta(block4, 10, 20)],
                ),
            ],
        },
        Case {
            name: "two split groups",
            ranges: vec![10, 20],
            shard: 2,
            ooo_shard: 0,
            split_groups: 2,
            blocks: vec![
                meta(block1, 0, 10),
                meta(block2, 0, 10),
                meta(block3, 10, 20),
                meta(block4, 10, 20),
            ],
            expected: vec![
                split_job("1_of_2", 0, 10, vec![meta(block1, 0, 10)]),
                split_job("2_of_2", 0, 10, vec![meta(block2, 0, 10)]),
                split_job("1_of_2", 10, 20, vec![meta(block3, 10, 20)]),
                split_job("2_of_2", 10, 20, vec![meta(block4, 10, 20)]),
            ],
        },
        Case {
            name: "no splitting when shards 0",
            ranges: vec![10, 20],
            shard: 0,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                meta(block1, 0, 10),
                meta(block2, 0, 10),
                meta(block3, 10, 20),
                meta(block4, 10, 20),
            ],
            expected: vec![
                merge_job("", 0, 10, vec![meta(block1, 0, 10), meta(block2, 0, 10)]),
                merge_job("", 10, 20, vec![meta(block3, 10, 20), meta(block4, 10, 20)]),
            ],
        },
        Case {
            name: "merge split blocks on second range",
            ranges: vec![10, 20],
            shard: 2,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                sharded(block1, 0, 10, "1_of_2"),
                sharded(block2, 10, 20, "1_of_2"),
                sharded(block3, 0, 10, "2_of_2"),
                sharded(block4, 10, 20, "2_of_2"),
                sharded(block5, 20, 30, "1_of_2"),
                sharded(block6, 30, 40, "1_of_2"),
            ],
            expected: vec![
                merge_job(
                    "1_of_2",
                    0,
                    20,
                    vec![
                        sharded(block1, 0, 10, "1_of_2"),
                        sharded(block2, 10, 20, "1_of_2"),
                    ],
                ),
                merge_job(
                    "2_of_2",
                    0,
                    20,
                    vec![
                        sharded(block3, 0, 10, "2_of_2"),
                        sharded(block4, 10, 20, "2_of_2"),
                    ],
                ),
                merge_job(
                    "1_of_2",
                    20,
                    40,
                    vec![
                        sharded(block5, 20, 30, "1_of_2"),
                        sharded(block6, 30, 40, "1_of_2"),
                    ],
                ),
            ],
        },
        Case {
            name: "do not split historical blocks larger than smallest range",
            ranges: vec![10, 20],
            shard: 2,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                sharded(block1, 0, 10, "1_of_2"),
                sharded(block2, 10, 20, "1_of_2"),
                sharded(block3, 0, 10, "2_of_2"),
                sharded(block4, 10, 20, "2_of_2"),
                meta(block5, 20, 40),
                sharded(block6, 20, 40, "1_of_2"),
            ],
            expected: vec![
                merge_job(
                    "1_of_2",
                    0,
                    20,
                    vec![
                        sharded(block1, 0, 10, "1_of_2"),
                        sharded(block2, 10, 20, "1_of_2"),
                    ],
                ),
                merge_job(
                    "2_of_2",
                    0,
                    20,
                    vec![
                        sharded(block3, 0, 10, "2_of_2"),
                        sharded(block4, 10, 20, "2_of_2"),
                    ],
                ),
            ],
        },
        Case {
            name: "mix 1st and 2nd ranges",
            ranges: vec![10, 20],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                meta(block1, 0, 10),
                meta(block2, 7, 10),
                sharded(block10, 0, 10, "1_of_1"),
                sharded(block3, 10, 20, "1_of_1"),
                sharded(block4, 20, 30, "1_of_1"),
                sharded(block5, 30, 40, "1_of_1"),
                sharded(block6, 40, 60, "1_of_1"),
                sharded(block7, 60, 70, "1_of_1"),
                sharded(block8, 70, 80, "1_of_1"),
                sharded(block9, 75, 80, "1_of_1"),
            ],
            expected: vec![
                split_job(
                    "1_of_1",
                    0,
                    10,
                    vec![meta(block1, 0, 10), meta(block2, 7, 10)],
                ),
                merge_job(
                    "1_of_1",
                    70,
                    80,
                    vec![
                        sharded(block8, 70, 80, "1_of_1"),
                        sharded(block9, 75, 80, "1_of_1"),
                    ],
                ),
                merge_job(
                    "1_of_1",
                    20,
                    40,
                    vec![
                        sharded(block4, 20, 30, "1_of_1"),
                        sharded(block5, 30, 40, "1_of_1"),
                    ],
                ),
            ],
        },
        Case {
            name: "already compacted largest range",
            ranges: vec![10, 20, 40],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                sharded(block1, 0, 40, "1_of_1"),
                sharded(block2, 40, 70, "1_of_1"),
                sharded(block3, 80, 120, "1_of_1"),
            ],
            expected: vec![],
        },
        Case {
            name: "overlapping largest range blocks",
            ranges: vec![10, 20, 40],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                sharded(block1, 0, 40, "1_of_1"),
                sharded(block2, 40, 70, "1_of_1"),
                sharded(block3, 80, 120, "1_of_1"),
                sharded(block4, 80, 120, "1_of_1"),
            ],
            expected: vec![merge_job(
                "1_of_1",
                80,
                120,
                vec![
                    sharded(block3, 80, 120, "1_of_1"),
                    sharded(block4, 80, 120, "1_of_1"),
                ],
            )],
        },
        Case {
            name: "spanning block not split on smallest range",
            ranges: vec![20, 40],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                meta(block1, 10, 20),
                meta(block2, 10, 30),
                meta(block3, 20, 30),
                meta(block4, 30, 40),
            ],
            expected: vec![
                split_job("1_of_1", 0, 20, vec![meta(block1, 10, 20)]),
                split_job(
                    "1_of_1",
                    20,
                    40,
                    vec![meta(block3, 20, 30), meta(block4, 30, 40)],
                ),
            ],
        },
        Case {
            name: "spanning block considered for second level",
            ranges: vec![20, 40],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                sharded(block1, 0, 20, "1_of_1"),
                sharded(block2, 10, 30, "1_of_1"),
                sharded(block3, 20, 40, "1_of_1"),
            ],
            expected: vec![merge_job(
                "1_of_1",
                0,
                40,
                vec![
                    sharded(block1, 0, 20, "1_of_1"),
                    sharded(block2, 10, 30, "1_of_1"),
                    sharded(block3, 20, 40, "1_of_1"),
                ],
            )],
        },
        Case {
            name: "oversized block not compacted",
            ranges: vec![10, 20, 40],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                sharded(block1, 0, 40, "1_of_1"),
                sharded(block2, 30, 150, "1_of_1"),
                sharded(block3, 40, 70, "1_of_1"),
                sharded(block4, 80, 120, "1_of_1"),
                sharded(block5, 80, 120, "1_of_1"),
            ],
            expected: vec![merge_job(
                "1_of_1",
                80,
                120,
                vec![
                    sharded(block4, 80, 120, "1_of_1"),
                    sharded(block5, 80, 120, "1_of_1"),
                ],
            )],
        },
        Case {
            name: "recent range not prematurely compacted",
            ranges: minute_ranges.clone(),
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                meta(Ulid::nil(), mins(5), mins(8)),
                meta(Ulid::nil(), mins(7), mins(9)),
                meta(Ulid::nil(), mins(10), mins(12)),
                meta(Ulid::nil(), mins(13), mins(15)),
            ],
            expected: vec![split_job(
                "1_of_1",
                now_rounded,
                now_rounded + 600_000,
                vec![
                    meta(Ulid::nil(), mins(5), mins(8)),
                    meta(Ulid::nil(), mins(7), mins(9)),
                ],
            )],
        },
        Case {
            name: "one job range in the past",
            ranges: minute_ranges.clone(),
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                meta(Ulid::nil(), mins(-18), mins(-12)),
                meta(Ulid::nil(), mins(-17), mins(-11)),
                meta(Ulid::nil(), mins(-8), mins(-2)),
                meta(Ulid::nil(), mins(-7), mins(-1)),
            ],
            expected: vec![split_job(
                "1_of_1",
                now_rounded - 1_200_000,
                now_rounded - 600_000,
                vec![
                    meta(Ulid::nil(), mins(-18), mins(-12)),
                    meta(Ulid::nil(), mins(-17), mins(-11)),
                ],
            )],
        },
        Case {
            name: "level 1 recent block",
            ranges: minute_ranges.clone(),
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                level(Ulid::nil(), mins(5), mins(8), 1),
                level(Ulid::nil(), mins(7), mins(9), 1),
            ],
            expected: vec![split_job(
                "1_of_1",
                now_rounded,
                now_rounded + 600_000,
                vec![
                    level(Ulid::nil(), mins(5), mins(8), 1),
                    level(Ulid::nil(), mins(7), mins(9), 1),
                ],
            )],
        },
        Case {
            name: "different external labels",
            ranges: vec![10, 20],
            shard: 1,
            ooo_shard: 0,
            split_groups: 0,
            blocks: vec![
                meta(block1, 10, 20),
                labelled(block2, 10, 20, &[("another_group", "a")]),
                labelled(block3, 10, 20, &[("another_group", "a")]),
                labelled(block4, 10, 20, &[("another_group", "b")]),
            ],
            expected: vec![
                split_job("1_of_1", 10, 20, vec![meta(block1, 10, 20)]),
                split_job(
                    "1_of_1",
                    10,
                    20,
                    vec![
                        labelled(block2, 10, 20, &[("another_group", "a")]),
                        labelled(block3, 10, 20, &[("another_group", "a")]),
                    ],
                ),
                split_job(
                    "1_of_1",
                    10,
                    20,
                    vec![labelled(block4, 10, 20, &[("another_group", "b")])],
                ),
            ],
        },
    ];

    for case in cases {
        let actual = plan_compaction(
            USER,
            &case.blocks,
            &case.ranges,
            &cfg(case.shard, case.ooo_shard, case.split_groups),
        );
        assert_jobs(actual, case.expected);
        let _ = case.name;
    }
}

// Upstream: pkg/compactor/split_merge_grouper_test.go::TestSplitAndMergeGrouper_Groups_OOOShardCount
#[test]
fn TestSplitAndMergeGrouper_Groups_OOOShardCount() {
    use mimir_compactor::split_merge_grouper::SplitAndMergeGrouper;

    let block1 = id(1);
    let block2 = id(2);
    let block3 = id(3);
    let block4 = id(4);

    let mut blocks = BTreeMap::new();
    for block in [
        meta(block1, 0, 20),
        meta(block2, 0, 20),
        ooo(meta(block3, 0, 20)),
        ooo(meta(block4, 0, 20)),
    ] {
        blocks.insert(block.ulid, block);
    }

    let grouper = SplitAndMergeGrouper::new(USER, vec![20, 40], cfg(0, 0, 1));
    let jobs = grouper.groups(&blocks).unwrap();
    assert!(jobs.iter().all(|job| !job.use_splitting()));

    let grouper = SplitAndMergeGrouper::new(USER, vec![20, 40], cfg(8, 0, 1));
    let jobs = grouper.groups(&blocks).unwrap();
    for job in jobs.iter().filter(|job| job.use_splitting()) {
        assert_eq!(8, job.splitting_shards());
    }

    let grouper = SplitAndMergeGrouper::new(USER, vec![20, 40], cfg(8, 2, 1));
    let jobs = grouper.groups(&blocks).unwrap();
    for job in jobs.iter().filter(|job| job.use_splitting()) {
        if job.metas().first().is_some_and(is_ooo_block) {
            assert_eq!(2, job.splitting_shards());
        } else {
            assert_eq!(8, job.splitting_shards());
        }
    }
}
