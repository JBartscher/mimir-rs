#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

//! Upstream job, sorting, wait-period and split-merge job tests.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use mimir_compactor::config::{COMPACTION_ORDER_NEWEST_FIRST, COMPACTION_ORDER_OLDEST_FIRST};
use mimir_compactor::job::Job;
use mimir_compactor::job_sorting::{
    get_jobs_order_function, sort_jobs_by_newest_blocks_first,
    sort_jobs_by_smallest_range_oldest_blocks_first,
};
use mimir_compactor::job_wait_period_filter::{
    interleave_job_blocks, jobs_wait_period_elapsed, BlockAttributesProvider, JobWaitPeriodFilter,
    JobWaitPeriodResult,
};
use mimir_compactor::split_merge_job::{
    BlocksGroup, CompactionStage, SplitMergeJob, COMPACTOR_SHARD_ID_LABEL,
};
use mimir_storage::shipper::{BlockMeta, BlockMetaCompaction, ThanosMeta};
use mimir_storage::{BucketError, ObjectAttributes};
use ulid::Ulid;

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

fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

fn thanos(pairs: &[(&str, &str)]) -> ThanosMeta {
    ThanosMeta {
        labels: labels(pairs),
        ..Default::default()
    }
}

fn shard(meta: &BlockMeta, shard: &str) -> BlockMeta {
    let mut out = meta.clone();
    out.thanos.labels = labels(&[(COMPACTOR_SHARD_ID_LABEL, shard)]);
    out
}

fn job(metas: Vec<BlockMeta>) -> Job {
    let mut job = Job::new("user-1", "group-1", BTreeMap::new(), 0, false, 0, "shard-1");
    for meta in metas {
        job.append_meta(meta).unwrap();
    }
    job
}

fn job_with(key: &str, metas: Vec<BlockMeta>, splitting: bool, shards: u32) -> Job {
    let mut job = Job::new("user-1", key, BTreeMap::new(), 0, splitting, shards, key);
    for meta in metas {
        job.append_meta(meta).unwrap();
    }
    job
}

// Upstream: pkg/compactor/job_test.go::TestJob_MinCompactionLevel
#[test]
fn TestJob_MinCompactionLevel() {
    let mut job = Job::new("user-1", "group-1", BTreeMap::new(), 0, true, 2, "shard-1");
    job.append_meta(level(id(1), 0, 0, 2)).unwrap();
    assert_eq!(2, job.min_compaction_level());
    job.append_meta(level(id(2), 0, 0, 3)).unwrap();
    assert_eq!(2, job.min_compaction_level());
    job.append_meta(level(id(3), 0, 0, 1)).unwrap();
    assert_eq!(1, job.min_compaction_level());
}

// Upstream: pkg/compactor/job_sorting_test.go::TestSortJobsBySmallestRangeOldestBlocksFirst
#[test]
fn TestSortJobsBySmallestRangeOldestBlocksFirst() {
    let block1 = id(1);
    let block2 = id(2);
    let block3 = id(3);
    let block4 = id(4);
    let block5 = id(5);
    let block6 = id(6);

    let input = vec![
        job_with(
            "job-1",
            vec![meta(block5, 40, 60), meta(block6, 40, 80)],
            false,
            0,
        ),
        job_with(
            "job-2",
            vec![meta(block3, 10, 20), meta(block4, 20, 30)],
            false,
            0,
        ),
        job_with(
            "job-3",
            vec![meta(block1, 10, 20), meta(block2, 10, 20)],
            false,
            0,
        ),
    ];
    let expected = vec![input[2].clone(), input[1].clone(), input[0].clone()];
    assert_eq!(
        expected,
        sort_jobs_by_smallest_range_oldest_blocks_first(input)
    );

    let split_big = job_with("split-big", vec![meta(block4, 5, 50)], true, 2);
    let split_small = job_with(
        "split-small",
        vec![meta(block3, 10, 20), meta(block4, 20, 30)],
        true,
        2,
    );
    let input = vec![
        job_with(
            "job-1",
            vec![meta(block5, 40, 60), meta(block6, 40, 80)],
            false,
            0,
        ),
        job_with(
            "job-2",
            vec![meta(block3, 10, 20), meta(block4, 20, 30)],
            false,
            0,
        ),
        split_small.clone(),
        job_with(
            "job-3",
            vec![meta(block1, 10, 20), meta(block2, 10, 20)],
            false,
            0,
        ),
        split_big.clone(),
    ];
    let expected = vec![
        split_big,
        split_small,
        input[3].clone(),
        input[1].clone(),
        input[0].clone(),
    ];
    assert_eq!(
        expected,
        sort_jobs_by_smallest_range_oldest_blocks_first(input)
    );

    assert!(sort_jobs_by_smallest_range_oldest_blocks_first(Vec::new()).is_empty());
    assert!(get_jobs_order_function(COMPACTION_ORDER_OLDEST_FIRST).is_some());
    assert!(get_jobs_order_function("unknown-order").is_none());
}

// Upstream: pkg/compactor/job_sorting_test.go::TestSortJobsByNewestBlocksFirst
#[test]
fn TestSortJobsByNewestBlocksFirst() {
    let block1 = id(1);
    let block2 = id(2);
    let block3 = id(3);
    let block4 = id(4);
    let block5 = id(5);
    let block6 = id(6);
    let block7 = id(7);

    let input = vec![
        job_with(
            "job-1",
            vec![meta(block1, 10, 20), meta(block2, 10, 20)],
            false,
            0,
        ),
        job_with(
            "job-2",
            vec![meta(block3, 10, 20), meta(block4, 20, 30)],
            false,
            0,
        ),
        job_with(
            "job-3",
            vec![meta(block5, 40, 60), meta(block6, 40, 80)],
            false,
            0,
        ),
    ];
    let expected = vec![input[2].clone(), input[1].clone(), input[0].clone()];
    assert_eq!(expected, sort_jobs_by_newest_blocks_first(input));

    let input = vec![
        job_with(
            "job-1",
            vec![
                meta(block1, 10, 20),
                meta(block2, 20, 30),
                meta(block3, 30, 40),
            ],
            false,
            0,
        ),
        job_with(
            "job-2",
            vec![meta(block4, 30, 40), meta(block5, 30, 40)],
            false,
            0,
        ),
    ];
    let expected = vec![input[1].clone(), input[0].clone()];
    assert_eq!(expected, sort_jobs_by_newest_blocks_first(input));

    let input = vec![
        job_with(
            "job-1",
            vec![
                meta(block1, 10, 20),
                meta(block2, 20, 30),
                meta(block3, 30, 40),
            ],
            false,
            0,
        ),
        job_with(
            "job-2",
            vec![meta(block6, 10, 20), meta(block7, 10, 20)],
            false,
            0,
        ),
        job_with(
            "job-3",
            vec![meta(block4, 10, 30), meta(block5, 20, 30)],
            false,
            0,
        ),
    ];
    let expected = vec![input[0].clone(), input[2].clone(), input[1].clone()];
    assert_eq!(expected, sort_jobs_by_newest_blocks_first(input));
    assert!(get_jobs_order_function(COMPACTION_ORDER_NEWEST_FIRST).is_some());
}

#[derive(Clone, Default)]
struct MockBucket {
    attrs: Arc<Mutex<BTreeMap<String, Result<ObjectAttributes, String>>>>,
}

impl MockBucket {
    fn attrs(&self, name: &str, attrs: ObjectAttributes, err: Option<&str>) {
        let value = match err {
            Some(err) => Err(err.to_string()),
            None => Ok(attrs),
        };
        self.attrs
            .lock()
            .unwrap()
            .entry(name.to_string())
            .or_insert(value);
    }
}

#[async_trait]
impl BlockAttributesProvider for MockBucket {
    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketError> {
        match self
            .attrs
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .unwrap_or_else(|| Err("missing mocked attributes".to_string()))
        {
            Ok(attrs) => Ok(attrs),
            Err(err) => Err(BucketError::Config(err)),
        }
    }
}

fn object_attrs(last_modified_unix_secs: i64) -> ObjectAttributes {
    ObjectAttributes {
        size: 0,
        last_modified_unix_secs,
        last_modified_subsec_nanos: 0,
        version: None,
    }
}

fn zero_attrs() -> ObjectAttributes {
    object_attrs(0)
}

fn minutes_ago(minutes: i64) -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    now - minutes * 60
}

fn ooo_level(id: Ulid, lvl: i32) -> BlockMeta {
    let mut meta = level(id, 0, 0, lvl);
    meta.compaction.set_out_of_order();
    meta
}

// Upstream: pkg/compactor/job_wait_period_filter_test.go::TestInterleaveJobBlocks
#[test]
fn TestInterleaveJobBlocks() {
    let new_test_job = |lvl: i32, num_blocks: u64| {
        let mut job = Job::new("user-1", "group-1", BTreeMap::new(), 0, true, 2, "shard-1");
        for i in 0..num_blocks {
            job.append_meta(level(id(i), i as i64, i as i64, lvl))
                .unwrap();
        }
        job
    };

    let jobs = vec![
        new_test_job(1, 5),
        new_test_job(1, 1),
        new_test_job(2, 3),
        new_test_job(1, 2),
        new_test_job(1, 1),
    ];

    let block_of =
        |job_idx: usize, block_idx: usize| (job_idx, jobs[job_idx].metas()[block_idx].ulid);
    let expected = vec![
        block_of(0, 0),
        block_of(1, 0),
        block_of(3, 0),
        block_of(4, 0),
        block_of(0, 1),
        block_of(3, 1),
        block_of(0, 2),
        block_of(0, 3),
        block_of(0, 4),
    ];
    let actual: Vec<(usize, Ulid)> = interleave_job_blocks(&jobs)
        .into_iter()
        .map(|b| (b.job_idx, b.meta.ulid))
        .collect();
    assert_eq!(expected, actual);
}

// Upstream: pkg/compactor/job_wait_period_filter_test.go::TestJobWaitPeriodElapsed
#[test]
fn TestJobWaitPeriodElapsed() {
    let meta1 = level(id(1), 0, 0, 1);
    let meta2 = level(id(2), 0, 0, 1);
    let meta3 = level(id(3), 0, 0, 2);
    let meta4 = level(id(4), 0, 0, 2);
    let ooo_meta1 = ooo_level(id(5), 1);
    let ooo_meta2 = ooo_level(id(6), 1);

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let meta7 = level(id(7), now_ms - 3_600_000, now_ms - 1_800_000, 1);
    let meta8 = level(id(7), now_ms - 3_600_000, now_ms, 1);
    let meta9 = level(id(7), now_ms - 3_600_000, now_ms - 1_800_000, 2);
    let meta10 = level(id(7), now_ms - 3_600_000, now_ms + 3_600_000, 2);

    struct Case {
        name: &'static str,
        wait: i64,
        ooo_wait: i64,
        skip_future: bool,
        blocks: Vec<(BlockMeta, ObjectAttributes, Option<&'static str>)>,
        elapsed: bool,
        expected: Option<BlockMeta>,
        err: bool,
    }

    let cases = vec![
        Case {
            name: "wait period disabled",
            wait: 0,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (meta1.clone(), object_attrs(minutes_ago(20)), None),
                (meta2.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: true,
            expected: None,
            err: false,
        },
        Case {
            name: "blocks uploaded since more than the wait period",
            wait: 600,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (meta1.clone(), object_attrs(minutes_ago(20)), None),
                (meta2.clone(), object_attrs(minutes_ago(25)), None),
            ],
            elapsed: true,
            expected: None,
            err: false,
        },
        Case {
            name: "blocks uploaded since less than the wait period",
            wait: 600,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (meta1.clone(), object_attrs(minutes_ago(20)), None),
                (meta2.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: false,
            expected: Some(meta2.clone()),
            err: false,
        },
        Case {
            name: "blocks uploaded since less than the wait period but their compaction level is > 1",
            wait: 600,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (meta3.clone(), object_attrs(minutes_ago(4)), None),
                (meta4.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: true,
            expected: None,
            err: false,
        },
        Case {
            name: "out of order block",
            wait: 600,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (ooo_meta1.clone(), object_attrs(minutes_ago(20)), None),
                (ooo_meta2.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: true,
            expected: None,
            err: false,
        },
        Case {
            name: "block with max-time since more than the wait period",
            wait: 600,
            ooo_wait: 0,
            skip_future: true,
            blocks: vec![
                (meta7.clone(), object_attrs(minutes_ago(20)), None),
                (meta8.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: false,
            expected: Some(meta8.clone()),
            err: false,
        },
        Case {
            name: "block with MaxTime more than wait period but LastModified old enough",
            wait: 600,
            ooo_wait: 0,
            skip_future: true,
            blocks: vec![(
                meta8.clone(),
                object_attrs(minutes_ago(20)),
                None,
            )],
            elapsed: false,
            expected: Some(meta8.clone()),
            err: false,
        },
        Case {
            name: "block with max-time since more than the wait period but skip-future-max-time disabled",
            wait: 600,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (meta7.clone(), object_attrs(minutes_ago(20)), None),
                (meta8.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: true,
            expected: None,
            err: false,
        },
        Case {
            name: "block with max-time since more than the wait period but their compaction level is > 1",
            wait: 600,
            ooo_wait: 0,
            skip_future: true,
            blocks: vec![
                (meta9.clone(), object_attrs(minutes_ago(20)), None),
                (meta10.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: true,
            expected: None,
            err: false,
        },
        Case {
            name: "an error occurred while checking the blocks upload timestamp",
            wait: 600,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (meta1.clone(), object_attrs(minutes_ago(20)), None),
                (
                    meta2.clone(),
                    object_attrs(minutes_ago(5)),
                    Some("mocked error"),
                ),
            ],
            elapsed: false,
            expected: Some(meta2.clone()),
            err: true,
        },
        Case {
            name: "a block's meta.json was not found",
            wait: 600,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (meta1.clone(), object_attrs(minutes_ago(20)), None),
                (meta2.clone(), zero_attrs(), Some("not found")),
            ],
            elapsed: false,
            expected: Some(meta2.clone()),
            err: true,
        },
        Case {
            name: "ooo wait period disabled - ooo blocks not considered, period elapsed",
            wait: 600,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (ooo_meta1.clone(), object_attrs(minutes_ago(20)), None),
                (ooo_meta2.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: true,
            expected: None,
            err: false,
        },
        Case {
            name: "ooo block uploaded within ooo wait period, period not elapsed",
            wait: 600,
            ooo_wait: 600,
            skip_future: false,
            blocks: vec![
                (ooo_meta1.clone(), object_attrs(minutes_ago(20)), None),
                (ooo_meta2.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: false,
            expected: Some(ooo_meta2.clone()),
            err: false,
        },
        Case {
            name: "ooo block uploaded beyond ooo wait period, period elapsed",
            wait: 600,
            ooo_wait: 600,
            skip_future: false,
            blocks: vec![
                (ooo_meta1.clone(), object_attrs(minutes_ago(20)), None),
                (ooo_meta2.clone(), object_attrs(minutes_ago(15)), None),
            ],
            elapsed: true,
            expected: None,
            err: false,
        },
        Case {
            name: "mixed job with ooo block not clearing threshold, period elapsed",
            wait: 600,
            ooo_wait: 300,
            skip_future: false,
            blocks: vec![
                (meta1.clone(), object_attrs(minutes_ago(7)), None),
                (ooo_meta1.clone(), object_attrs(minutes_ago(7)), None),
            ],
            elapsed: false,
            expected: Some(meta1.clone()),
            err: false,
        },
        Case {
            name: "mixed job with inorder block not clearing threshold, period elapsed",
            wait: 300,
            ooo_wait: 600,
            skip_future: false,
            blocks: vec![
                (meta1.clone(), object_attrs(minutes_ago(7)), None),
                (ooo_meta1.clone(), object_attrs(minutes_ago(7)), None),
            ],
            elapsed: false,
            expected: Some(ooo_meta1.clone()),
            err: false,
        },
        Case {
            name: "both wait periods disabled, period elapsed",
            wait: 0,
            ooo_wait: 0,
            skip_future: false,
            blocks: vec![
                (meta1.clone(), object_attrs(minutes_ago(5)), None),
                (ooo_meta1.clone(), object_attrs(minutes_ago(5)), None),
            ],
            elapsed: true,
            expected: None,
            err: false,
        },
    ];

    for case in cases {
        for max_concurrency in [1usize, 4] {
            let mut job = Job::new("user-1", "group-1", BTreeMap::new(), 0, true, 2, "shard-1");
            let bucket = MockBucket::default();
            for (meta, attrs, err) in &case.blocks {
                job.append_meta(meta.clone()).unwrap();
                bucket.attrs(&format!("{}/meta.json", meta.ulid), attrs.clone(), *err);
            }

            let results: Vec<JobWaitPeriodResult> =
                futures::executor::block_on(jobs_wait_period_elapsed(
                    &[job],
                    case.wait,
                    case.ooo_wait,
                    case.skip_future,
                    &bucket,
                    max_concurrency,
                ))
                .unwrap();

            assert_eq!(1, results.len(), "{}", case.name);
            assert_eq!(case.elapsed, results[0].block.is_none(), "{}", case.name);
            assert_eq!(case.expected, results[0].block, "{}", case.name);
            assert_eq!(case.err, results[0].err.is_some(), "{}", case.name);
        }
    }
}

// Upstream: pkg/compactor/job_wait_period_filter_test.go::TestJobWaitPeriodFilter_Filter
#[test]
fn TestJobWaitPeriodFilter_Filter() {
    let wait_period_secs = 600;
    let elapsed_meta = level(id(1), 0, 0, 1);
    let recent_meta = level(id(2), 0, 0, 1);
    let failed_meta = level(id(3), 0, 0, 1);

    let bucket = MockBucket::default();
    bucket.attrs(
        &format!("{}/meta.json", elapsed_meta.ulid),
        object_attrs(minutes_ago(20)),
        None,
    );
    bucket.attrs(
        &format!("{}/meta.json", recent_meta.ulid),
        object_attrs(minutes_ago(5)),
        None,
    );
    bucket.attrs(
        &format!("{}/meta.json", failed_meta.ulid),
        zero_attrs(),
        Some("mocked error"),
    );

    let elapsed_job = job(vec![elapsed_meta]);
    let recent_job = job(vec![recent_meta]);
    let failed_job = job(vec![failed_meta]);

    for max_concurrency in [1usize, 4] {
        let filter =
            JobWaitPeriodFilter::new(wait_period_secs, 0, false, max_concurrency, bucket.clone());
        let kept = futures::executor::block_on(filter.filter(vec![
            elapsed_job.clone(),
            recent_job.clone(),
            failed_job.clone(),
        ]))
        .unwrap();
        assert_eq!(vec![elapsed_job.clone()], kept);
    }
}

// Upstream: pkg/compactor/split_merge_job_test.go::TestJob_conflicts
#[test]
fn TestJob_conflicts() {
    let block1 = meta(id(1), 0, 0);
    let block2 = meta(id(2), 0, 0);
    let block3 = meta(id(3), 0, 0);
    let block4 = meta(id(4), 0, 0);

    let merge_job =
        |stage, shard_id: &str, range: (i64, i64), blocks: Vec<BlockMeta>| SplitMergeJob {
            user_id: "user-1".to_string(),
            stage,
            shard_id: shard_id.to_string(),
            blocks_group: BlocksGroup {
                range_start: range.0,
                range_end: range.1,
                blocks,
            },
        };

    let cases = vec![
        (
            "same shard",
            merge_job(
                CompactionStage::Merge,
                "1_of_2",
                (10, 20),
                vec![shard(&block1, "1_of_2"), shard(&block2, "1_of_2")],
            ),
            merge_job(
                CompactionStage::Merge,
                "1_of_2",
                (15, 25),
                vec![shard(&block3, "1_of_2"), shard(&block4, "1_of_2")],
            ),
            true,
        ),
        (
            "non-overlapping",
            merge_job(
                CompactionStage::Merge,
                "1_of_2",
                (10, 20),
                vec![shard(&block1, "1_of_2"), shard(&block2, "1_of_2")],
            ),
            merge_job(
                CompactionStage::Merge,
                "1_of_2",
                (20, 30),
                vec![shard(&block3, "1_of_2"), shard(&block4, "1_of_2")],
            ),
            false,
        ),
        (
            "different shard",
            merge_job(
                CompactionStage::Merge,
                "1_of_2",
                (10, 20),
                vec![shard(&block1, "1_of_2"), shard(&block2, "1_of_2")],
            ),
            merge_job(
                CompactionStage::Merge,
                "2_of_2",
                (10, 20),
                vec![shard(&block1, "2_of_2"), shard(&block2, "2_of_2")],
            ),
            false,
        ),
        (
            "different stages and shard",
            merge_job(
                CompactionStage::Split,
                "1_of_2",
                (10, 20),
                vec![shard(&block1, "1_of_2"), shard(&block2, "1_of_2")],
            ),
            merge_job(
                CompactionStage::Merge,
                "2_of_2",
                (10, 20),
                vec![shard(&block1, "2_of_2"), shard(&block2, "2_of_2")],
            ),
            true,
        ),
        (
            "split and merge overlap",
            merge_job(
                CompactionStage::Split,
                "",
                (10, 20),
                vec![block1.clone(), block2.clone()],
            ),
            merge_job(
                CompactionStage::Merge,
                "1_of_2",
                (0, 40),
                vec![shard(&block3, "1_of_2"), shard(&block4, "1_of_2")],
            ),
            true,
        ),
        (
            "split and merge non-overlap",
            merge_job(
                CompactionStage::Split,
                "",
                (10, 20),
                vec![block1.clone(), block2.clone()],
            ),
            merge_job(
                CompactionStage::Merge,
                "1_of_2",
                (20, 40),
                vec![shard(&block3, "1_of_2"), shard(&block4, "1_of_2")],
            ),
            false,
        ),
    ];

    for (name, first, second, expected) in cases {
        assert_eq!(expected, first.conflicts(&second), "{name}");
        assert_eq!(expected, second.conflicts(&first), "{name}");
    }
}

// Upstream: pkg/compactor/split_merge_job_test.go::TestBlocksGroup_MaxCompactionLevel
#[test]
fn TestBlocksGroup_MaxCompactionLevel() {
    let group = BlocksGroup {
        blocks: vec![
            level(id(1), 0, 0, 1),
            level(id(2), 0, 0, 3),
            level(id(3), 0, 0, 2),
        ],
        ..Default::default()
    };
    assert_eq!(3, group.max_compaction_level());
}

// Upstream: pkg/compactor/split_merge_job_test.go::TestBlocksGroup_MaxTime
#[test]
fn TestBlocksGroup_MaxTime() {
    let group = BlocksGroup {
        blocks: vec![meta(id(1), 0, 10), meta(id(2), 0, 20), meta(id(3), 0, 30)],
        ..Default::default()
    };
    assert_eq!(30, group.max_time());
}

// Upstream: pkg/compactor/split_merge_job_test.go::TestBlocksGroup_getNonShardedBlocks
#[test]
fn TestBlocksGroup_getNonShardedBlocks() {
    let block1 = meta(id(1), 0, 0);
    let block2 = meta(id(2), 0, 0);
    let block3 = meta(id(3), 0, 0);
    let shard2 = shard(&block2, "1");

    assert!(BlocksGroup::default().get_non_sharded_blocks().is_empty());

    let group = BlocksGroup {
        blocks: vec![shard(&block1, "1"), shard2.clone()],
        ..Default::default()
    };
    assert!(group.get_non_sharded_blocks().is_empty());

    let group = BlocksGroup {
        blocks: vec![
            block1.clone(),
            shard2.clone(),
            BlockMeta {
                thanos: thanos(&[("key", "value")]),
                ..block3.clone()
            },
        ],
        ..Default::default()
    };
    assert_eq!(
        vec![
            block1.clone(),
            BlockMeta {
                thanos: thanos(&[("key", "value")]),
                ..block3.clone()
            }
        ],
        group.get_non_sharded_blocks()
    );

    let group = BlocksGroup {
        blocks: vec![
            shard(&block1, ""),
            shard2,
            BlockMeta {
                thanos: thanos(&[("key", "value")]),
                ..block3.clone()
            },
        ],
        ..Default::default()
    };
    assert_eq!(
        vec![
            shard(&block1, ""),
            BlockMeta {
                thanos: thanos(&[("key", "value")]),
                ..block3.clone()
            }
        ],
        group.get_non_sharded_blocks()
    );
}

// Upstream: pkg/compactor/split_merge_job_test.go::TestBlocksGroup_overlaps
#[test]
fn TestBlocksGroup_overlaps() {
    let group = |start, end| BlocksGroup {
        range_start: start,
        range_end: end,
        blocks: Vec::new(),
    };
    let cases = [
        ((10, 20), (20, 30), false),
        ((10, 20), (19, 30), true),
        ((10, 21), (20, 30), true),
        ((10, 20), (12, 18), true),
    ];
    for (first, second, expected) in cases {
        let first = group(first.0, first.1);
        let second = group(second.0, second.1);
        assert_eq!(expected, first.overlaps(&second));
        assert_eq!(expected, second.overlaps(&first));
    }
}
