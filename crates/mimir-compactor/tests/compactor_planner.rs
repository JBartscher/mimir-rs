#![allow(clippy::unwrap_used)]
#![allow(non_snake_case)]

//! Upstream split-and-merge planner and compaction config tests.

use mimir_compactor::split_merge_planner::SplitAndMergePlanner;
use mimir_storage::shipper::{BlockMeta, ThanosMeta};
use ulid::Ulid;

fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

type PlanCase = (&'static str, Vec<i64>, Vec<BlockMeta>, Option<String>);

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

// Upstream: pkg/compactor/split_merge_planner_test.go::TestSplitAndMergePlanner_Plan
#[test]
fn TestSplitAndMergePlanner_Plan() {
    let block1 = id(1);
    let block2 = id(2);
    let block3 = id(3);

    let cases: Vec<PlanCase> = vec![
        ("no blocks", vec![20, 40, 60], vec![], None),
        (
            "source block larger than largest range",
            vec![20, 40, 60],
            vec![
                meta(block1, 0, 20),
                meta(block2, 10, 80),
                meta(block3, 12, 15),
            ],
            Some(format!(
                "block {block2} with time range 10:80 is outside the largest expected range 0:60"
            )),
        ),
        (
            "compacted block larger than largest range",
            vec![20, 40, 60],
            vec![
                meta(block1, 10, 20),
                meta(block2, 30, 40),
                meta(block3, 50, 70),
            ],
            Some(format!(
                "block {block3} with time range 50:70 is outside the largest expected range 0:60"
            )),
        ),
        (
            "misaligned",
            vec![20, 40, 60],
            vec![meta(block1, 50, 70), meta(block2, 70, 80)],
            Some(format!(
                "block {block1} with time range 50:70 is outside the largest expected range 0:60"
            )),
        ),
        (
            "fits",
            vec![20, 40, 60],
            vec![
                meta(block1, 10, 20),
                meta(block2, 20, 40),
                meta(block3, 20, 60),
            ],
            None,
        ),
    ];

    for (name, ranges, blocks, expected_err) in cases {
        let planner = SplitAndMergePlanner::new(ranges);
        let actual = planner.plan(&blocks);
        match expected_err {
            Some(expected) => assert_eq!(Some(expected), actual.err(), "{name}"),
            None => {
                assert_eq!(blocks, actual.unwrap(), "{name}");
                assert_eq!(planner.ranges(), &[20, 40, 60]);
            }
        }
    }
}
